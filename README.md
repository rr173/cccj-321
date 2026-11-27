# Plugin Hub

A hosted plugin-registry and environment-upgrade service built with **Python +
FastAPI + SQLite**. It never downloads, imports, or executes plugin code — it
only stores release declarations and computes manifests.

## Concepts

| Concept | Rule |
| --- | --- |
| Release | `(name, version)` where `version` is a positive integer that **strictly increases** per name. Dependencies are inclusive integer ranges `[min_version, max_version]` on other plugin names (`max_version = null` means open-ended). |
| Immutability | A release's dependency declarations can never change. Re-publishing an existing or lower version is rejected (`409`). |
| Environment | Holds one **manifest**: at most one version per plugin name. |
| Roots | What the environment admin *must* keep, each with an acceptable range. |
| Plan | A computed manifest that satisfies every root range and every dependency range of every chosen version. **Creating a plan changes nothing**; only `apply` changes the environment. |
| Withdrawal | A withdrawn version can never be *newly* introduced anywhere, but an environment whose own live manifest already has that exact name+version keeps working, keeps reading its manifest, and can keep it through upgrades. Once removed from that environment it can never come back. |

## Solver

`pluginhub/solver.py` is a depth-first search with constraint propagation and
branch & bound:

* Only the **selected** version's dependencies apply, so different versions of
  the same plugin may declare conflicting dependencies.
* Cycles are allowed — a dependency on an already-chosen plugin is just a
  range check.
* Objective: **maximise the number of `(name, version)` pairs identical to the
  environment's current live manifest**. Ties are broken deterministically by
  preferring the current version, then the highest version. Plugins that are
  currently enabled but no longer required are kept as "optional" selections
  when feasible (so an unrelated upgrade does not silently drop them).
* Selectable versions are: every non-withdrawn version, plus — for that
  environment only — the exact versions already live there.

Feasibility is not just "is there a solution": the search also fails cleanly
when a root range cannot be met or the graph is unsatisfiable, and it is
bounded by a node budget (`422 too_complex`).

## Concurrency and ordering

All state changes run in a single SQLite `BEGIN IMMEDIATE` transaction, which
takes the write lock up front. A concurrent withdrawal and application
therefore commit in **exactly one** order:

* withdrawal commits first → the application sees the withdrawn version as
  ineligible and refuses it (`409 withdrew_version_not_allowed`);
* application commits first → the version became live, and the withdrawal
  applies going forward (the environment may keep it).

The selectability check always reads the **requesting environment's own**
manifest inside the same transaction; no other environment's history is ever
treated as evidence for continuing to use a withdrawn version.

## Applying a plan

`POST /environments/{id}/plans/{plan_id}/apply` re-validates everything inside
the write transaction and **never silently changes versions**:

1. the plan must still be pending;
2. its `base_revision` must equal the environment's current revision
   (otherwise `409 stale_plan` — an older plan cannot overwrite a newer
   update);
3. every version in the manifest must still exist and either be non-withdrawn
   or already live in *this* environment;
4. every root range and every (immutable) dependency declaration must still
   hold.

Any failure leaves the environment byte-for-byte unchanged and marks the plan
`rejected` with a reason.

## Restoring an old manifest

`POST /environments/{id}/restore {"revision": N}` applies a historical
manifest as a new revision. It is subject to the same withdrawal rule: it can
restore history, but it can never *introduce* a withdrawn version.

## Capacity-gated rollouts to devices

The registry also hands an environment's manifest out to registered devices
over HTTP polling. **This layer never changes the planner**: it reads only an
environment revision that has already been applied, and a rollout always
delivers the *complete* manifest of that pinned revision — never the
environment's latest version. Cancelling a rollout neither rolls an
environment back nor revives an older target.

### Concepts

| Concept | Rule |
| --- | --- |
| Device | Registered by name. Reports whether it can currently serve via `POST /devices/{id}/status`, carrying a monotonically increasing `seq` and a `sample_time`. |
| Service group | A pre-registered set of devices with a `min_online` floor. Membership is fixed in advance; it is not edited during a rollout. |
| Rollout | One initiation request (`request_id`) pinning a `(environment, revision)` and a set of devices. Its manifest is a byte-for-byte copy of that revision. || Authorisation | The server-issued permission for one device to execute the rollout's manifest. A device may have **at most one** authorisation that could still execute. |

### Capacity rule

A device is *online* when its newest accepted service report is serviceable,
its `sample_time` is within the configured TTL (default 30 s,
`PLUGINHUB_STATUS_TTL_SECONDS`), it has no authorisation that may still execute,
and its sample was taken after its last terminal result. Before granting an
authorisation the server subtracts the candidate from its own groups and
requires **every** group it serves to still meet `min_online`. Devices that are
not part of the rollout still contribute online capacity; they just never
receive work. Concurrent polls run in one `BEGIN IMMEDIATE` transaction, so
they collectively respect those floors.

### Evidence and stale reports

`seq` must strictly increase and `sample_time` must be strictly newer than the
newest accepted report; duplicates, out-of-order or back-dated reports are
rejected (`accepted: false`) and never refresh evidence. Freshness is judged on
`sample_time`, not on arrival time.

### Authorisation safety invariant

Once a device might have received an authorisation, **nothing** — a client
timeout, cancellation, a newer rollout targeting the same device, or a service
restart — may

* count that device as online again, or
* hand it a second authorisation,

until the device confirms the old authorisation is over (`succeeded`,
`failed`, `not_executed`) **and** a service report sampled strictly after that
confirmation has been accepted. Extra polls while an authorisation is
outstanding redeliver the *same* authorisation (never mint a new one), so a
reconnect cannot execute it twice; the device should treat the
`authorization_id` as the idempotency key for its work.

Every update is written in SQLite, and a partial unique index enforces at most
one `possibly_executing` authorisation per device even under concurrent polls.
A restarted process therefore finds the outstanding authorisation and keeps
enforcing it.

### Targeting, cancellation and idempotency

* The device's target is the **most recently initiated active rollout that has
  not been superseded** for it.
* Initiating a rollout supersedes only a device row that is still `pending`.
  An already-issued authorisation is never superseded; it is still reconciled.
* `POST /rollouts/{id}/cancel` stops only unauthorised `pending` work. Issued
  authorisations remain possibly executing and must still report. Cancel does
  not resurrect an older target and does not roll the environment back.
* Retrying the same initiation request (same `request_id`, environment,
  revision and device set) returns the existing rollout (`200`,
  `Idempotent-Replayed: true`) instead of creating a second one. A *confirmed
  failure* is retried with a **new** `request_id`.
* Results are scoped to their own authorisation. A late result for an old
  authorisation updates that old rollout's fact (or is acknowledged as a
  duplicate); it can never report success for a newer target.

### Device protocol

```text
1. POST /devices/{id}/status      {"seq": n, "sample_time": ISO-8601, "serviceable": bool}
2. POST /devices/{id}/poll        -> {"instruction": {...} | null, "reason": "..."}
3. POST /devices/{id}/authorizations/{auth_id}/result
                                  {"status": "succeeded|failed|not_executed", "detail": any}
```

Poll answers:

| Result | Meaning |
| --- | --- |
| `instruction` non-null | Execute this manifest under this `authorization_id`. If `redelivery` is true it is the *same* instruction as before. |
| `null` / `no_target` | No active rollout currently targets the device. |
| `null` / `device_not_serviceable` | Evidence is missing, stale, or reports unavailable. |
| `null` / `capacity_guard` | Granting would drop a served group below `min_online`; `group_shortfalls` says which. |
| `null` / `not_pending` | The device's row is already terminal (e.g. succeeded/failed) or cancelled. |

### Rollout API

| Method | Path | Purpose |
| --- | --- | --- |
| POST | `/devices` | Register a device |
| GET | `/devices`, `/devices/{id}` | Device state, evidence, in-flight authorisation |
| POST | `/devices/{id}/status` | Report serviceability evidence |
| GET | `/devices/{id}/rollouts` | Per-device rollout progress and confirmed results |
| POST | `/service-groups` | Register a group with `min_online` |
| GET | `/service-groups`, `/service-groups/{id}` | Groups with online members |
| POST | `/service-groups/{id}/members` | Add a pre-registered device to a group |
| POST | `/environments/{id}/rollouts` | Initiate a rollout (`request_id`, `revision`, `device_ids`) |
| GET | `/environments/{id}/rollouts`, `/rollouts/{id}` | Rollout progress, per-device states |
| GET | `/rollouts/{id}/devices/{device_id}` | One device's progress and confirmed result |
| POST | `/rollouts/{id}/cancel` | Stop unauthorised work only |

Rollout device states distinguish `pending` (not yet released), `possibly_executing`
(may be running), `succeeded`, `failed`, `not_executed`, `cancelled` (stopped
before authorisation) and `superseded` (replaced before authorisation).

## API

| Method | Path | Purpose |
| --- | --- | --- |
| POST | `/plugins` | Publish a release |
| GET | `/plugins`, `/plugins/{name}` | Read registry (including withdrawal state) |
| POST | `/plugins/{name}/versions/{version}/withdraw` | Withdraw a release |
| POST | `/environments` | Create environment |
| GET | `/environments`, `/environments/{id}` | Read environments |
| GET | `/environments/{id}/history` | Revision history |
| POST | `/environments/{id}/plans` | Compute a plan (non-mutating) |
| GET | `/environments/{id}/plans`, `/plans/{id}` | Read plans |
| POST | `/environments/{id}/plans/{plan_id}/apply` | Apply a plan |
| POST | `/environments/{id}/restore` | Restore an older manifest |
| GET | `/health` | Liveness |

Errors are always `{"error": {"code": "...", "message": "..."}}`.

### Example

```bash
BASE=http://127.0.0.1:8000
curl -s $BASE/plugins -H 'content-type: application/json' \
  -d '{"name":"app","version":1,"dependencies":[{"name":"lib","min_version":1,"max_version":2}]}'
curl -s $BASE/plugins -H 'content-type: application/json' -d '{"name":"lib","version":2}'
ENV=$(curl -s $BASE/environments -H 'content-type: application/json' -d '{"name":"prod"}' | jq -r .id)
PLAN=$(curl -s $BASE/environments/$ENV/plans -H 'content-type: application/json' \
  -d '{"roots":[{"name":"app","min_version":1,"max_version":1}]}' | jq -r .id)
curl -s $BASE/environments/$ENV/plans/$PLAN/apply -X POST
```

## Running

```bash
python -m pip install fastapi uvicorn
PLUGINHUB_DB=./hub.sqlite3 uvicorn pluginhub.main:app --reload
```

`create_app(db_path, clock=..., status_ttl_seconds=...)` accepts a
controllable `Clock` and the evidence TTL, which the tests use to drive time
deterministically instead of sleeping. By default the TTL is 30 seconds and
can be overridden with `PLUGINHUB_STATUS_TTL_SECONDS`.

OpenAPI docs are served at `/docs`.

## Tests

```bash
python -m pytest tests -q
```

The suite covers planning, cycles, conflicts between versions, current-version
retention, withdrawal semantics (including "can't come back"), stale plans,
restores, immutable declarations, and two concurrency checks. A property test
compares the solver against a brute-force oracle on 250 random graphs, and a
separate stress run can raise that number.

The rollout suite (`test_rollout_*.py`) exercises revision pinning, freshness
and sequence handling, the per-group capacity floor (including concurrent
polls and multi-group devices), cancellation/supersession, request idempotency,
result routing, and authorisation survival across disconnects and process
restarts.

## Layout

```
pluginhub/
  ranges.py          inclusive integer version ranges
  db.py              SQLite schema and transaction helpers (+ controllable Clock)
  errors.py          shared ApiError type
  manifest_utils.py  canonical manifest JSON encoding
  solver.py          manifest solver (CSP + branch & bound)
  store.py           domain service (releases, environments, plans, restores)
  rollout.py         capacity-gated rollout service and device protocol
  api.py             FastAPI schemas and routes
  main.py            uvicorn entry point
tests/
```
