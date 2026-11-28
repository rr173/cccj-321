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

## Plugin package storage and retirement

Releases are still usable as pure metadata (planning and rollouts never
execute plugin code), but a publisher can additionally bind an **immutable
package** — the plugin's raw bytes — to a registered, non-withdrawn version.

### Content-addressed blobs and immutable bindings

A package is identified by its **SHA-256 digest and byte length**. The bytes
live once on disk under the package directory
(`blobs/<xx>/<yy>/<sha256>`); `package_blobs` journals each unique content and
`package_bindings` records which `(name, version)` points at it. Consequently:

* several versions bound to identical content share **one complete package**;
* a version binds at most once and the binding can never change;
* retrying an upload with identical content succeeds idempotently;
* submitting different content for an already bound version is rejected
  (`409 package_binding_conflict`) and never replaces the stored bytes;
* versions that never receive a package keep working exactly as before
  (their package endpoint answers `404 package_not_bound`).

Uploads and downloads are streamed in fixed 1 MiB chunks; a 256 MiB package
never sits whole in memory. A spooled upload is atomically moved onto its
content path, so a crashed process can never leave a half-written final blob
— only `tmp/*.part` residue, which is swept on the next startup.

### Retention: what keeps a package downloadable

Withdrawal keeps all metadata, including the package identity. The bytes of a
blob can only be removed when **every** version bound to them is withdrawn
**and** nothing still needs the content. A version is "needed" while it
appears in:

1. any environment's **current live manifest** (historical revisions do not
   count);
2. a rollout device target that is still **pending** on an active rollout —
   cancelling or superseding that unauthorised target releases the need;
3. an **unsettled authorisation** (`possibly_executing`), read from that
   authorisation's own pinned manifest. Cancellation cannot release this one:
   a device that may be executing keeps its bytes until it reports a terminal
   result and a fresh status sample.

History revisions, old plans and already-settled rollouts are records only
and never protect bytes.

### Reclamation

An operator reclaims one blob by digest. Eligibility is evaluated inside a
single `BEGIN IMMEDIATE` transaction; a blocked reclaim returns
`409 package_reclaim_blocked` with the specific reasons. On success the bytes
move to a quarantine directory inside the transaction and are deleted after
commit, while the blob row and every binding are retained:

* the version and its package identity (digest, size, `reclaimed` status)
  stay queryable;
* the download endpoint now answers `410 package_reclaimed`;
* a download that already opened the file keeps streaming the complete
  original bytes — reclamation renames/unlinks directory entries, never the
  inode an open descriptor reads;
* reclaiming an already-reclaimed digest is an idempotent replay;
* re-uploading the identical content to a new, non-withdrawn release restores
  the blob to `stored` and makes it downloadable again.

### Rollout delivery guard

Initiating a rollout is rejected (`409 rollout_package_unavailable`) when the
pinned revision's manifest contains a version whose **bound** package has
been reclaimed. The check runs inside the same write transaction that inserts
the rollout, so no undeliverable target is ever registered and a concurrent
reclaim cannot commit in between. Metadata-only versions are unaffected.
Dependency solving, withdrawal and device-capacity rules are unchanged.

### Concurrency and crash safety

All metadata changes take the SQLite write lock up front, and the on-disk
moves (temp → blob, blob → quarantine) are atomic same-filesystem renames.
Multiple service processes sharing one SQLite file and one package directory
therefore serialise safely: a reclaim cannot delete content that a concurrent
upload is binding, and an in-flight download cannot be truncated. On restart,
`PackageService.reconcile_storage()` removes stale upload temp files and
orphan blob files, restores bytes from quarantine when a reclaim transaction
never committed, and deletes quarantine residue when it did.

### Package API

| Method | Path | Purpose |
| --- | --- | --- |
| PUT | `/plugins/{name}/versions/{version}/package` | Stream-upload and bind a package |
| GET | `/plugins/{name}/versions/{version}/package` | Download the original bound bytes |
| GET | `/packages` | List all blobs with bindings and status |
| GET | `/packages/reclaim-candidates` | Blobs eligible for reclamation right now |
| GET | `/packages/{sha256}` | One blob's status, size and bindings |
| POST | `/packages/reclaim` | Reclaim one blob's bytes |

**Upload** requires the headers `X-Package-Sha256` (64 lowercase hex chars),
`X-Package-Size` (byte count) and `Content-Type: application/octet-stream`.
The streamed bytes are hashed and counted as they arrive; a mismatch returns
`422 checksum_mismatch` or `422 size_mismatch` and the spool file is removed.
A first binding answers `201`; an identical retry answers `200` with
`Idempotent-Replayed: true`. **Download** sets `Content-Length`,
`X-Package-Sha256`, `X-Package-Size` and `Content-Disposition`. Version reads
(`GET /plugins…`) embed a `package` descriptor (`null` for metadata-only
releases). Error codes used by this layer: `missing_package_headers`,
`invalid_sha256`, `invalid_size`, `checksum_mismatch`, `size_mismatch`,
`version_withdrawn`, `package_binding_conflict`, `package_not_bound`,
`package_reclaimed` (HTTP 410), `package_not_found`,
`package_reclaim_blocked`, `rollout_package_unavailable`.

## Prepaid point purchasing

Changes that introduce priced plugin versions are paid for out of prepaid
point credit with a time-limited quote. **No payment channel is involved** —
an administrator charges an account directly.

### Accounts, credit and prices

| Concept | Rule |
| --- | --- |
| Billing account | One account can pay for changes in **any number** of environments. |
| Credit batch | One recharge: a **positive integer** number of points plus an expiry instant. `plugin` restricts the credit to that plugin name; omitted = general-purpose. |
| Price | A **non-negative integer** attached to one registered `(name, version)`. An unpriced version is **free**. `points: 0` is a valid explicit price. |
| Expiry | Expiry is **inclusive**: at the stated instant (and later) the batch is expired. Expired, *unheld* points can never be spent. Points **held by a live quote** remain usable even after their batch expires — the hold was carved out while the credit was valid. |

Recharging and creating a quote take a `request_id`. The same identifier on the
same account for the same operation means one operation: an identical retry
returns the original result (`200`, `Idempotent-Replayed: true`) and creates
nothing; reusing it with different parameters is rejected
(`409 request_id_conflict`). Retries and restarts therefore never recharge,
hold, charge or create a revision twice.

### What a quote charges

A quote is requested for one **pending plan** or one **restore of an
historical revision**, paid by a given account:

* every `(name, version)` the target manifest **newly introduces** relative to
  the environment's current live manifest is charged at its **current price**
  — dependencies included;
* a pair kept exactly as it is costs nothing;
* removing a plugin is never refunded.

The quote reports its `charges`, `cost_total`, `expires_at` and the concrete
batch `allocations`, and **holds** the points so another quote cannot spend
them. If the balance cannot cover the whole quote, no hold is created at all
(`409 insufficient_points`). Allocation order:

1. plugin-specific credit for that pair's plugin **before** general credit;
2. within the same class, the batch that **expires first** (then the oldest,
   then its id).

A pending quote's price is frozen: later price changes do not affect it.

### Confirming a quote

`POST /quotes/{id}/confirm` consumes the held points **and** applies the quoted
change in one `BEGIN IMMEDIATE` transaction:

* the quote must still be open and unexpired;
* the environment must still be at the quote's `base_revision`;
* the original apply/restore rules must still hold (plan still pending, versions
  still present/selectable, roots and immutable dependencies satisfied);
* **nothing is re-solved** and no version is substituted.

Success returns the new environment revision plus a `receipt` listing the
charged pairs and the batches used. A restore that produces no new revision
still produces no revision (and charges nothing). A retried confirmation of a
confirmed quote returns the **original receipt** — it never charges or creates
a revision again.

Any failure — expired quote, moved environment, no-longer-applicable change —
leaves the environment untouched, releases the hold (`cancelled`, `expired` or
`invalidated`), and never turns already-expired points back into spendable
credit. Releasing a hold is not a refund of expired credit.

### Direct apply and restore

`POST /environments/{id}/plans/{id}/apply` and `POST
/environments/{id}/restore` still complete **free** changes on their own. A
change that introduces any priced pair is refused with `409 quote_required`
(and changes nothing), so the paid path cannot be bypassed. Device rollouts and
package storage rules are unchanged.

### Billing API

| Method | Path | Purpose |
| --- | --- | --- |
| POST | `/billing/accounts` | Create a purchasing account |
| GET | `/billing/accounts`, `/billing/accounts/{id}` | Accounts with available/held/consumed/expired points, batches and quotes |
| POST | `/billing/accounts/{id}/recharges` | Recharge (`request_id`, `points`, `expires_at`, optional `plugin`) |
| PUT | `/plugins/{name}/versions/{version}/price` | Set a version's non-negative price (`points`) |
| GET | `/plugins/{name}/versions/{version}/price`, `/plugin-prices` | Read prices |
| POST | `/environments/{id}/quotes` | Quote a pending plan (`kind: "plan", plan_id`) or restore (`kind: "restore", revision`) |
| GET | `/environments/{id}/quotes`, `/billing/accounts/{id}/quotes`, `/quotes/{id}` | Read quotes |
| POST | `/quotes/{id}/confirm` | Charge and apply atomically; returns revision + receipt |
| POST | `/quotes/{id}/cancel` | Release the hold without charging |

The quote latency window defaults to 15 minutes and is configurable with
`PLUGINHUB_QUOTE_TTL_SECONDS` or `create_app(..., quote_ttl_seconds=...)`, so
tests can drive time through the same `Clock` the rest of the service uses.

```bash
BASE=http://127.0.0.1:8000
ACCT=$(curl -s $BASE/billing/accounts -H 'content-type: application/json' \
  -d '{"name":"pool"}' | jq -r .id)
curl -s $BASE/billing/accounts/$ACCT/recharges -H 'content-type: application/json' \
  -d '{"request_id":"top-up-1","points":100,"expires_at":"2030-01-01T00:00:00Z"}'
curl -s -X PUT $BASE/plugins/app/versions/2/price \
  -H 'content-type: application/json' -d '{"points":40}'
QUOTE=$(curl -s $BASE/environments/$ENV/quotes -H 'content-type: application/json' \
  -d "{\"request_id\":\"quote-1\",\"account_id\":\"$ACCT\",\"kind\":\"plan\",\"plan_id\":\"$PLAN\"}" \
  | jq -r .id)
curl -s -X POST $BASE/quotes/$QUOTE/confirm | jq '{receipt, result}'
```


### Package verification

`scripts/verify_packages.py` starts two real uvicorn processes over one shared
SQLite file and package directory and runs a repeatable end-to-end check
(streaming upload/download of a runtime-generated 256 MiB package,
deduplication, binding immutability, retention, in-flight download across
reclaim, restart recovery and the rollout guard). All payloads are generated
in a temporary working directory that is removed afterwards; nothing large is
committed and no plugin is executed:

```bash
python3 scripts/verify_packages.py                 # 256 MiB package
python3 scripts/verify_packages.py --size-mib 8    # quicker smoke run
```

### Billing verification

`scripts/verify_billing.py` starts two real uvicorn processes over one shared
SQLite file and drives the billing HTTP API end to end: recharge/replay
conflicts, non-negative pricing, quoting only newly introduced versions,
allocation order, insufficient-balance refusal, cross-process races on the
same account, atomic confirmation returning the same receipt when retried,
free direct apply/restore versus `quote_required`, and hold release for
cancelled/invalidated quotes:

```bash
python3 scripts/verify_billing.py
```

## API

| Method | Path | Purpose |
| --- | --- | --- |
| POST | `/plugins` | Publish a release |
| GET | `/plugins`, `/plugins/{name}` | Read registry (including withdrawal state) |
| POST | `/plugins/{name}/versions/{version}/withdraw` | Withdraw a release |
| PUT | `/plugins/{name}/versions/{version}/package` | Upload and bind a package (streamed) |
| GET | `/plugins/{name}/versions/{version}/package` | Download bound package bytes |
| GET | `/packages`, `/packages/{sha256}` | Inspect stored/reclaimed blobs |
| GET | `/packages/reclaim-candidates` | Blobs reclaimable right now |
| POST | `/packages/reclaim` | Reclaim a blob's bytes |
| POST | `/environments` | Create environment |
| GET | `/environments`, `/environments/{id}` | Read environments |
| GET | `/environments/{id}/history` | Revision history |
| POST | `/environments/{id}/plans` | Compute a plan (non-mutating) |
| GET | `/environments/{id}/plans`, `/plans/{id}` | Read plans |
| POST | `/environments/{id}/plans/{plan_id}/apply` | Apply a plan (free changes; paid ones need a confirmed quote) |
| POST | `/environments/{id}/restore` | Restore an older manifest (same rule) |
| POST | `/environments/{id}/quotes` | Quote a pending plan or a restore |
| GET | `/environments/{id}/quotes`, `/quotes/{id}` | Read quotes |
| POST | `/quotes/{id}/confirm`, `/quotes/{id}/cancel` | Charge & apply, or release the hold |
| POST | `/billing/accounts`, GET `/billing/accounts/{id}` | Purchasing accounts and point balances |
| POST | `/billing/accounts/{id}/recharges` | Recharge points with an expiry |
| PUT | `/plugins/{name}/versions/{version}/price` | Set a version price |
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
PLUGINHUB_DB=./hub.sqlite3 \
PLUGINHUB_PACKAGE_DIR=./pluginhub-packages \
uvicorn pluginhub.main:app --reload
```

`create_app(db_path, clock=..., status_ttl_seconds=..., package_dir=...,
max_tmp_age_seconds=..., quote_ttl_seconds=...)` accepts a controllable `Clock`,
the evidence TTL, the package storage directory, the grace period after which an
interrupted-upload temp file is considered stale and swept, and the quote
validity window. By default the TTL is 30 seconds, packages live in
`./pluginhub-packages`, stale temp files are 1 hour old and quotes last 15
minutes; override them with `PLUGINHUB_STATUS_TTL_SECONDS`,
`PLUGINHUB_PACKAGE_DIR`, `PLUGINHUB_TMP_MAX_AGE_SECONDS` and
`PLUGINHUB_QUOTE_TTL_SECONDS`. Any number of processes may share the same
`PLUGINHUB_DB` and `PLUGINHUB_PACKAGE_DIR`.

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

The package suites cover streamed upload and checksum/size validation,
immutable bindings and content deduplication, retention against live
manifests/pending targets/unsettled authorisations, reclamation and the 410
state, the rollout delivery guard, in-flight-download safety, and storage
reconciliation after simulated crashes (`test_package_*.py`), plus threaded
upload/reclaim races (`test_package_concurrency.py`). The cross-process
behaviour over real HTTP is verified by `scripts/verify_packages.py`.

The billing suite (`test_billing.py`) covers recharge/idempotency, prices,
costing of newly introduced versions (dependencies included, kept pairs free,
no refunds), allocation order (plugin-specific first, soonest expiry first),
insufficient balance leaving no hold, confirmation applying a revision and
charging atomically, retried confirmations returning the original receipt,
cancellation and expiry releasing holds without reviving expired credit,
holds surviving a batch expiry until the quote does, frozen quote prices,
revalidation failures (moved revision, withdrawal, deleted version), direct
apply/restore refusing priced changes, restores that produce no revision, and
threaded plus two-process races over one SQLite file. The cross-process HTTP
behaviour is also verified by `scripts/verify_billing.py`.

## Layout

```
pluginhub/
  ranges.py          inclusive integer version ranges
  db.py              SQLite schema and transaction helpers (+ controllable Clock)
  errors.py          shared ApiError type
  manifest_utils.py  canonical manifest JSON encoding
  solver.py          manifest solver (CSP + branch & bound)
  store.py           domain service (releases, environments, plans, restores)
  pricing.py         version prices and the cost of a manifest transition
  billing.py         prepaid credit batches, quotes, holds and confirmation
  rollout.py         capacity-gated rollout service and device protocol
  packages.py        content-addressed package storage, binding and reclamation
  api.py             FastAPI schemas and routes
  main.py            uvicorn entry point
tests/
scripts/
  verify_packages.py  two-process end-to-end package verification (256 MiB)
  verify_billing.py   two-process end-to-end billing verification
```
