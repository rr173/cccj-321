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

## Layout

```
pluginhub/
  ranges.py   inclusive integer version ranges
  db.py       SQLite schema and transaction helpers
  solver.py   manifest solver (CSP + branch & bound)
  store.py    domain service (releases, environments, plans, restores)
  api.py      FastAPI schemas and routes
  main.py     uvicorn entry point
tests/
```
