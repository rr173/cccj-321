"""Domain service: releases, withdrawals, environments, plans, rollback.

Every state change runs in a single ``BEGIN IMMEDIATE`` SQLite transaction.
That makes concurrent withdrawals and applications serialise into exactly one
commit order.  A version that is withdrawn can never be newly introduced: it
stays selectable only for an environment whose *own live manifest* already
has that exact ``(name, version)`` at the moment the transaction runs.
"""

from __future__ import annotations

import json
import re
import uuid
from typing import Any, Iterable, Optional

from .db import connect, immediate, init_db, snapshot, utcnow
from .errors import ApiError
from .pricing import cost_lines
from .ranges import VersionRange, ranges_to_json
from .solver import Infeasible, Release, Solver, SolverLimitExceeded

NAME_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$")


def _manifest_to_json(manifest: dict[str, int]) -> str:
    return json.dumps(
        [{"name": n, "version": v} for n, v in sorted(manifest.items())],
        separators=(",", ":"),
    )


def _manifest_from_json(raw: str) -> dict[str, int]:
    items = json.loads(raw)
    return {item["name"]: int(item["version"]) for item in items}


def _manifest_out(raw: str) -> list[dict[str, Any]]:
    return [
        {"name": item["name"], "version": int(item["version"])}
        for item in json.loads(raw)
    ]


def _roots_from_json(raw: str) -> list[VersionRange]:
    return [VersionRange.from_dict(item) for item in json.loads(raw)]


def validate_name(name: str) -> None:
    if not isinstance(name, str) or not NAME_RE.match(name):
        raise ApiError(
            422,
            "invalid_name",
            "plugin name must match [A-Za-z0-9][A-Za-z0-9._-]* (max 128 chars)",
        )


def _release_row_to_obj(row: Any) -> Release:
    deps = [VersionRange.from_dict(d) for d in json.loads(row["dependencies"])]
    return Release.build(row["name"], int(row["version"]), deps)


def _kept_count(manifest: dict[str, int], current: dict[str, int]) -> int:
    return sum(1 for n, v in manifest.items() if current.get(n) == v)


class Hub:
    def __init__(self, db_path: str, package_service: Optional[Any] = None) -> None:
        self.db_path = db_path
        # Optional PackageService; when present, version reads embed the
        # bound package descriptor (digest, size, storage status).
        self.package_service = package_service
        init_db(db_path)

    def _connect(self):
        return connect(self.db_path)

    # -- releases ---------------------------------------------------------

    def publish(
        self,
        name: str,
        version: int,
        dependencies: Iterable[VersionRange],
    ) -> dict[str, Any]:
        validate_name(name)
        if version < 1:
            raise ApiError(422, "invalid_version", "version must be a positive integer")
        deps = list(dependencies)
        for dep in deps:
            validate_name(dep.name)
            if dep.min_version < 1:
                raise ApiError(
                    422, "invalid_range", f"range for {dep.name!r} has min_version < 1"
                )
            if dep.max_version is not None and dep.max_version < dep.min_version:
                raise ApiError(
                    422,
                    "invalid_range",
                    f"range for {dep.name!r} has max_version < min_version",
                )

        now = utcnow()
        conn = self._connect()
        try:
            with immediate(conn):
                row = conn.execute(
                    "SELECT MAX(version) AS max_version FROM plugin_versions"
                    " WHERE name = ?",
                    (name,),
                ).fetchone()
                max_version = row["max_version"]
                if max_version is not None and version <= int(max_version):
                    raise ApiError(
                        409,
                        "version_not_increasing",
                        f"version {version} for {name!r} must be greater than the"
                        f" latest published version {int(max_version)}",
                    )
                existing = conn.execute(
                    "SELECT 1 FROM plugin_versions WHERE name = ? AND version = ?",
                    (name, version),
                ).fetchone()
                if existing is not None:
                    raise ApiError(
                        409, "version_exists", f"{name} {version} already exists"
                    )
                conn.execute(
                    "INSERT OR IGNORE INTO plugins (name, created_at) VALUES (?, ?)",
                    (name, now),
                )
                conn.execute(
                    "INSERT INTO plugin_versions"
                    " (name, version, dependencies, created_at)"
                    " VALUES (?, ?, ?, ?)",
                    (name, version, ranges_to_json(deps), now),
                )
        finally:
            conn.close()

        return {
            "name": name,
            "version": version,
            "dependencies": [
                d.to_dict() for d in sorted(deps, key=lambda r: r.sort_key())
            ],
            "withdrawn": False,
            "withdrawn_at": None,
            "withdrawn_reason": None,
            "created_at": now,
        }

    def withdraw(
        self, name: str, version: int, reason: Optional[str] = None
    ) -> dict[str, Any]:
        conn = self._connect()
        try:
            with immediate(conn):
                row = conn.execute(
                    "SELECT * FROM plugin_versions WHERE name = ? AND version = ?",
                    (name, version),
                ).fetchone()
                if row is None:
                    raise ApiError(404, "version_not_found", f"{name} {version} unknown")
                if row["withdrawn_at"] is None:
                    conn.execute(
                        "UPDATE plugin_versions SET withdrawn_at = ?,"
                        " withdrawn_reason = ? WHERE name = ? AND version = ?",
                        (utcnow(), reason, name, version),
                    )
                    row = conn.execute(
                        "SELECT * FROM plugin_versions WHERE name = ? AND version = ?",
                        (name, version),
                    ).fetchone()
                    view = self._version_out(row, conn)
        finally:
            conn.close()
        return view

    def _version_out(self, row: Any, conn: Optional[Any] = None) -> dict[str, Any]:
        package = None
        if self.package_service is not None and conn is not None:
            package = self.package_service.binding_for(
                conn, row["name"], int(row["version"])
            )
        return {
            "name": row["name"],
            "version": int(row["version"]),
            "dependencies": json.loads(row["dependencies"]),
            "withdrawn": row["withdrawn_at"] is not None,
            "withdrawn_at": row["withdrawn_at"],
            "withdrawn_reason": row["withdrawn_reason"],
            "created_at": row["created_at"],
            "package": package,
        }

    def list_plugins(self) -> list[dict[str, Any]]:
        conn = self._connect()
        try:
            with snapshot(conn):
                rows = conn.execute(
                    "SELECT * FROM plugin_versions ORDER BY name, version"
                ).fetchall()
                grouped: dict[str, list[dict[str, Any]]] = {}
                for row in rows:
                    grouped.setdefault(row["name"], []).append(
                        self._version_out(row, conn)
                    )
        finally:
            conn.close()
        return [{"name": name, "versions": versions} for name, versions in grouped.items()]

    def get_plugin(self, name: str) -> dict[str, Any]:
        conn = self._connect()
        try:
            with snapshot(conn):
                rows = conn.execute(
                    "SELECT * FROM plugin_versions WHERE name = ? ORDER BY version",
                    (name,),
                ).fetchall()
                versions = [self._version_out(row, conn) for row in rows]
        finally:
            conn.close()
        if not rows:
            raise ApiError(404, "plugin_not_found", f"plugin {name!r} unknown")
        return {"name": name, "versions": versions}

    # -- environments -----------------------------------------------------

    def create_environment(self, name: str) -> dict[str, Any]:
        if not isinstance(name, str) or not name.strip():
            raise ApiError(422, "invalid_name", "environment name must be non-empty")
        now = utcnow()
        env_id = uuid.uuid4().hex
        conn = self._connect()
        try:
            with immediate(conn):
                exists = conn.execute(
                    "SELECT 1 FROM environments WHERE name = ?", (name,)
                ).fetchone()
                if exists is not None:
                    raise ApiError(
                        409,
                        "environment_exists",
                        f"environment {name!r} already exists",
                    )
                empty = _manifest_to_json({})
                conn.execute(
                    "INSERT INTO environments"
                    " (id, name, revision, manifest, roots, created_at, updated_at)"
                    " VALUES (?, ?, 0, ?, ?, ?, ?)",
                    (env_id, name, empty, "[]", now, now),
                )
                conn.execute(
                    "INSERT INTO environment_revisions"
                    " (environment_id, revision, manifest, roots, created_at)"
                    " VALUES (?, 0, ?, ?, ?)",
                    (env_id, empty, "[]", now),
                )
        finally:
            conn.close()
        return self.get_environment(env_id)

    def _env_out(self, row: Any) -> dict[str, Any]:
        manifest = _manifest_out(row["manifest"])
        return {
            "id": row["id"],
            "name": row["name"],
            "revision": int(row["revision"]),
            "roots": json.loads(row["roots"]),
            "manifest": manifest,
            "created_at": row["created_at"],
            "updated_at": row["updated_at"],
        }

    def _load_env(self, conn: Any, env_id: str) -> Any:
        row = conn.execute(
            "SELECT * FROM environments WHERE id = ?", (env_id,)
        ).fetchone()
        if row is None:
            raise ApiError(404, "environment_not_found", f"environment {env_id!r} unknown")
        return row

    def get_environment(self, env_id: str) -> dict[str, Any]:
        conn = self._connect()
        try:
            with snapshot(conn):
                row = self._load_env(conn, env_id)
        finally:
            conn.close()
        return self._env_out(row)

    def list_environments(self) -> list[dict[str, Any]]:
        conn = self._connect()
        try:
            with snapshot(conn):
                rows = conn.execute(
                    "SELECT * FROM environments ORDER BY name"
                ).fetchall()
        finally:
            conn.close()
        return [self._env_out(row) for row in rows]

    def environment_history(self, env_id: str) -> list[dict[str, Any]]:
        conn = self._connect()
        try:
            with snapshot(conn):
                self._load_env(conn, env_id)
                rows = conn.execute(
                    "SELECT * FROM environment_revisions WHERE environment_id = ?"
                    " ORDER BY revision",
                    (env_id,),
                ).fetchall()
        finally:
            conn.close()
        return [
            {
                "revision": int(row["revision"]),
                "manifest": _manifest_out(row["manifest"]),
                "roots": json.loads(row["roots"]),
                "created_at": row["created_at"],
            }
            for row in rows
        ]

    # -- plans ------------------------------------------------------------

    def _load_releases(self, conn: Any, current: dict[str, int]) -> dict[str, dict[int, Release]]:
        rows = conn.execute(
            "SELECT name, version, dependencies, withdrawn_at FROM plugin_versions"
        ).fetchall()
        releases: dict[str, dict[int, Release]] = {}
        for row in rows:
            name = row["name"]
            version = int(row["version"])
            selectable = row["withdrawn_at"] is None or current.get(name) == version
            if not selectable:
                continue
            releases.setdefault(name, {})[version] = _release_row_to_obj(row)
        return releases

    def _solve(
        self,
        conn: Any,
        current: dict[str, int],
        roots: list[VersionRange],
    ) -> tuple[dict[str, int], int]:
        releases = self._load_releases(conn, current)
        solver = Solver(releases, roots, current)
        try:
            manifest, kept = solver.solve()
        except SolverLimitExceeded as exc:
            raise ApiError(422, "too_complex", str(exc)) from exc
        except Infeasible as exc:
            raise ApiError(409, exc.code, exc.message) from exc
        return manifest, kept

    def create_plan(self, env_id: str, roots: list[VersionRange]) -> dict[str, Any]:
        if not roots:
            raise ApiError(
                422,
                "invalid_roots",
                "at least one root plugin is required",
            )
        for root in roots:
            validate_name(root.name)
            if root.min_version < 1:
                raise ApiError(
                    422, "invalid_range", f"root {root.name!r} has min_version < 1"
                )
            if root.max_version is not None and root.max_version < root.min_version:
                raise ApiError(
                    422,
                    "invalid_range",
                    f"root {root.name!r} has max_version < min_version",
                )

        now = utcnow()
        plan_id = uuid.uuid4().hex
        conn = self._connect()
        try:
            with immediate(conn):
                env = self._load_env(conn, env_id)
                current = _manifest_from_json(env["manifest"])
                manifest, kept = self._solve(conn, current, roots)
                conn.execute(
                    "INSERT INTO plans"
                    " (id, environment_id, kind, status, base_revision, roots,"
                    "  manifest, kept_count, created_at)"
                    " VALUES (?, ?, 'upgrade', 'proposed', ?, ?, ?, ?, ?)",
                    (
                        plan_id,
                        env_id,
                        int(env["revision"]),
                        ranges_to_json(roots),
                        _manifest_to_json(manifest),
                        kept,
                        now,
                    ),
                )
        finally:
            conn.close()
        return self.get_plan(plan_id)

    def _plan_out(self, row: Any) -> dict[str, Any]:
        return {
            "id": row["id"],
            "environment_id": row["environment_id"],
            "kind": row["kind"],
            "status": row["status"],
            "base_revision": int(row["base_revision"]),
            "roots": json.loads(row["roots"]),
            "manifest": _manifest_out(row["manifest"]),
            "kept_from_current": int(row["kept_count"]),
            "created_at": row["created_at"],
            "applied_at": row["applied_at"],
            "rejection_reason": row["rejection_reason"],
        }

    def get_plan(self, plan_id: str) -> dict[str, Any]:
        conn = self._connect()
        try:
            with snapshot(conn):
                row = conn.execute(
                    "SELECT * FROM plans WHERE id = ?", (plan_id,)
                ).fetchone()
        finally:
            conn.close()
        if row is None:
            raise ApiError(404, "plan_not_found", f"plan {plan_id!r} unknown")
        return self._plan_out(row)

    def list_plans(self, env_id: str) -> list[dict[str, Any]]:
        conn = self._connect()
        try:
            with snapshot(conn):
                self._load_env(conn, env_id)
                rows = conn.execute(
                    "SELECT * FROM plans WHERE environment_id = ?"
                    " ORDER BY created_at, id",
                    (env_id,),
                ).fetchall()
        finally:
            conn.close()
        return [self._plan_out(row) for row in rows]

    def _validate_manifest_applicable(
        self,
        conn: Any,
        manifest: dict[str, int],
        current: dict[str, int],
        roots: list[VersionRange],
    ) -> None:
        """Raise unless ``manifest`` can be applied right now, unchanged.

        ``current`` is the environment's own live manifest, read inside the
        same write transaction.  Withdrawn versions may only remain if they
        are already enabled in this very environment.
        """
        releases: dict[str, dict[int, Release]] = {}
        for name, version in manifest.items():
            row = conn.execute(
                "SELECT * FROM plugin_versions WHERE name = ? AND version = ?",
                (name, version),
            ).fetchone()
            if row is None:
                raise ApiError(
                    409,
                    "plan_no_longer_applicable",
                    f"{name} {version} no longer exists",
                )
            if row["withdrawn_at"] is not None and current.get(name) != version:
                raise ApiError(
                    409,
                    "withdrawn_version_not_allowed",
                    f"{name} {version} has been withdrawn and is not currently"
                    " enabled in this environment; it cannot be introduced",
                )
        for root in roots:
            version = manifest.get(root.name)
            if version is None or not root.contains(version):
                raise ApiError(
                    409,
                    "plan_no_longer_applicable",
                    f"manifest no longer satisfies root requirement on {root.name!r}",
                )
        # Dependency declarations are immutable, but re-check them so that a
        # plan can never be applied against a manifest it does not satisfy.
        for name, version in manifest.items():
            row = conn.execute(
                "SELECT dependencies FROM plugin_versions"
                " WHERE name = ? AND version = ?",
                (name, version),
            ).fetchone()
            deps = [VersionRange.from_dict(d) for d in json.loads(row["dependencies"])]
            for dep in deps:
                chosen = manifest.get(dep.name)
                if chosen is None or not dep.contains(chosen):
                    raise ApiError(
                        409,
                        "plan_no_longer_applicable",
                        f"{name} {version} requires {dep.name} in range"
                        f" [{dep.min_version}, {dep.max_version}], which the"
                        " plan does not satisfy",
                    )

    def _commit_manifest(
        self,
        conn: Any,
        env_id: str,
        env: Any,
        manifest: dict[str, int],
        roots_json: str,
        now: str,
    ) -> tuple[int, str]:
        """Write one new revision inside the caller's write transaction."""
        new_revision = int(env["revision"]) + 1
        manifest_json = _manifest_to_json(manifest)
        conn.execute(
            "UPDATE environments SET revision = ?, manifest = ?,"
            " roots = ?, updated_at = ? WHERE id = ?",
            (new_revision, manifest_json, roots_json, now, env_id),
        )
        conn.execute(
            "INSERT INTO environment_revisions"
            " (environment_id, revision, manifest, roots, created_at)"
            " VALUES (?, ?, ?, ?, ?)",
            (env_id, new_revision, manifest_json, roots_json, now),
        )
        return new_revision, manifest_json

    def _load_plan_for_apply(
        self, conn: Any, env_id: str, plan_id: str
    ) -> tuple[Any, Any, dict[str, int], dict[str, int], list[VersionRange]]:
        """Read and fully validate a pending plan inside a write transaction."""
        env = self._load_env(conn, env_id)
        plan = conn.execute(
            "SELECT * FROM plans WHERE id = ? AND environment_id = ?",
            (plan_id, env_id),
        ).fetchone()
        if plan is None:
            raise ApiError(404, "plan_not_found", f"plan {plan_id!r} unknown")
        if plan["status"] != "proposed":
            raise ApiError(
                409,
                "plan_not_pending",
                f"plan is {plan['status']}, not pending",
            )
        current = _manifest_from_json(env["manifest"])
        manifest = _manifest_from_json(plan["manifest"])
        roots = _roots_from_json(plan["roots"])
        if int(plan["base_revision"]) != int(env["revision"]):
            raise ApiError(
                409,
                "stale_plan",
                f"plan was computed for revision"
                f" {int(plan['base_revision'])}, but the environment is"
                f" at revision {int(env['revision'])}; recompute the plan",
            )
        self._validate_manifest_applicable(conn, manifest, current, roots)
        return env, plan, current, manifest, roots

    def apply_plan(self, env_id: str, plan_id: str) -> dict[str, Any]:
        """Apply a plan directly.

        Free changes keep working exactly as before.  A change that introduces
        one or more priced ``(name, version)`` pairs must go through a quote:
        the direct endpoint refuses it (``409 quote_required``) and changes
        nothing, so paid work cannot bypass billing.
        """
        now = utcnow()
        conn = self._connect()
        try:
            try:
                with immediate(conn):
                    env, plan, current, manifest, roots = self._load_plan_for_apply(
                        conn, env_id, plan_id
                    )
                    lines, total = cost_lines(conn, current, manifest)
                    if total > 0:
                        raise ApiError(
                            409,
                            "quote_required",
                            "this plan introduces priced plugin versions; create"
                            " a quote and confirm it instead of applying directly",
                            details={"cost_total": total, "charges": lines},
                        )
                    self._commit_manifest(
                        conn,
                        env_id,
                        env,
                        manifest,
                        plan["roots"],
                        now,
                    )
                    conn.execute(
                        "UPDATE plans SET status = 'applied', applied_at = ?"
                        " WHERE id = ?",
                        (now, plan_id),
                    )
            except ApiError as exc:
                # The transaction rolled back, so the environment is untouched.
                # Record the rejection in a separate transaction for audit.
                if exc.code not in {
                    "plan_not_found",
                    "plan_not_pending",
                    "quote_required",
                }:
                    self._mark_rejected(plan_id, f"{exc.code}: {exc.message}")
                raise
        finally:
            conn.close()
        return self.get_environment(env_id)

    def _mark_rejected(self, plan_id: str, reason: str) -> None:
        conn = self._connect()
        try:
            with immediate(conn):
                conn.execute(
                    "UPDATE plans SET status = 'rejected', rejection_reason = ?"
                    " WHERE id = ? AND status = 'proposed'",
                    (reason, plan_id),
                )
        finally:
            conn.close()

    # -- restore an old manifest -----------------------------------------

    def restore_revision(
        self,
        env_id: str,
        target_revision: int,
        expected_revision: Optional[int] = None,
    ) -> dict[str, Any]:
        """Restore an old manifest directly (free changes only).

        A restore that would introduce priced versions must be quoted first,
        exactly like a paid plan.
        """
        now = utcnow()
        conn = self._connect()
        try:
            with immediate(conn):
                env = self._load_env(conn, env_id)
                if (
                    expected_revision is not None
                    and int(env["revision"]) != int(expected_revision)
                ):
                    raise ApiError(
                        409,
                        "stale_environment",
                        f"expected revision {expected_revision}, environment is at"
                        f" revision {int(env['revision'])}",
                    )
                target = conn.execute(
                    "SELECT * FROM environment_revisions"
                    " WHERE environment_id = ? AND revision = ?",
                    (env_id, target_revision),
                ).fetchone()
                if target is None:
                    raise ApiError(
                        404,
                        "revision_not_found",
                        f"revision {target_revision} not found for this environment",
                    )
                if int(target["revision"]) > int(env["revision"]):
                    raise ApiError(
                        409,
                        "invalid_restore_target",
                        "cannot restore a revision newer than the current one",
                    )
                current = _manifest_from_json(env["manifest"])
                manifest = _manifest_from_json(target["manifest"])
                roots = _roots_from_json(target["roots"])
                self._validate_manifest_applicable(conn, manifest, current, roots)
                lines, total = cost_lines(conn, current, manifest)
                if total > 0:
                    raise ApiError(
                        409,
                        "quote_required",
                        "this restore introduces priced plugin versions; create"
                        " a quote and confirm it instead of restoring directly",
                        details={"cost_total": total, "charges": lines},
                    )

                if manifest == current and target["roots"] == env["roots"]:
                    return self._env_out(env)

                self._commit_manifest(
                    conn, env_id, env, manifest, target["roots"], now
                )
                conn.execute(
                    "INSERT INTO plans"
                    " (id, environment_id, kind, status, base_revision, roots,"
                    "  manifest, kept_count, created_at, applied_at)"
                    " VALUES (?, ?, 'restore', 'applied', ?, ?, ?, ?, ?, ?)",
                    (
                        uuid.uuid4().hex,
                        env_id,
                        int(env["revision"]),
                        target["roots"],
                        target["manifest"],
                        _kept_count(manifest, current),
                        now,
                        now,
                    ),
                )
        finally:
            conn.close()
        return self.get_environment(env_id)
