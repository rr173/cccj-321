"""Prepaid point purchasing: recharge, pricing, quotes and confirmation.

Model
-----
* One billing account may pay for any number of environments.
* A recharge is a *credit batch*: a positive integer number of points with an
  expiry instant and an optional plugin restriction (``plugin=None`` means
  general-purpose credit).
* A registered ``(name, version)`` may carry a non-negative integer price.
  An unpriced version is free.
* A *quote* is created for one pending plan or one restore of an historical
  revision.  It charges, at prices current at quote time, only the
  ``(name, version)`` pairs that the target manifest newly introduces relative
  to the environment's live manifest — including dependencies.  Pairs kept
  exactly as they are cost nothing; removals are never refunded.

Quotes hold the points they need, so two concurrent quotes on one account can
never oversubscribe it.  Allocation order is

1. plugin-specific credit for the pair's plugin before general credit, and
2. within the same class of credit, the batch that expires first (then the
   oldest batch, then its id).

``expires_at`` is inclusive: at the instant equal to the stated expiry the
quote is already expired.  Points held by a live quote stay usable even if
their batch expires in the meantime — the hold was carved out while the credit
was valid.  Unheld points of an expired batch can never be spent again.

Confirmation consumes the held points and applies the environment change in
one ``BEGIN IMMEDIATE`` transaction, so there can never be a charge without a
revision or a revision without a charge.  A quote that expires, is cancelled,
or turns out to be inapplicable releases its holds without ever making
already-expired points spendable again.

Idempotency
-----------
Recharge and quote creation take a ``request_id``.  Repeating the same
request (same account, same operation, identical parameters) returns the
original result and changes nothing; reusing the identifier with different
parameters is rejected with ``409 request_id_conflict``.  Applied quotes keep
their receipt, so a retried confirmation of a confirmed quote returns the
original receipt rather than charging again.
"""

from __future__ import annotations

import json
import uuid
from datetime import datetime, timedelta, timezone
from typing import Any, Optional

from .db import Clock, CONTROLLABLE_CLOCK, connect, immediate, init_db, snapshot
from .errors import ApiError
from .pricing import cost_lines, parse_manifest
from .store import Hub, _manifest_to_json, _roots_from_json, validate_name

QUOTE_TTL_SECONDS = 900.0  # 15 minutes
STATE_HELD = "held"
STATE_CONFIRMED = "confirmed"
STATE_CANCELLED = "cancelled"
STATE_EXPIRED = "expired"
STATE_INVALIDATED = "invalidated"


# ---------------------------------------------------------------------------
# instants
# ---------------------------------------------------------------------------


def parse_instant(value: Any, field: str = "instant") -> datetime:
    if not isinstance(value, str) or not value:
        raise ApiError(422, "invalid_timestamp", f"{field} must be an ISO-8601 string")
    text = value.strip()
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    try:
        parsed = datetime.fromisoformat(text)
    except ValueError as exc:
        raise ApiError(
            422, "invalid_timestamp", f"{field} is not a valid ISO-8601 instant"
        ) from exc
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc)


def canonical_instant(value: datetime) -> str:
    return value.astimezone(timezone.utc).isoformat(timespec="microseconds")


def _now_dt(now: str) -> datetime:
    return parse_instant(now, "now")


def _fingerprint(**fields: Any) -> str:
    return json.dumps(fields, sort_keys=True, separators=(",", ":"))


# ---------------------------------------------------------------------------
# service
# ---------------------------------------------------------------------------


class BillingService:
    def __init__(
        self,
        db_path: str,
        *,
        clock: Optional[Clock] = None,
        hub: Optional[Hub] = None,
        quote_ttl_seconds: float = QUOTE_TTL_SECONDS,
    ) -> None:
        self.db_path = db_path
        self.clock = clock or CONTROLLABLE_CLOCK
        self.hub = hub or Hub(db_path)
        if quote_ttl_seconds <= 0:
            raise ValueError("quote_ttl_seconds must be positive")
        self.quote_ttl_seconds = float(quote_ttl_seconds)
        init_db(db_path)

    def _connect(self):
        return connect(self.db_path)

    def _now(self) -> str:
        return self.clock.now()

    # ------------------------------------------------------------------
    # accounts
    # ------------------------------------------------------------------

    def create_account(self, name: Any) -> dict[str, Any]:
        if not isinstance(name, str) or not name.strip():
            raise ApiError(422, "invalid_name", "account name must be non-empty")
        name = name.strip()
        account_id = uuid.uuid4().hex
        now = self._now()
        conn = self._connect()
        try:
            with immediate(conn):
                if conn.execute(
                    "SELECT 1 FROM billing_accounts WHERE name = ?", (name,)
                ).fetchone() is not None:
                    raise ApiError(
                        409, "account_exists", f"account {name!r} already exists"
                    )
                conn.execute(
                    "INSERT INTO billing_accounts (id, name, created_at)"
                    " VALUES (?, ?, ?)",
                    (account_id, name, now),
                )
        finally:
            conn.close()
        return {"id": account_id, "name": name, "created_at": now}

    def _account_row(self, conn: Any, account_id: str) -> Any:
        row = conn.execute(
            "SELECT * FROM billing_accounts WHERE id = ?", (account_id,)
        ).fetchone()
        if row is None:
            raise ApiError(
                404, "account_not_found", f"account {account_id!r} unknown"
            )
        return row

    def list_accounts(self) -> list[dict[str, Any]]:
        now = self._now()
        conn = self._connect()
        try:
            with immediate(conn):
                self._sweep_expired(conn, now)
                rows = conn.execute(
                    "SELECT * FROM billing_accounts ORDER BY name"
                ).fetchall()
                return [self._account_out(conn, row, now) for row in rows]
        finally:
            conn.close()

    def get_account(self, account_id: str) -> dict[str, Any]:
        now = self._now()
        conn = self._connect()
        try:
            with immediate(conn):
                self._sweep_expired(conn, now, account_id=account_id)
                row = self._account_row(conn, account_id)
                return self._account_out(conn, row, now)
        finally:
            conn.close()

    # ------------------------------------------------------------------
    # recharge
    # ------------------------------------------------------------------

    def recharge(
        self,
        account_id: str,
        request_id: Any,
        points: Any,
        expires_at: Any,
        plugin: Any = None,
    ) -> tuple[dict[str, Any], bool]:
        if not isinstance(request_id, str) or not request_id.strip():
            raise ApiError(422, "invalid_request_id", "request_id must be non-empty")
        request_id = request_id.strip()
        if not isinstance(points, int) or isinstance(points, bool) or points <= 0:
            raise ApiError(422, "invalid_points", "points must be a positive integer")
        expiry = parse_instant(expires_at, "expires_at")
        if plugin is not None:
            if not isinstance(plugin, str):
                raise ApiError(422, "invalid_name", "plugin must be a string")
            validate_name(plugin)
            plugin = plugin.strip()
        fingerprint = _fingerprint(
            operation="recharge",
            points=points,
            plugin=plugin,
            expires_at=canonical_instant(expiry),
        )

        now = self._now()
        conn = self._connect()
        try:
            with immediate(conn):
                self._sweep_expired(conn, now, account_id=account_id)
                self._account_row(conn, account_id)
                existing = conn.execute(
                    "SELECT * FROM credit_batches WHERE account_id = ?"
                    " AND request_id = ?",
                    (account_id, request_id),
                ).fetchone()
                if existing is not None:
                    if existing["request_fingerprint"] != fingerprint:
                        raise ApiError(
                            409,
                            "request_id_conflict",
                            f"request_id {request_id!r} was already used for a"
                            " different recharge request",
                        )
                    return self._batch_out(conn, existing, now), True
                batch_id = uuid.uuid4().hex
                conn.execute(
                    "INSERT INTO credit_batches"
                    " (id, account_id, request_id, points, plugin, expires_at,"
                    "  created_at, request_fingerprint)"
                    " VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                    (
                        batch_id,
                        account_id,
                        request_id,
                        points,
                        plugin,
                        canonical_instant(expiry),
                        now,
                        fingerprint,
                    ),
                )
                row = conn.execute(
                    "SELECT * FROM credit_batches WHERE id = ?", (batch_id,)
                ).fetchone()
                return self._batch_out(conn, row, now), False
        finally:
            conn.close()

    def _batch_expired(self, expires_at: str, now: str) -> bool:
        return _now_dt(now) >= parse_instant(expires_at)

    def _held_points(self, conn: Any, batch_id: str) -> int:
        row = conn.execute(
            "SELECT COALESCE(SUM(points), 0) AS held FROM quote_holds"
            " WHERE batch_id = ?",
            (batch_id,),
        ).fetchone()
        return int(row["held"])

    def _batch_available(self, conn: Any, batch: Any, now: str) -> int:
        """Held points are still usable; unheld points die at expiry."""
        if self._batch_expired(batch["expires_at"], now):
            return 0
        return (
            int(batch["points"])
            - int(batch["consumed_points"])
            - self._held_points(conn, batch["id"])
        )

    def _batch_out(self, conn: Any, row: Any, now: str) -> dict[str, Any]:
        return {
            "id": row["id"],
            "account_id": row["account_id"],
            "request_id": row["request_id"],
            "points": int(row["points"]),
            "plugin": row["plugin"],
            "expires_at": row["expires_at"],
            "created_at": row["created_at"],
            "expired": self._batch_expired(row["expires_at"], now),
            "consumed_points": int(row["consumed_points"]),
            "held_points": self._held_points(conn, row["id"]),
            "available_points": self._batch_available(conn, row, now),
        }

    def _account_out(self, conn: Any, row: Any, now: str) -> dict[str, Any]:
        batches = []
        available = held = consumed = expired_unspent = 0
        for batch in conn.execute(
            "SELECT * FROM credit_batches WHERE account_id = ?"
            " ORDER BY expires_at, created_at, id",
            (row["id"],),
        ).fetchall():
            view = self._batch_out(conn, batch, now)
            batches.append(view)
            available += view["available_points"]
            held += view["held_points"]
            consumed += view["consumed_points"]
            if view["expired"]:
                expired_unspent += max(
                    view["points"] - view["consumed_points"] - view["held_points"], 0
                )
        quote_rows = conn.execute(
            "SELECT * FROM quotes WHERE account_id = ? ORDER BY created_at, id",
            (row["id"],),
        ).fetchall()
        quotes = [
            {
                "id": q["id"],
                "status": q["status"],
                "environment_id": q["environment_id"],
                "kind": q["kind"],
                "cost_total": int(q["cost_total"]),
                "expires_at": q["expires_at"],
                "holds": self._holds_out(conn, q["id"]),
            }
            for q in quote_rows
        ]
        return {
            "id": row["id"],
            "name": row["name"],
            "created_at": row["created_at"],
            "points": {
                "available": available,
                "held": held,
                "consumed": consumed,
                "expired_unspent": expired_unspent,
            },
            "batches": batches,
            "quotes": quotes,
        }

    @staticmethod
    def _holds_out(conn: Any, quote_id: str) -> list[dict[str, Any]]:
        return [
            {
                "batch_id": h["batch_id"],
                "applied_to": json.loads(h["applied_to"]),
                "points": int(h["points"]),
            }
            for h in conn.execute(
                "SELECT * FROM quote_holds WHERE quote_id = ?"
                " ORDER BY batch_id, applied_to",
                (quote_id,),
            ).fetchall()
        ]

    # ------------------------------------------------------------------
    # prices
    # ------------------------------------------------------------------

    def set_price(self, name: str, version: int, points: Any) -> dict[str, Any]:
        if not isinstance(points, int) or isinstance(points, bool) or points < 0:
            raise ApiError(
                422, "invalid_points", "points must be a non-negative integer"
            )
        if not isinstance(version, int) or isinstance(version, bool):
            raise ApiError(422, "invalid_version", "version must be an integer")
        now = self._now()
        conn = self._connect()
        try:
            with immediate(conn):
                release = conn.execute(
                    "SELECT withdrawn_at FROM plugin_versions"
                    " WHERE name = ? AND version = ?",
                    (name, version),
                ).fetchone()
                if release is None:
                    raise ApiError(
                        404, "version_not_found", f"{name} {version} unknown"
                    )
                conn.execute(
                    "INSERT INTO plugin_prices (name, version, points, updated_at)"
                    " VALUES (?, ?, ?, ?)"
                    " ON CONFLICT (name, version) DO UPDATE SET"
                    " points = excluded.points, updated_at = excluded.updated_at",
                    (name, version, points, now),
                )
                row = conn.execute(
                    "SELECT * FROM plugin_prices WHERE name = ? AND version = ?",
                    (name, version),
                ).fetchone()
        finally:
            conn.close()
        return self._price_out(row)

    @staticmethod
    def _price_out(row: Any) -> dict[str, Any]:
        return {
            "name": row["name"],
            "version": int(row["version"]),
            "points": int(row["points"]),
            "updated_at": row["updated_at"],
        }

    def get_price(self, name: str, version: int) -> dict[str, Any]:
        conn = self._connect()
        try:
            with snapshot(conn):
                row = conn.execute(
                    "SELECT * FROM plugin_prices WHERE name = ? AND version = ?",
                    (name, version),
                ).fetchone()
        finally:
            conn.close()
        if row is None:
            raise ApiError(
                404,
                "price_not_found",
                f"{name} {version} has no price set (it is free)",
            )
        return self._price_out(row)

    def list_prices(self) -> list[dict[str, Any]]:
        conn = self._connect()
        try:
            with snapshot(conn):
                rows = conn.execute(
                    "SELECT * FROM plugin_prices ORDER BY name, version"
                ).fetchall()
        finally:
            conn.close()
        return [self._price_out(row) for row in rows]

    # ------------------------------------------------------------------
    # quotes
    # ------------------------------------------------------------------

    def _sweep_expired(
        self, conn: Any, now: str, account_id: Optional[str] = None
    ) -> int:
        """Close open quotes whose expiry instant has been reached.

        Runs inside the caller's write transaction.  Closing a quote drops its
        reservation rows; expired credit is never re-created because batch
        availability is always derived from the batch's own expiry.
        """
        query = "SELECT id FROM quotes WHERE status = 'held' AND expires_at <= ?"
        params: list[Any] = [now]
        if account_id is not None:
            query += " AND account_id = ?"
            params.append(account_id)
        rows = conn.execute(query, params).fetchall()
        for row in rows:
            conn.execute(
                "UPDATE quotes SET status = 'expired', closed_at = ? WHERE id = ?",
                (now, row["id"]),
            )
            conn.execute("DELETE FROM quote_holds WHERE quote_id = ?", (row["id"],))
        return len(rows)

    def _resolve_request(
        self,
        conn: Any,
        env: Any,
        kind: str,
        plan_id: Optional[str],
        restore_revision: Optional[int],
    ) -> tuple[dict[str, int], str]:
        """Return ``(target_manifest, roots_json)`` without solving anything."""
        env_id = env["id"]
        if kind == "plan":
            if plan_id is None:
                raise ApiError(422, "invalid_request", "plan_id is required")
            plan = conn.execute(
                "SELECT * FROM plans WHERE id = ? AND environment_id = ?",
                (plan_id, env_id),
            ).fetchone()
            if plan is None:
                raise ApiError(404, "plan_not_found", f"plan {plan_id!r} unknown")
            if plan["status"] != "proposed":
                raise ApiError(
                    409, "plan_not_pending", f"plan is {plan['status']}, not pending"
                )
            if int(plan["base_revision"]) != int(env["revision"]):
                raise ApiError(
                    409,
                    "stale_plan",
                    f"plan was computed for revision"
                    f" {int(plan['base_revision'])}, but the environment is at"
                    f" revision {int(env['revision'])}; recompute the plan",
                )
            return parse_manifest(plan["manifest"]), plan["roots"]
        if kind == "restore":
            if restore_revision is None:
                raise ApiError(422, "invalid_request", "revision is required")
            if (
                not isinstance(restore_revision, int)
                or isinstance(restore_revision, bool)
                or restore_revision < 0
            ):
                raise ApiError(
                    422, "invalid_revision", "revision must be a non-negative integer"
                )
            target = conn.execute(
                "SELECT * FROM environment_revisions"
                " WHERE environment_id = ? AND revision = ?",
                (env_id, restore_revision),
            ).fetchone()
            if target is None:
                raise ApiError(
                    404,
                    "revision_not_found",
                    f"revision {restore_revision} not found for this environment",
                )
            if int(target["revision"]) > int(env["revision"]):
                raise ApiError(
                    409,
                    "invalid_restore_target",
                    "cannot restore a revision newer than the current one",
                )
            return parse_manifest(target["manifest"]), target["roots"]
        raise ApiError(422, "invalid_request", "kind must be 'plan' or 'restore'")

    def create_quote(
        self,
        account_id: str,
        request_id: Any,
        environment_id: str,
        kind: Any,
        plan_id: Optional[str] = None,
        restore_revision: Optional[int] = None,
    ) -> tuple[dict[str, Any], bool]:
        if not isinstance(request_id, str) or not request_id.strip():
            raise ApiError(422, "invalid_request_id", "request_id must be non-empty")
        request_id = request_id.strip()
        if kind not in ("plan", "restore"):
            raise ApiError(422, "invalid_request", "kind must be 'plan' or 'restore'")
        fingerprint = _fingerprint(
            operation="quote",
            environment_id=environment_id,
            kind=kind,
            plan_id=plan_id,
            restore_revision=restore_revision,
        )
        now = self._now()
        now_dt = _now_dt(now)
        expires = canonical_instant(
            now_dt + timedelta(seconds=self.quote_ttl_seconds)
        )

        conn = self._connect()
        try:
            with immediate(conn):
                self._sweep_expired(conn, now, account_id=account_id)
                self._account_row(conn, account_id)
                env = conn.execute(
                    "SELECT * FROM environments WHERE id = ?", (environment_id,)
                ).fetchone()
                if env is None:
                    raise ApiError(
                        404,
                        "environment_not_found",
                        f"environment {environment_id!r} unknown",
                    )
                existing = conn.execute(
                    "SELECT * FROM quotes WHERE account_id = ? AND request_id = ?",
                    (account_id, request_id),
                ).fetchone()
                if existing is not None:
                    if existing["request_fingerprint"] != fingerprint:
                        raise ApiError(
                            409,
                            "request_id_conflict",
                            f"request_id {request_id!r} was already used for a"
                            " different quote request",
                        )
                    return self._quote_view(conn, existing, now), True

                current = parse_manifest(env["manifest"])
                target, roots_json = self._resolve_request(
                    conn, env, kind, plan_id, restore_revision
                )
                # A quote is only meaningful for a change the original
                # apply/restore rules accept right now.  Checking here means a
                # doomed request never holds anybody's points; confirmation
                # re-checks because time passes in between.
                self.hub._validate_manifest_applicable(
                    conn, target, current, _roots_from_json(roots_json)
                )

                # Price snapshot: what the quote charges is fixed here, no
                # matter how prices change while it is pending.
                lines, total = cost_lines(conn, current, target)
                allocations = (
                    self._allocate(conn, account_id, lines, total, now)
                    if total > 0
                    else []
                )

                quote_id = uuid.uuid4().hex
                conn.execute(
                    "INSERT INTO quotes"
                    " (id, account_id, environment_id, request_id, kind, plan_id,"
                    "  restore_revision, base_revision, target_manifest, roots,"
                    "  cost_total, cost_lines, allocations, status, expires_at,"
                    "  created_at, request_fingerprint)"
                    " VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'held',"
                    " ?, ?, ?)",
                    (
                        quote_id,
                        account_id,
                        environment_id,
                        request_id,
                        kind,
                        plan_id,
                        None if restore_revision is None else int(restore_revision),
                        int(env["revision"]),
                        _manifest_to_json(target),
                        roots_json,
                        total,
                        json.dumps(lines, separators=(",", ":"), sort_keys=True),
                        json.dumps(
                            allocations, separators=(",", ":"), sort_keys=True
                        ),
                        expires,
                        now,
                        fingerprint,
                    ),
                )
                for allocation in allocations:
                    conn.execute(
                        "INSERT INTO quote_holds"
                        " (quote_id, batch_id, applied_to, points)"
                        " VALUES (?, ?, ?, ?)",
                        (
                            quote_id,
                            allocation["batch_id"],
                            json.dumps(
                                allocation["applied_to"], separators=(",", ":")
                            ),
                            allocation["points"],
                        ),
                    )
                row = conn.execute(
                    "SELECT * FROM quotes WHERE id = ?", (quote_id,)
                ).fetchone()
                return self._quote_view(conn, row, now), False
        finally:
            conn.close()

    def _allocate(
        self,
        conn: Any,
        account_id: str,
        lines: list[dict[str, Any]],
        total: int,
        now: str,
    ) -> list[dict[str, Any]]:
        """Pick concrete batches for the priced charges.

        For each priced ``(name, version)`` (in manifest order) use
        plugin-specific credit for that plugin first, then general credit;
        inside each class draw from the soonest-expiring batch (then the
        oldest).  If a charge cannot be fully covered the whole quote is
        refused; since this runs in the write transaction, no partial hold is
        ever committed.
        """
        # New holds may only draw on credit that is still valid *now*.
        batches = [
            batch
            for batch in conn.execute(
                "SELECT * FROM credit_batches WHERE account_id = ?"
                " ORDER BY expires_at, created_at, id",
                (account_id,),
            ).fetchall()
            if not self._batch_expired(batch["expires_at"], now)
        ]
        remaining = {
            batch["id"]: self._batch_available(conn, batch, now) for batch in batches
        }
        allocations: list[dict[str, Any]] = []
        for line in lines:
            need = int(line["points"])
            if need <= 0:
                continue
            name = line["name"]
            # Two passes: the plugin's dedicated credit first, then general.
            for want_specific in (True, False):
                for batch in batches:
                    if remaining[batch["id"]] <= 0:
                        continue
                    if want_specific and batch["plugin"] != name:
                        continue
                    if not want_specific and batch["plugin"] is not None:
                        continue
                    take = min(need, remaining[batch["id"]])
                    if take <= 0:
                        continue
                    allocations.append(
                        {
                            "batch_id": batch["id"],
                            "applied_to": {
                                "name": name,
                                "version": int(line["version"]),
                            },
                            "points": take,
                        }
                    )
                    remaining[batch["id"]] -= take
                    need -= take
                    if need == 0:
                        break
                if need == 0:
                    break
            if need > 0:
                raise ApiError(
                    409,
                    "insufficient_points",
                    f"account has insufficient points for this quote: charges"
                    f" total {total} but the credit cannot cover them",
                    details={"required_points": total, "charges": lines},
                )
        return allocations

    def _quote_view(self, conn: Any, row: Any, now: str) -> dict[str, Any]:
        expired = (
            row["status"] == STATE_HELD
            and _now_dt(now) >= parse_instant(row["expires_at"])
        )
        receipt = None if row["receipt"] is None else json.loads(row["receipt"])
        result = None if row["result_json"] is None else json.loads(row["result_json"])
        return {
            "id": row["id"],
            "account_id": row["account_id"],
            "environment_id": row["environment_id"],
            "request_id": row["request_id"],
            "kind": row["kind"],
            "plan_id": row["plan_id"],
            "restore_revision": row["restore_revision"],
            "base_revision": int(row["base_revision"]),
            "target_manifest": json.loads(row["target_manifest"]),
            "roots": json.loads(row["roots"]),
            "cost_total": int(row["cost_total"]),
            "charges": json.loads(row["cost_lines"]),
            "allocations": json.loads(row["allocations"]),
            "status": row["status"],
            "expired": expired,
            "expires_at": row["expires_at"],
            "created_at": row["created_at"],
            "confirmed_at": row["confirmed_at"],
            "closed_at": row["closed_at"],
            "applied_revision": (
                None
                if row["applied_revision"] is None
                else int(row["applied_revision"])
            ),
            "no_new_revision": (
                None
                if row["no_new_revision"] is None
                else bool(row["no_new_revision"])
            ),
            "holds": self._holds_out(conn, row["id"]),
            "receipt": receipt,
            "result": result,
        }

    def get_quote(self, quote_id: str) -> dict[str, Any]:
        now = self._now()
        conn = self._connect()
        try:
            with immediate(conn):
                self._sweep_expired(conn, now)
                row = conn.execute(
                    "SELECT * FROM quotes WHERE id = ?", (quote_id,)
                ).fetchone()
                if row is None:
                    raise ApiError(
                        404, "quote_not_found", f"quote {quote_id!r} unknown"
                    )
                return self._quote_view(conn, row, now)
        finally:
            conn.close()

    def list_quotes(
        self, account_id: Optional[str] = None, environment_id: Optional[str] = None
    ) -> list[dict[str, Any]]:
        now = self._now()
        conn = self._connect()
        try:
            with immediate(conn):
                self._sweep_expired(conn, now, account_id=account_id)
                clauses = []
                params: list[Any] = []
                if account_id is not None:
                    self._account_row(conn, account_id)
                    clauses.append("account_id = ?")
                    params.append(account_id)
                if environment_id is not None:
                    clauses.append("environment_id = ?")
                    params.append(environment_id)
                where = "" if not clauses else " WHERE " + " AND ".join(clauses)
                rows = conn.execute(
                    "SELECT * FROM quotes" + where + " ORDER BY created_at, id",
                    params,
                ).fetchall()
                return [self._quote_view(conn, row, now) for row in rows]
        finally:
            conn.close()

    # -- lifecycle -------------------------------------------------------

    def _close_quote(
        self, conn: Any, quote_id: str, status: str, now: str
    ) -> Any:
        """Close an open quote and release its holds."""
        conn.execute(
            "UPDATE quotes SET status = ?, closed_at = ?"
            " WHERE id = ? AND status = 'held'",
            (status, now, quote_id),
        )
        conn.execute("DELETE FROM quote_holds WHERE quote_id = ?", (quote_id,))
        return conn.execute(
            "SELECT * FROM quotes WHERE id = ?", (quote_id,)
        ).fetchone()

    def _load_quote(self, conn: Any, quote_id: str) -> Any:
        row = conn.execute(
            "SELECT * FROM quotes WHERE id = ?", (quote_id,)
        ).fetchone()
        if row is None:
            raise ApiError(404, "quote_not_found", f"quote {quote_id!r} unknown")
        return row

    def cancel_quote(self, quote_id: str) -> dict[str, Any]:
        """Release a quote's holds.  Cancelling a closed quote is a replay."""
        now = self._now()
        conn = self._connect()
        try:
            with immediate(conn):
                row = self._load_quote(conn, quote_id)
                if row["status"] != STATE_HELD:
                    return self._quote_view(conn, row, now)
                if _now_dt(now) >= parse_instant(row["expires_at"]):
                    row = self._close_quote(conn, quote_id, STATE_EXPIRED, now)
                else:
                    row = self._close_quote(conn, quote_id, STATE_CANCELLED, now)
                return self._quote_view(conn, row, now)
        finally:
            conn.close()

    def expire_quote(self, quote_id: str) -> dict[str, Any]:
        """Force the expiry check (a live quote simply stays held)."""
        now = self._now()
        conn = self._connect()
        try:
            with immediate(conn):
                row = self._load_quote(conn, quote_id)
                if (
                    row["status"] == STATE_HELD
                    and _now_dt(now) >= parse_instant(row["expires_at"])
                ):
                    row = self._close_quote(conn, quote_id, STATE_EXPIRED, now)
                return self._quote_view(conn, row, now)
        finally:
            conn.close()

    def sweep_expired(self) -> int:
        """Close every open quote whose expiry has been reached."""
        now = self._now()
        conn = self._connect()
        try:
            with immediate(conn):
                return self._sweep_expired(conn, now)
        finally:
            conn.close()

    # ------------------------------------------------------------------
    # confirmation
    # ------------------------------------------------------------------

    def confirm_quote(self, quote_id: str) -> dict[str, Any]:
        """Consume the hold and apply the quoted change atomically.

        Every failing path rolls the whole transaction back, so a refused
        confirmation leaves the environment, the credit and the hold exactly
        as they were.  The quote itself is then *closed* in a separate short
        transaction (its hold released) so a failure cannot be retried into a
        success without a fresh quote.
        """
        now = self._now()
        conn = self._connect()
        failure: Optional[ApiError] = None
        try:
            with immediate(conn):
                row = self._load_quote(conn, quote_id)
                if row["status"] == STATE_CONFIRMED:
                    # Retry of a successful confirmation: same receipt, no
                    # second charge, no second revision.
                    return self._quote_view(conn, row, now)
                if row["status"] != STATE_HELD:
                    raise ApiError(
                        409,
                        "quote_not_open",
                        f"quote is {row['status']}, not open for confirmation",
                    )
                if _now_dt(now) >= parse_instant(row["expires_at"]):
                    raise ApiError(
                        409,
                        "quote_expired",
                        "the quote has expired; its holds will be released and"
                        " no points are charged",
                    )
                try:
                    applied = self._apply_quoted_change(conn, row, now)
                except ApiError as exc:
                    # The original application/restore rules no longer hold.
                    raise ApiError(
                        409,
                        "quote_invalidated",
                        f"the quoted change can no longer be applied:"
                        f" {exc.code}: {exc.message}",
                        details={"original_error": exc.code},
                    ) from exc
                return self._quote_view(conn, applied, now)
        except ApiError as exc:
            failure = exc
        finally:
            conn.close()

        if failure is not None:
            self._close_failed_quote(quote_id, failure)
            raise failure
        raise AssertionError("unreachable")  # pragma: no cover

    def _close_failed_quote(self, quote_id: str, failure: ApiError) -> None:
        """Release the hold of an open quote whose confirmation failed."""
        if failure.code not in {"quote_invalidated", "quote_expired"}:
            return
        now = self._now()
        conn = self._connect()
        try:
            with immediate(conn):
                row = conn.execute(
                    "SELECT * FROM quotes WHERE id = ?", (quote_id,)
                ).fetchone()
                if row is None or row["status"] != STATE_HELD:
                    return
                status = (
                    STATE_EXPIRED
                    if failure.code == "quote_expired"
                    else STATE_INVALIDATED
                )
                self._close_quote(conn, quote_id, status, now)
        finally:
            conn.close()

    def _apply_quoted_change(self, conn: Any, quote: Any, now: str) -> Any:
        env = conn.execute(
            "SELECT * FROM environments WHERE id = ?", (quote["environment_id"],)
        ).fetchone()
        if env is None:
            raise ApiError(
                404,
                "environment_not_found",
                f"environment {quote['environment_id']!r} unknown",
            )
        if int(env["revision"]) != int(quote["base_revision"]):
            raise ApiError(
                409,
                "stale_quote",
                f"the environment moved to revision {int(env['revision'])} since"
                f" the quote was made at revision {int(quote['base_revision'])}",
            )
        current = parse_manifest(env["manifest"])
        target = parse_manifest(quote["target_manifest"])
        roots = _roots_from_json(quote["roots"])

        if quote["kind"] == "plan":
            plan = conn.execute(
                "SELECT * FROM plans WHERE id = ?", (quote["plan_id"],)
            ).fetchone()
            if plan is None:
                raise ApiError(
                    404, "plan_not_found", f"plan {quote['plan_id']!r} unknown"
                )
            if plan["status"] != "proposed":
                raise ApiError(
                    409, "plan_not_pending", f"plan is {plan['status']}, not pending"
                )
        self.hub._validate_manifest_applicable(conn, target, current, roots)

        # The charge must still describe exactly this transition.  Prices are
        # frozen at quote time; only the structure is re-checked here.
        lines, _ = cost_lines(conn, current, target)
        quoted_pairs = [
            (line["name"], int(line["version"]))
            for line in json.loads(quote["cost_lines"])
        ]
        fresh_pairs = [(line["name"], int(line["version"])) for line in lines]
        if quoted_pairs != fresh_pairs:
            raise ApiError(
                409,
                "quote_stale",
                "the set of newly introduced versions changed since the quote"
                " was made",
            )
        holds = self._holds_out(conn, quote["id"])
        if sum(h["points"] for h in holds) != int(quote["cost_total"]):
            raise ApiError(
                409,
                "quote_hold_mismatch",
                "the quote's holds no longer match its quoted total",
            )

        if quote["kind"] == "plan":
            self.hub._commit_manifest(
                conn, quote["environment_id"], env, target, quote["roots"], now
            )
            applied_revision = int(env["revision"]) + 1
            conn.execute(
                "UPDATE plans SET status = 'applied', applied_at = ? WHERE id = ?",
                (now, quote["plan_id"]),
            )
            no_new_revision = False
        else:
            # Restore semantics: an identical manifest + roots is a no-op that
            # must not mint a revision (and costs nothing).
            if target == current and quote["roots"] == env["roots"]:
                applied_revision = int(env["revision"])
                no_new_revision = True
            else:
                self.hub._commit_manifest(
                    conn, quote["environment_id"], env, target,
                    quote["roots"], now,
                )
                applied_revision = int(env["revision"]) + 1
                conn.execute(
                    "INSERT INTO plans"
                    " (id, environment_id, kind, status, base_revision, roots,"
                    "  manifest, kept_count, created_at, applied_at)"
                    " VALUES (?, ?, 'restore', 'applied', ?, ?, ?, ?, ?, ?)",
                    (
                        uuid.uuid4().hex,
                        quote["environment_id"],
                        int(env["revision"]),
                        quote["roots"],
                        quote["target_manifest"],
                        sum(1 for n, v in target.items() if current.get(n) == v),
                        now,
                        now,
                    ),
                )
                no_new_revision = False

        # Consume the hold: points become spent, the reservation disappears.
        for hold in holds:
            conn.execute(
                "UPDATE credit_batches SET consumed_points = consumed_points + ?"
                " WHERE id = ?",
                (hold["points"], hold["batch_id"]),
            )
        conn.execute("DELETE FROM quote_holds WHERE quote_id = ?", (quote["id"],))

        receipt = self._build_receipt(
            conn, quote, holds, json.loads(quote["cost_lines"]),
            applied_revision, no_new_revision, now,
        )
        result_env = conn.execute(
            "SELECT * FROM environments WHERE id = ?", (quote["environment_id"],)
        ).fetchone()
        result_payload = self.hub._env_out(result_env)
        conn.execute(
            "UPDATE quotes SET status = 'confirmed', confirmed_at = ?,"
            " applied_revision = ?, no_new_revision = ?, receipt = ?,"
            " result_json = ?, closed_at = ? WHERE id = ?",
            (
                now,
                applied_revision,
                1 if no_new_revision else 0,
                json.dumps(receipt, separators=(",", ":"), sort_keys=True),
                json.dumps(result_payload, separators=(",", ":"), sort_keys=True),
                now,
                quote["id"],
            ),
        )
        return self._load_quote(conn, quote["id"])

    def _build_receipt(
        self,
        conn: Any,
        quote: Any,
        holds: list[dict[str, Any]],
        charges: list[dict[str, Any]],
        applied_revision: int,
        no_new_revision: bool,
        now: str,
    ) -> dict[str, Any]:
        batches = []
        for hold in holds:
            batch = conn.execute(
                "SELECT * FROM credit_batches WHERE id = ?", (hold["batch_id"],)
            ).fetchone()
            batches.append(
                {
                    "batch_id": batch["id"],
                    "plugin": batch["plugin"],
                    "expires_at": batch["expires_at"],
                    "points": hold["points"],
                    "applied_to": hold["applied_to"],
                }
            )
        return {
            "quote_id": quote["id"],
            "account_id": quote["account_id"],
            "environment_id": quote["environment_id"],
            "kind": quote["kind"],
            "plan_id": quote["plan_id"],
            "restore_revision": quote["restore_revision"],
            "base_revision": int(quote["base_revision"]),
            "applied_revision": applied_revision,
            "no_new_revision": no_new_revision,
            "points_charged": int(quote["cost_total"]),
            "charges": charges,
            "batches": batches,
            "confirmed_at": now,
        }


__all__ = [
    "BillingService",
    "QUOTE_TTL_SECONDS",
    "parse_instant",
    "canonical_instant",
]
