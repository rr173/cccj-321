"""Capacity-gated rollouts to registered devices.

This module is layered *on top of* the existing environment planner.  It never
changes how plans are computed, applied or restored, and it never re-reads the
environment's current manifest: a rollout pins the complete manifest of one
already-applied revision and always hands out exactly that snapshot.

The central safety invariant is:

    A device that may still execute an issued authorisation must never be
    counted as available capacity again, and must never receive a second
    authorisation, until it has confirmed that the old authorisation is over
    (``succeeded`` / ``failed`` / ``not_executed``) *and* supplied a service
    status sampled strictly after that confirmation.

Everything that grants work or advances a rollout is written in one
``BEGIN IMMEDIATE`` transaction, so concurrent device polls serialise and
jointly respect the per-service-group minimum online counts.  All state lives
in SQLite; a process restart therefore cannot forget an issued authorisation.
"""

from __future__ import annotations

import json
import sqlite3
import uuid
from datetime import datetime, timezone
from typing import Any, Iterable, Optional

from .db import Clock, immediate, init_db, snapshot, CONTROLLABLE_CLOCK
from .errors import ApiError
from .manifest_utils import manifest_out

PENDING = "pending"
POSSIBLY_EXECUTING = "possibly_executing"
SUCCEEDED = "succeeded"
FAILED = "failed"
NOT_EXECUTED = "not_executed"
CANCELLED = "cancelled"
SUPERSEDED = "superseded"

TERMINAL_RESULTS = {SUCCEEDED, FAILED, NOT_EXECUTED}
RESULT_ALIASES = {
    "success": SUCCEEDED,
    "succeeded": SUCCEEDED,
    "ok": SUCCEEDED,
    "failure": FAILED,
    "failed": FAILED,
    "error": FAILED,
    "not_executed": NOT_EXECUTED,
    "not-executed": NOT_EXECUTED,
    "notexecuted": NOT_EXECUTED,
    "aborted": NOT_EXECUTED,
}

DEFAULT_STATUS_TTL_SECONDS = 30.0


# ---------------------------------------------------------------------------
# time helpers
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


def _dt(now: str) -> datetime:
    return parse_instant(now, "now")


# ---------------------------------------------------------------------------
# service
# ---------------------------------------------------------------------------


class RolloutService:
    def __init__(
        self,
        db_path: str,
        clock: Optional[Clock] = None,
        status_ttl_seconds: float = DEFAULT_STATUS_TTL_SECONDS,
        package_service: Optional[Any] = None,
    ) -> None:
        self.db_path = db_path
        self.clock = clock or CONTROLLABLE_CLOCK
        if status_ttl_seconds <= 0:
            raise ValueError("status_ttl_seconds must be positive")
        self.status_ttl_seconds = float(status_ttl_seconds)
        # Optional PackageService used only to refuse *new* rollouts pinned on
        # reclaimed bound packages.  Planning, withdrawal and capacity rules
        # are untouched.
        self.package_service = package_service
        init_db(db_path)

    def _connect(self):
        from .db import connect

        return connect(self.db_path)

    def _now(self) -> str:
        return self.clock.now()

    # -- registration -----------------------------------------------------

    def register_device(self, name: str) -> dict[str, Any]:
        if not isinstance(name, str) or not name.strip():
            raise ApiError(422, "invalid_name", "device name must be non-empty")
        name = name.strip()
        device_id = uuid.uuid4().hex
        now = self._now()
        conn = self._connect()
        try:
            with immediate(conn):
                existing = conn.execute(
                    "SELECT id FROM devices WHERE name = ?", (name,)
                ).fetchone()
                if existing is not None:
                    raise ApiError(
                        409,
                        "device_exists",
                        f"device {name!r} is already registered",
                    )
                conn.execute(
                    "INSERT INTO devices (id, name, created_at) VALUES (?, ?, ?)",
                    (device_id, name, now),
                )
        finally:
            conn.close()
        return {"id": device_id, "name": name, "registered_at": now}

    def _device_row(self, conn: Any, device_id: str) -> Any:
        row = conn.execute(
            "SELECT * FROM devices WHERE id = ?", (device_id,)
        ).fetchone()
        if row is None:
            raise ApiError(404, "device_not_found", f"device {device_id!r} unknown")
        return row

    def _group_row(self, conn: Any, group_id: str) -> Any:
        row = conn.execute(
            "SELECT * FROM service_groups WHERE id = ?", (group_id,)
        ).fetchone()
        if row is None:
            raise ApiError(404, "group_not_found", f"service group {group_id!r} unknown")
        return row

    def list_devices(self) -> list[dict[str, Any]]:
        now = self._now()
        conn = self._connect()
        try:
            with snapshot(conn):
                rows = conn.execute(
                    "SELECT * FROM devices ORDER BY name"
                ).fetchall()
                views = [self._device_status_view(conn, row, now) for row in rows]
        finally:
            conn.close()
        return views

    def get_device(self, device_id: str) -> dict[str, Any]:
        now = self._now()
        conn = self._connect()
        try:
            with snapshot(conn):
                row = self._device_row(conn, device_id)
                view = self._device_status_view(conn, row, now)
        finally:
            conn.close()
        return view

    def register_group(self, name: str, min_online: int) -> dict[str, Any]:
        if not isinstance(name, str) or not name.strip():
            raise ApiError(422, "invalid_name", "service group name must be non-empty")
        if not isinstance(min_online, int) or isinstance(min_online, bool):
            raise ApiError(422, "invalid_threshold", "min_online must be an integer")
        if min_online < 0:
            raise ApiError(422, "invalid_threshold", "min_online must be >= 0")
        name = name.strip()
        group_id = uuid.uuid4().hex
        now = self._now()
        conn = self._connect()
        try:
            with immediate(conn):
                if conn.execute(
                    "SELECT 1 FROM service_groups WHERE name = ?", (name,)
                ).fetchone():
                    raise ApiError(
                        409,
                        "group_exists",
                        f"service group {name!r} already exists",
                    )
                conn.execute(
                    "INSERT INTO service_groups (id, name, min_online, created_at)"
                    " VALUES (?, ?, ?, ?)",
                    (group_id, name, min_online, now),
                )
        finally:
            conn.close()
        return {"id": group_id, "name": name, "min_online": min_online, "created_at": now}

    def add_group_member(self, group_id: str, device_id: str) -> dict[str, Any]:
        now = self._now()
        conn = self._connect()
        try:
            with immediate(conn):
                group = self._group_row(conn, group_id)
                self._device_row(conn, device_id)
                conn.execute(
                    "INSERT OR IGNORE INTO service_group_members"
                    " (group_id, device_id, created_at) VALUES (?, ?, ?)",
                    (group_id, device_id, now),
                )
        finally:
            conn.close()
        return self.get_group(group_id)

    def _group_out(self, conn: Any, group_id: str, now: str) -> dict[str, Any]:
        group = self._group_row(conn, group_id)
        members = [
            row["device_id"]
            for row in conn.execute(
                "SELECT device_id FROM service_group_members WHERE group_id = ?"
                " ORDER BY created_at, device_id",
                (group_id,),
            ).fetchall()
        ]
        online = [
            device_id
            for device_id in members
            if self._counts_online(conn, device_id, now)
        ]
        return {
            "id": group["id"],
            "name": group["name"],
            "min_online": int(group["min_online"]),
            "members": members,
            "online_members": online,
            "created_at": group["created_at"],
        }

    def list_groups(self) -> list[dict[str, Any]]:
        now = self._now()
        conn = self._connect()
        try:
            with snapshot(conn):
                rows = conn.execute(
                    "SELECT * FROM service_groups ORDER BY name"
                ).fetchall()
                return [self._group_out(conn, row["id"], now) for row in rows]
        finally:
            conn.close()

    def get_group(self, group_id: str) -> dict[str, Any]:
        now = self._now()
        conn = self._connect()
        try:
            with snapshot(conn):
                return self._group_out(conn, group_id, now)
        finally:
            conn.close()

    # -- status evidence --------------------------------------------------

    def _evidence(self, conn: Any, device: Any, now: str) -> dict[str, Any]:
        """Evaluate the newest accepted service report for a device.

        Evidence is *usable* only if it is fresh, the device said it can serve,
        and the sample was taken strictly after the last terminal result (a
        sample collected before an authorisation finished says nothing about
        the device after it finished).  Out-of-order reports are rejected at
        write time, so ``last_status_*`` is the newest accepted evidence.
        """
        sampled_raw = device["last_status_sample_at"]
        if sampled_raw is None:
            return {
                "fresh": False,
                "blinded": False,
                "serviceable": None,
                "reason": "no_status",
                "sample_time": None,
                "seq": None,
                "age_seconds": None,
                "usable": False,
            }
        sampled = parse_instant(sampled_raw, "last_status_sample_at")
        now_dt = _dt(now)
        age = (now_dt - sampled).total_seconds()
        last_terminal = device["last_terminal_at"]
        blinded = (
            last_terminal is not None
            and sampled <= parse_instant(last_terminal, "last_terminal_at")
        )
        serviceable = bool(device["last_status_serviceable"])
        fresh = (not blinded) and age <= self.status_ttl_seconds
        usable = fresh and serviceable
        reason: Optional[str] = None
        if blinded:
            reason = "awaiting_status_after_terminal"
        elif age > self.status_ttl_seconds:
            reason = "status_stale"
        elif not serviceable:
            reason = "reported_unavailable"
        return {
            "fresh": fresh,
            "blinded": blinded,
            "serviceable": serviceable,
            "reason": reason,
            "sample_time": sampled_raw,
            "seq": int(device["last_status_seq"]),
            "age_seconds": age,
            "usable": usable,
        }

    def _inflight_auth(self, conn: Any, device_id: str) -> Optional[Any]:
        return conn.execute(
            "SELECT * FROM authorizations WHERE device_id = ?"
            " AND status = 'possibly_executing' LIMIT 1",
            (device_id,),
        ).fetchone()

    def _counts_online(self, conn: Any, device_id: str, now: str) -> bool:
        row = conn.execute(
            "SELECT * FROM devices WHERE id = ?", (device_id,)
        ).fetchone()
        if row is None:
            return False
        if self._inflight_auth(conn, device_id) is not None:
            return False
        evidence = self._evidence(conn, row, now)
        return bool(evidence["usable"])

    def _device_status_view(self, conn: Any, device: Any, now: str) -> dict[str, Any]:
        evidence = self._evidence(conn, device, now)
        inflight = self._inflight_auth(conn, device["id"])
        groups = self._groups_for_device(conn, device["id"])
        can_count = bool(evidence["usable"]) and inflight is None
        return {
            "id": device["id"],
            "name": device["name"],
            "registered_at": device["created_at"],
            "last_report": (
                None
                if device["last_status_seq"] is None
                else {
                    "seq": int(device["last_status_seq"]),
                    "sample_time": device["last_status_sample_at"],
                    "serviceable": bool(device["last_status_serviceable"]),
                    "received_at": device["last_status_received_at"],
                }
            ),
            "evidence": {
                "fresh": evidence["fresh"],
                "blinded_by_terminal_result": evidence["blinded"],
                "age_seconds": evidence["age_seconds"],
                "ttl_seconds": self.status_ttl_seconds,
                "reason": evidence["reason"],
            },
            "last_terminal_at": device["last_terminal_at"],
            "in_flight_authorization": (
                None
                if inflight is None
                else {
                    "id": inflight["id"],
                    "rollout_id": inflight["rollout_id"],
                    "status": inflight["status"],
                }
            ),
            "can_count_online": can_count,
            "groups": groups,
            "target_rollout_id": self._target_rollout_id(conn, device["id"]),
        }

    def _groups_for_device(self, conn: Any, device_id: str) -> list[dict[str, Any]]:
        rows = conn.execute(
            "SELECT g.id, g.name, g.min_online FROM service_groups g"
            " JOIN service_group_members m ON m.group_id = g.id"
            " WHERE m.device_id = ? ORDER BY g.name",
            (device_id,),
        ).fetchall()
        return [
            {
                "id": row["id"],
                "name": row["name"],
                "min_online": int(row["min_online"]),
            }
            for row in rows
        ]

    def _group_shortfalls(
        self, conn: Any, device_id: str, now: str
    ) -> list[dict[str, Any]]:
        """Groups this device serves that would drop below their minimum if
        the device were taken down (losing it from ``online_members``)."""
        groups = conn.execute(
            "SELECT g.id, g.name, g.min_online FROM service_groups g"
            " JOIN service_group_members m ON m.group_id = g.id"
            " WHERE m.device_id = ? ORDER BY g.name",
            (device_id,),
        ).fetchall()
        shortfalls = []
        for group in groups:
            members = [
                row["device_id"]
                for row in conn.execute(
                    "SELECT device_id FROM service_group_members WHERE group_id = ?",
                    (group["id"],),
                ).fetchall()
                if row["device_id"] != device_id
            ]
            online_without = sum(
                1 for member in members if self._counts_online(conn, member, now)
            )
            if online_without < int(group["min_online"]):
                shortfalls.append(
                    {
                        "group_id": group["id"],
                        "group": group["name"],
                        "min_online": int(group["min_online"]),
                        "online_without_device": online_without,
                    }
                )
        return shortfalls

    # -- status reporting -------------------------------------------------

    def report_status(
        self,
        device_id: str,
        seq: Any,
        sample_time: Any,
        serviceable: Any,
    ) -> dict[str, Any]:
        if not isinstance(seq, int) or isinstance(seq, bool) or seq < 0:
            raise ApiError(422, "invalid_seq", "seq must be a non-negative integer")
        if not isinstance(serviceable, bool):
            raise ApiError(422, "invalid_serviceable", "serviceable must be a boolean")
        sampled = parse_instant(sample_time, "sample_time")
        canonical = canonical_instant(sampled)

        now = self._now()
        if sampled > _dt(now):
            raise ApiError(
                422,
                "future_sample_time",
                "sample_time is later than the server clock",
            )
        conn = self._connect()
        try:
            with immediate(conn):
                device = self._device_row(conn, device_id)
                received = now
                last_seq = device["last_status_seq"]
                last_sample = device["last_status_sample_at"]
                accepted = True
                reason: Optional[str] = None
                if last_seq is not None and seq <= int(last_seq):
                    accepted = False
                    reason = "out_of_order_or_duplicate"
                elif last_sample is not None and sampled <= parse_instant(
                    last_sample, "last_status_sample_at"
                ):
                    accepted = False
                    reason = "sample_not_newer"
                if accepted:
                    conn.execute(
                        "UPDATE devices SET last_status_seq = ?,"
                        " last_status_sample_at = ?, last_status_serviceable = ?,"
                        " last_status_received_at = ? WHERE id = ?",
                        (seq, canonical, 1 if serviceable else 0, received, device_id),
                    )
                    conn.execute(
                        "INSERT INTO device_status_reports"
                        " (device_id, seq, sample_time, serviceable, received_at)"
                        " VALUES (?, ?, ?, ?, ?)",
                        (device_id, seq, canonical, 1 if serviceable else 0, received),
                    )
                if accepted:
                    device = self._device_row(conn, device_id)
                view = self._device_status_view(conn, device, now)
        finally:
            conn.close()
        return {
            "accepted": accepted,
            "reason": reason,
            "device": view,
        }

    # -- rollout initiation / cancellation --------------------------------

    def _rollout_row(self, conn: Any, rollout_id: str) -> Any:
        row = conn.execute(
            "SELECT * FROM rollouts WHERE id = ?", (rollout_id,)
        ).fetchone()
        if row is None:
            raise ApiError(404, "rollout_not_found", f"rollout {rollout_id!r} unknown")
        return row

    def initiate_rollout(
        self,
        env_id: str,
        request_id: str,
        revision: int,
        device_ids: Iterable[str],
    ) -> tuple[dict[str, Any], bool]:
        if not isinstance(request_id, str) or not request_id.strip():
            raise ApiError(422, "invalid_request_id", "request_id must be non-empty")
        request_id = request_id.strip()
        if not isinstance(revision, int) or isinstance(revision, bool) or revision < 0:
            raise ApiError(422, "invalid_revision", "revision must be a non-negative integer")
        requested = list(device_ids)
        if not requested:
            raise ApiError(422, "invalid_devices", "at least one device is required")
        if len(set(requested)) != len(requested):
            raise ApiError(422, "invalid_devices", "device list contains duplicates")
        requested_set = set(requested)

        now = self._now()
        conn = self._connect()
        try:
            with immediate(conn):
                env = conn.execute(
                    "SELECT * FROM environments WHERE id = ?", (env_id,)
                ).fetchone()
                if env is None:
                    raise ApiError(
                        404, "environment_not_found", f"environment {env_id!r} unknown"
                    )
                if revision > int(env["revision"]):
                    raise ApiError(
                        409,
                        "invalid_source_revision",
                        f"revision {revision} has not been applied to this environment",
                    )
                source = conn.execute(
                    "SELECT * FROM environment_revisions"
                    " WHERE environment_id = ? AND revision = ?",
                    (env_id, revision),
                ).fetchone()
                if source is None:
                    raise ApiError(
                        404,
                        "revision_not_found",
                        f"revision {revision} not found for this environment",
                    )
                for device_id in requested:
                    self._device_row(conn, device_id)

                existing = conn.execute(
                    "SELECT * FROM rollouts WHERE request_id = ?", (request_id,)
                ).fetchone()
                if existing is not None:
                    same = self._same_request(conn, existing, env_id, revision, requested_set)
                    if not same:
                        raise ApiError(
                            409,
                            "request_id_conflict",
                            f"request_id {request_id!r} was already used for a"
                            " different rollout request",
                        )
                    return self._rollout_view(conn, existing), True

                # A fresh initiation must never register a target whose bound
                # package bytes are gone.  Checked inside the same write
                # transaction that inserts the rollout, so a concurrent
                # reclaim cannot commit in between.  Idempotent replays never
                # reach here: targets registered earlier stay registered.
                if self.package_service is not None:
                    self.package_service.assert_rollout_packages_available(
                        conn, source["manifest"]
                    )

                max_seq = conn.execute(
                    "SELECT COALESCE(MAX(initiated_seq), 0) AS seq FROM rollouts"
                ).fetchone()["seq"]
                seq = int(max_seq) + 1
                manifest_json = source["manifest"]
                rollout_id = uuid.uuid4().hex
                conn.execute(
                    "INSERT INTO rollouts"
                    " (id, environment_id, request_id, source_revision, manifest,"
                    "  status, initiated_seq, created_at)"
                    " VALUES (?, ?, ?, ?, ?, 'active', ?, ?)",
                    (
                        rollout_id,
                        env_id,
                        request_id,
                        revision,
                        manifest_json,
                        seq,
                        now,
                    ),
                )
                for device_id in requested:
                    # Supersede only *unauthorised* pending work for this
                    # device.  A device that may still execute something keeps
                    # that obligation, and its new row simply waits.
                    prior = conn.execute(
                        "SELECT rd.*, r.id AS r_id, r.initiated_seq AS r_seq"
                        " FROM rollout_devices rd JOIN rollouts r"
                        "   ON r.id = rd.rollout_id"
                        " WHERE rd.device_id = ? AND rd.status != 'superseded'"
                        "   AND r.status = 'active'"
                        " ORDER BY r.initiated_seq DESC, r.created_at DESC LIMIT 1",
                        (device_id,),
                    ).fetchone()
                    if prior is not None and prior["status"] == PENDING:
                        conn.execute(
                            "UPDATE rollout_devices SET status = 'superseded',"
                            " superseded_at = ?, updated_at = ?"
                            " WHERE rollout_id = ? AND device_id = ?",
                            (now, now, prior["rollout_id"], device_id),
                        )
                    conn.execute(
                        "INSERT INTO rollout_devices"
                        " (rollout_id, device_id, status, updated_at)"
                        " VALUES (?, ?, 'pending', ?)",
                        (rollout_id, device_id, now),
                    )
                row = self._rollout_row(conn, rollout_id)
                return self._rollout_view(conn, row), False
        finally:
            conn.close()

    def _same_request(
        self,
        conn: Any,
        rollout: Any,
        env_id: str,
        revision: int,
        device_ids: set[str],
    ) -> bool:
        if rollout["environment_id"] != env_id:
            return False
        if int(rollout["source_revision"]) != revision:
            return False
        stored = {
            row["device_id"]
            for row in conn.execute(
                "SELECT device_id FROM rollout_devices WHERE rollout_id = ?",
                (rollout["id"],),
            ).fetchall()
        }
        return stored == device_ids

    def cancel_rollout(
        self, rollout_id: str, env_id: Optional[str] = None
    ) -> dict[str, Any]:
        now = self._now()
        conn = self._connect()
        try:
            with immediate(conn):
                rollout = self._rollout_row(conn, rollout_id)
                if env_id is not None and rollout["environment_id"] != env_id:
                    raise ApiError(
                        404, "rollout_not_found", f"rollout {rollout_id!r} unknown"
                    )
                if rollout["status"] != "cancelled":
                    conn.execute(
                        "UPDATE rollouts SET status = 'cancelled', cancelled_at = ?"
                        " WHERE id = ?",
                        (now, rollout_id),
                    )
                    # Only unauthorised work stops.  Anything already handed
                    # out stays possibly executing and must still be
                    # reconciled; nothing is silently rolled back.
                    conn.execute(
                        "UPDATE rollout_devices SET status = 'cancelled',"
                        " cancelled_at = ?, updated_at = ?"
                        " WHERE rollout_id = ? AND status = 'pending'",
                        (now, now, rollout_id),
                    )
                    rollout = self._rollout_row(conn, rollout_id)
                return self._rollout_view(conn, rollout)
        finally:
            conn.close()

    # -- device protocol: poll -------------------------------------------

    def _target_rollout(self, conn: Any, device_id: str) -> Optional[Any]:
        return conn.execute(
            "SELECT r.*, rd.status AS device_status, rd.authorization_id"
            " FROM rollouts r JOIN rollout_devices rd ON rd.rollout_id = r.id"
            " WHERE rd.device_id = ? AND rd.status != 'superseded'"
            "   AND r.status = 'active'"
            " ORDER BY r.initiated_seq DESC, r.created_at DESC LIMIT 1",
            (device_id,),
        ).fetchone()

    def _target_rollout_id(self, conn: Any, device_id: str) -> Optional[str]:
        row = self._target_rollout(conn, device_id)
        return None if row is None else row["id"]

    def _instruction(
        self,
        auth: Any,
        rollout: Any,
        *,
        redelivery: bool,
    ) -> dict[str, Any]:
        return {
            "authorization_id": auth["id"],
            "rollout_id": rollout["id"],
            "environment_id": rollout["environment_id"],
            "source_revision": int(rollout["source_revision"]),
            "manifest": manifest_out(rollout["manifest"]),
            "created_at": auth["created_at"],
            "delivery_count": int(auth["delivery_count"]),
            "redelivery": redelivery,
        }

    def _no_work(self, reason: str, **extra: Any) -> dict[str, Any]:
        payload = {"instruction": None, "reason": reason}
        payload.update(extra)
        return payload

    def poll(self, device_id: str) -> dict[str, Any]:
        now = self._now()
        conn = self._connect()
        try:
            with immediate(conn):
                device = self._device_row(conn, device_id)

                # An authorisation that might still execute takes absolute
                # precedence: it is redelivered, never duplicated, and blocks
                # the device from counting as capacity.
                auth = self._inflight_auth(conn, device_id)
                if auth is not None:
                    rollout = self._rollout_row(conn, auth["rollout_id"])
                    conn.execute(
                        "UPDATE authorizations SET delivery_count = delivery_count + 1,"
                        " last_delivered_at = ? WHERE id = ?",
                        (now, auth["id"]),
                    )
                    auth = conn.execute(
                        "SELECT * FROM authorizations WHERE id = ?", (auth["id"],)
                    ).fetchone()
                    return {
                        "device_id": device_id,
                        "instruction": self._instruction(
                            auth,
                            rollout,
                            redelivery=int(auth["delivery_count"]) > 1,
                        ),
                    }

                target = self._target_rollout(conn, device_id)
                if target is None:
                    return self._no_work(
                        "no_target", device_id=device_id, target_rollout_id=None
                    )
                if target["device_status"] != PENDING:
                    return self._no_work(
                        "not_pending",
                        device_id=device_id,
                        target_rollout_id=target["id"],
                        status=target["device_status"],
                    )

                evidence = self._evidence(conn, device, now)
                if not evidence["usable"]:
                    return self._no_work(
                        "device_not_serviceable",
                        device_id=device_id,
                        target_rollout_id=target["id"],
                        evidence={
                            "reason": evidence["reason"],
                            "fresh": evidence["fresh"],
                            "serviceable": evidence["serviceable"],
                            "blinded_by_terminal_result": evidence["blinded"],
                            "age_seconds": evidence["age_seconds"],
                            "ttl_seconds": self.status_ttl_seconds,
                        },
                    )

                # Safety gate: treat the candidate itself as unavailable and
                # require every group it serves to still meet its minimum.
                shortfalls = self._group_shortfalls(conn, device_id, now)
                if shortfalls:
                    return self._no_work(
                        "capacity_guard",
                        device_id=device_id,
                        target_rollout_id=target["id"],
                        group_shortfalls=shortfalls,
                    )

                auth_id = uuid.uuid4().hex
                try:
                    conn.execute(
                        "INSERT INTO authorizations"
                        " (id, device_id, rollout_id, status, manifest, created_at,"
                        "  delivered_at, last_delivered_at, delivery_count)"
                        " VALUES (?, ?, ?, 'possibly_executing', ?, ?, ?, ?, 1)",
                        (
                            auth_id,
                            device_id,
                            target["id"],
                            target["manifest"],
                            now,
                            now,
                            now,
                        ),
                    )
                except sqlite3.IntegrityError as exc:  # pragma: no cover - defensive
                    raise ApiError(
                        409,
                        "authorization_conflict",
                        "another authorisation for this device may still be"
                        " executing; refuse to issue a second one",
                    ) from exc
                conn.execute(
                    "UPDATE rollout_devices SET status = 'possibly_executing',"
                    " authorization_id = ?, updated_at = ?"
                    " WHERE rollout_id = ? AND device_id = ?",
                    (auth_id, now, target["id"], device_id),
                )
                auth = conn.execute(
                    "SELECT * FROM authorizations WHERE id = ?", (auth_id,)
                ).fetchone()
                return {
                    "device_id": device_id,
                    "instruction": self._instruction(auth, target, redelivery=False),
                }
        finally:
            conn.close()

    # -- device protocol: results ----------------------------------------

    def report_result(
        self,
        device_id: str,
        authorization_id: str,
        status: Any,
        detail: Any = None,
        sample_time: Any = None,
    ) -> dict[str, Any]:
        canonical_status = RESULT_ALIASES.get(
            status.strip().lower() if isinstance(status, str) else status
        )
        if canonical_status is None:
            raise ApiError(
                422,
                "invalid_result_status",
                "status must be one of succeeded, failed, not_executed",
            )
        if sample_time is not None:
            sampled = parse_instant(sample_time, "sample_time")
            if sampled > _dt(self._now()):
                raise ApiError(
                    422,
                    "future_sample_time",
                    "sample_time is later than the server clock",
                )
            sample_time = canonical_instant(sampled)
        detail_json = None
        if detail is not None:
            try:
                detail_json = json.dumps(detail, separators=(",", ":"))
            except (TypeError, ValueError) as exc:
                raise ApiError(
                    422, "invalid_detail", "detail must be JSON-serialisable"
                ) from exc

        now = self._now()
        conn = self._connect()
        try:
            with immediate(conn):
                device = self._device_row(conn, device_id)
                auth = conn.execute(
                    "SELECT * FROM authorizations WHERE id = ? AND device_id = ?",
                    (authorization_id, device_id),
                ).fetchone()
                if auth is None:
                    raise ApiError(
                        404,
                        "authorization_not_found",
                        f"authorization {authorization_id!r} unknown for this device",
                    )
                if auth["status"] != POSSIBLY_EXECUTING:
                    # Idempotent replay of the same confirmation, or a
                    # conflicting late report.  Never reopen the authorisation.
                    if auth["status"] == canonical_status:
                        return {
                            "accepted": True,
                            "duplicate": True,
                            "authorization": self._authorization_view(auth),
                        }
                    raise ApiError(
                        409,
                        "authorization_already_resolved",
                        f"authorization is already {auth['status']};"
                        f" a conflicting {canonical_status} report cannot change it",
                        details={"authorization": self._authorization_view(auth)},
                    )
                conn.execute(
                    "UPDATE authorizations SET status = ?, terminal_at = ?,"
                    " result_detail = ?, result_sample_at = ? WHERE id = ?",
                    (canonical_status, now, detail_json, sample_time, authorization_id),
                )
                conn.execute(
                    "UPDATE rollout_devices SET status = ?, updated_at = ?"
                    " WHERE rollout_id = ? AND device_id = ?"
                    "   AND status = 'possibly_executing'",
                    (canonical_status, now, auth["rollout_id"], device_id),
                )
                # From this instant the device may not count as online again
                # until a status sample taken strictly after it is accepted.
                conn.execute(
                    "UPDATE devices SET last_terminal_at = ? WHERE id = ?",
                    (now, device_id),
                )
                auth = conn.execute(
                    "SELECT * FROM authorizations WHERE id = ?", (authorization_id,)
                ).fetchone()
                return {
                    "accepted": True,
                    "duplicate": False,
                    "authorization": self._authorization_view(auth),
                    "target_rollout_id": self._target_rollout_id(conn, device_id),
                }
        finally:
            conn.close()

    # -- read models ------------------------------------------------------

    def _authorization_view(self, auth: Any) -> dict[str, Any]:
        detail = None
        if auth["result_detail"] is not None:
            try:
                detail = json.loads(auth["result_detail"])
            except (TypeError, ValueError):
                detail = auth["result_detail"]
        return {
            "id": auth["id"],
            "rollout_id": auth["rollout_id"],
            "status": auth["status"],
            "manifest": manifest_out(auth["manifest"]),
            "created_at": auth["created_at"],
            "delivered_at": auth["delivered_at"],
            "last_delivered_at": auth["last_delivered_at"],
            "delivery_count": int(auth["delivery_count"]),
            "terminal_at": auth["terminal_at"],
            "result_sample_at": auth["result_sample_at"],
            "result": detail,
        }

    def _rollout_view(self, conn: Any, rollout: Any) -> dict[str, Any]:
        rows = conn.execute(
            "SELECT rd.*, d.name AS device_name FROM rollout_devices rd"
            " JOIN devices d ON d.id = rd.device_id"
            " WHERE rd.rollout_id = ? ORDER BY d.name",
            (rollout["id"],),
        ).fetchall()
        devices = []
        counts: dict[str, int] = {
            PENDING: 0,
            POSSIBLY_EXECUTING: 0,
            SUCCEEDED: 0,
            FAILED: 0,
            NOT_EXECUTED: 0,
            CANCELLED: 0,
            SUPERSEDED: 0,
        }
        for row in rows:
            counts[row["status"]] = counts.get(row["status"], 0) + 1
            auth = None
            if row["authorization_id"] is not None:
                auth_row = conn.execute(
                    "SELECT * FROM authorizations WHERE id = ?",
                    (row["authorization_id"],),
                ).fetchone()
                if auth_row is not None:
                    auth = self._authorization_view(auth_row)
            devices.append(
                {
                    "device_id": row["device_id"],
                    "device_name": row["device_name"],
                    "status": row["status"],
                    "updated_at": row["updated_at"],
                    "cancelled_at": row["cancelled_at"],
                    "superseded_at": row["superseded_at"],
                    "authorization": auth,
                }
            )
        return {
            "id": rollout["id"],
            "environment_id": rollout["environment_id"],
            "request_id": rollout["request_id"],
            "source_revision": int(rollout["source_revision"]),
            "manifest": manifest_out(rollout["manifest"]),
            "status": rollout["status"],
            "initiated_seq": int(rollout["initiated_seq"]),
            "created_at": rollout["created_at"],
            "cancelled_at": rollout["cancelled_at"],
            "device_counts": counts,
            "devices": devices,
        }

    def get_rollout(self, rollout_id: str, env_id: Optional[str] = None) -> dict[str, Any]:
        conn = self._connect()
        try:
            with snapshot(conn):
                rollout = self._rollout_row(conn, rollout_id)
                if env_id is not None and rollout["environment_id"] != env_id:
                    raise ApiError(
                        404, "rollout_not_found", f"rollout {rollout_id!r} unknown"
                    )
                return self._rollout_view(conn, rollout)
        finally:
            conn.close()

    def list_rollouts(self, env_id: str) -> list[dict[str, Any]]:
        conn = self._connect()
        try:
            with snapshot(conn):
                env = conn.execute(
                    "SELECT id FROM environments WHERE id = ?", (env_id,)
                ).fetchone()
                if env is None:
                    raise ApiError(
                        404, "environment_not_found", f"environment {env_id!r} unknown"
                    )
                rows = conn.execute(
                    "SELECT * FROM rollouts WHERE environment_id = ?"
                    " ORDER BY initiated_seq DESC",
                    (env_id,),
                ).fetchall()
                return [self._rollout_view(conn, row) for row in rows]
        finally:
            conn.close()

    def get_rollout_device(
        self, rollout_id: str, device_id: str
    ) -> dict[str, Any]:
        rollout = self.get_rollout(rollout_id)
        for item in rollout["devices"]:
            if item["device_id"] == device_id:
                return {
                    "rollout": {
                        "id": rollout["id"],
                        "environment_id": rollout["environment_id"],
                        "source_revision": rollout["source_revision"],
                        "status": rollout["status"],
                    },
                    **item,
                }
        raise ApiError(
            404,
            "device_not_in_rollout",
            f"device {device_id!r} is not part of rollout {rollout_id!r}",
        )

    def device_rollouts(self, device_id: str) -> dict[str, Any]:
        now = self._now()
        conn = self._connect()
        try:
            with snapshot(conn):
                device = self._device_row(conn, device_id)
                rows = conn.execute(
                    "SELECT r.*, rd.status AS device_status, rd.authorization_id,"
                    "  rd.updated_at AS device_updated_at,"
                    "  rd.cancelled_at AS device_cancelled_at,"
                    "  rd.superseded_at AS device_superseded_at"
                    " FROM rollouts r JOIN rollout_devices rd ON rd.rollout_id = r.id"
                    " WHERE rd.device_id = ?"
                    " ORDER BY r.initiated_seq DESC",
                    (device_id,),
                ).fetchall()
                items = []
                for row in rows:
                    auth = None
                    if row["authorization_id"] is not None:
                        auth_row = conn.execute(
                            "SELECT * FROM authorizations WHERE id = ?",
                            (row["authorization_id"],),
                        ).fetchone()
                        if auth_row is not None:
                            auth = self._authorization_view(auth_row)
                    items.append(
                        {
                            "rollout_id": row["id"],
                            "environment_id": row["environment_id"],
                            "source_revision": int(row["source_revision"]),
                            "rollout_status": row["status"],
                            "initiated_seq": int(row["initiated_seq"]),
                            "device_status": row["device_status"],
                            "device_updated_at": row["device_updated_at"],
                            "device_cancelled_at": row["device_cancelled_at"],
                            "device_superseded_at": row["device_superseded_at"],
                            "authorization": auth,
                            "is_current_target": self._target_rollout_id(
                                conn, device_id
                            )
                            == row["id"],
                        }
                    )
                return {
                    "device": self._device_status_view(conn, device, now),
                    "rollouts": items,
                }
        finally:
            conn.close()
