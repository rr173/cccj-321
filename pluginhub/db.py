"""SQLite storage: schema, connections and transaction helpers."""

from __future__ import annotations

import sqlite3
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path
from typing import Iterator


SCHEMA = """
CREATE TABLE IF NOT EXISTS plugins (
    name        TEXT PRIMARY KEY,
    created_at  TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS plugin_versions (
    name             TEXT NOT NULL,
    version          INTEGER NOT NULL,
    dependencies     TEXT NOT NULL,
    withdrawn_at     TEXT,
    withdrawn_reason TEXT,
    created_at       TEXT NOT NULL,
    PRIMARY KEY (name, version),
    FOREIGN KEY (name) REFERENCES plugins(name)
);

CREATE TABLE IF NOT EXISTS environments (
    id             TEXT PRIMARY KEY,
    name           TEXT NOT NULL UNIQUE,
    revision       INTEGER NOT NULL,
    manifest       TEXT NOT NULL,
    roots          TEXT NOT NULL,
    created_at     TEXT NOT NULL,
    updated_at     TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS environment_revisions (
    environment_id TEXT NOT NULL,
    revision       INTEGER NOT NULL,
    manifest       TEXT NOT NULL,
    roots          TEXT NOT NULL,
    created_at     TEXT NOT NULL,
    PRIMARY KEY (environment_id, revision),
    FOREIGN KEY (environment_id) REFERENCES environments(id)
);

CREATE TABLE IF NOT EXISTS plans (
    id               TEXT PRIMARY KEY,
    environment_id   TEXT NOT NULL,
    kind             TEXT NOT NULL,
    status           TEXT NOT NULL,
    base_revision    INTEGER NOT NULL,
    roots            TEXT NOT NULL,
    manifest         TEXT NOT NULL,
    kept_count       INTEGER NOT NULL,
    created_at       TEXT NOT NULL,
    applied_at       TEXT,
    rejection_reason TEXT,
    FOREIGN KEY (environment_id) REFERENCES environments(id)
);

CREATE INDEX IF NOT EXISTS idx_plans_environment
    ON plans(environment_id, created_at);

-- ---------------------------------------------------------------------------
-- Capacity-gated rollouts.
--
-- A rollout pins one environment revision and hands its *complete* manifest
-- to registered devices.  The tables below also form the crash-safe journal
-- that makes an issued execution authorisation survive timeouts, cancellation,
-- supersession and process restarts.
-- ---------------------------------------------------------------------------

CREATE TABLE IF NOT EXISTS devices (
    id                       TEXT PRIMARY KEY,
    name                     TEXT NOT NULL UNIQUE,
    created_at               TEXT NOT NULL,
    -- newest accepted service-status evidence
    last_status_seq          INTEGER,
    last_status_sample_at    TEXT,
    last_status_serviceable  INTEGER,
    last_status_received_at  TEXT,
    -- server clock at the last terminal result.  A device may only count
    -- as online again from a status sample taken strictly after this instant
    last_terminal_at         TEXT
);

CREATE TABLE IF NOT EXISTS device_status_reports (
    id           INTEGER PRIMARY KEY AUTOINCREMENT,
    device_id    TEXT NOT NULL,
    seq          INTEGER NOT NULL,
    sample_time  TEXT NOT NULL,
    serviceable  INTEGER NOT NULL,
    received_at  TEXT NOT NULL,
    FOREIGN KEY (device_id) REFERENCES devices(id)
);

CREATE INDEX IF NOT EXISTS idx_device_status_reports_device
    ON device_status_reports(device_id, id);

CREATE TABLE IF NOT EXISTS service_groups (
    id          TEXT PRIMARY KEY,
    name        TEXT NOT NULL UNIQUE,
    min_online  INTEGER NOT NULL,
    created_at  TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS service_group_members (
    group_id   TEXT NOT NULL,
    device_id  TEXT NOT NULL,
    created_at TEXT NOT NULL,
    PRIMARY KEY (group_id, device_id),
    FOREIGN KEY (group_id) REFERENCES service_groups(id),
    FOREIGN KEY (device_id) REFERENCES devices(id)
);

CREATE TABLE IF NOT EXISTS rollouts (
    id               TEXT PRIMARY KEY,
    environment_id   TEXT NOT NULL,
    request_id       TEXT NOT NULL UNIQUE,
    source_revision  INTEGER NOT NULL,
    manifest         TEXT NOT NULL,
    status           TEXT NOT NULL,              -- active | cancelled
    initiated_seq    INTEGER NOT NULL,
    created_at       TEXT NOT NULL,
    cancelled_at     TEXT,
    FOREIGN KEY (environment_id) REFERENCES environments(id)
);

CREATE INDEX IF NOT EXISTS idx_rollouts_environment
    ON rollouts(environment_id, initiated_seq);
CREATE INDEX IF NOT EXISTS idx_rollouts_request
    ON rollouts(request_id);

CREATE TABLE IF NOT EXISTS rollout_devices (
    rollout_id        TEXT NOT NULL,
    device_id         TEXT NOT NULL,
    -- pending | possibly_executing | succeeded | failed | not_executed |
    -- cancelled | superseded
    status            TEXT NOT NULL,
    authorization_id  TEXT,
    superseded_at     TEXT,
    cancelled_at      TEXT,
    updated_at        TEXT NOT NULL,
    PRIMARY KEY (rollout_id, device_id),
    FOREIGN KEY (rollout_id) REFERENCES rollouts(id),
    FOREIGN KEY (device_id) REFERENCES devices(id)
);

CREATE INDEX IF NOT EXISTS idx_rollout_devices_device
    ON rollout_devices(device_id, status);

CREATE TABLE IF NOT EXISTS authorizations (
    id                TEXT PRIMARY KEY,
    device_id         TEXT NOT NULL,
    rollout_id        TEXT NOT NULL,
    -- possibly_executing | succeeded | failed | not_executed
    status            TEXT NOT NULL,
    manifest          TEXT NOT NULL,
    created_at        TEXT NOT NULL,
    delivered_at      TEXT NOT NULL,
    last_delivered_at TEXT NOT NULL,
    delivery_count    INTEGER NOT NULL,
    terminal_at       TEXT,
    result_detail     TEXT,
    result_sample_at  TEXT,
    UNIQUE (device_id, rollout_id),
    FOREIGN KEY (device_id) REFERENCES devices(id),
    FOREIGN KEY (rollout_id) REFERENCES rollouts(id)
);

-- At most one authorisation per device may be in the only state in which it
-- could still execute.  Enforced by the database, not just by application
-- checks, so concurrent polls cannot create two live authorisations.
CREATE UNIQUE INDEX IF NOT EXISTS idx_authorizations_one_unresolved
    ON authorizations(device_id) WHERE status = 'possibly_executing';

CREATE INDEX IF NOT EXISTS idx_authorizations_device
    ON authorizations(device_id, created_at);

-- ---------------------------------------------------------------------------
-- Plugin package storage and retirement.
--
-- A *blob* is one unique byte sequence, identified by its SHA-256 digest and
-- content length.  Any number of released (name, version) rows can bind the
-- same blob, so identical content occupies one complete package on disk.
-- Bindings are immutable: a version can be bound at most once and the bound
-- digest can never be replaced.  A reclaimed blob keeps every row (so the
-- version and its package identity stay queryable); only the bytes leave the
-- package directory.
-- ---------------------------------------------------------------------------

CREATE TABLE IF NOT EXISTS package_blobs (
    sha256         TEXT PRIMARY KEY,
    size_bytes     INTEGER NOT NULL CHECK (size_bytes >= 0),
    -- stored: bytes live in the package directory; reclaimed: bytes removed,
    -- identity retained.  A re-upload of identical content flips it back.
    status         TEXT NOT NULL CHECK (status IN ('stored', 'reclaimed')),
    created_at     TEXT NOT NULL,
    reclaimed_at   TEXT,
    reclaim_reason TEXT
);

CREATE TABLE IF NOT EXISTS package_bindings (
    name       TEXT NOT NULL,
    version    INTEGER NOT NULL,
    sha256     TEXT NOT NULL,
    size_bytes INTEGER NOT NULL CHECK (size_bytes >= 0),
    created_at TEXT NOT NULL,
    PRIMARY KEY (name, version),
    FOREIGN KEY (name, version) REFERENCES plugin_versions(name, version),
    FOREIGN KEY (sha256) REFERENCES package_blobs(sha256)
);

CREATE INDEX IF NOT EXISTS idx_package_bindings_blob
    ON package_bindings(sha256);

-- ---------------------------------------------------------------------------
-- Prepaid point purchasing and time-limited quotes.
--
-- One billing account can pay for changes in any number of environments.
-- Credit arrives in *batches*: an administrator recharges a positive integer
-- number of points with an expiry instant, optionally restricted to one plugin
-- name (NULL means general-purpose credit).  A quote reserves (holds) points
-- from concrete batches; confirmation consumes them in the same transaction
-- that applies the environment change.  Prices are per registered version and
-- are looked up only when a quote is created, so a pending quote is immune to
-- later price changes.
-- ---------------------------------------------------------------------------

CREATE TABLE IF NOT EXISTS billing_accounts (
    id         TEXT PRIMARY KEY,
    name       TEXT NOT NULL UNIQUE,
    created_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS credit_batches (
    id                  TEXT PRIMARY KEY,
    account_id          TEXT NOT NULL,
    request_id          TEXT NOT NULL,
    points              INTEGER NOT NULL CHECK (points > 0),
    -- NULL = general-purpose; otherwise spendable only for this plugin name.
    plugin              TEXT,
    expires_at          TEXT NOT NULL,
    created_at          TEXT NOT NULL,
    consumed_points     INTEGER NOT NULL DEFAULT 0
        CHECK (consumed_points >= 0 AND consumed_points <= points),
    request_fingerprint TEXT NOT NULL,
    UNIQUE (account_id, request_id),
    FOREIGN KEY (account_id) REFERENCES billing_accounts(id)
);

CREATE INDEX IF NOT EXISTS idx_credit_batches_account
    ON credit_batches(account_id, expires_at, created_at, id);

CREATE TABLE IF NOT EXISTS plugin_prices (
    name       TEXT NOT NULL,
    version    INTEGER NOT NULL,
    points     INTEGER NOT NULL CHECK (points >= 0),
    updated_at TEXT NOT NULL,
    PRIMARY KEY (name, version),
    FOREIGN KEY (name, version) REFERENCES plugin_versions(name, version)
);

CREATE TABLE IF NOT EXISTS quotes (
    id                  TEXT PRIMARY KEY,
    account_id          TEXT NOT NULL,
    environment_id      TEXT NOT NULL,
    request_id          TEXT NOT NULL,
    kind                TEXT NOT NULL CHECK (kind IN ('plan', 'restore')),
    plan_id             TEXT,
    restore_revision    INTEGER,
    base_revision       INTEGER NOT NULL,
    target_manifest     TEXT NOT NULL,
    roots               TEXT NOT NULL,
    cost_total          INTEGER NOT NULL CHECK (cost_total >= 0),
    cost_lines          TEXT NOT NULL,
    allocations         TEXT NOT NULL,
    status              TEXT NOT NULL
        CHECK (status IN ('held', 'confirmed', 'cancelled', 'expired',
                          'invalidated')),
    expires_at          TEXT NOT NULL,
    created_at          TEXT NOT NULL,
    confirmed_at        TEXT,
    closed_at           TEXT,
    applied_revision    INTEGER,
    no_new_revision     INTEGER,
    receipt             TEXT,
    result_environment  TEXT,
    result_json         TEXT,
    request_fingerprint TEXT NOT NULL,
    UNIQUE (account_id, request_id),
    FOREIGN KEY (account_id) REFERENCES billing_accounts(id),
    FOREIGN KEY (environment_id) REFERENCES environments(id)
);

CREATE INDEX IF NOT EXISTS idx_quotes_environment
    ON quotes(environment_id, created_at);
CREATE INDEX IF NOT EXISTS idx_quotes_open
    ON quotes(status, expires_at);

CREATE TABLE IF NOT EXISTS quote_holds (
    quote_id   TEXT NOT NULL,
    batch_id   TEXT NOT NULL,
    applied_to TEXT NOT NULL,
    points     INTEGER NOT NULL CHECK (points > 0),
    PRIMARY KEY (quote_id, batch_id, applied_to),
    FOREIGN KEY (quote_id) REFERENCES quotes(id),
    FOREIGN KEY (batch_id) REFERENCES credit_batches(id)
);

CREATE INDEX IF NOT EXISTS idx_quote_holds_batch
    ON quote_holds(batch_id);
"""


def utcnow() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="microseconds")


class Clock:
    """A controllable clock.

    All rollout timing (sampling instant, freshness, terminal instants) reads
    this instead of the process wall clock, so tests can drive time
    deterministically.  ``now()`` returns canonical UTC ISO-8601 strings, which
    sort lexicographically in the same order as instants.
    """

    def now(self) -> str:
        return utcnow()


CONTROLLABLE_CLOCK = Clock()


def connect(db_path: str | Path) -> sqlite3.Connection:
    path = str(db_path)
    if path != ":memory:":
        Path(path).parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(
        path, isolation_level=None, check_same_thread=False, timeout=30.0
    )
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA foreign_keys = ON")
    conn.execute("PRAGMA journal_mode = WAL")
    conn.execute("PRAGMA synchronous = FULL")
    conn.execute("PRAGMA busy_timeout = 30000")
    return conn


def _iter_statements(script: str) -> Iterator[str]:
    """Yield complete SQL statements, ignoring ``--`` line comments.

    Splitting naively on ``;`` breaks as soon as a comment contains a
    semicolon, so strip comments before splitting.
    """
    cleaned_lines = []
    for line in script.splitlines():
        idx = line.find("--")
        cleaned_lines.append(line if idx < 0 else line[:idx])
    cleaned = "\n".join(cleaned_lines)
    for statement in cleaned.split(";"):
        if statement.strip():
            yield statement


def init_db(db_path: str | Path) -> None:
    conn = connect(db_path)
    try:
        with immediate(conn):
            for statement in _iter_statements(SCHEMA):
                conn.execute(statement)
    finally:
        conn.close()


@contextmanager
def immediate(conn: sqlite3.Connection) -> Iterator[None]:
    """Serialise a write transaction.

    ``BEGIN IMMEDIATE`` takes the SQLite write lock up front, so two
    concurrent withdrawals/applications can only ever commit in one order.
    """
    conn.execute("BEGIN IMMEDIATE")
    try:
        yield
    except BaseException:
        if conn.in_transaction:
            conn.execute("ROLLBACK")
        raise
    else:
        if conn.in_transaction:
            conn.execute("COMMIT")


@contextmanager
def snapshot(conn: sqlite3.Connection) -> Iterator[None]:
    """A consistent read snapshot for multi-statement reads."""
    conn.execute("BEGIN")
    try:
        yield
    finally:
        if conn.in_transaction:
            conn.execute("ROLLBACK")
