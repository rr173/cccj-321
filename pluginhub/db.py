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
"""


def utcnow() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="microseconds")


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


def init_db(db_path: str | Path) -> None:
    conn = connect(db_path)
    try:
        with immediate(conn):
            for statement in SCHEMA.split(";"):
                if statement.strip():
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
