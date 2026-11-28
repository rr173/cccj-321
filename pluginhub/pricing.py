"""Plugin version prices and the cost of a manifest transition.

A price is a non-negative integer number of points attached to one registered
``(name, version)`` pair.  A version that was never priced is free.

A transition is charged only for pairs that the target manifest *newly
introduces* relative to the environment's current manifest: every
``(name, version)`` in the target whose exact pair is not already live.  A
name that stays at the same version is free, and removing a plugin never
refunds anything.
"""

from __future__ import annotations

import json
import sqlite3
from typing import Any


def parse_manifest(raw: str) -> dict[str, int]:
    return {item["name"]: int(item["version"]) for item in json.loads(raw)}


def introduced_pairs(
    current: dict[str, int], target: dict[str, int]
) -> list[tuple[str, int]]:
    """Pairs in ``target`` that are not exactly present in ``current``."""
    return sorted(
        (name, version)
        for name, version in target.items()
        if current.get(name) != version
    )


def price_of(conn: sqlite3.Connection, name: str, version: int) -> int:
    row = conn.execute(
        "SELECT points FROM plugin_prices WHERE name = ? AND version = ?",
        (name, version),
    ).fetchone()
    return 0 if row is None else int(row["points"])


def cost_lines(
    conn: sqlite3.Connection, current: dict[str, int], target: dict[str, int]
) -> tuple[list[dict[str, Any]], int]:
    """Return ``(lines, total)`` for a transition at current prices.

    Every newly introduced pair appears in ``lines`` (free pairs have
    ``points == 0``), so a receipt can show exactly what was considered.
    """
    lines: list[dict[str, Any]] = []
    total = 0
    for name, version in introduced_pairs(current, target):
        points = price_of(conn, name, version)
        lines.append({"name": name, "version": version, "points": points})
        total += points
    return lines, total


__all__ = ["cost_lines", "introduced_pairs", "parse_manifest", "price_of"]
