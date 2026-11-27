"""Canonical JSON encoding of a manifest (at most one version per name)."""

from __future__ import annotations

import json
from typing import Any


def manifest_to_json(manifest: dict[str, int]) -> str:
    return json.dumps(
        [{"name": n, "version": v} for n, v in sorted(manifest.items())],
        separators=(",", ":"),
    )


def manifest_from_json(raw: str) -> dict[str, int]:
    items = json.loads(raw)
    return {item["name"]: int(item["version"]) for item in items}


def manifest_out(raw: str) -> list[dict[str, Any]]:
    return [
        {"name": item["name"], "version": int(item["version"])}
        for item in json.loads(raw)
    ]
