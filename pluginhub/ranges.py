"""Inclusive integer version ranges.

A range is ``min_version <= version <= max_version``.  ``max_version=None``
means that the range is open ended.  The same shape is used for plugin
dependencies and for the root requirements submitted by an environment
administrator.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Mapping


@dataclass(frozen=True, slots=True)
class VersionRange:
    name: str
    min_version: int
    max_version: int | None = None

    def contains(self, version: int) -> bool:
        if version < self.min_version:
            return False
        if self.max_version is not None and version > self.max_version:
            return False
        return True

    def to_dict(self) -> dict[str, Any]:
        return {
            "name": self.name,
            "min_version": self.min_version,
            "max_version": self.max_version,
        }

    @classmethod
    def from_dict(cls, raw: Mapping[str, Any]) -> "VersionRange":
        return cls(
            name=raw["name"],
            min_version=int(raw["min_version"]),
            max_version=(
                None if raw.get("max_version") is None else int(raw["max_version"])
            ),
        )

    def sort_key(self) -> tuple[str, int, int]:
        # None sorts after every concrete upper bound for a stable canonical form.
        return (
            self.name,
            self.min_version,
            -1 if self.max_version is None else self.max_version,
        )


def canonical_ranges(ranges: list[VersionRange]) -> list[VersionRange]:
    return sorted(ranges, key=lambda r: r.sort_key())


def ranges_to_json(ranges: list[VersionRange]) -> str:
    import json

    return json.dumps(
        [r.to_dict() for r in canonical_ranges(ranges)],
        separators=(",", ":"),
    )
