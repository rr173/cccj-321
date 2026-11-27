"""Plan solving: pick one version per plugin name so that every root
requirement and every dependency range of every chosen version holds.

Cycles are fine: a dependency on an already-chosen plugin is simply a range
check.  Versions of the *same* plugin may declare mutually incompatible
dependencies; only the chosen version's declarations apply.

Among all feasible manifests we maximise the number of ``(name, version)``
entries that are identical to the environment's currently live manifest.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Dict, FrozenSet, Iterable, List, Optional, Set, Tuple

from .ranges import VersionRange

Constraint = Tuple[int, Optional[int]]  # inclusive (lo, hi); hi None = open


class Infeasible(Exception):
    def __init__(self, code: str, message: str) -> None:
        super().__init__(message)
        self.code = code
        self.message = message


class SolverLimitExceeded(Exception):
    pass


@dataclass(frozen=True, slots=True)
class Release:
    name: str
    version: int
    dependencies: Tuple[VersionRange, ...]

    @classmethod
    def build(
        cls, name: str, version: int, dependencies: Iterable[VersionRange]
    ) -> "Release":
        return cls(name, version, tuple(dependencies))


class Solver:
    """Depth-first search with constraint propagation and branch & bound.

    ``releases`` contains only *selectable* versions (non-withdrawn versions
    plus, for this environment only, the version it currently has enabled).
    """

    def __init__(
        self,
        releases: Dict[str, Dict[int, Release]],
        roots: Iterable[VersionRange],
        current: Dict[str, int],
        node_budget: int = 500_000,
    ) -> None:
        self.releases = releases
        self.roots = list(roots)
        self.current = dict(current)
        self.node_budget = node_budget
        self.nodes = 0
        self.best_kept = -1
        self.best_manifest: Optional[Dict[str, int]] = None

    # -- public -----------------------------------------------------------

    def solve(self) -> Tuple[Dict[str, int], int]:
        constraints: Dict[str, Constraint] = {}
        for root in self.roots:
            merged = _intersect(constraints.get(root.name), root)
            if merged is None:
                raise Infeasible(
                    "unsatisfiable_root",
                    f"root ranges for plugin {root.name!r} cannot be satisfied together",
                )
            constraints[root.name] = merged

        for name, constraint in constraints.items():
            if not self._domain(name, constraint):
                raise Infeasible(
                    "unsatisfiable_root",
                    f"no available version of root plugin {name!r} "
                    f"satisfies the requested range",
                )

        pending: Set[str] = set(constraints)
        self._search({}, constraints, pending, 0, frozenset())
        if self.best_manifest is None:
            raise Infeasible(
                "unsatisfiable",
                "no combination of plugin versions satisfies all dependency ranges",
            )
        return dict(sorted(self.best_manifest.items())), self.best_kept

    # -- domain helpers ---------------------------------------------------

    def _domain(self, name: str, constraint: Optional[Constraint]) -> List[int]:
        versions = self.releases.get(name)
        if not versions:
            return []
        if constraint is None:
            lo, hi = 1, None
        else:
            lo, hi = constraint
        return [v for v in versions if v >= lo and (hi is None or v <= hi)]

    def _order(self, name: str, domain: List[int]) -> List[int]:
        current = self.current.get(name)
        return sorted(domain, key=lambda v: (0 if v == current else 1, -v))

    def _pick_pending(
        self, pending: Set[str], constraints: Dict[str, Constraint]
    ) -> Tuple[Optional[str], List[int]]:
        best_name: Optional[str] = None
        best_domain: List[int] = []
        for name in sorted(pending):
            domain = self._domain(name, constraints.get(name))
            if not domain:
                return name, []
            if (
                best_name is None
                or len(domain) < len(best_domain)
                or (len(domain) == len(best_domain) and name < best_name)
            ):
                best_name, best_domain = name, domain
        return best_name, best_domain

    # -- state transition -------------------------------------------------

    def _assign(
        self,
        assignment: Dict[str, int],
        constraints: Dict[str, Constraint],
        pending: Set[str],
        name: str,
        version: int,
    ) -> Optional[Tuple[Dict[str, int], Dict[str, Constraint], Set[str]]]:
        release = self.releases[name][version]
        new_assignment = dict(assignment)
        new_assignment[name] = version
        new_constraints = dict(constraints)
        new_pending = set(pending)
        new_pending.discard(name)
        for dep in release.dependencies:
            if dep.name in new_assignment:
                if not dep.contains(new_assignment[dep.name]):
                    return None
                continue
            merged = _intersect(new_constraints.get(dep.name), dep)
            if merged is None:
                return None
            new_constraints[dep.name] = merged
            new_pending.add(dep.name)
        for pending_name in new_pending:
            if not self._domain(pending_name, new_constraints.get(pending_name)):
                return None
        return new_assignment, new_constraints, new_pending

    # -- search -----------------------------------------------------------

    def _pending_retainable(
        self, pending: Set[str], constraints: Dict[str, Constraint]
    ) -> int:
        count = 0
        for name in pending:
            version = self.current.get(name)
            if version is None:
                continue
            domain = self._domain(name, constraints.get(name))
            if version in domain:
                count += 1
        return count

    def _optional_remaining(
        self,
        assignment: Dict[str, int],
        pending: Set[str],
        done: FrozenSet[str],
    ) -> int:
        count = 0
        for name, version in self.current.items():
            if name in assignment or name in pending or name in done:
                continue
            if version in self.releases.get(name, {}):
                count += 1
        return count

    def _next_optional(
        self,
        assignment: Dict[str, int],
        pending: Set[str],
        done: FrozenSet[str],
    ) -> Optional[str]:
        for name in sorted(self.current):
            if name in assignment or name in pending or name in done:
                continue
            if self.current[name] in self.releases.get(name, {}):
                return name
        return None

    def _search(
        self,
        assignment: Dict[str, int],
        constraints: Dict[str, Constraint],
        pending: Set[str],
        retained: int,
        done_optional: FrozenSet[str],
    ) -> None:
        self.nodes += 1
        if self.nodes > self.node_budget:
            raise SolverLimitExceeded(
                "solution search exceeded its budget; the request is too complex"
            )

        upper = (
            retained
            + self._pending_retainable(pending, constraints)
            + self._optional_remaining(assignment, pending, done_optional)
        )
        if upper <= self.best_kept:
            return

        if pending:
            name, domain = self._pick_pending(pending, constraints)
            if not domain:
                return
            current = self.current.get(name)
            for version in self._order(name, domain):
                state = self._assign(assignment, constraints, pending, name, version)
                if state is None:
                    continue
                self._search(
                    state[0],
                    state[1],
                    state[2],
                    retained + (1 if version == current else 0),
                    done_optional,
                )
            return

        next_name = self._next_optional(assignment, pending, done_optional)
        if next_name is None:
            if retained > self.best_kept:
                self.best_kept = retained
                self.best_manifest = dict(assignment)
            return

        new_done = done_optional | {next_name}

        # Keeping an optional (already enabled, not required) plugin: only its
        # current version is worth trying, and only if it is compatible.
        version = self.current[next_name]
        constraint = constraints.get(next_name)
        if constraint is None:
            feasible = True
        else:
            lo, hi = constraint
            feasible = version >= lo and (hi is None or version <= hi)
        if feasible:
            state = self._assign(assignment, constraints, pending, next_name, version)
            if state is not None:
                self._search(
                    state[0], state[1], state[2], retained + 1, new_done
                )

        # Dropping the optional plugin.
        self._search(assignment, constraints, pending, retained, new_done)


def _intersect(
    current: Optional[Constraint], incoming: VersionRange
) -> Optional[Constraint]:
    if current is None:
        lo: int = incoming.min_version
        hi: Optional[int] = incoming.max_version
    else:
        lo = max(current[0], incoming.min_version)
        highs = [h for h in (current[1], incoming.max_version) if h is not None]
        hi = min(highs) if highs else None
    if hi is not None and lo > hi:
        return None
    return (lo, hi)
