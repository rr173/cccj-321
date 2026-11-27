from __future__ import annotations

import itertools
import random
import threading

from pluginhub.ranges import VersionRange
from pluginhub.solver import Infeasible, Release, Solver

from conftest import apply_plan, make_env, manifest_dict, plan, publish


def brute_force(releases, roots, current):
    names = sorted(releases)
    best = None
    best_kept = -1
    # also allow omitting a name entirely (unless required by a root)
    required = {r.name for r in roots}
    choices = [
        [None] + sorted(releases[n]) if n not in required else sorted(releases[n])
        for n in names
    ]
    for combo in itertools.product(*choices):
        manifest = {n: v for n, v in zip(names, combo) if v is not None}
        ok = True
        for root in roots:
            if not (root.name in manifest and root.contains(manifest[root.name])):
                ok = False
                break
        if not ok:
            continue
        for name, version in manifest.items():
            for dep in releases[name][version].dependencies:
                if not (dep.name in manifest and dep.contains(manifest[dep.name])):
                    ok = False
                    break
            if not ok:
                break
        if not ok:
            continue
        kept = sum(1 for n, v in manifest.items() if current.get(n) == v)
        if kept > best_kept:
            best_kept = kept
            best = manifest
    return best, best_kept


def test_solver_matches_brute_force_on_random_graphs():
    rng = random.Random(1234)
    for case in range(250):
        names = [f"p{i}" for i in range(rng.randint(1, 4))]
        releases = {}
        for name in names:
            versions = {}
            for version in range(1, rng.randint(1, 4) + 1):
                deps = []
                for other in names:
                    if other == name:
                        continue
                    if rng.random() < 0.35:
                        lo = rng.randint(1, 4)
                        hi = None if rng.random() < 0.25 else rng.randint(lo, 5)
                        deps.append(VersionRange(other, lo, hi))
                versions[version] = Release.build(name, version, deps)
            releases[name] = versions
        roots = []
        for name in rng.sample(names, rng.randint(1, len(names))):
            lo = rng.randint(1, 3)
            hi = None if rng.random() < 0.3 else rng.randint(lo, 5)
            roots.append(VersionRange(name, lo, hi))
        current = {}
        for name in names:
            if rng.random() < 0.5:
                current[name] = rng.choice(sorted(releases[name]))
        expected, expected_kept = brute_force(releases, roots, current)

        solver = Solver(releases, roots, current)
        try:
            got, got_kept = solver.solve()
        except Infeasible:
            assert expected is None, (case, releases, roots, current, expected)
            continue
        assert expected is not None, (case, releases, roots, current, got)
        assert got_kept == expected_kept, (case, roots, current, got, expected)
        assert got_kept == sum(1 for n, v in got.items() if current.get(n) == v)
        # got must itself be feasible
        for root in roots:
            assert root.name in got and root.contains(got[root.name])
        for name, version in got.items():
            for dep in releases[name][version].dependencies:
                assert dep.name in got and dep.contains(got[dep.name])


def test_concurrent_withdrawal_and_apply_have_exactly_one_order(client):
    """Withdraw and apply race; the result must be one of the two serial orders."""
    publish(client, "app", 1)
    publish(client, "app", 2)
    env = make_env(client)
    planned = plan(client, env["id"], [("app", 1, 2)]).json()
    assert manifest_dict(planned) == {"app": 2}

    barrier = threading.Barrier(2)
    results = {}

    def do_apply():
        barrier.wait()
        results["apply"] = apply_plan(client, env["id"], planned["id"])

    def do_withdraw():
        barrier.wait()
        results["withdraw"] = client.post("/plugins/app/versions/2/withdraw", json={})

    threads = [threading.Thread(target=do_apply), threading.Thread(target=do_withdraw)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    live = manifest_dict(client.get(f"/environments/{env['id']}").json())
    if results["apply"].status_code == 200:
        # Apply won: 2 became live before/at the same time as withdrawal, so
        # it legitimately became the environment's working version.
        assert live == {"app": 2}
    else:
        # Withdrawal won: 2 was never live here, so introducing it is refused.
        assert results["apply"].status_code == 409
        assert results["apply"].json()["error"]["code"] in {
            "withdrawn_version_not_allowed",
            "plan_no_longer_applicable",
        }
        assert live == {}
    assert results["withdraw"].status_code == 200


def test_history_of_other_environment_is_not_a_licence_to_use_withdrawn(client):
    publish(client, "app", 1)
    publish(client, "app", 2)
    live_env = make_env(client, "live")
    other_env = make_env(client, "other")

    applied = plan(client, live_env["id"], [("app", 1, 2)]).json()
    assert apply_plan(client, live_env["id"], applied["id"]).status_code == 200
    assert manifest_dict(client.get(f"/environments/{live_env['id']}").json()) == {
        "app": 2
    }

    client.post("/plugins/app/versions/2/withdraw", json={})

    # The other environment never had app 2, and cannot start using it.
    other_plan = plan(client, other_env["id"], [("app", 1, 2)])
    if other_plan.status_code == 201:
        assert manifest_dict(other_plan.json()) == {"app": 1}
        assert apply_plan(client, other_env["id"], other_plan.json()["id"]).status_code == 200
    assert manifest_dict(client.get(f"/environments/{live_env['id']}").json()) == {
        "app": 2
    }
