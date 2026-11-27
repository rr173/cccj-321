"""Basic capacity-gated rollout behaviour."""

from __future__ import annotations

from conftest import apply_plan, plan, publish
from rollout_fixtures import (
    initiate,
    make_ready_environment,
    poll,
    register_device,
    register_group,
    report_result,
    report_status,
)


def _standby(client, clock, name="standby", group_min=1):
    """A device that only contributes online capacity, never receives work."""
    device = register_device(client, name)
    register_group(client, f"group-{name}", group_min, [device])
    report_status(client, device, clock, 1, True)
    return device


def test_rollout_pins_the_source_revision_not_the_latest(client, clock):
    environment = make_ready_environment(client)
    assert environment["revision"] == 1

    # The environment moves on: adding a brand-new root bumps the revision.
    publish(client, "tool", 1)
    newer = plan(client, environment["id"], [("app", 1, 1), ("tool", 1, 1)])
    assert newer.status_code == 201, newer.text
    applied = apply_plan(client, environment["id"], newer.json()["id"])
    assert applied.status_code == 200, applied.text
    assert applied.json()["revision"] == 2

    device = register_device(client, "dev-a")
    register_group(client, "g1", 1, [device, _standby(client, clock)])
    report_status(client, device, clock, 1, True)

    started = initiate(client, environment["id"], "req-pin", 1, [device])
    assert started.status_code == 201, started.text
    rollout = started.json()
    assert rollout["source_revision"] == 1
    assert rollout["manifest"] == [
        {"name": "app", "version": 1},
        {"name": "lib", "version": 2},
    ]

    # Devices always receive the pinned snapshot, never the newer root.
    work = poll(client, device)
    assert work["instruction"] is not None
    assert work["instruction"]["source_revision"] == 1
    assert work["instruction"]["manifest"] == [
        {"name": "app", "version": 1},
        {"name": "lib", "version": 2},
    ]

    report_result(client, device, work["instruction"]["authorization_id"], "succeeded")
    detail = client.get(f"/rollouts/{rollout['id']}/devices/{device['id']}").json()
    assert detail["status"] == "succeeded"
    assert detail["authorization"]["manifest"] == [
        {"name": "app", "version": 1},
        {"name": "lib", "version": 2},
    ]
    # The environment itself is untouched by the rollout.
    live = client.get(f"/environments/{environment['id']}").json()
    assert live["revision"] == 2


def test_only_freshly_serviceable_devices_receive_authorization(client, clock):
    environment = make_ready_environment(client)
    a = register_device(client, "a")
    b = register_device(client, "b")
    standby = _standby(client, clock)
    register_group(client, "pool", 1, [a, b, standby])

    started = initiate(client, environment["id"], "req-fresh", 1, [a, b]).json()

    # An online device that is *not* part of the rollout still contributes.
    report_status(client, a, clock, 1, True)
    # B says it cannot serve.
    report_status(client, b, clock, 1, False)

    assert poll(client, a)["instruction"] is not None
    idle = poll(client, b)
    assert idle["instruction"] is None
    assert idle["reason"] == "device_not_serviceable"

    counts = client.get(f"/rollouts/{started['id']}").json()["device_counts"]
    assert counts["possibly_executing"] == 1
    assert counts["pending"] == 1


def test_status_evidence_expires_with_the_configured_ttl(client, clock):
    environment = make_ready_environment(client)
    device = register_device(client, "aging")
    standby = _standby(client, clock)
    register_group(client, "pool", 1, [device, standby])
    report_status(client, device, clock, 1, True)

    initiate(client, environment["id"], "req-ttl", 1, [device])
    clock.advance(31)
    idle = poll(client, device)
    assert idle["instruction"] is None
    assert idle["reason"] == "device_not_serviceable"
    assert idle["evidence"]["reason"] == "status_stale"

    # Fresh evidence at the new clock instant restores eligibility.
    report_status(client, standby, clock, 2, True)
    report_status(client, device, clock, 2, True)
    work = poll(client, device)
    assert work["instruction"] is not None


def test_duplicate_and_out_of_order_reports_never_refresh_evidence(client, clock):
    environment = make_ready_environment(client)
    device = register_device(client, "dup")
    register_group(client, "pool", 1, [device, _standby(client, clock)])

    report_status(client, device, clock, 5, True)
    clock.advance(10)
    duplicate = report_status(client, device, clock, 5, True)
    assert duplicate["accepted"] is False
    assert duplicate["reason"] == "out_of_order_or_duplicate"

    older_seq = report_status(client, device, clock, 4, True)
    assert older_seq["accepted"] is False

    # A higher seq with an older sample instant is also refused: the sample,
    # not the arrival, is what evidence is dated by.
    older_sample = report_status(
        client, device, clock, 6, True, "2026-01-01T00:00:00+00:00"
    )
    assert older_sample["accepted"] is False
    assert older_sample["reason"] == "sample_not_newer"

    clock.advance(30)
    initiate(client, environment["id"], "r", 1, [device])
    # The accepted evidence is from t=0, now 40s old, so the device is stale
    # even though duplicates and out-of-order reports kept arriving.
    idle = poll(client, device)
    assert idle["instruction"] is None
    assert idle["evidence"]["reason"] == "status_stale"


def test_unknown_environment_and_revision_are_rejected(client, clock):
    environment = make_ready_environment(client)
    device = register_device(client, "d")
    missing_env = initiate(client, "nope", "x", 1, [device])
    assert missing_env.status_code == 404
    assert missing_env.json()["error"]["code"] == "environment_not_found"

    future = initiate(client, environment["id"], "y", 2, [device])
    assert future.status_code == 409
    assert future.json()["error"]["code"] == "invalid_source_revision"


def test_rollout_does_not_change_the_environment_or_plans(client, clock):
    environment = make_ready_environment(client)
    device = register_device(client, "d")
    register_group(client, "pool", 1, [device, _standby(client, clock)])
    report_status(client, device, clock, 1, True)
    before = client.get(f"/environments/{environment['id']}").json()
    initiate(client, environment["id"], "r1", 1, [device])
    after = client.get(f"/environments/{environment['id']}").json()
    assert before == after

    # Applying a plan still behaves exactly as before.
    publish(client, "tool", 1)
    next_plan = plan(client, environment["id"], [("app", 1, 1), ("tool", 1, 1)])
    assert next_plan.status_code == 201
    assert apply_plan(client, environment["id"], next_plan.json()["id"]).status_code == 200
