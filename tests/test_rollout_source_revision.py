"""Review-time source-revision edge cases."""

from __future__ import annotations

from conftest import apply_plan, manifest_dict, plan, publish

from rollout_fixtures import (
    initiate,
    make_ready_environment,
    poll,
    register_device,
    register_group,
    report_status,
)


def test_restored_revision_can_be_a_rollout_source(client, clock):
    environment = make_ready_environment(client)
    # Move to a newer revision, then restore revision 1.
    publish(client, "app", 2, [("lib", 3, 3)])
    publish(client, "lib", 3)
    upgraded = plan(client, environment["id"], [("app", 2, 2)])
    assert upgraded.status_code == 201, upgraded.text
    applied = apply_plan(client, environment["id"], upgraded.json()["id"])
    assert applied.status_code == 200
    assert manifest_dict(applied.json()) == {"app": 2, "lib": 3}

    restored = client.post(
        f"/environments/{environment['id']}/restore", json={"revision": 1}
    )
    assert restored.status_code == 200, restored.text
    assert manifest_dict(restored.json()) == {"app": 1, "lib": 2}

    device = register_device(client, "d")
    reserve = register_device(client, "r")
    register_group(client, "g", 1, [device, reserve])
    report_status(client, device, clock, 1, True)
    report_status(client, reserve, clock, 1, True)
    rollout = initiate(client, environment["id"], "r", 1, [device]).json()
    work = poll(client, device)["instruction"]
    assert work["manifest"] == [
        {"name": "app", "version": 1},
        {"name": "lib", "version": 2},
    ]


def test_revision_zero_is_a_valid_but_empty_source(client, clock):
    environment = make_ready_environment(client)
    device = register_device(client, "d")
    reserve = register_device(client, "r")
    register_group(client, "g", 1, [device, reserve])
    report_status(client, device, clock, 1, True)
    report_status(client, reserve, clock, 1, True)
    rollout = initiate(client, environment["id"], "r", 0, [device]).json()
    assert rollout["manifest"] == []
    work = poll(client, device)["instruction"]
    assert work["manifest"] == []
