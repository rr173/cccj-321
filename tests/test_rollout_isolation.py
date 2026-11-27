"""Focused edge cases: exact-instant blindness, environment isolation."""

from __future__ import annotations

from rollout_fixtures import (
    initiate,
    make_ready_environment,
    poll,
    register_device,
    register_group,
    report_result,
    report_status,
)


def test_sample_at_the_exact_terminal_instant_is_not_after_it(client, clock):
    environment = make_ready_environment(client)
    device = register_device(client, "edge")
    reserve = register_device(client, "reserve")
    register_group(client, "g", 1, [device, reserve])
    report_status(client, device, clock, 1, True)
    report_status(client, reserve, clock, 1, True)
    initiate(client, environment["id"], "r", 1, [device])

    work = poll(client, device)["instruction"]
    report_result(client, device, work["authorization_id"], "not_executed")
    # Same instant as the confirmation: strictly-after is required, so this
    # does not restore capacity.
    report_status(client, device, clock, 2, True, clock.instant())
    assert client.get(f"/devices/{device['id']}").json()["can_count_online"] is False
    clock.advance(1)
    report_status(client, device, clock, 3, True)
    assert client.get(f"/devices/{device['id']}").json()["can_count_online"] is True


def test_rollouts_in_two_environments_do_not_share_authorisations(client, clock):
    from conftest import apply_plan, make_env, plan, publish

    first = make_ready_environment(client)
    publish(client, "app2", 1)
    environment = make_env(client, "e2")
    planned = plan(client, environment["id"], [("app2", 1, 1)]).json()
    assert planned["manifest"] == [{"name": "app2", "version": 1}]
    assert apply_plan(client, environment["id"], planned["id"]).status_code == 200
    second = client.get(f"/environments/{environment['id']}").json()
    device = register_device(client, "d")
    reserve = register_device(client, "r")
    register_group(client, "g", 1, [device, reserve])
    report_status(client, device, clock, 1, True)
    report_status(client, reserve, clock, 1, True)

    one = initiate(client, first["id"], "r1", 1, [device]).json()
    work = poll(client, device)["instruction"]
    assert work["rollout_id"] == one["id"]
    # The same device is targeted by a second environment's later rollout while
    # the first authorisation is outstanding; the obligation still goes first.
    two = initiate(client, second["id"], "r2", 1, [device]).json()
    replay = poll(client, device)["instruction"]
    assert replay["authorization_id"] == work["authorization_id"]
    assert replay["rollout_id"] == one["id"]

    report_result(client, device, work["authorization_id"], "succeeded")
    clock.advance(1)
    report_status(client, device, clock, 2, True)
    nxt = poll(client, device)["instruction"]
    assert nxt["rollout_id"] == two["id"]
    # The two rollouts pin their own environments' revisions independently.
    assert (
        client.get(f"/rollouts/{one['id']}").json()["environment_id"]
        == first["id"]
    )
    assert (
        client.get(f"/rollouts/{two['id']}").json()["environment_id"]
        == second["id"]
    )


def test_duplicate_device_in_initiation_request_is_rejected(client, clock):
    environment = make_ready_environment(client)
    device = register_device(client, "d")
    response = client.post(
        f"/environments/{environment['id']}/rollouts",
        json={"request_id": "r", "revision": 1, "device_ids": [device["id"], device["id"]]},
    )
    assert response.status_code == 422
    assert response.json()["error"]["code"] == "invalid_devices"


def test_target_is_most_recent_unsuperseded_rollout(client, clock):
    environment = make_ready_environment(client)
    device = register_device(client, "d")
    reserve = register_device(client, "r")
    register_group(client, "g", 1, [device, reserve])
    report_status(client, device, clock, 1, True)
    report_status(client, reserve, clock, 1, True)

    older = initiate(client, environment["id"], "r1", 1, [device]).json()
    newer = initiate(client, environment["id"], "r2", 1, [device]).json()
    assert client.get(f"/devices/{device['id']}").json()["target_rollout_id"] == newer["id"]
    assert (
        client.get(f"/rollouts/{older['id']}/devices/{device['id']}").json()["status"]
        == "superseded"
    )

    work = poll(client, device)["instruction"]
    assert work["rollout_id"] == newer["id"]


def test_failed_rollout_report_is_visible_per_device(client, clock):
    environment = make_ready_environment(client)
    device = register_device(client, "d")
    reserve = register_device(client, "r")
    register_group(client, "g", 1, [device, reserve])
    report_status(client, device, clock, 1, True)
    report_status(client, reserve, clock, 1, True)
    rollout = initiate(client, environment["id"], "r", 1, [device]).json()
    work = poll(client, device)["instruction"]
    report_result(
        client, device, work["authorization_id"], "failed", {"stderr": "oops"}
    )
    view = client.get(f"/devices/{device['id']}/rollouts").json()
    row = next(r for r in view["rollouts"] if r["rollout_id"] == rollout["id"])
    assert row["device_status"] == "failed"
    assert row["authorization"]["result"] == {"stderr": "oops"}
    assert row["is_current_target"] is True
