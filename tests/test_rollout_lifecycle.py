"""Cancellation, supersession, targeting and retry semantics."""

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


def _setup(client, clock, names):
    environment = make_ready_environment(client)
    devices = [register_device(client, name) for name in names]
    # A reserve that serves every group but is never part of a rollout, so a
    # participant can be taken down without the group starving.
    reserve = register_device(client, "reserve")
    report_status(client, reserve, clock, 1, True)
    for index, device in enumerate(devices):
        register_group(client, f"g{index}", 1, [device, reserve])
        report_status(client, device, clock, 1, True)
    return environment, devices


def test_cancel_stops_only_unauthorised_work(client, clock):
    environment, (idle, busy) = _setup(client, clock, ["idle", "busy"])
    rollout = initiate(
        client, environment["id"], "r", 1, [idle, busy]
    ).json()

    work = poll(client, busy)["instruction"]
    assert work is not None
    # idle has not polled yet, so its work is still unauthorised.

    cancelled = client.post(f"/rollouts/{rollout['id']}/cancel").json()
    assert cancelled["status"] == "cancelled"
    assert cancelled["device_counts"]["cancelled"] == 1
    assert cancelled["device_counts"]["possibly_executing"] == 1

    assert poll(client, idle)["instruction"] is None
    assert poll(client, idle)["reason"] == "no_target"
    # The issued authorisation is still redelivered and must be reconciled.
    assert poll(client, busy)["instruction"]["authorization_id"] == work[
        "authorization_id"
    ]
    client.post(
        f"/devices/{busy['id']}/authorizations/"
        f"{work['authorization_id']}/result",
        json={"status": "failed", "detail": {"error": "boom"}},
    )
    detail = client.get(
        f"/rollouts/{rollout['id']}/devices/{busy['id']}"
    ).json()
    assert detail["status"] == "failed"
    assert detail["authorization"]["result"] == {"error": "boom"}


def test_cancel_does_not_revive_old_target_or_rollback_environment(client, clock):
    environment, (device,) = _setup(client, clock, ["d"])
    first = initiate(client, environment["id"], "r1", 1, [device]).json()
    client.post(f"/rollouts/{first['id']}/cancel")
    # Cancelling the only target leaves the device with no target, not the
    # previous one back.
    assert poll(client, device)["reason"] == "no_target"
    live = client.get(f"/environments/{environment['id']}").json()
    assert live["revision"] == 1
    # Re-issuing the same request_id returns the cancelled rollout unchanged
    # rather than reviving it.
    replay = initiate(client, environment["id"], "r1", 1, [device])
    assert replay.status_code == 200
    assert replay.json()["id"] == first["id"]
    assert replay.json()["status"] == "cancelled"


def test_new_rollout_supersedes_pending_but_not_inflight(client, clock):
    environment, (device,) = _setup(client, clock, ["d"])
    first = initiate(client, environment["id"], "r1", 1, [device]).json()

    # The second rollout targets the same device while the first is pending.
    second = initiate(client, environment["id"], "r2", 1, [device]).json()
    assert second["initiated_seq"] > first["initiated_seq"]
    assert (
        client.get(f"/rollouts/{first['id']}/devices/{device['id']}").json()["status"]
        == "superseded"
    )

    work = poll(client, device)["instruction"]
    assert work["rollout_id"] == second["id"]

    # Now a third rollout arrives while second's work may be executing: the
    # device's new target is the third, but its outstanding authorisation for
    # the second is still redelivered until confirmed.
    third = initiate(client, environment["id"], "r3", 1, [device]).json()
    replay = poll(client, device)["instruction"]
    assert replay["authorization_id"] == work["authorization_id"]
    assert replay["rollout_id"] == second["id"]
    assert (
        client.get(f"/rollouts/{second['id']}/devices/{device['id']}").json()["status"]
        == "possibly_executing"
    )

    report_result(client, device, work["authorization_id"], "not_executed")
    # Confirmation alone is not enough: a status sample collected after the
    # terminal result is required before the device may take new work.
    clock.advance(1)
    report_status(client, device, clock, 2, True)
    next_work = poll(client, device)["instruction"]
    assert next_work["rollout_id"] == third["id"]
    assert next_work["authorization_id"] != work["authorization_id"]
    # The superseded second rollout is terminal "not_executed", not success.
    assert (
        client.get(f"/rollouts/{second['id']}/devices/{device['id']}").json()["status"]
        == "not_executed"
    )


def test_retry_same_request_is_idempotent_and_failed_needs_new_request(client, clock):
    environment, (device,) = _setup(client, clock, ["d"])
    first = initiate(client, environment["id"], "req-1", 1, [device])
    assert first.status_code == 201
    replay = initiate(client, environment["id"], "req-1", 1, [device])
    assert replay.status_code == 200
    assert replay.json()["id"] == first.json()["id"]
    assert len(
        client.get(f"/environments/{environment['id']}/rollouts").json()["rollouts"]
    ) == 1

    # Reusing a request_id for a different request is a conflict.
    clash = initiate(client, environment["id"], "req-1", 1, [])
    assert clash.status_code == 422  # empty list rejected before idempotency

    work = poll(client, device)["instruction"]
    client.post(
        f"/devices/{device['id']}/authorizations/"
        f"{work['authorization_id']}/result",
        json={"status": "failed"},
    )
    # The device is terminal-failed; it needs a status sample after that and a
    # *new* request to be sent again.
    clock.advance(1)
    report_status(client, device, clock, 2, True)
    again = initiate(client, environment["id"], "req-2", 1, [device])
    assert again.status_code == 201
    assert again.json()["id"] != first.json()["id"]
    new_work = poll(client, device)["instruction"]
    assert new_work["rollout_id"] == again.json()["id"]


def test_old_result_cannot_report_success_for_a_new_target(client, clock):
    environment, (device,) = _setup(client, clock, ["d"])
    first = initiate(client, environment["id"], "r1", 1, [device]).json()
    old_work = poll(client, device)["instruction"]
    # A new rollout arrives and supersedes the old pending row *after* the
    # authorisation was issued; the old authorisation still reports to itself.
    second = initiate(client, environment["id"], "r2", 1, [device]).json()

    client.post(
        f"/devices/{device['id']}/authorizations/"
        f"{old_work['authorization_id']}/result",
        json={"status": "succeeded"},
    )
    old_detail = client.get(
        f"/rollouts/{first['id']}/devices/{device['id']}"
    ).json()
    assert old_detail["status"] == "succeeded"
    new_detail = client.get(
        f"/rollouts/{second['id']}/devices/{device['id']}"
    ).json()
    # The new target is still pending; the old result did not mark it done.
    assert new_detail["status"] == "pending"

    # A late success sent against the old authorisation cannot make the new
    # rollout succeed.
    late = client.post(
        f"/devices/{device['id']}/authorizations/"
        f"{old_work['authorization_id']}/result",
        json={"status": "succeeded"},
    )
    assert late.status_code == 200
    assert late.json()["duplicate"] is True
    assert (
        client.get(f"/rollouts/{second['id']}/devices/{device['id']}").json()["status"]
        == "pending"
    )


def test_superseded_device_still_counts_as_capacity_while_pending(client, clock):
    environment, (device,) = _setup(client, clock, ["d"])

    initiate(client, environment["id"], "r1", 1, [device])
    clock.advance(1)
    report_status(client, device, clock, 2, True)
    # No work handed out yet: the device is still safely online capacity even
    # though its first pending row will be superseded by the next rollout.
    assert client.get(f"/devices/{device['id']}").json()["can_count_online"] is True
