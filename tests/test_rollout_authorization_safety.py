"""Authorisation safety: the capacity invariant's hard edge.

Once a device *may have* received an execution authorisation, nothing may
make it count as capacity again or hand it another authorisation until the
device confirms the old one is over AND a status sample collected after that
confirmation has been accepted.
"""

from __future__ import annotations

from conftest import publish, plan, apply_plan
from rollout_fixtures import (
    initiate,
    make_ready_environment,
    poll,
    register_device,
    register_group,
    report_result,
    report_status,
)


def _rollout_with(client, clock, devices, request_id="r", min_online=1):
    environment = make_ready_environment(client)
    # One extra online device per group keeps a lone participant authorisable.
    for index, device in enumerate(devices):
        register_group(client, f"g{index}", min_online, [device])
    for device in devices:
        report_status(client, device, clock, 1, True)
    rollout = initiate(client, environment["id"], request_id, 1, devices).json()
    return environment, rollout


def test_authorization_not_reissued_and_device_never_recounted(client, clock):
    environment = make_ready_environment(client)
    a = register_device(client, "a")
    b = register_device(client, "b")
    register_group(client, "g", 1, [a, b])
    report_status(client, a, clock, 1, True)
    report_status(client, b, clock, 1, True)
    # b is the reserve that keeps the group at its minimum while a is out.
    group = client.get("/service-groups").json()["service_groups"][0]
    rollout = initiate(client, environment["id"], "r", 1, [a]).json()

    first = poll(client, a)["instruction"]
    assert first is not None and first["redelivery"] is False

    # Repeated polls while the device may be executing redeliver the *same*
    # authorisation, never mint a second one.
    for _ in range(3):
        again = poll(client, a)["instruction"]
        assert again["authorization_id"] == first["authorization_id"]
        assert again["redelivery"] is True

    detail = client.get(f"/rollouts/{rollout['id']}/devices/{a['id']}").json()
    assert detail["status"] == "possibly_executing"
    assert client.get(f"/devices/{a['id']}").json()["can_count_online"] is False

    # A fresh *looking* status report cannot launder the outstanding
    # authorisation back into capacity.
    clock.advance(5)
    report_status(client, a, clock, 2, True)
    assert client.get(f"/devices/{a['id']}").json()["can_count_online"] is False
    assert client.get("/service-groups").json()["service_groups"][0][
        "online_members"
    ] == [b["id"]]

    # Confirming completion does not immediately restore capacity either.
    report_result(client, a, first["authorization_id"], "succeeded")
    assert client.get(f"/devices/{a['id']}").json()["can_count_online"] is False
    idle = poll(client, a)
    assert idle["instruction"] is None
    assert idle["reason"] == "not_pending"

    # Only a status sample taken after the terminal result counts.
    clock.advance(5)
    report_status(client, a, clock, 3, True)
    assert client.get(f"/devices/{a['id']}").json()["can_count_online"] is True


def test_status_sampled_before_terminal_never_restores_capacity(client, clock):
    environment = make_ready_environment(client)
    device = register_device(client, "late")
    reserve = register_device(client, "reserve")
    register_group(client, "g", 1, [device, reserve])
    report_status(client, device, clock, 1, True)
    report_status(client, reserve, clock, 1, True)
    initiate(client, environment["id"], "r", 1, [device])

    work = poll(client, device)["instruction"]
    # A sample is collected while the task is running, *before* the device
    # reports the result, and is delivered only afterwards.
    clock.advance(3)
    early_sample = clock.instant()
    clock.advance(2)
    report_result(client, device, work["authorization_id"], "failed")
    report_status(client, device, clock, 2, True, early_sample)

    assert client.get(f"/devices/{device['id']}").json()["can_count_online"] is False
    clock.advance(1)
    report_status(client, device, clock, 3, True, clock.instant())
    assert client.get(f"/devices/{device['id']}").json()["can_count_online"] is True


def test_conflicting_or_duplicate_results_do_not_reopen_authorization(client, clock):
    environment = make_ready_environment(client)
    device = register_device(client, "d")
    reserve = register_device(client, "r")
    register_group(client, "g", 1, [device, reserve])
    report_status(client, device, clock, 1, True)
    report_status(client, reserve, clock, 1, True)
    initiate(client, environment["id"], "r", 1, [device])
    work = poll(client, device)["instruction"]

    first = report_result(client, device, work["authorization_id"], "succeeded")
    assert first["duplicate"] is False
    replay = report_result(client, device, work["authorization_id"], "succeeded")
    assert replay["duplicate"] is True

    conflicting = client.post(
        f"/devices/{device['id']}/authorizations/"
        f"{work['authorization_id']}/result",
        json={"status": "failed"},
    )
    assert conflicting.status_code == 409
    assert conflicting.json()["error"]["code"] == "authorization_already_resolved"

    # A late result for an authorisation that was never handed to this device
    # is rejected outright.
    unknown = client.post(
        f"/devices/{reserve['id']}/authorizations/deadbeef/result",
        json={"status": "succeeded"},
    )
    assert unknown.status_code == 404


def test_authorization_survives_restart_and_still_blocks_a_second_one(
    client, clock, app, tmp_path
):
    from fastapi.testclient import TestClient
    from pluginhub.api import create_app

    environment = make_ready_environment(client)
    device = register_device(client, "d")
    reserve = register_device(client, "r")
    register_group(client, "g", 1, [device, reserve])
    report_status(client, device, clock, 1, True)
    report_status(client, reserve, clock, 1, True)
    initiate(client, environment["id"], "r", 1, [device])
    work = poll(client, device)["instruction"]

    clock.advance(10)
    # A brand-new application object over the same database: a process restart.
    restarted = TestClient(create_app(app.state.hub.db_path, clock=clock))
    with restarted:
        replay = restarted.post(f"/devices/{device['id']}/poll").json()
        assert replay["instruction"]["authorization_id"] == work["authorization_id"]
        assert restarted.get(f"/devices/{device['id']}").json()[
            "can_count_online"
        ] is False
        # The restarted process honours the old confirmation and refuses to
        # grant a second live authorisation.
        done = restarted.post(
            f"/devices/{device['id']}/authorizations/"
            f"{work['authorization_id']}/result",
            json={"status": "succeeded"},
        )
        assert done.status_code == 200
        assert restarted.post(f"/devices/{device['id']}/poll").json()["instruction"] is None
