"""Concurrent polls, capacity floors and connectivity loss."""

from __future__ import annotations

import threading

from rollout_fixtures import (
    initiate,
    make_ready_environment,
    poll,
    register_device,
    register_group,
    report_status,
)


def _online(client, clock, name, groups, seq=1):
    device = register_device(client, name)
    report_status(client, device, clock, seq, True)
    for group in groups:
        client.post(
            f"/service-groups/{group['id']}/members",
            json={"device_id": device["id"]},
        )
    return device


def test_concurrent_polls_respect_the_group_floor(client, clock):
    """Many devices race to poll; the last one can never take a polled peer
    below the group's minimum while it is possibly executing."""
    environment = make_ready_environment(client)
    group = register_group(client, "pool", 2)
    devices = [_online(client, clock, f"d{i}", [group]) for i in range(6)]
    rollout = initiate(
        client, environment["id"], "r", 1, devices
    ).json()

    barrier = threading.Barrier(len(devices))
    results = {}

    def worker(device):
        barrier.wait()
        results[device["id"]] = poll(client, device)

    threads = [threading.Thread(target=worker, args=(d,)) for d in devices]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()

    granted = [r for r in results.values() if r["instruction"] is not None]
    # Capacity is 6 and the floor is 2: authorising four leaves exactly the
    # two members the floor requires; the fifth poll would take that below 2.
    assert len(granted) == 4

    # No device got two authorisations, and the group still meets its floor.
    authorizations = set()
    for result in results.values():
        if result["instruction"] is not None:
            auth_id = result["instruction"]["authorization_id"]
            assert auth_id not in authorizations
            authorizations.add(auth_id)

    view = client.get(f"/rollouts/{rollout['id']}").json()
    assert view["device_counts"]["possibly_executing"] == len(granted)
    assert (
        view["device_counts"]["possibly_executing"] + view["device_counts"]["pending"]
        == len(devices)
    )
    group_view = client.get(f"/service-groups/{group['id']}").json()
    assert len(group_view["online_members"]) == len(devices) - len(granted)
    assert len(group_view["online_members"]) >= 2


def test_lost_device_does_not_block_rollouts_with_remaining_headroom(client, clock):
    environment = make_ready_environment(client)
    group = register_group(client, "pool", 1)
    a = _online(client, clock, "a", [group])
    b = _online(client, clock, "b", [group])
    c = _online(client, clock, "c", [group])
    initiate(client, environment["id"], "r", 1, [a, b, c])

    # A takes work and then silently disconnects (never reports).
    assert poll(client, a)["instruction"] is not None
    # B and C can still be served: 3 - 1 = 2 >= 1 after taking B down.
    assert poll(client, b)["instruction"] is not None
    # C? Taking C down leaves B+? B is possibly executing, A out -> 0 other
    # online, below minimum 1, so C is correctly held back.
    assert poll(client, c)["instruction"] is None
    assert poll(client, c)["reason"] == "capacity_guard"


def test_device_serving_multiple_groups_must_leave_each_group_above_its_floor(
    client, clock
):
    environment = make_ready_environment(client)
    strict = register_group(client, "strict", 2)
    loose = register_group(client, "loose", 1)
    shared = _online(client, clock, "shared", [strict, loose])
    _online(client, clock, "strict-only", [strict])
    _online(client, clock, "loose-only", [loose])
    initiate(client, environment["id"], "r", 1, [shared])

    # Taking 'shared' down leaves strict with 1 < 2, so it is not authorised.
    idle = poll(client, shared)
    assert idle["instruction"] is None
    assert idle["reason"] == "capacity_guard"
    assert {s["group"] for s in idle["group_shortfalls"]} == {"strict"}

    # Once a second strict-only device is online, the floor still holds
    # without 'shared' and the authorisation is granted.
    extra = _online(client, clock, "strict-2", [strict])
    work = poll(client, shared)
    assert work["instruction"] is not None


def test_off_rollout_devices_contribute_but_never_receive_work(client, clock):
    environment = make_ready_environment(client)
    group = register_group(client, "pool", 2)
    participant = _online(client, clock, "participant", [group])
    bystander = _online(client, clock, "bystander", [group])
    onlooker = _online(client, clock, "onlooker", [group])
    initiate(client, environment["id"], "r", 1, [participant])

    # Taking participant down leaves 2 bystanders, exactly the minimum.
    assert poll(client, participant)["instruction"] is not None
    for device in (bystander, onlooker):
        idle = poll(client, device)
        assert idle["instruction"] is None
        assert idle["reason"] == "no_target"
        assert client.get(f"/devices/{device['id']}").json()["can_count_online"] is True
