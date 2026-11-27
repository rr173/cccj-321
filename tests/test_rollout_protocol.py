"""Protocol edge cases: bad input, unknown ids, and report validation."""

from __future__ import annotations

from rollout_fixtures import make_ready_environment, register_device, report_status


def test_unknown_device_and_group_are_not_found(client):
    assert client.get("/devices/nope").status_code == 404
    assert client.post("/devices/nope/poll").status_code == 404
    assert client.get("/service-groups/nope").status_code == 404
    assert client.get("/rollouts/nope").status_code == 404


def test_duplicate_registration_is_rejected(client):
    register_device(client, "same")
    second = client.post("/devices", json={"name": "same"})
    assert second.status_code == 409
    assert second.json()["error"]["code"] == "device_exists"
    assert client.post("/service-groups", json={"name": "g", "min_online": 1}).status_code == 201
    assert client.post("/service-groups", json={"name": "g", "min_online": 1}).status_code == 409


def test_status_report_validation(client, clock):
    device = register_device(client, "d")
    bad_seq = client.post(
        f"/devices/{device['id']}/status",
        json={"seq": -1, "sample_time": clock.instant(), "serviceable": True},
    )
    assert bad_seq.status_code == 422

    future = client.post(
        f"/devices/{device['id']}/status",
        json={
            "seq": 1,
            "sample_time": "2026-02-01T00:00:00+00:00",
            "serviceable": True,
        },
    )
    assert future.status_code == 422
    assert future.json()["error"]["code"] == "future_sample_time"

    malformed = client.post(
        f"/devices/{device['id']}/status",
        json={"seq": 1, "sample_time": "not-a-time", "serviceable": True},
    )
    assert malformed.status_code == 422

    # A naive timestamp is interpreted as UTC rather than rejected.
    accepted = client.post(
        f"/devices/{device['id']}/status",
        json={"seq": 1, "sample_time": "2026-01-01T00:00:00", "serviceable": True},
    )
    assert accepted.status_code == 200
    assert accepted.json()["accepted"] is True


def test_result_status_vocabulary(client, clock):
    environment = make_ready_environment(client)
    device = register_device(client, "d")
    reserve = register_device(client, "r")
    for name, dev in (("pool", device), ("reserve-group", reserve)):
        client.post("/service-groups", json={"name": name, "min_online": 1})
        group = client.get("/service-groups").json()["service_groups"][-1]
        client.post(
            f"/service-groups/{group['id']}/members",
            json={"device_id": dev["id"]},
        )
        report_status(client, dev, clock, 1, True)
        if name == "pool":
            client.post(
                f"/service-groups/{group['id']}/members",
                json={"device_id": reserve["id"]},
            )
    client.post(
        f"/environments/{environment['id']}/rollouts",
        json={"request_id": "r", "revision": 1, "device_ids": [device["id"]]},
    )
    work = client.post(f"/devices/{device['id']}/poll").json()["instruction"]

    bad = client.post(
        f"/devices/{device['id']}/authorizations/"
        f"{work['authorization_id']}/result",
        json={"status": "maybe"},
    )
    assert bad.status_code == 422
    assert bad.json()["error"]["code"] == "invalid_result_status"

    alias = client.post(
        f"/devices/{device['id']}/authorizations/"
        f"{work['authorization_id']}/result",
        json={"status": "SUCCESS", "detail": {"note": "ok"}},
    )
    assert alias.status_code == 200
    assert alias.json()["authorization"]["status"] == "succeeded"
    assert alias.json()["authorization"]["result"] == {"note": "ok"}
