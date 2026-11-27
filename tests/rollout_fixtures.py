"""Builders for the capacity-gated rollout suite.

The ``clock``/``client``/``app`` fixtures live in the root ``conftest.py`` so
the app under test is wired to the controllable clock.
"""

from __future__ import annotations

from conftest import apply_plan, make_env, plan, publish


# -- small builders -------------------------------------------------------


def make_ready_environment(client, name="env"):
    """Create an environment whose revision 1 holds ``app 1 + lib 2``."""
    publish(client, "app", 1, [("lib", 1, None)])
    publish(client, "lib", 1)
    publish(client, "lib", 2)
    environment = make_env(client, name)
    planned = plan(client, environment["id"], [("app", 1, 1)]).json()
    assert planned["manifest"] == [
        {"name": "app", "version": 1},
        {"name": "lib", "version": 2},
    ]
    applied = apply_plan(client, environment["id"], planned["id"])
    assert applied.status_code == 200, applied.text
    return applied.json()


def register_device(client, name):
    response = client.post("/devices", json={"name": name})
    assert response.status_code == 201, response.text
    return response.json()


def register_group(client, name, min_online, devices=()):
    response = client.post(
        "/service-groups", json={"name": name, "min_online": min_online}
    )
    assert response.status_code == 201, response.text
    group = response.json()
    for device in devices:
        added = client.post(
            f"/service-groups/{group['id']}/members",
            json={"device_id": device["id"]},
        )
        assert added.status_code == 200, added.text
    return group


def report_status(client, device, clock, seq, serviceable=True, sample_time=None):
    body = {
        "seq": seq,
        "sample_time": clock.instant() if sample_time is None else sample_time,
        "serviceable": serviceable,
    }
    response = client.post(f"/devices/{device['id']}/status", json=body)
    assert response.status_code == 200, response.text
    return response.json()


def initiate(client, env_id, request_id, revision, devices):
    return client.post(
        f"/environments/{env_id}/rollouts",
        json={
            "request_id": request_id,
            "revision": revision,
            "device_ids": [d["id"] for d in devices],
        },
    )


def poll(client, device):
    response = client.post(f"/devices/{device['id']}/poll")
    assert response.status_code == 200, response.text
    return response.json()


def report_result(client, device, authorization_id, status, detail=None):
    response = client.post(
        f"/devices/{device['id']}/authorizations/{authorization_id}/result",
        json={"status": status, "detail": detail},
    )
    assert response.status_code == 200, response.text
    return response.json()
