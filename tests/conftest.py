from __future__ import annotations

import pytest
from fastapi.testclient import TestClient

from pluginhub.api import create_app


@pytest.fixture()
def client(tmp_path):
    app = create_app(str(tmp_path / "hub.sqlite3"))
    with TestClient(app) as test_client:
        yield test_client


def publish(client, name, version, deps=()):
    response = client.post(
        "/plugins",
        json={
            "name": name,
            "version": version,
            "dependencies": [
                {"name": d[0], "min_version": d[1], "max_version": d[2]}
                for d in deps
            ],
        },
    )
    assert response.status_code == 201, response.text
    return response.json()


def make_env(client, name="env"):
    response = client.post("/environments", json={"name": name})
    assert response.status_code == 201, response.text
    return response.json()


def plan(client, env_id, roots):
    response = client.post(
        f"/environments/{env_id}/plans",
        json={
            "roots": [
                {"name": r[0], "min_version": r[1], "max_version": r[2]}
                for r in roots
            ]
        },
    )
    return response


def apply_plan(client, env_id, plan_id):
    return client.post(f"/environments/{env_id}/plans/{plan_id}/apply")


def manifest_dict(env):
    return {item["name"]: item["version"] for item in env["manifest"]}
