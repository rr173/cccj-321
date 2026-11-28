from __future__ import annotations

from datetime import datetime, timedelta, timezone

import pytest
from fastapi.testclient import TestClient

from pluginhub.api import create_app
from pluginhub.db import Clock

pytest_plugins = ["rollout_fixtures"]


class FakeClock(Clock):
    """Deterministic clock shared by the app and the test code."""

    def __init__(self, start: str = "2026-01-01T00:00:00+00:00") -> None:
        self.current = datetime.fromisoformat(start).astimezone(timezone.utc)

    def now(self) -> str:
        return self.current.isoformat(timespec="microseconds")

    def instant(self) -> str:
        return self.now()

    def advance(self, seconds: float) -> str:
        self.current = self.current + timedelta(seconds=seconds)
        return self.now()


@pytest.fixture()
def clock() -> FakeClock:
    return FakeClock()


@pytest.fixture()
def app(tmp_path, clock):
    return create_app(
        str(tmp_path / "hub.sqlite3"),
        clock=clock,
        status_ttl_seconds=30,
        package_dir=str(tmp_path / "packages"),
        # Tests inspect storage immediately after simulated crashes, so no
        # age grace period is needed.
        max_tmp_age_seconds=0,
    )


@pytest.fixture()
def client(app):
    with TestClient(app) as test_client:
        yield test_client


@pytest.fixture()
def package_dir(tmp_path):
    return tmp_path / "packages"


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
