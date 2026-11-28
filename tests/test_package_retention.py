"""Retention rules, reclamation eligibility and the rollout delivery guard."""

from __future__ import annotations

from conftest import apply_plan, make_env, manifest_dict, plan, publish
from package_fixtures import (
    count_blob_files,
    digest_of,
    download_package,
    package_payload,
    reclaim,
    upload_package,
    withdraw,
)
from rollout_fixtures import (
    initiate,
    poll,
    register_device,
    register_group,
    report_result,
    report_status,
)


def _publish_app_with_package(client, version: int, *, seed: int, size: int = 8192):
    publish(client, "app", version)
    data = package_payload(seed, size)
    response = upload_package(client, "app", version, data)
    assert response.status_code == 201, response.text
    return data


def _apply_manifest(client, env_id, roots):
    planned = plan(client, env_id, roots)
    assert planned.status_code == 201, planned.text
    applied = apply_plan(client, env_id, planned.json()["id"])
    assert applied.status_code == 200, applied.text
    return applied.json()


def test_reclaim_blocked_while_any_binding_is_not_withdrawn(client, package_dir):
    data = _publish_app_with_package(client, 1, seed=1)
    publish(client, "app", 2)
    upload_package(client, "app", 2, data)  # same blob, two bindings

    # Nothing withdrawn: blocked, bytes stay.
    response = reclaim(client, digest_of(data))
    assert response.status_code == 409
    blockers = response.json()["error"]["details"]["blockers"]
    reasons = {b["reason"] for b in blockers}
    assert "bound_version_not_withdrawn" in reasons

    withdraw(client, "app", 1)
    response = reclaim(client, digest_of(data))
    assert response.status_code == 409
    blockers = response.json()["error"]["details"]["blockers"]
    assert blockers[0]["reason"] == "bound_version_not_withdrawn"
    assert blockers[0]["versions"] == [{"name": "app", "version": 2}]
    assert count_blob_files(package_dir) == 1


def test_withdrawn_metadata_and_binding_identity_survive_reclaim(client, package_dir):
    data = _publish_app_with_package(client, 1, seed=2)
    digest = digest_of(data)
    withdraw(client, "app", 1, reason="superseded")

    response = reclaim(client, digest, reason="housekeeping")
    assert response.status_code == 200
    view = response.json()
    assert view["status"] == "reclaimed"
    assert view["reclaim_reason"] == "housekeeping"
    assert view["bindings"] == [{"name": "app", "version": 1}]

    # Version metadata and the package identity remain queryable.
    version = next(
        v for v in client.get("/plugins/app").json()["versions"] if v["version"] == 1
    )
    assert version["withdrawn"] is True
    assert version["package"]["sha256"] == digest
    assert version["package"]["status"] == "reclaimed"
    assert client.get(f"/packages/{digest}").json()["status"] == "reclaimed"

    # Bytes are gone and download is a clean 410.
    assert count_blob_files(package_dir) == 0
    response = download_package(client, "app", 1)
    assert response.status_code == 410
    assert response.json()["error"]["code"] == "package_reclaimed"
    assert response.json()["error"]["details"]["sha256"] == digest

    # Reclaim is idempotent.
    again = reclaim(client, digest)
    assert again.status_code == 200
    assert again.json()["status"] == "reclaimed"


def test_live_environment_manifest_keeps_bytes_even_when_withdrawn(
    client, package_dir
):
    data = _publish_app_with_package(client, 1, seed=3)
    digest = digest_of(data)
    env = make_env(client, "prod")
    _apply_manifest(client, env["id"], [("app", 1, 1)])
    assert manifest_dict(client.get(f"/environments/{env['id']}").json()) == {
        "app": 1
    }

    withdraw(client, "app", 1)
    response = reclaim(client, digest)
    assert response.status_code == 409
    reasons = {
        b["reason"] for b in response.json()["error"]["details"]["blockers"]
    }
    assert "package_in_use" in reasons
    assert count_blob_files(package_dir) == 1
    # The live environment keeps downloading its exact version.
    assert download_package(client, "app", 1).content == data

    # Once the environment moves off the version, the bytes can go.
    _publish_app_with_package(client, 2, seed=4)
    _apply_manifest(client, env["id"], [("app", 2, 2)])
    withdraw(client, "app", 2)
    # Blob of v2 is itself in use now, but v1's blob is free.
    response = reclaim(client, digest)
    assert response.status_code == 200
    assert response.json()["status"] == "reclaimed"


def test_history_revisions_and_old_plans_do_not_protect_bytes(client):
    data = _publish_app_with_package(client, 1, seed=5)
    digest = digest_of(data)
    env = make_env(client, "prod")
    _apply_manifest(client, env["id"], [("app", 1, 1)])
    _publish_app_with_package(client, 2, seed=6)
    _apply_manifest(client, env["id"], [("app", 2, 2)])

    history = client.get(f"/environments/{env['id']}/history").json()["revisions"]
    # Revision 1 (with app 1) is still on record as history...
    assert {"name": "app", "version": 1} in history[1]["manifest"]

    withdraw(client, "app", 1)
    # ...but history alone must not protect the bytes.
    response = reclaim(client, digest)
    assert response.status_code == 200
    assert response.json()["status"] == "reclaimed"


def test_pending_device_target_keeps_bytes_but_cancelled_target_does_not(
    client, clock, package_dir
):
    data = _publish_app_with_package(client, 1, seed=7)
    digest = digest_of(data)
    _publish_app_with_package(client, 2, seed=70)
    env = make_env(client, "prod")
    first = _apply_manifest(client, env["id"], [("app", 1, 1)])
    # The environment moves on, so app 1 is now only reachable via the pinned
    # historical revision — isolating target protection from live-manifest
    # protection.
    _apply_manifest(client, env["id"], [("app", 2, 2)])
    withdraw(client, "app", 1)

    device = register_device(client, "d")
    reserve = register_device(client, "r")
    register_group(client, "g", 1, [device, reserve])
    report_status(client, device, clock, 1, True)
    report_status(client, reserve, clock, 1, True)

    rollout = initiate(client, env["id"], "req-1", first["revision"], [device]).json()

    # A still-pending target protects the bytes.
    response = reclaim(client, digest)
    assert response.status_code == 409
    assert "package_in_use" in {
        b["reason"] for b in response.json()["error"]["details"]["blockers"]
    }

    # Cancelling releases the unauthorised need; no other use remains.
    cancelled = client.post(f"/rollouts/{rollout['id']}/cancel")
    assert cancelled.status_code == 200
    response = reclaim(client, digest)
    assert response.status_code == 200
    assert response.json()["status"] == "reclaimed"


def test_unsettled_authorization_keeps_bytes_after_cancel_and_supersession(
    client, clock
):
    data = _publish_app_with_package(client, 1, seed=8)
    digest = digest_of(data)
    _publish_app_with_package(client, 2, seed=80)
    env = make_env(client, "prod")
    first = _apply_manifest(client, env["id"], [("app", 1, 1)])
    _apply_manifest(client, env["id"], [("app", 2, 2)])

    device = register_device(client, "d")
    reserve = register_device(client, "r")
    register_group(client, "g", 1, [device, reserve])
    report_status(client, device, clock, 1, True)
    report_status(client, reserve, clock, 1, True)
    rollout = initiate(client, env["id"], "req-1", first["revision"], [device])
    assert rollout.status_code == 201
    instruction = poll(client, device)["instruction"]
    assert instruction is not None
    auth_id = instruction["authorization_id"]

    # Cancelling must not free an authorisation that may still execute.
    cancel = client.post(f"/rollouts/{rollout.json()['id']}/cancel")
    assert cancel.status_code == 200
    withdraw(client, "app", 1)

    response = reclaim(client, digest)
    assert response.status_code == 409
    assert "package_in_use" in {
        b["reason"] for b in response.json()["error"]["details"]["blockers"]
    }
    # The device can still fetch the package while its authorisation is live.
    assert download_package(client, "app", 1).content == data

    # A newer rollout targeting the same device also cannot dislodge the
    # outstanding authorisation's protection.
    report_status(client, device, clock, 2, True)
    newer = initiate(client, env["id"], "req-2", first["revision"], [device])
    assert newer.status_code == 201
    response = reclaim(client, digest)
    assert response.status_code == 409

    # Settling the authorisation leaves only the new pending target.
    settled = report_result(client, device, auth_id, "succeeded")
    assert settled["accepted"] is True
    response = reclaim(client, digest)
    assert response.status_code == 409

    # Cancelling that unauthorised pending work releases the final need.
    client.post(f"/rollouts/{newer.json()['id']}/cancel")
    response = reclaim(client, digest)
    assert response.status_code == 200
    assert response.json()["status"] == "reclaimed"


def test_settled_rollout_history_does_not_protect_bytes(client, clock):
    data = _publish_app_with_package(client, 1, seed=9)
    digest = digest_of(data)
    env = make_env(client, "prod")
    applied = _apply_manifest(client, env["id"], [("app", 1, 1)])

    device = register_device(client, "d")
    reserve = register_device(client, "r")
    register_group(client, "g", 1, [device, reserve])
    report_status(client, device, clock, 1, True)
    report_status(client, reserve, clock, 1, True)
    rollout = initiate(client, env["id"], "req-1", applied["revision"], [device])
    instruction = poll(client, device)["instruction"]
    report_result(client, device, instruction["authorization_id"], "succeeded")

    # Move the environment off the version so the live manifest no longer
    # protects it, then withdraw.  The settled rollout is mere history.
    _publish_app_with_package(client, 2, seed=10)
    _apply_manifest(client, env["id"], [("app", 2, 2)])
    withdraw(client, "app", 1)
    response = reclaim(client, digest)
    assert response.status_code == 200
    assert response.json()["status"] == "reclaimed"


def test_reclaim_candidates_list_only_eligible_blobs(client):
    data = _publish_app_with_package(client, 1, seed=11)
    publish(client, "app", 2)
    upload_package(client, "app", 2, data)
    candidates = client.get("/packages/reclaim-candidates").json()["packages"]
    assert candidates == []  # nothing withdrawn yet

    withdraw(client, "app", 1)
    candidates = client.get("/packages/reclaim-candidates").json()["packages"]
    assert candidates == []  # version 2 still binds it actively

    withdraw(client, "app", 2)
    candidates = client.get("/packages/reclaim-candidates").json()["packages"]
    assert [p["sha256"] for p in candidates] == [digest_of(data)]


def test_new_rollout_is_rejected_when_a_bound_package_is_reclaimed(
    client, clock, package_dir
):
    data = _publish_app_with_package(client, 1, seed=12)
    digest = digest_of(data)
    _publish_app_with_package(client, 2, seed=120)
    env = make_env(client, "prod")
    first = _apply_manifest(client, env["id"], [("app", 1, 1)])
    # Advance the live manifest to app 2, leaving app 1 only in history.
    _apply_manifest(client, env["id"], [("app", 2, 2)])
    assert manifest_dict(client.get(f"/environments/{env['id']}").json()) == {
        "app": 2
    }
    device = register_device(client, "d")

    withdraw(client, "app", 1)
    assert reclaim(client, digest).status_code == 200

    # Initiating from the historical revision that references app 1 must fail
    # atomically: no target row is registered.
    response = initiate(client, env["id"], "req-undeliverable", first["revision"], [device])
    assert response.status_code == 409
    error = response.json()["error"]
    assert error["code"] == "rollout_package_unavailable"
    assert error["details"]["unavailable_packages"] == [
        {"name": "app", "version": 1, "sha256": digest}
    ]
    # Nothing was created for the device.
    rollouts = client.get(f"/environments/{env['id']}/rollouts").json()["rollouts"]
    assert rollouts == []
    assert client.get(f"/devices/{device['id']}/rollouts").json()["rollouts"] == []

    # The same request after re-uploading the content is deliverable again.
    publish(client, "app", 3)
    upload_package(client, "app", 3, data)
    # app 3 now carries the same digest; the historical app 1 binding points
    # at the restored stored blob.
    assert client.get(f"/packages/{digest}").json()["status"] == "stored"
    response = initiate(client, env["id"], "req-undeliverable", first["revision"], [device])
    assert response.status_code == 201, response.text


def test_rollout_guard_ignores_metadata_only_versions(client, clock):
    publish(client, "app", 1)  # deliberately never bound
    env = make_env(client, "prod")
    applied = _apply_manifest(client, env["id"], [("app", 1, 1)])
    device = register_device(client, "d")
    report_status(client, device, clock, 1, True)
    response = initiate(client, env["id"], "req-meta", applied["revision"], [device])
    assert response.status_code == 201, response.text


def test_reupload_of_retired_content_restores_blob_and_availability(
    client, package_dir
):
    data_v1 = _publish_app_with_package(client, 1, seed=13)
    digest_v1 = digest_of(data_v1)
    withdraw(client, "app", 1)
    assert reclaim(client, digest_v1).status_code == 200
    assert download_package(client, "app", 1).status_code == 410

    # A brand-new release can bind the same retired content again.
    publish(client, "app", 2)
    response = upload_package(client, "app", 2, data_v1)
    assert response.status_code == 201, response.text
    blob = client.get(f"/packages/{digest_v1}").json()
    assert blob["status"] == "stored"
    assert {b["version"] for b in blob["bindings"]} == {1, 2}
    assert download_package(client, "app", 2).content == data_v1
    assert count_blob_files(package_dir) == 1


def test_orphan_blob_with_no_bindings_is_reclaimable(client, package_dir):
    # Defensive shape: a journaled blob whose binding rows are gone.
    service = client.app.state.hub.package_service
    data = _publish_app_with_package(client, 1, seed=14)
    digest = digest_of(data)
    import sqlite3

    conn = sqlite3.connect(service.db_path)
    conn.execute("DELETE FROM package_bindings")
    conn.commit()
    conn.close()

    candidates = client.get("/packages/reclaim-candidates").json()["packages"]
    assert [p["sha256"] for p in candidates] == [digest]
    view = service.reclaim(digest)
    assert view["status"] == "reclaimed"
    assert view["bindings"] == []
    assert not service.blob_path(digest).exists()
