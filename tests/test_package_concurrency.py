"""Concurrent upload / reclaim behaviour inside one process.

Multi-process safety over real uvicorn processes and a shared SQLite file +
package directory is exercised by ``scripts/verify_packages.py``; here the
same underlying serialisation (``BEGIN IMMEDIATE`` plus filesystem atomicity)
is stressed with threads, which is where races surface deterministically.
"""

from __future__ import annotations

import threading

from fastapi.testclient import TestClient

from conftest import publish
from package_fixtures import (
    digest_of,
    download_package,
    package_payload,
    reclaim,
    upload_package,
    withdraw,
)


def test_concurrent_identical_uploads_all_succeed_and_share_one_blob(
    client, package_dir
):
    publish(client, "app", 1)
    data = package_payload(31, 120_000)
    digest = digest_of(data)
    errors = []
    statuses = []
    barrier = threading.Barrier(6)

    def worker() -> None:
        try:
            barrier.wait()
            response = upload_package(
                TestClient(client.app), "app", 1, data
            )
            statuses.append(response.status_code)
        except Exception as exc:  # pragma: no cover - failure reporter
            errors.append(exc)

    threads = [threading.Thread(target=worker) for _ in range(6)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()

    assert errors == []
    assert set(statuses) <= {200, 201}
    assert any(code == 201 for code in statuses)
    # Exactly one blob, one binding, bytes intact.
    blobs = client.get("/packages").json()["packages"]
    assert len(blobs) == 1 and blobs[0]["sha256"] == digest
    assert download_package(client, "app", 1).content == data


def test_concurrent_uploads_of_different_versions_same_content_dedupe(
    client, package_dir
):
    for version in range(1, 7):
        publish(client, "app", version)
    data = package_payload(32, 60_000)
    digest = digest_of(data)
    barrier = threading.Barrier(6)
    errors = []

    def worker(version: int) -> None:
        try:
            barrier.wait()
            response = upload_package(TestClient(client.app), "app", version, data)
            assert response.status_code == 201, response.text
        except Exception as exc:  # pragma: no cover
            errors.append(exc)

    threads = [threading.Thread(target=worker, args=(v,)) for v in range(1, 7)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()

    assert errors == []
    blobs = client.get("/packages").json()["packages"]
    assert len(blobs) == 1
    assert len(blobs[0]["bindings"]) == 6
    blob_files = sum(
        len(files)
        for _, _, files in __import__("os").walk(package_dir / "blobs")
    )
    assert blob_files == 1


def test_concurrent_reclaim_and_rebinding_never_loses_needed_bytes(
    client, package_dir
):
    # Two versions share one blob.  v1 is withdrawn, v2 stays active.
    data = package_payload(33, 40_000)
    digest = digest_of(data)
    publish(client, "app", 1)
    publish(client, "app", 2)
    upload_package(client, "app", 1, data)
    upload_package(client, "app", 2, data)
    withdraw(client, "app", 1)

    outcomes = []
    barrier = threading.Barrier(2)

    def do_reclaim() -> None:
        barrier.wait()
        # Must always fail: v2's binding is not withdrawn.
        response = reclaim(TestClient(client.app), digest)
        outcomes.append(("reclaim", response.status_code))

    def do_rebind() -> None:
        # A third, active version binds the same content while reclaim runs.
        publish(client, "app", 3)
        barrier.wait()
        response = upload_package(TestClient(client.app), "app", 3, data)
        outcomes.append(("rebind", response.status_code))

    threads = [threading.Thread(target=do_reclaim), threading.Thread(target=do_rebind)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()

    assert ("reclaim", 409) in outcomes
    assert ("rebind", 201) in outcomes
    blob = client.get(f"/packages/{digest}").json()
    assert blob["status"] == "stored"
    assert download_package(client, "app", 2).content == data
    assert download_package(client, "app", 3).content == data


def test_reclaim_does_not_truncate_an_in_flight_download(client, package_dir):
    data = package_payload(34, 300_000)
    digest = digest_of(data)
    publish(client, "app", 1)
    upload_package(client, "app", 1, data)

    # Open the download the same way the route does, before reclaiming.
    service = client.app.state.hub.package_service
    file_handle, meta = service.open_for_download("app", 1)
    assert meta["sha256"] == digest

    withdraw(client, "app", 1)
    response = reclaim(client, digest)
    assert response.status_code == 200
    assert response.json()["status"] == "reclaimed"

    # The directory entry is gone, but the open descriptor streams the full
    # original bytes to the end.
    chunks = []
    while True:
        chunk = file_handle.read(65536)
        if not chunk:
            break
        chunks.append(chunk)
    file_handle.close()
    assert b"".join(chunks) == data

    # A fresh download is refused cleanly.
    assert download_package(client, "app", 1).status_code == 410
