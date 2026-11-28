"""Crash safety and storage reconciliation across process restarts.

Every scenario simulates a killed process by manipulating the on-disk
package directory directly, then builds a fresh ``PackageService``/app over
the same SQLite file and package directory (the equivalent of restarting the
process) and asserts that committed downloads survive, interrupted uploads
leave no permanent residue, and interrupted reclaims never strand bytes or
rows.
"""

from __future__ import annotations

import os
import time
from pathlib import Path

from pluginhub.api import create_app
from pluginhub.db import Clock
from pluginhub.packages import PackageService

from conftest import publish
from package_fixtures import (
    count_blob_files,
    digest_of,
    download_package,
    package_payload,
    reclaim,
    upload_package,
    withdraw,
)


class FixedClock(Clock):
    def now(self) -> str:
        return "2026-01-01T00:00:00+00:00"


def _service(tmp_path: Path, *, max_age: float = 0.0):
    db = tmp_path / "hub.sqlite3"
    pkg = tmp_path / "packages"
    return PackageService(str(db), str(pkg), max_tmp_age_seconds=max_age), db, pkg


def test_committed_package_survives_process_restart(tmp_path):
    service, db, pkg = _service(tmp_path)
    # Seed through a full HTTP app, then throw the service away.
    app = create_app(
        str(db), clock=FixedClock(), package_dir=str(pkg), max_tmp_age_seconds=0
    )
    from fastapi.testclient import TestClient

    client = TestClient(app)
    publish(client, "app", 1)
    data = package_payload(21, 90_000)
    assert upload_package(client, "app", 1, data).status_code == 201

    # A brand-new service over the same files: bytes and binding both survive.
    restarted, _, _ = _service(tmp_path)
    app2 = create_app(
        str(db), clock=FixedClock(), package_dir=str(pkg), max_tmp_age_seconds=0
    )
    client2 = TestClient(app2)
    response = download_package(client2, "app", 1)
    assert response.status_code == 200
    assert response.content == data
    assert count_blob_files(pkg) == 1


def test_interrupted_upload_temp_files_are_swept_on_restart(tmp_path):
    db = tmp_path / "hub.sqlite3"
    pkg = tmp_path / "packages"
    tmp_dir = pkg / "tmp"
    tmp_dir.mkdir(parents=True)
    stale = tmp_dir / "upload-deadbeef.part"
    fresh = tmp_dir / "upload-fresh.part"
    stale.write_bytes(b"half-written")
    fresh.write_bytes(b"in-flight")
    old_time = time.time() - 7200
    os.utime(stale, (old_time, old_time))

    # A process start with a 1 h grace period removes only the stale file;
    # the recent one may belong to an upload still in flight in another
    # process sharing the directory.
    PackageService(str(db), str(pkg), max_tmp_age_seconds=3600)
    assert not stale.exists()
    assert fresh.exists()

    # After the grace period elapses (age 0 here) the next restart sweeps it.
    old_time = time.time() - 10
    os.utime(fresh, (old_time, old_time))
    PackageService(str(db), str(pkg), max_tmp_age_seconds=0)
    assert list(tmp_dir.glob("*.part")) == []


def test_interrupted_reclaim_with_committed_row_deletes_quarantine(tmp_path):
    app = create_app(
        str(tmp_path / "hub.sqlite3"),
        clock=FixedClock(),
        package_dir=str(tmp_path / "packages"),
        max_tmp_age_seconds=0,
    )
    from fastapi.testclient import TestClient

    client = TestClient(app)
    publish(client, "app", 1)
    data = package_payload(22, 10_000)
    digest = digest_of(data)
    upload_package(client, "app", 1, data)
    withdraw(client, "app", 1)
    assert reclaim(client, digest).status_code == 200

    # Simulate a crash after commit but before quarantine unlink: put the
    # bytes back into quarantine manually.
    quarantine = tmp_path / "packages" / "quarantine"
    leftover = quarantine / f"{digest}-abc123.reclaimed"
    leftover.write_bytes(data)
    old_time = time.time() - 10
    os.utime(leftover, (old_time, old_time))

    PackageService(
        str(tmp_path / "hub.sqlite3"),
        str(tmp_path / "packages"),
        max_tmp_age_seconds=0,
    )
    assert not leftover.exists()
    # The row still says reclaimed and downloads are still refused.
    assert download_package(client, "app", 1).status_code == 410


def test_rolled_back_reclaim_restores_bytes_from_quarantine(tmp_path):
    app = create_app(
        str(tmp_path / "hub.sqlite3"),
        clock=FixedClock(),
        package_dir=str(tmp_path / "packages"),
        max_tmp_age_seconds=0,
    )
    from fastapi.testclient import TestClient

    client = TestClient(app)
    publish(client, "app", 1)
    data = package_payload(23, 10_000)
    digest = digest_of(data)
    upload_package(client, "app", 1, data)

    # Simulate a crash *between* the quarantine rename and the DB commit:
    # the blob row is still 'stored', the bytes sit only in quarantine.
    service = PackageService(
        str(tmp_path / "hub.sqlite3"),
        str(tmp_path / "packages"),
        max_tmp_age_seconds=0,
    )
    blob_path = service.blob_path(digest)
    quarantine = tmp_path / "packages" / "quarantine"
    quarantined = quarantine / f"{digest}-rolledback.reclaimed"
    os.replace(blob_path, quarantined)
    old_time = time.time() - 10
    os.utime(quarantined, (old_time, old_time))
    assert not blob_path.exists()

    PackageService(
        str(tmp_path / "hub.sqlite3"),
        str(tmp_path / "packages"),
        max_tmp_age_seconds=0,
    )
    # Bytes restored, still downloadable, row untouched.
    assert blob_path.exists()
    assert blob_path.read_bytes() == data
    assert download_package(client, "app", 1).content == data
    assert not quarantined.exists()


def test_orphan_final_file_without_db_row_is_removed(tmp_path):
    db = tmp_path / "hub.sqlite3"
    pkg = tmp_path / "packages"
    # Construct once so the schema exists, then plant a blob file that never
    # made it into package_blobs (crash between file install and journal).
    service = PackageService(str(db), str(pkg), max_tmp_age_seconds=0)
    digest = "a" * 64
    orphan = service.blob_path(digest)
    orphan.parent.mkdir(parents=True, exist_ok=True)
    orphan.write_bytes(b"orphaned")
    old_time = time.time() - 10
    os.utime(orphan, (old_time, old_time))
    assert orphan.exists()

    # A fresh process start reconciles and removes the unjournaled file.
    PackageService(str(db), str(pkg), max_tmp_age_seconds=0)
    assert not orphan.exists()


def test_stored_row_with_missing_blob_file_is_marked_reclaimed_on_restart(
    tmp_path,
):
    # The DB promises bytes the directory cannot provide: reconcile must flip
    # the row to reclaimed so downloads fail cleanly (410) instead of 500.
    app = create_app(
        str(tmp_path / "hub.sqlite3"),
        clock=FixedClock(),
        package_dir=str(tmp_path / "packages"),
        max_tmp_age_seconds=0,
    )
    from fastapi.testclient import TestClient

    client = TestClient(app)
    publish(client, "app", 1)
    data = package_payload(25, 5_000)
    digest = digest_of(data)
    upload_package(client, "app", 1, data)

    service = PackageService(
        str(tmp_path / "hub.sqlite3"),
        str(tmp_path / "packages"),
        max_tmp_age_seconds=0,
    )
    blob_path = service.blob_path(digest)
    assert blob_path.exists()
    blob_path.unlink()  # simulate externally lost bytes

    PackageService(
        str(tmp_path / "hub.sqlite3"),
        str(tmp_path / "packages"),
        max_tmp_age_seconds=0,
    )
    blob = client.get(f"/packages/{digest}").json()
    assert blob["status"] == "reclaimed"
    response = download_package(client, "app", 1)
    assert response.status_code == 410
    assert response.json()["error"]["code"] == "package_reclaimed"


def test_reclaim_does_not_leave_permanent_disk_usage(tmp_path):
    app = create_app(
        str(tmp_path / "hub.sqlite3"),
        clock=FixedClock(),
        package_dir=str(tmp_path / "packages"),
        max_tmp_age_seconds=0,
    )
    from fastapi.testclient import TestClient

    client = TestClient(app)
    publish(client, "app", 1)
    data = package_payload(24, 70_000)
    digest = digest_of(data)
    upload_package(client, "app", 1, data)
    withdraw(client, "app", 1)
    assert reclaim(client, digest).status_code == 200

    # Nothing anywhere under the package directory holds the bytes anymore.
    remaining = []
    for root, _, files in os.walk(tmp_path / "packages"):
        for name in files:
            remaining.append(os.path.join(root, name))
    assert remaining == []
    # The identity rows are still present.
    blob = client.get(f"/packages/{digest}").json()
    assert blob["status"] == "reclaimed"
    assert blob["bindings"] == [{"name": "app", "version": 1}]
