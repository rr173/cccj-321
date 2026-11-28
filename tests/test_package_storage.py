"""Package upload, binding immutability, dedupe and download behaviour."""

from __future__ import annotations

import hashlib

from conftest import publish
from package_fixtures import (
    count_blob_files,
    digest_of,
    download_package,
    list_tmp_files,
    package_payload,
    reclaim,
    upload_package,
    upload_streaming,
    withdraw,
)


def test_upload_binds_package_and_download_returns_original_bytes(client):
    publish(client, "app", 1)
    data = package_payload(1, 128_000)
    response = upload_package(client, "app", 1, data)
    assert response.status_code == 201, response.text
    view = response.json()
    assert view["sha256"] == digest_of(data)
    assert view["size_bytes"] == len(data)
    assert view["status"] == "stored"
    assert view["idempotent_replayed"] is False
    assert response.headers["Idempotent-Replayed"] == "false"

    downloaded = download_package(client, "app", 1)
    assert downloaded.status_code == 200
    assert downloaded.content == data
    assert downloaded.headers["X-Package-Sha256"] == digest_of(data)
    assert downloaded.headers["X-Package-Size"] == str(len(data))
    assert downloaded.headers["Content-Length"] == str(len(data))
    assert downloaded.headers["Content-Type"] == "application/octet-stream"


def test_version_reads_embed_package_descriptor(client):
    publish(client, "app", 1)
    data = package_payload(2, 1024)
    upload_package(client, "app", 1, data)

    version = next(
        v for v in client.get("/plugins/app").json()["versions"] if v["version"] == 1
    )
    assert version["package"] == {
        "sha256": digest_of(data),
        "size_bytes": len(data),
        "status": "stored",
        "bound_at": version["package"]["bound_at"],
        "reclaimed_at": None,
    }
    # A metadata-only version still reads normally with package = None.
    publish(client, "app", 2)
    version2 = next(
        v for v in client.get("/plugins/app").json()["versions"] if v["version"] == 2
    )
    assert version2["package"] is None


def test_identical_retry_is_idempotent_and_reuses_the_blob(client, package_dir):
    publish(client, "app", 1)
    publish(client, "app", 2)
    data = package_payload(3, 200_000)

    first = upload_streaming(client, "app", 1, data)
    assert first.status_code == 201, first.text
    retry = upload_streaming(client, "app", 1, data)
    assert retry.status_code == 200, retry.text
    assert retry.headers["Idempotent-Replayed"] == "true"
    body = retry.json()
    assert body["idempotent_replayed"] is True
    assert body["sha256"] == digest_of(data)

    # Same content bound by a second version: one complete package on disk.
    second_binding = upload_streaming(client, "app", 2, data)
    assert second_binding.status_code == 201
    assert second_binding.json()["sha256"] == digest_of(data)
    assert count_blob_files(package_dir) == 1

    listing = client.get("/packages").json()["packages"]
    assert len(listing) == 1
    assert {b["name"] for b in listing[0]["bindings"]} == {"app"}
    assert {b["version"] for b in listing[0]["bindings"]} == {1, 2}


def test_different_content_cannot_replace_a_binding(client, package_dir):
    publish(client, "app", 1)
    original = package_payload(4, 50_000)
    upload_package(client, "app", 1, original)

    replacement = package_payload(9, 50_000)
    response = upload_package(client, "app", 1, replacement)
    assert response.status_code == 409
    error = response.json()["error"]
    assert error["code"] == "package_binding_conflict"
    assert error["details"]["bound_sha256"] == digest_of(original)
    assert error["details"]["submitted_sha256"] == digest_of(replacement)

    # The original bytes are untouched and still downloadable.
    assert download_package(client, "app", 1).content == original
    assert count_blob_files(package_dir) == 1
    assert list_tmp_files(package_dir) == []


def test_checksum_and_size_failures_are_rejected_and_cleaned_up(client, package_dir):
    publish(client, "app", 1)
    publish(client, "app", 2)
    good = package_payload(5, 4096)
    upload_package(client, "app", 1, good)

    # Declared digest does not match the streamed bytes.
    bad_digest = hashlib.sha256(b"something else").hexdigest()
    response = client.put(
        "/plugins/app/versions/2/package",
        content=b"abc",
        headers={
            "X-Package-Sha256": bad_digest,
            "X-Package-Size": "3",
            "Content-Type": "application/octet-stream",
        },
    )
    assert response.status_code == 422
    assert response.json()["error"]["code"] == "checksum_mismatch"

    # Declared size does not match the streamed length.  The TestClient adds
    # a truthful Content-Length, so the header cross-check fires before any
    # bytes are spooled.
    payload = b"abcd"
    response = client.put(
        "/plugins/app/versions/2/package",
        content=payload,
        headers={
            "X-Package-Sha256": digest_of(payload),
            "X-Package-Size": "3",
            "Content-Type": "application/octet-stream",
        },
    )
    assert response.status_code == 422
    assert response.json()["error"]["code"] == "size_mismatch"
    assert response.json()["error"]["details"] == {
        "content_length": 4,
        "declared_size": 3,
    }

    # When no Content-Length is available, the streamed length is what trips
    # the check, and the details name both sizes.
    response = upload_streaming(
        client, "app", 2, payload, digest=digest_of(payload), size=3
    )
    assert response.status_code == 422
    assert response.json()["error"]["code"] == "size_mismatch"
    assert response.json()["error"]["details"]["received_size"] == 4
    assert response.json()["error"]["details"]["declared_size"] == 3

    # Content-Length contradicting X-Package-Size is refused without spooling.
    response = client.put(
        "/plugins/app/versions/2/package",
        content=payload,
        headers={
            "X-Package-Sha256": digest_of(payload),
            "X-Package-Size": "999",
            "Content-Type": "application/octet-stream",
            "Content-Length": "4",
        },
    )
    assert response.status_code == 422
    assert response.json()["error"]["code"] == "size_mismatch"
    assert response.json()["error"]["details"] == {
        "content_length": 4,
        "declared_size": 999,
    }

    assert list_tmp_files(package_dir) == []
    assert download_package(client, "app", 1).content == good


def test_upload_requires_registered_non_withdrawn_version(client):
    response = upload_package(client, "ghost", 1, b"x")
    assert response.status_code == 404
    assert response.json()["error"]["code"] == "version_not_found"

    publish(client, "app", 1)
    withdraw(client, "app", 1)
    response = upload_package(client, "app", 1, package_payload(6, 16))
    assert response.status_code == 409
    assert response.json()["error"]["code"] == "version_withdrawn"


def test_missing_or_malformed_headers_are_rejected(client):
    publish(client, "app", 1)
    response = client.put(
        "/plugins/app/versions/1/package",
        content=b"abc",
        headers={"Content-Type": "application/octet-stream"},
    )
    assert response.status_code == 422
    assert response.json()["error"]["code"] == "missing_package_headers"

    response = client.put(
        "/plugins/app/versions/1/package",
        content=b"abc",
        headers={
            "X-Package-Sha256": "not-a-digest",
            "X-Package-Size": "3",
            "Content-Type": "application/octet-stream",
        },
    )
    assert response.status_code == 422
    assert response.json()["error"]["code"] == "invalid_sha256"


def test_metadata_only_version_has_no_package_endpoint(client):
    publish(client, "app", 1)
    response = download_package(client, "app", 1)
    assert response.status_code == 404
    assert response.json()["error"]["code"] == "package_not_bound"


def test_empty_package_is_supported(client):
    publish(client, "app", 1)
    response = upload_package(client, "app", 1, b"")
    assert response.status_code == 201, response.text
    assert response.json()["size_bytes"] == 0
    assert (
        response.json()["sha256"]
        == "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
    )
    downloaded = download_package(client, "app", 1)
    assert downloaded.status_code == 200
    assert downloaded.content == b""


def test_streaming_upload_uses_bounded_memory(client, package_dir):
    """A multi-MiB chunked upload lands byte-identical without whole-body reads."""
    publish(client, "big", 1)
    data = package_payload(7, 4 * 1024 * 1024)  # 4 MiB, generated at runtime

    response = upload_streaming(client, "big", 1, data, chunk_size=128 * 1024)
    assert response.status_code == 201, response.text
    assert response.json()["sha256"] == digest_of(data)

    downloaded = download_package(client, "big", 1)
    assert downloaded.status_code == 200
    assert hashlib.sha256(downloaded.content).hexdigest() == digest_of(data)
    assert len(downloaded.content) == len(data)
    assert count_blob_files(package_dir) == 1
    assert list_tmp_files(package_dir) == []


def test_package_inspection_endpoints_and_unknown_digest(client):
    publish(client, "app", 1)
    data = package_payload(8, 2048)
    upload_package(client, "app", 1, data)

    listing = client.get("/packages").json()["packages"]
    assert [p["sha256"] for p in listing] == [digest_of(data)]
    detail = client.get(f"/packages/{digest_of(data)}").json()
    assert detail["bindings"] == [{"name": "app", "version": 1}]
    assert detail["status"] == "stored"

    bad = client.get("/packages/not-a-digest")
    assert bad.status_code == 422
    assert bad.json()["error"]["code"] == "invalid_sha256"
    unknown = client.get(f"/packages/{'f' * 64}")
    assert unknown.status_code == 404
    assert unknown.json()["error"]["code"] == "package_not_found"


def test_reclaim_unknown_digest_is_404(client):
    response = reclaim(client, "f" * 64)
    assert response.status_code == 404
    assert response.json()["error"]["code"] == "package_not_found"
    bad = reclaim(client, "nope")
    assert bad.status_code == 422
