"""Builders for the plugin-package test suites."""

from __future__ import annotations

import hashlib
import os
from typing import Iterable, Optional


def package_payload(seed: int, size: int) -> bytes:
    """Deterministic, runtime-generated package bytes (never committed)."""
    base = bytes((seed * 31 + i) % 256 for i in range(min(size, 4096)))
    if size <= len(base):
        return base[:size]
    repeats = size // len(base) + 1
    return (base * repeats)[:size]


def digest_of(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def package_headers(data: bytes) -> dict[str, str]:
    return {
        "X-Package-Sha256": digest_of(data),
        "X-Package-Size": str(len(data)),
        "Content-Type": "application/octet-stream",
    }


def upload_package(client, name: str, version: int, data: bytes):
    return client.put(
        f"/plugins/{name}/versions/{version}/package",
        content=data,
        headers=package_headers(data),
    )


def upload_streaming(
    client,
    name: str,
    version: int,
    data: bytes,
    *,
    chunk_size: int = 65536,
    digest: Optional[str] = None,
    size: Optional[int] = None,
):
    """Upload via a chunked iterator so the server never sees one big body."""
    headers = {
        "X-Package-Sha256": digest or digest_of(data),
        "X-Package-Size": str(len(data) if size is None else size),
        "Content-Type": "application/octet-stream",
    }

    def chunks() -> Iterable[bytes]:
        for offset in range(0, len(data), chunk_size):
            yield data[offset : offset + chunk_size]

    return client.put(
        f"/plugins/{name}/versions/{version}/package",
        content=chunks(),
        headers=headers,
    )


def download_package(client, name: str, version: int):
    return client.get(f"/plugins/{name}/versions/{version}/package")


def reclaim(client, digest: str, reason: Optional[str] = None):
    body = {"sha256": digest}
    if reason is not None:
        body["reason"] = reason
    return client.post("/packages/reclaim", json=body)


def count_blob_files(package_dir) -> int:
    blobs = os.path.join(str(package_dir), "blobs")
    return sum(len(files) for _, _, files in os.walk(blobs))


def list_tmp_files(package_dir) -> list[str]:
    tmp = os.path.join(str(package_dir), "tmp")
    return os.listdir(tmp) if os.path.isdir(tmp) else []


def withdraw(client, name: str, version: int, reason: Optional[str] = None):
    body = {} if reason is None else {"reason": reason}
    return client.post(
        f"/plugins/{name}/versions/{version}/withdraw", json=body
    )
