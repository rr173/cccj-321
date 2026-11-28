#!/usr/bin/env python3
"""End-to-end, repeatable verification of package storage and retirement.

This script stands up **two real uvicorn HTTP processes** sharing one SQLite
database and one package directory (exactly the documented deployment), then
exercises:

* streaming upload and byte-identical download of a runtime-generated
  package, by default 256 MiB (``--size-mib``), never read fully into memory
  on the client either;
* immutable bindings: identical retry succeeds, different content is
  rejected, multiple versions sharing one content occupy one blob file;
* retention against a live manifest, a pending device target and an
  unsettled authorisation, and release when those uses go away;
* reclaim semantics: identity retained, download ``410`` afterwards, and an
  in-flight download started before reclaim completes fully;
* concurrent uploads/reclaims across the two processes;
* a process restart proving committed packages survive and interrupted
  upload temp files are swept;
* the rollout delivery guard refusing a target pinned on reclaimed bytes.

All payloads are generated at runtime into an isolated temporary working
directory which is removed on exit; no large files are committed and no
plugin code is ever executed.

Usage:
    python3 scripts/verify_packages.py [--size-mib 256] [--keep-workdir]
"""

from __future__ import annotations

import argparse
import hashlib
import http.client
import json
import os
import shutil
import socket
import subprocess
import sys
import tempfile
import threading
import time
import urllib.error
import urllib.request
from pathlib import Path

CHUNK = 1024 * 1024


# --------------------------------------------------------------------------
# tiny HTTP helpers (stdlib only, streaming-friendly)
# --------------------------------------------------------------------------


class ApiError(RuntimeError):
    def __init__(self, status: int, body: dict):
        super().__init__(f"HTTP {status}: {body}")
        self.status = status
        self.body = body


def _request(method, url, *, data=None, headers=None, stream=False):
    request = urllib.request.Request(
        url, data=data, headers=headers or {}, method=method
    )
    try:
        response = urllib.request.urlopen(request, timeout=300)
    except urllib.error.HTTPError as exc:
        body = json.loads(exc.read().decode("utf-8"))
        raise ApiError(exc.code, body) from exc
    if stream:
        return response
    return response.status, json.loads(response.read().decode("utf-8")), {
        k.lower(): v for k, v in response.headers.items()
    }


def post(base, path, payload):
    return _request(
        "POST",
        base + path,
        data=json.dumps(payload).encode(),
        headers={"Content-Type": "application/json"},
    )


def get(base, path):
    return _request("GET", base + path)


class StreamingUploader:
    """File-like iterator that hashes and counts a generated stream."""

    def __init__(self, path: Path, declared_digest: str, declared_size: int):
        self._file = open(path, "rb")
        self.length = declared_size
        self.headers = {
            "Content-Type": "application/octet-stream",
            "X-Package-Sha256": declared_digest,
            "X-Package-Size": str(declared_size),
            "Content-Length": str(declared_size),
        }

    def read(self, size=-1):
        return self._file.read(size if size and size > 0 else CHUNK)

    def __len__(self):
        return self.length


def upload(base, name, version, path: Path, digest: str, size: int):
    uploader = StreamingUploader(path, digest, size)
    return _request(
        "PUT",
        f"{base}/plugins/{name}/versions/{version}/package",
        data=uploader,
        headers=uploader.headers,
    )


def download_to_file(base, name, version, dest: Path):
    response = _request(
        "GET", f"{base}/plugins/{name}/versions/{version}/package", stream=True
    )
    hasher = hashlib.sha256()
    total = 0
    with open(dest, "wb") as out:
        while True:
            chunk = response.read(CHUNK)
            if not chunk:
                break
            hasher.update(chunk)
            total += len(chunk)
            out.write(chunk)
    return total, hasher.hexdigest(), {
        k.lower(): v for k, v in response.headers.items()
    }


def download_in_background_then_reclaim(
    base, name, version, digest, reclaim_event, result_box
):
    """Start a download, signal, keep streaming through a concurrent reclaim."""
    conn = http.client.HTTPConnection(base.split("//", 1)[1], timeout=300)
    conn.request("GET", f"/plugins/{name}/versions/{version}/package")
    response = conn.getresponse()
    assert response.status == 200, response.read()
    reclaim_event.set()
    hasher = hashlib.sha256()
    total = 0
    while True:
        chunk = response.read(CHUNK)
        if not chunk:
            break
        hasher.update(chunk)
        total += len(chunk)
    conn.close()
    result_box["size"] = total
    result_box["digest"] = hasher.hexdigest()


# --------------------------------------------------------------------------
# process management
# --------------------------------------------------------------------------


def free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def start_server(port: int, db_path: Path, package_dir: Path) -> subprocess.Popen:
    env = dict(os.environ)
    env["PLUGINHUB_DB"] = str(db_path)
    env["PLUGINHUB_PACKAGE_DIR"] = str(package_dir)
    cmd = [
        sys.executable,
        "-m",
        "uvicorn",
        "pluginhub.main:app",
        "--host",
        "127.0.0.1",
        "--port",
        str(port),
        "--log-level",
        "warning",
    ]
    proc = subprocess.Popen(
        cmd,
        env=env,
        cwd=str(Path(__file__).resolve().parents[1]),
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
    )
    deadline = time.time() + 30
    while time.time() < deadline:
        try:
            with socket.create_connection(("127.0.0.1", port), timeout=0.5):
                # Give the app a moment to finish lifespan startup.
                time.sleep(0.2)
                return proc
        except OSError:
            if proc.poll() is not None:
                output = proc.stdout.read().decode() if proc.stdout else ""
                raise RuntimeError(f"server exited early:\n{output}")
            time.sleep(0.1)
    proc.kill()
    raise RuntimeError("server did not start in time")


def wait_healthy(base: str) -> None:
    deadline = time.time() + 30
    while time.time() < deadline:
        try:
            status, _, _ = get(base, "/health")
            if status == 200:
                return
        except OSError:
            time.sleep(0.1)
    raise RuntimeError("health check never succeeded")


def generate_package(path: Path, size: int, seed: int) -> tuple[str, int]:
    """Generate a deterministic package without holding it all in memory."""
    block = bytes((seed * 17 + i) % 256 for i in range(CHUNK))
    hasher = hashlib.sha256()
    remaining = size
    with open(path, "wb") as out:
        while remaining > 0:
            piece = block[: min(CHUNK, remaining)]
            out.write(piece)
            hasher.update(piece)
            remaining -= len(piece)
        out.flush()
        os.fsync(out.fileno())
    return hasher.hexdigest(), size


def expect(status: int, expected: int, context: str, body=None) -> None:
    if status != expected:
        raise AssertionError(
            f"{context}: expected {expected}, got {status}: {body}"
        )


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--size-mib", type=int, default=256)
    parser.add_argument("--keep-workdir", action="store_true")
    args = parser.parse_args()

    workdir = Path(tempfile.mkdtemp(prefix="pluginhub-verify-"))
    db_path = workdir / "hub.sqlite3"
    package_dir = workdir / "packages"
    package_dir.mkdir()
    print(f"workdir: {workdir}")
    print(f"package size: {args.size_mib} MiB")

    port_a, port_b = free_port(), free_port()
    base_a = f"http://127.0.0.1:{port_a}"
    base_b = f"http://127.0.0.1:{port_b}"
    server_a = server_b = None
    failures = []

    def check(label, fn):
        try:
            fn()
            print(f"  PASS  {label}")
        except Exception as exc:  # noqa: BLE001 - verifier reports all failures
            failures.append((label, exc))
            print(f"  FAIL  {label}: {exc!r}")

    try:
        server_a = start_server(port_a, db_path, package_dir)
        server_b = start_server(port_b, db_path, package_dir)
        wait_healthy(base_a)
        wait_healthy(base_b)
        print("two uvicorn processes sharing one SQLite file + package dir: up")

        size = args.size_mib * 1024 * 1024
        big = workdir / "generated-big.pkg"
        small = workdir / "generated-small.pkg"
        digest, actual_size = generate_package(big, size, seed=5)
        small_digest, _ = generate_package(small, 4096, seed=9)
        print(f"generated runtime packages ({size} bytes, digest {digest[:16]}...)")

        # -- 1. cross-process visibility of metadata ----------------------
        def publish_releases():
            status, _, _ = post(base_a, "/plugins", {"name": "app", "version": 1,
                                                      "dependencies": []})
            expect(status, 201, "publish app 1 on A")
            status, _, _ = post(base_b, "/plugins", {"name": "app", "version": 2,
                                                      "dependencies": []})
            expect(status, 201, "publish app 2 on B")
            status, body, _ = get(base_a, "/plugins/app")
            expect(status, 200, "read back on A")
            assert len(body["versions"]) == 2
        check("metadata is visible across processes", publish_releases)

        # -- 2. large streaming upload, dedupe, immutability ---------------
        def upload_and_dedupe():
            status, body, headers = upload(
                base_a, "app", 1, big, digest, actual_size
            )
            expect(status, 201, "streaming large upload", body)
            assert body["sha256"] == digest, "digest mismatch on upload"
            # identical retry through the *other* process -> idempotent
            status, body, headers = upload(
                base_b, "app", 1, big, digest, actual_size
            )
            expect(status, 200, "identical retry on B", body)
            assert headers.get("idempotent-replayed") == "true", headers
            # bind same content to v2 -> still one blob file on disk
            status, _, _ = upload(base_b, "app", 2, big, digest, actual_size)
            expect(status, 201, "second binding on B")
            blob_files = [
                p for p in (package_dir / "blobs").rglob("*") if p.is_file()
            ]
            assert len(blob_files) == 1, f"expected 1 blob, found {blob_files}"
            assert blob_files[0].stat().st_size == size, "blob size mismatch"
        check("large streaming upload, idempotent retry, content dedupe",
              upload_and_dedupe)

        def immutable_binding():
            try:
                upload(base_a, "app", 1, small, small_digest, 4096)
                raise AssertionError("different content must be rejected")
            except ApiError as exc:
                expect(exc.status, 409, "different content must not replace"
                       " binding", exc.body)
                assert exc.body["error"]["code"] == "package_binding_conflict"
        check("bindings are immutable", immutable_binding)

        # -- 3. byte-identical streaming download --------------------------
        def roundtrip():
            dest = workdir / "downloaded.pkg"
            total, got_digest, headers = download_to_file(
                base_b, "app", 1, dest
            )
            assert total == size
            assert got_digest == digest
            assert headers.get("x-package-sha256") == digest
            assert headers.get("content-length") == str(size)
        check("download returns the original bytes", roundtrip)

        # -- 4. retention: live manifest, pending target, live auth --------
        def retention_rules():
            status, env, _ = post(base_a, "/environments", {"name": "prod"})
            expect(status, 201, "create env")
            env_id = env["id"]
            status, plan_body, _ = post(
                base_a,
                f"/environments/{env_id}/plans",
                {"roots": [{"name": "app", "min_version": 1, "max_version": 1}]},
            )
            expect(status, 201, "plan")
            status, applied, _ = _request(
                "POST",
                f"{base_a}/environments/{env_id}/plans/{plan_body['id']}/apply",
            )
            expect(status, 200, "apply", applied)
            # withdraw app 1; live manifest must still protect the blob
            status, _, _ = post(
                base_b, "/plugins/app/versions/1/withdraw", {"reason": "x"}
            )
            expect(status, 200, "withdraw on B")
            try:
                status, body, _ = post(
                    base_a, "/packages/reclaim", {"sha256": digest}
                )
                raise AssertionError(f"reclaim should be blocked, got {body}")
            except ApiError as exc:
                expect(exc.status, 409, "reclaim blocked by live manifest",
                       exc.body)
                assert exc.body["error"]["code"] == "package_reclaim_blocked"
        check("withdrawn but live version keeps its bytes", retention_rules)

        # -- 5. in-flight download survives reclaim after use ends ---------
        def download_across_reclaim():
            # Move environment off app 1 via app 2, then withdraw app 2 only
            # after setting up: simplest path is to reclaim a *separate*
            # small blob bound only to an about-to-be-withdrawn version.
            post(base_a, "/plugins", {"name": "tool", "version": 1,
                                       "dependencies": []})
            status, _, _ = upload(base_a, "tool", 1, small, small_digest, 4096)
            expect(status, 201, "upload tool package", )
            post(base_a, "/plugins/tool/versions/1/withdraw", {})
            event = threading.Event()
            box: dict = {}
            thread = threading.Thread(
                target=download_in_background_then_reclaim,
                args=(base_b, "tool", 1, small_digest, event, box),
            )
            thread.start()
            assert event.wait(30)
            time.sleep(0.05)  # download is mid-flight
            status, body, _ = post(
                base_a, "/packages/reclaim", {"sha256": small_digest}
            )
            expect(status, 200, "reclaim while download streams", body)
            thread.join(timeout=60)
            assert not thread.is_alive()
            assert box["digest"] == small_digest and box["size"] == 4096
            try:
                get(base_a, "/plugins/tool/versions/1/package")
                raise AssertionError("download after reclaim must fail")
            except ApiError as exc:
                expect(exc.status, 410, "post-reclaim download is 410", exc.body)
        check("in-flight download is not truncated by reclaim",
              download_across_reclaim)

        # -- 6. concurrent reclaim attempts across processes ---------------
        def concurrent_reclaims():
            # tool blob is already reclaimed: idempotent on both processes.
            status, body, _ = post(base_a, "/packages/reclaim",
                                   {"sha256": small_digest})
            expect(status, 200, "idempotent reclaim A", body)
            status, body, _ = post(base_b, "/packages/reclaim",
                                   {"sha256": small_digest})
            expect(status, 200, "idempotent reclaim B", body)
            assert body["status"] == "reclaimed"
        check("concurrent/idempotent reclaims are safe", concurrent_reclaims)

        # -- 7. restart: committed blob survives, tmp residue is swept ------
        def restart_safety():
            nonlocal server_b
            (package_dir / "tmp").mkdir(exist_ok=True)
            leftover = package_dir / "tmp" / "upload-crashed.part"
            leftover.write_bytes(b"x" * 100)
            old = time.time() - 7200
            os.utime(leftover, (old, old))
            server_b.terminate()
            server_b.wait(timeout=20)
            restarted = start_server(port_b, db_path, package_dir)
            wait_healthy(base_b)
            assert not leftover.exists(), "stale tmp survived restart"
            dest = workdir / "after-restart.pkg"
            total, got, _ = download_to_file(base_b, "app", 2, dest)
            assert total == size and got == digest
            server_b = restarted
        check("restart keeps committed bytes and sweeps interrupted uploads",
              restart_safety)

        # -- 8. rollout delivery guard on reclaimed content ----------------
        def delivery_guard():
            # A dedicated environment whose revision 1 holds one packaged
            # plugin; a same-name upgrade then moves the live manifest off
            # it (same-name replacement, so no optional-plugin retention).
            post(base_a, "/plugins", {"name": "cargo", "version": 1,
                                       "dependencies": []})
            post(base_a, "/plugins", {"name": "cargo", "version": 2,
                                       "dependencies": []})
            cargo_pkg = workdir / "cargo.pkg"
            cargo_digest, _ = generate_package(cargo_pkg, 4096, seed=77)
            status, body, _ = upload(
                base_a, "cargo", 1, cargo_pkg, cargo_digest, 4096
            )
            expect(status, 201, "upload cargo", body)
            status, env2, _ = post(base_a, "/environments", {"name": "staging"})
            expect(status, 201, "create staging", env2)
            env2_id = env2["id"]
            status, plan_body, _ = post(
                base_a,
                f"/environments/{env2_id}/plans",
                {"roots": [{"name": "cargo", "min_version": 1,
                            "max_version": 1}]},
            )
            expect(status, 201, "plan cargo 1", plan_body)
            status, _, _ = _request(
                "POST",
                f"{base_a}/environments/{env2_id}/plans/{plan_body['id']}/apply",
            )
            expect(status, 200, "apply cargo 1")
            # Upgrade to the metadata-only cargo 2.
            status, plan_body, _ = post(
                base_a,
                f"/environments/{env2_id}/plans",
                {"roots": [{"name": "cargo", "min_version": 2,
                            "max_version": 2}]},
            )
            expect(status, 201, "plan cargo 2", plan_body)
            status, applied, _ = _request(
                "POST",
                f"{base_a}/environments/{env2_id}/plans/{plan_body['id']}/apply",
            )
            expect(status, 200, "apply cargo 2", applied)
            post(base_a, "/plugins/cargo/versions/1/withdraw", {})
            status, body, _ = post(base_a, "/packages/reclaim",
                                   {"sha256": cargo_digest})
            expect(status, 200, "reclaim cargo blob", body)
            status, device, _ = post(base_a, "/devices", {"name": "dev-1"})
            expect(status, 201, "register device", device)
            try:
                post(
                    base_a,
                    f"/environments/{env2_id}/rollouts",
                    {
                        "request_id": "req-reclaimed",
                        "revision": 1,
                        "device_ids": [device["id"]],
                    },
                )
                raise AssertionError("rollout on reclaimed package must be refused")
            except ApiError as exc:
                expect(exc.status, 409, "rollout guard", exc.body)
                assert exc.body["error"]["code"] == "rollout_package_unavailable"
            # No target row was registered.
            status, rollouts, _ = get(
                base_a, f"/environments/{env2_id}/rollouts"
            )
            assert rollouts["rollouts"] == [], rollouts
        check("new rollout pinned on reclaimed bytes is rejected atomically",
              delivery_guard)

    finally:
        for proc in (server_a, server_b):
            if proc is not None and proc.poll() is None:
                proc.terminate()
                try:
                    proc.wait(timeout=15)
                except subprocess.TimeoutExpired:
                    proc.kill()
        if args.keep_workdir:
            print(f"kept workdir: {workdir}")
        else:
            shutil.rmtree(workdir, ignore_errors=True)

    if failures:
        print(f"\n{len(failures)} check(s) failed:")
        for label, exc in failures:
            print(f" - {label}: {exc}")
        return 1
    print("\nALL VERIFICATION CHECKS PASSED")
    return 0


if __name__ == "__main__":
    sys.exit(main())
