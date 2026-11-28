"""Plugin package storage, binding and retirement (reclamation).

A *package* is the raw, opaque byte payload of one released plugin version.
The service never opens, parses or executes it; it only streams bytes, hashes
them, stores them content-addressed, and decides when the bytes may be
reclaimed.

Design summary
--------------
* One blob per unique content.  The on-disk key is the SHA-256 digest, so N
  versions bound to identical content share one complete package
  (``package_blobs`` + ``package_bindings``).  Bindings are immutable: a
  version binds at most once, a retry with identical content succeeds, and a
  different payload can never replace it.
* Uploads are streamed in fixed-size chunks straight into a temporary file;
  the whole package is never held in memory.  The digest and length are
  computed while streaming.  The finished temp file is atomically hard-linked
  (with a same-directory ``rename`` fallback) onto its content path, so a
  crashed process can never leave a half-written *final* blob.
* Every metadata change runs in one ``BEGIN IMMEDIATE`` SQLite transaction,
  the same serialisation primitive the rest of the hub uses, so multiple
  processes sharing one SQLite file and one package directory serialise
  safely.
* Reclamation moves the bytes to a quarantine directory *inside* the write
  transaction and deletes them only after commit.  A download that already
  opened the file keeps reading its inode and cannot be truncated.  A
  concurrent upload of the same content either binds before the reclaim (the
  reclaim sees the fresh binding and refuses) or installs its bytes again
  afterwards (the blob flips back to ``stored``); it can never be deleted.
* Reclaim eligibility is computed from exactly the three uses the product
  rules name: live environment manifests, still-pending device targets and
  unsettled (possibly-executing) authorisations.  History revisions, old
  plans and settled rollouts are records only and never protect bytes.
"""

from __future__ import annotations

import hashlib
import json
import os
import re
import time
import uuid
from pathlib import Path
from typing import Any, Optional

from .db import connect, immediate, init_db, snapshot, utcnow
from .errors import ApiError

SHA256_RE = re.compile(r"^[0-9a-f]{64}$")
STREAM_CHUNK_SIZE = 1024 * 1024  # 1 MiB: constant memory regardless of size
DEFAULT_MAX_TMP_AGE_SECONDS = 3600.0

# package_blobs.status values
STORED = "stored"
RECLAIMED = "reclaimed"


class _UploadSink:
    """A streaming sink that hashes and counts while it spools to a temp file."""

    def __init__(self, tmp_path: Path) -> None:
        self.tmp_path = tmp_path
        self._file = open(tmp_path, "wb")
        self._hash = hashlib.sha256()
        self.size = 0
        self.closed = False

    def write_chunk(self, chunk: bytes) -> None:
        if not chunk:
            return
        self._file.write(chunk)
        self._hash.update(chunk)
        self.size += len(chunk)

    def finish(self) -> tuple[str, int]:
        self._file.flush()
        os.fsync(self._file.fileno())
        self._file.close()
        self.closed = True
        return self._hash.hexdigest(), self.size

    def abort(self) -> None:
        if not self.closed:
            try:
                self._file.close()
            except OSError:
                pass
            self.closed = True
        try:
            self.tmp_path.unlink()
        except FileNotFoundError:
            pass


class PackageService:
    def __init__(
        self,
        db_path: str,
        package_dir: str | Path,
        *,
        max_tmp_age_seconds: float = DEFAULT_MAX_TMP_AGE_SECONDS,
    ) -> None:
        self.db_path = str(db_path)
        self.package_dir = Path(package_dir)
        self.blobs_dir = self.package_dir / "blobs"
        self.tmp_dir = self.package_dir / "tmp"
        self.quarantine_dir = self.package_dir / "quarantine"
        for directory in (self.blobs_dir, self.tmp_dir, self.quarantine_dir):
            directory.mkdir(parents=True, exist_ok=True)
        if max_tmp_age_seconds < 0:
            raise ValueError("max_tmp_age_seconds must be >= 0")
        self.max_tmp_age_seconds = float(max_tmp_age_seconds)
        init_db(self.db_path)
        # Repair leftovers from previously killed processes before serving.
        self.reconcile_storage()

    def _connect(self):
        return connect(self.db_path)

    # ------------------------------------------------------------------
    # filesystem layout
    # ------------------------------------------------------------------

    @staticmethod
    def _validate_digest(digest: str) -> str:
        if not isinstance(digest, str) or not SHA256_RE.match(digest):
            raise ApiError(
                422,
                "invalid_sha256",
                "sha256 must be 64 lowercase hexadecimal characters",
            )
        return digest

    def blob_path(self, digest: str) -> Path:
        return self.blobs_dir / digest[:2] / digest[2:4] / digest

    def _tmp_path(self) -> Path:
        return self.tmp_dir / f"upload-{uuid.uuid4().hex}.part"

    def _quarantine_path(self, digest: str) -> Path:
        return self.quarantine_dir / f"{digest}-{uuid.uuid4().hex}.reclaimed"

    # ------------------------------------------------------------------
    # crash recovery / storage reconciliation
    # ------------------------------------------------------------------

    def reconcile_storage(self) -> dict[str, int]:
        """Make the package directory match the database after a restart.

        Handles every interrupted-upload / interrupted-reclaim shape:

        * stale ``*.part`` uploads are removed;
        * quarantine files are removed when their blob is committed as
          reclaimed, and moved back into place when the reclaim transaction
          never committed;
        * final blob files missing for a ``stored`` row are restored from
          quarantine or flagged via the returned counters;
        * orphan final files with no database row are removed (they can only
          be the residue of a crash between file install and DB commit).

        Entries younger than ``max_tmp_age_seconds`` are left alone so that
        another process actively uploading to the shared directory is never
        disturbed.
        """
        counters = {
            "stale_tmp_removed": 0,
            "quarantine_removed": 0,
            "quarantine_restored": 0,
            "missing_blob_files": 0,
            "orphan_files_removed": 0,
        }
        now = time.time()
        cutoff = now - self.max_tmp_age_seconds

        for entry in self.tmp_dir.glob("*.part"):
            try:
                if entry.stat().st_mtime < cutoff:
                    entry.unlink()
                    counters["stale_tmp_removed"] += 1
            except FileNotFoundError:
                pass

        conn = self._connect()
        try:
            with snapshot(conn):
                blob_rows = {
                    row["sha256"]: row["status"]
                    for row in conn.execute(
                        "SELECT sha256, status FROM package_blobs"
                    ).fetchall()
                }
        finally:
            conn.close()

        for entry in list(self.quarantine_dir.iterdir()):
            if not entry.is_file():
                continue
            digest = entry.name.split("-", 1)[0]
            try:
                aged = entry.stat().st_mtime < cutoff
            except FileNotFoundError:
                continue
            if not aged:
                continue
            status = blob_rows.get(digest)
            if status == RECLAIMED:
                entry.unlink()
                counters["quarantine_removed"] += 1
            else:
                # Reclaim transaction rolled back (or never committed): put
                # the bytes back, restoring availability atomically.
                target = self.blob_path(digest)
                if status == STORED and not target.exists():
                    target.parent.mkdir(parents=True, exist_ok=True)
                    os.replace(entry, target)
                    counters["quarantine_restored"] += 1
                else:
                    entry.unlink()
                    counters["quarantine_removed"] += 1

        conn = self._connect()
        try:
            with snapshot(conn):
                missing = [
                    digest
                    for digest, status in blob_rows.items()
                    if status == STORED and not self.blob_path(digest).exists()
                ]
        finally:
            conn.close()
        counters["missing_blob_files"] = len(missing)
        for digest in missing:
            # Last-ditch recovery from any surviving quarantine copy.
            candidates = sorted(self.quarantine_dir.glob(f"{digest}-*.reclaimed"))
            target = self.blob_path(digest)
            restored = False
            for candidate in candidates:
                try:
                    target.parent.mkdir(parents=True, exist_ok=True)
                    os.replace(candidate, target)
                    restored = True
                    break
                except FileNotFoundError:
                    continue
            if not restored:
                # The DB promises bytes that the directory cannot provide.
                # Flip the row to reclaimed so download/rollout semantics stay
                # consistent instead of 500-ing forever.
                conn = self._connect()
                try:
                    with immediate(conn):
                        conn.execute(
                            "UPDATE package_blobs SET status = 'reclaimed',"
                            " reclaimed_at = COALESCE(reclaimed_at, ?),"
                            " reclaim_reason = ? WHERE sha256 = ?"
                            " AND status = 'stored'",
                            (
                                utcnow(),
                                "storage_reconcile: blob file missing",
                                digest,
                            ),
                        )
                finally:
                    conn.close()

        known = set(blob_rows)
        for path in self.blobs_dir.glob("*/*/*"):
            if not path.is_file():
                continue
            if path.name not in known:
                try:
                    if path.stat().st_mtime < cutoff:
                        path.unlink()
                        counters["orphan_files_removed"] += 1
                except FileNotFoundError:
                    pass
        return counters

    # ------------------------------------------------------------------
    # streaming upload
    # ------------------------------------------------------------------

    def prepare_upload(
        self, name: str, version: int, expected_size: int
    ) -> _UploadSink:
        """Pre-checks that can run before any bytes are streamed.

        The decisive checks are repeated inside the commit transaction; this
        pass only rejects requests whose bytes are not worth receiving and
        opens the spooling temp file.
        """
        if not isinstance(expected_size, int) or isinstance(expected_size, bool):
            raise ApiError(422, "invalid_size", "size must be a non-negative integer")
        if expected_size < 0:
            raise ApiError(422, "invalid_size", "size must be a non-negative integer")
        conn = self._connect()
        try:
            with snapshot(conn):
                row = conn.execute(
                    "SELECT withdrawn_at FROM plugin_versions"
                    " WHERE name = ? AND version = ?",
                    (name, version),
                ).fetchone()
                if row is None:
                    raise ApiError(
                        404, "version_not_found", f"{name} {version} unknown"
                    )
                if row["withdrawn_at"] is not None:
                    raise ApiError(
                        409,
                        "version_withdrawn",
                        f"{name} {version} is withdrawn and cannot bind a package",
                    )
                bound = conn.execute(
                    "SELECT sha256 FROM package_bindings WHERE name = ? AND version = ?",
                    (name, version),
                ).fetchone()
        finally:
            conn.close()
        if bound is not None:
            # Caller must treat this as an idempotent no-op (see commit_upload
            # for the authoritative replay rules).
            raise _AlreadyBound(bound["sha256"])
        return _UploadSink(self._tmp_path())

    def commit_upload(
        self,
        name: str,
        version: int,
        sink: _UploadSink,
        *,
        expected_sha256: str,
        expected_size: int,
        actual_sha256: str,
        actual_size: int,
    ) -> dict[str, Any]:
        """Validate the streamed payload and publish the binding atomically."""
        expected_sha256 = self._validate_digest(expected_sha256)
        if actual_size != expected_size:
            sink.abort()
            raise ApiError(
                422,
                "size_mismatch",
                f"declared size {expected_size} does not match received {actual_size}",
                details={
                    "declared_size": expected_size,
                    "received_size": actual_size,
                },
            )
        if actual_sha256 != expected_sha256:
            sink.abort()
            raise ApiError(
                422,
                "checksum_mismatch",
                "streamed bytes do not hash to the declared SHA-256",
                details={
                    "declared_sha256": expected_sha256,
                    "actual_sha256": actual_sha256,
                },
            )

        tmp_path = sink.tmp_path
        final_path = self.blob_path(actual_sha256)
        installed_here = False
        now = utcnow()
        conn = self._connect()
        try:
            with immediate(conn):
                row = conn.execute(
                    "SELECT withdrawn_at FROM plugin_versions"
                    " WHERE name = ? AND version = ?",
                    (name, version),
                ).fetchone()
                if row is None:
                    raise ApiError(
                        404, "version_not_found", f"{name} {version} unknown"
                    )
                if row["withdrawn_at"] is not None:
                    raise ApiError(
                        409,
                        "version_withdrawn",
                        f"{name} {version} is withdrawn and cannot bind a package",
                    )
                bound = conn.execute(
                    "SELECT * FROM package_bindings WHERE name = ? AND version = ?",
                    (name, version),
                ).fetchone()
                if bound is not None:
                    if bound["sha256"] != actual_sha256:
                        raise ApiError(
                            409,
                            "package_binding_conflict",
                            f"{name} {version} is already bound to package"
                            f" {bound['sha256']}; bindings are immutable and"
                            " different content cannot replace it",
                            details={
                                "bound_sha256": bound["sha256"],
                                "submitted_sha256": actual_sha256,
                            },
                        )
                    # Identical retry: succeed without touching the spooled
                    # bytes (the existing blob already stores them).
                    sink.abort()
                    return self._binding_view(conn, name, version, replayed=True)

                blob = conn.execute(
                    "SELECT * FROM package_blobs WHERE sha256 = ?",
                    (actual_sha256,),
                ).fetchone()
                if blob is None:
                    # Install bytes first, then journal them.  A crash between
                    # the two leaves an orphan file that reconcile_storage()
                    # sweeps; a half-written final path is impossible because
                    # the temp file was finished and fsynced before the move.
                    final_path.parent.mkdir(parents=True, exist_ok=True)
                    self._install(tmp_path, final_path)
                    installed_here = True
                    conn.execute(
                        "INSERT INTO package_blobs"
                        " (sha256, size_bytes, status, created_at)"
                        " VALUES (?, ?, 'stored', ?)",
                        (actual_sha256, actual_size, now),
                    )
                elif blob["status"] == RECLAIMED:
                    # Re-upload of previously retired content: bytes return.
                    if not final_path.exists():
                        final_path.parent.mkdir(parents=True, exist_ok=True)
                        self._install(tmp_path, final_path)
                        installed_here = True
                    conn.execute(
                        "UPDATE package_blobs SET status = 'stored', size_bytes = ?,"
                        " reclaimed_at = NULL, reclaim_reason = NULL"
                        " WHERE sha256 = ?",
                        (actual_size, actual_sha256),
                    )
                elif int(blob["size_bytes"]) != actual_size:
                    raise ApiError(
                        409,
                        "package_storage_conflict",
                        "stored blob with this digest has a different recorded size",
                    )
                # else: already stored by another version; dedupe, no new file.

                conn.execute(
                    "INSERT INTO package_bindings"
                    " (name, version, sha256, size_bytes, created_at)"
                    " VALUES (?, ?, ?, ?, ?)",
                    (name, version, actual_sha256, actual_size, now),
                )
                view = self._binding_view(conn, name, version, replayed=False)
        except BaseException:
            if installed_here:
                # Transaction failed after the file move: remove the file so
                # the directory cannot diverge from the journal, but only if
                # no committed row references it (another process may have
                # won the race for the same content-addressed path).
                conn2 = self._connect()
                try:
                    with snapshot(conn2):
                        known = conn2.execute(
                            "SELECT 1 FROM package_blobs WHERE sha256 = ?",
                            (actual_sha256,),
                        ).fetchone()
                finally:
                    conn2.close()
                if known is None:
                    try:
                        final_path.unlink()
                    except FileNotFoundError:
                        pass
            raise
        finally:
            # Temp file cleanup for every path that did not move itself.
            if not installed_here:
                sink.abort()
        return view

    @staticmethod
    def _install(tmp_path: Path, final_path: Path) -> None:
        """Atomically place a finished temp file at its content path.

        An atomic same-filesystem ``rename`` is the single origin of the
        final blob: afterwards the temp path no longer exists, so a failed
        upload can never leave a second link to installed content.  If
        another process installed the same digest first, the temp file is
        discarded by the caller's cleanup.
        """
        if final_path.exists():
            return
        try:
            os.replace(tmp_path, final_path)
        except OSError:
            if final_path.exists():
                return
            raise

    # ------------------------------------------------------------------
    # download
    # ------------------------------------------------------------------

    def open_for_download(self, name: str, version: int) -> tuple[Any, dict[str, Any]]:
        """Open the bound package for streaming.

        Returns an open binary file plus the binding metadata.  The file is
        opened before any response bytes are sent; a reclaim that commits
        afterwards only renames/unlinks directory entries, so this descriptor
        keeps serving the complete original bytes.
        """
        conn = self._connect()
        try:
            with snapshot(conn):
                version_row = conn.execute(
                    "SELECT 1 FROM plugin_versions WHERE name = ? AND version = ?",
                    (name, version),
                ).fetchone()
                if version_row is None:
                    raise ApiError(
                        404, "version_not_found", f"{name} {version} unknown"
                    )
                binding = conn.execute(
                    "SELECT b.*, bl.status AS blob_status FROM package_bindings b"
                    " JOIN package_blobs bl ON bl.sha256 = b.sha256"
                    " WHERE b.name = ? AND b.version = ?",
                    (name, version),
                ).fetchone()
                if binding is None:
                    raise ApiError(
                        404,
                        "package_not_bound",
                        f"{name} {version} has no bound package (metadata-only"
                        " release)",
                    )
                digest = binding["sha256"]
                status = binding["blob_status"]
                meta = {
                    "name": name,
                    "version": int(version),
                    "sha256": digest,
                    "size_bytes": int(binding["size_bytes"]),
                    "status": status,
                }
        finally:
            conn.close()
        if status == RECLAIMED:
            raise ApiError(
                410,
                "package_reclaimed",
                f"package {digest} for {name} {version} has been reclaimed;"
                " its identity is retained but its bytes are no longer"
                " available",
                details={"sha256": digest},
            )
        path = self.blob_path(digest)
        try:
            handle = open(path, "rb")
        except FileNotFoundError:
            # Another process may be mid-reclaim/reconcile; one safe retry.
            if not path.exists():
                raise ApiError(
                    410,
                    "package_reclaimed",
                    f"package {digest} is no longer available",
                    details={"sha256": digest},
                )
            handle = open(path, "rb")
        return handle, meta

    # ------------------------------------------------------------------
    # retention and reclamation
    # ------------------------------------------------------------------

    @staticmethod
    def _manifest_versions(raw_manifest: str) -> set[tuple[str, int]]:
        return {
            (item["name"], int(item["version"]))
            for item in json.loads(raw_manifest)
        }

    def _retention_sets(self, conn: Any) -> tuple[set[tuple[str, int]], set[str]]:
        """Return ``(protected_versions, protected_digests)``.

        Protected versions are exactly the three uses the rules name:

        1. every (name, version) in any environment's *current* manifest
           (history revisions are deliberately excluded);
        2. every version on a still-pending device target — a
           ``rollout_devices`` row that is neither terminal, cancelled nor
           superseded, on an active rollout;
        3. every version pinned by an unsettled (possibly-executing)
           authorisation, read from that authorisation's manifest.  Old
           authorisations that are settled count for nothing.
        """
        protected: set[tuple[str, int]] = set()

        for row in conn.execute("SELECT manifest FROM environments").fetchall():
            protected |= self._manifest_versions(row["manifest"])

        pending_rows = conn.execute(
            "SELECT r.manifest AS manifest FROM rollout_devices rd"
            " JOIN rollouts r ON r.id = rd.rollout_id"
            " WHERE r.status = 'active' AND rd.status = 'pending'"
        ).fetchall()
        for row in pending_rows:
            protected |= self._manifest_versions(row["manifest"])

        auth_rows = conn.execute(
            "SELECT manifest FROM authorizations"
            " WHERE status = 'possibly_executing'"
        ).fetchall()
        for row in auth_rows:
            protected |= self._manifest_versions(row["manifest"])

        # Map the protected version set onto the digests they are bound to.
        if protected:
            placeholders = ",".join("(?, ?)" for _ in protected)
            bound_rows = conn.execute(
                f"SELECT sha256 FROM package_bindings"
                f" WHERE (name, version) IN ({placeholders})",
                [item for pair in sorted(protected) for item in pair],
            ).fetchall()
            protected_digests = {row["sha256"] for row in bound_rows}
        else:
            protected_digests = set()
        return protected, protected_digests

    def _reclaim_blockers(
        self,
        conn: Any,
        digest: str,
        protected_versions: set[tuple[str, int]],
        protected_digests: set[str],
    ) -> list[dict[str, Any]]:
        blockers: list[dict[str, Any]] = []
        binding_rows = conn.execute(
            "SELECT name, version FROM package_bindings WHERE sha256 = ?"
            " ORDER BY name, version",
            (digest,),
        ).fetchall()
        if not binding_rows:
            return blockers  # orphan blob: nothing references it
        not_withdrawn = []
        in_use = []
        for row in binding_rows:
            pair = (row["name"], int(row["version"]))
            version_row = conn.execute(
                "SELECT withdrawn_at FROM plugin_versions"
                " WHERE name = ? AND version = ?",
                pair,
            ).fetchone()
            if version_row is None or version_row["withdrawn_at"] is None:
                not_withdrawn.append(
                    {"name": pair[0], "version": pair[1]}
                )
            if pair in protected_versions:
                in_use.append({"name": pair[0], "version": pair[1]})
        if not_withdrawn:
            blockers.append(
                {"reason": "bound_version_not_withdrawn", "versions": not_withdrawn}
            )
        if digest in protected_digests or in_use:
            blockers.append({"reason": "package_in_use", "versions": in_use})
        return blockers

    def reclaim(self, digest: str, *, reason: Optional[str] = None) -> dict[str, Any]:
        digest = self._validate_digest(digest)
        now = utcnow()
        quarantine_path: Optional[Path] = None
        conn = self._connect()
        try:
            with immediate(conn):
                blob = conn.execute(
                    "SELECT * FROM package_blobs WHERE sha256 = ?", (digest,)
                ).fetchone()
                if blob is None:
                    raise ApiError(
                        404, "package_not_found", f"package {digest} is unknown"
                    )
                if blob["status"] == RECLAIMED:
                    # Idempotent replay of an earlier reclaim.
                    return self._blob_view(conn, blob)

                protected_versions, protected_digests = self._retention_sets(conn)
                blockers = self._reclaim_blockers(
                    conn, digest, protected_versions, protected_digests
                )
                if blockers:
                    raise ApiError(
                        409,
                        "package_reclaim_blocked",
                        f"package {digest} cannot be reclaimed yet",
                        details={"blockers": blockers},
                    )

                source = self.blob_path(digest)
                if source.exists():
                    # Rename inside the transaction: once committed, no
                    # directory entry under blobs/ can serve this digest, and
                    # a rollback restores the entry.  Open download fds keep
                    # their inode either way.
                    quarantine_path = self._quarantine_path(digest)
                    os.replace(source, quarantine_path)
                conn.execute(
                    "UPDATE package_blobs SET status = 'reclaimed',"
                    " reclaimed_at = ?, reclaim_reason = ? WHERE sha256 = ?",
                    (now, reason, digest),
                )
                row = conn.execute(
                    "SELECT * FROM package_blobs WHERE sha256 = ?", (digest,)
                ).fetchone()
                view = self._blob_view(conn, row)
        except BaseException:
            if quarantine_path is not None and quarantine_path.exists():
                # Transaction failed after the rename: put bytes back.
                try:
                    target = self.blob_path(digest)
                    target.parent.mkdir(parents=True, exist_ok=True)
                    os.replace(quarantine_path, target)
                except OSError:
                    pass
            raise
        finally:
            conn.close()
        if quarantine_path is not None:
            try:
                quarantine_path.unlink()
            except FileNotFoundError:
                pass
        return view

    def reclaim_eligible(self) -> list[dict[str, Any]]:
        """List every stored blob that could be reclaimed right now."""
        conn = self._connect()
        try:
            with immediate(conn):
                protected_versions, protected_digests = self._retention_sets(conn)
                rows = conn.execute(
                    "SELECT * FROM package_blobs WHERE status = 'stored'"
                    " ORDER BY sha256"
                ).fetchall()
                eligible = []
                for row in rows:
                    blockers = self._reclaim_blockers(
                        conn,
                        row["sha256"],
                        protected_versions,
                        protected_digests,
                    )
                    if not blockers:
                        eligible.append(self._blob_view(conn, row))
            return eligible
        finally:
            conn.close()

    # ------------------------------------------------------------------
    # rollout guard and read models
    # ------------------------------------------------------------------

    def assert_rollout_packages_available(self, conn: Any, manifest_raw: str) -> None:
        """Reject a *new* rollout pinned on unavailable bound packages.

        Metadata-only versions (never bound) are untouched, and settled or
        merely historical rollouts never pass through here — only a fresh
        initiation does, which is exactly when the rule must fire so the
        server never registers a target it cannot deliver.
        """
        versions = self._manifest_versions(manifest_raw)
        if not versions:
            return
        placeholders = ",".join("(?, ?)" for _ in versions)
        rows = conn.execute(
            f"SELECT b.name, b.version, b.sha256, bl.status AS blob_status"
            f" FROM package_bindings b JOIN package_blobs bl"
            f"   ON bl.sha256 = b.sha256"
            f" WHERE (b.name, b.version) IN ({placeholders})",
            [item for pair in sorted(versions) for item in pair],
        ).fetchall()
        unavailable = [
            {
                "name": row["name"],
                "version": int(row["version"]),
                "sha256": row["sha256"],
            }
            for row in rows
            if row["blob_status"] == RECLAIMED
        ]
        if unavailable:
            raise ApiError(
                409,
                "rollout_package_unavailable",
                "the pinned revision references bound packages whose bytes have"
                " been reclaimed; refusing to register an undeliverable target",
                details={"unavailable_packages": unavailable},
            )

    def _binding_view(
        self, conn: Any, name: str, version: int, *, replayed: bool
    ) -> dict[str, Any]:
        row = conn.execute(
            "SELECT b.*, bl.status AS blob_status, bl.reclaimed_at AS reclaimed_at"
            " FROM package_bindings b JOIN package_blobs bl ON bl.sha256 = b.sha256"
            " WHERE b.name = ? AND b.version = ?",
            (name, version),
        ).fetchone()
        return {
            "name": row["name"],
            "version": int(row["version"]),
            "sha256": row["sha256"],
            "size_bytes": int(row["size_bytes"]),
            "status": row["blob_status"],
            "bound_at": row["created_at"],
            "reclaimed_at": row["reclaimed_at"],
            "idempotent_replayed": replayed,
        }

    def _blob_view(self, conn: Any, row: Any) -> dict[str, Any]:
        bindings = [
            {"name": r["name"], "version": int(r["version"])}
            for r in conn.execute(
                "SELECT name, version FROM package_bindings WHERE sha256 = ?"
                " ORDER BY name, version",
                (row["sha256"],),
            ).fetchall()
        ]
        return {
            "sha256": row["sha256"],
            "size_bytes": int(row["size_bytes"]),
            "status": row["status"],
            "created_at": row["created_at"],
            "reclaimed_at": row["reclaimed_at"],
            "reclaim_reason": row["reclaim_reason"],
            "bindings": bindings,
        }

    def list_packages(self) -> dict[str, Any]:
        conn = self._connect()
        try:
            with snapshot(conn):
                blobs = [
                    self._blob_view(conn, row)
                    for row in conn.execute(
                        "SELECT * FROM package_blobs ORDER BY created_at, sha256"
                    ).fetchall()
                ]
        finally:
            conn.close()
        return {"packages": blobs}

    def get_package(self, digest: str) -> dict[str, Any]:
        digest = self._validate_digest(digest)
        conn = self._connect()
        try:
            with snapshot(conn):
                row = conn.execute(
                    "SELECT * FROM package_blobs WHERE sha256 = ?", (digest,)
                ).fetchone()
                if row is None:
                    raise ApiError(
                        404, "package_not_found", f"package {digest} is unknown"
                    )
                return self._blob_view(conn, row)
        finally:
            conn.close()

    def binding_for(self, conn: Any, name: str, version: int) -> Optional[dict[str, Any]]:
        """Lightweight package descriptor for embedding in version reads."""
        row = conn.execute(
            "SELECT b.sha256, b.size_bytes, b.created_at AS bound_at,"
            " bl.status AS blob_status, bl.reclaimed_at"
            " FROM package_bindings b JOIN package_blobs bl ON bl.sha256 = b.sha256"
            " WHERE b.name = ? AND b.version = ?",
            (name, version),
        ).fetchone()
        if row is None:
            return None
        return {
            "sha256": row["sha256"],
            "size_bytes": int(row["size_bytes"]),
            "status": row["blob_status"],
            "bound_at": row["bound_at"],
            "reclaimed_at": row["reclaimed_at"],
        }


class _AlreadyBound(ApiError):
    """Internal control-flow signal: version already has a binding."""

    def __init__(self, digest: str) -> None:
        super().__init__(
            409,
            "package_binding_conflict",
            "version already has a package binding",
            details={"bound_sha256": digest},
        )
        self.digest = digest
