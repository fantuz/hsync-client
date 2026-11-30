# SPDX-License-Identifier: BSD-3-Clause
"""Crash recovery for content uploads selected by the hub sync planner."""

from __future__ import annotations

import hashlib
import os
import sqlite3
from collections.abc import Iterable, Iterator, Sequence
from contextlib import ExitStack, contextmanager
from dataclasses import dataclass
from itertools import batched
from uuid import uuid4

from hsync_common.hashing import compute_sha256, is_sha256_hex
from hsync_common.models.file import File
from hsync_common.models.sqlstore import StateDb, get_state_db
from hsync_common.path_validation import resolve_within

from hsync_client.config import CONFIG
from hsync_client.state_backend import resolve_bucket_folder
from hsync_client.utils.paths import normalize_bucket_relpath, path_lock

GROUP_SIZE = 16


@dataclass
class UploadIntent:
    path: str
    sha256: str
    size: int
    generation: str
    recovering: bool = False
    confirmed: bool = False


@contextmanager
def _write(db: StateDb) -> Iterator[sqlite3.Connection]:
    with db.transaction():
        if not db.conn.in_transaction:
            raise sqlite3.OperationalError("Could not reserve the upload journal transaction")
        yield db.conn


class UploadJournal:
    def __init__(self, db: StateDb, folder_id: str, hub: str, bucket: str, root: str) -> None:
        self.db = db
        self.scope = (folder_id, hub, bucket)
        self.root = root
        with _write(db) as conn:
            conn.execute("""
                CREATE TABLE IF NOT EXISTS pending_hub_upload (
                    folder_id TEXT NOT NULL REFERENCES folders(folder_id) ON DELETE CASCADE,
                    hub TEXT NOT NULL, bucket TEXT NOT NULL, path TEXT NOT NULL,
                    sha256 TEXT NOT NULL, size INTEGER NOT NULL, generation TEXT NOT NULL,
                    PRIMARY KEY (folder_id, hub, bucket, path)
                ) WITHOUT ROWID
            """)

    @classmethod
    def configured(cls) -> UploadJournal | None:
        if not CONFIG.get("UPLOAD_JOURNAL") or CONFIG.get("DRYRUN") or CONFIG.get("P2P_MODE"):
            return None
        root = CONFIG["LOCAL_BUCKET"]
        folder = resolve_bucket_folder(root)
        if folder is None:
            raise OSError("Cannot resolve the local folder for upload recovery")
        endpoint = CONFIG["API"]["buckets"]
        pin = CONFIG.get("SERVER_CERT_FINGERPRINT") or ""
        hub = hashlib.sha256(f"{endpoint}\0{pin}".encode()).hexdigest()
        return cls(get_state_db(folder[1]), folder[0], hub, CONFIG["REMOTE_BUCKET"], root)

    def prepare(self, files: Sequence[File]) -> list[UploadIntent]:
        intents = []
        with _write(self.db) as conn:
            for file in files:
                path = normalize_bucket_relpath(file.filepath, self.root)
                if not path or not is_sha256_hex(file.sha256sum) or file.size < 0:
                    raise ValueError("Upload recovery requires a bucket path, size and SHA-256")
                key = (*self.scope, path)
                old = conn.execute(
                    "SELECT 1 FROM pending_hub_upload WHERE (folder_id,hub,bucket,path)=(?,?,?,?)",
                    key,
                ).fetchone()
                intent = UploadIntent(path, file.sha256sum, file.size, uuid4().hex, old is not None)
                conn.execute(
                    "INSERT OR REPLACE INTO pending_hub_upload VALUES (?,?,?,?,?,?,?)",
                    (*key, intent.sha256, intent.size, intent.generation),
                )
                intents.append(intent)
        return intents

    def prepare_group(self, files: Sequence[File]) -> list[UploadIntent]:
        with ExitStack() as locks:
            for path in sorted({os.path.abspath(file.filepath) for file in files}):
                locks.enter_context(path_lock(path))
            return self.prepare(files)

    def owns(self, row: UploadIntent) -> bool:
        with _write(self.db) as conn:
            return conn.execute(
                "SELECT 1 FROM pending_hub_upload WHERE "
                "(folder_id,hub,bucket,path,generation)=(?,?,?,?,?)",
                (*self.scope, row.path, row.generation),
            ).fetchone() is not None

    def finish(self, entries: Iterable[UploadIntent]) -> None:
        for group in batched(entries, GROUP_SIZE):
            with _write(self.db) as conn:
                conn.executemany(
                    "DELETE FROM pending_hub_upload WHERE "
                    "(folder_id,hub,bucket,path,generation)=(?,?,?,?,?)",
                    ((*self.scope, entry.path, entry.generation) for entry in group),
                )

    def pending(self) -> list[UploadIntent]:
        with _write(self.db) as conn:
            rows = conn.execute(
                "SELECT path,sha256,size,generation FROM pending_hub_upload "
                "WHERE (folder_id,hub,bucket)=(?,?,?)",
                self.scope,
            ).fetchall()
        return [UploadIntent(*row, recovering=True) for row in rows]

    def retire_agreed(
        self, snapshot: list[UploadIntent], local: list[dict], remote: list[dict]
    ) -> None:
        pending = {row.path: row for row in snapshot}

        def matches(entries: list[dict]) -> set[str]:
            agreed = set()
            for entry in entries:
                if entry.get("type") == "symlink":
                    continue
                raw = entry.get("filepath")
                if not isinstance(raw, str):
                    continue
                path = normalize_bucket_relpath(raw, self.root)
                row = pending.get(path) if path else None
                if row and (entry.get("sha256sum"), entry.get("size")) == (row.sha256, row.size):
                    agreed.add(row.path)
            return agreed

        for group in batched(sorted(matches(local) & matches(remote)), GROUP_SIZE):
            with ExitStack() as locks:
                confirmed = []
                for path in group:
                    source = resolve_within(self.root, path)
                    if source is None:
                        continue
                    locks.enter_context(path_lock(os.path.join(self.root, path)))
                    try:
                        if compute_sha256(source) == pending[path].sha256:
                            confirmed.append(pending[path])
                    except OSError:
                        continue
                self.finish(confirmed)


def reset_upload_state(db: StateDb, folder_id: str) -> tuple[int, int]:
    with _write(db) as conn:
        if conn.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='pending_hub_upload'"
        ).fetchone():
            conn.execute("DELETE FROM pending_hub_upload WHERE folder_id=?", (folder_id,))
        return db.reset_folder(folder_id)
