# SPDX-License-Identifier: BSD-3-Clause
"""Benchmark-only pending upload journal. The HSYNC runtime does not import it."""

import argparse
import json
import random
import sqlite3
import statistics
import tempfile
import threading
import time
from collections.abc import Iterable
from pathlib import Path
from typing import NamedTuple


class Intent(NamedTuple):
    folder_id: str
    hub_id: str
    bucket: str
    path: str
    version: str
    size: int
    sha256: str


class IntentJournal:
    """Store one pending content version per scoped path, under the caller's path lock."""

    def __init__(self, db_path: Path):
        self._db = sqlite3.connect(db_path, timeout=10, check_same_thread=False)
        self._lock = threading.Lock()
        try:
            mode = self._db.execute("PRAGMA journal_mode=WAL").fetchone()[0]
            if mode != "wal":
                raise RuntimeError(f"Pilot requires a WAL-capable filesystem, got {mode}")
            self._db.execute("PRAGMA synchronous=FULL")
            self._db.execute("""
                CREATE TABLE IF NOT EXISTS pilot_pending_upload (
                    folder_id TEXT NOT NULL, hub_id TEXT NOT NULL, bucket TEXT NOT NULL,
                    path TEXT NOT NULL, version TEXT NOT NULL, size INTEGER NOT NULL,
                    sha256 TEXT NOT NULL, PRIMARY KEY (folder_id, hub_id, bucket, path)
                ) WITHOUT ROWID
            """)
        except BaseException:
            self._db.close()
            raise

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self._db.close()

    def begin_many(self, rows: Iterable[Intent]) -> None:
        with self._lock, self._db:
            self._db.executemany(
                """INSERT INTO pilot_pending_upload VALUES (?, ?, ?, ?, ?, ?, ?)
                   ON CONFLICT (folder_id, hub_id, bucket, path)
                   DO UPDATE SET version=excluded.version, size=excluded.size, sha256=excluded.sha256""",
                rows,
            )

    def finish_many(self, rows: Iterable[Intent]) -> None:
        with self._lock, self._db:
            self._db.executemany(
                """DELETE FROM pilot_pending_upload
                   WHERE folder_id=? AND hub_id=? AND bucket=? AND path=?
                     AND version=? AND size=? AND sha256=?""",
                rows,
            )

    def pending(self, folder_id: str, hub_id: str, bucket: str) -> list[Intent]:
        with self._lock:
            return [
                Intent(*r)
                for r in self._db.execute(
                    """SELECT folder_id, hub_id, bucket, path, version, size, sha256
                       FROM pilot_pending_upload
                       WHERE folder_id=? AND hub_id=? AND bucket=? ORDER BY path""",
                    (folder_id, hub_id, bucket),
                )
            ]


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Measure two FULL/WAL commits per group in a fresh pilot database."
    )
    parser.add_argument(
        "directory", type=Path, help="Existing scratch directory on the storage under test"
    )
    parser.add_argument("--files", type=int, default=512)
    parser.add_argument("--rounds", type=int, default=5)
    args = parser.parse_args()
    if min(args.files, args.rounds) < 1:
        parser.error("Counts must be positive")
    records = [
        Intent("folder", "hub", "bucket", f"sub/file-{i}", f"v{i}", 4096, f"{i:064x}")
        for i in range(args.files)
    ]
    samples = {1: [], 16: []}
    rng = random.Random(1954)
    with tempfile.TemporaryDirectory(dir=args.directory) as tmp:
        for rep in range(args.rounds):
            modes = list(samples)
            rng.shuffle(modes)
            for batch in modes:
                with IntentJournal(Path(tmp) / f"{rep}-{batch}.db") as journal:
                    start = time.perf_counter()
                    for offset in range(0, len(records), batch):
                        group = records[offset : offset + batch]
                        journal.begin_many(group)
                        journal.finish_many(group)
                    elapsed = time.perf_counter() - start
                    assert not journal.pending("folder", "hub", "bucket")
                samples[batch].append(1000 * elapsed / len(records))
    for batch, values in samples.items():
        print(
            json.dumps(
                {
                    "batch": batch,
                    "ms_per_file": values,
                    "median_ms_per_file": statistics.median(values),
                }
            )
        )


if __name__ == "__main__":
    main()
