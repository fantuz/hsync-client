# SPDX-License-Identifier: BSD-3-Clause
"""One 16-file group with mixed hub states and two successive client exits."""

import hashlib
import json
import os
import time
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from bench import check_hub_journal_restart as lab
from bench.hub_journal_pilot import Intent, IntentJournal

_CASE = "mixed"
_PREFIX = 4096
_FILE_SIZE = 32768
_COUNT = 16


def _rows():
    local, hub, bucket = lab._scope(_CASE)
    for path in sorted(Path(local).glob("*.bin")):
        yield Intent(
            local,
            hub,
            bucket,
            path.name,
            str(path.stat().st_mtime_ns),
            path.stat().st_size,
            hashlib.sha256(path.read_bytes()).hexdigest(),
        )


def worker(stage):
    from hsync_common.models.file import File

    from hsync_client import transfer
    from hsync_client.config import CONFIG
    from hsync_client.utils.http import get_http_session

    lab._configure_client(_CASE, stage)
    with IntentJournal(lab._root() / "mixed.db") as journal:
        if stage == "prepare":
            rows = list(_rows())
            journal.begin_many(rows)

            for index, row in enumerate(rows[:9]):
                path = Path(row.folder_id) / row.path
                if index < 6:
                    file = File.get(str(path))
                    assert file and transfer.upload_file(file, check_size=False)
                else:
                    response = get_http_session().post(
                        CONFIG["API"]["buckets"] + "/mixed/files",
                        headers=CONFIG["REQUEST_HEADERS"],
                        verify=CONFIG["CA_CERT"],
                        timeout=10,
                        data={
                            "cid": CONFIG["CID"],
                            "sha256sum": row.sha256,
                            "size": row.size,
                            "offset": 0,
                            "permissions": "644",
                        },
                        files={
                            "file": (
                                row.path,
                                path.read_bytes()[:_PREFIX],
                                "application/octet-stream",
                            )
                        },
                    )
                    assert response.status_code == 202

        else:
            rows = journal.pending(*lab._scope(_CASE))
            assert len(rows) == _COUNT
            with ThreadPoolExecutor(4) as pool:
                accepted = list(pool.map(lab._confirm, rows))
            assert sum(accepted) == 14
            if stage == "finish":
                journal.finish_many(row for row, ok in zip(rows, accepted, strict=True) if ok)
                return
        (lab._root() / (stage + ".ready")).touch()
        # The parent kills this process after the hub work and before local retirement.
        while True:
            time.sleep(60)


def run():
    import requests

    folder, _, _ = lab._scope(_CASE)
    local = Path(folder)
    local.mkdir()
    expected = {}
    for i in range(_COUNT):
        path = local / f"{i:02}.bin"
        data = bytes([i]) * _FILE_SIZE
        path.write_bytes(data)
        expected[path.name] = hashlib.sha256(data).hexdigest()
    url = os.environ["PILOT_URL"]
    reply = requests.post(
        url + "/api/v1/buckets",
        params={"bucket": _CASE},
        headers={"Authorization": "Bearer " + os.environ["HSYNC_API_KEY"]},
        timeout=5,
    )
    assert reply.status_code == 201
    for stage in ("prepare", "recover", "finish"):
        label = "group-" + stage
        with lab._process([str(lab._SCRIPT), "_group", stage], label, os.environ) as proc:
            if stage == "finish":
                lab._finished(proc, label)
            else:

                def ready(proc=proc, label=label, stage=stage):
                    if proc.poll() is not None:
                        lab._finished(proc, label)
                        raise RuntimeError("Worker exited before the group crash")
                    return (lab._root() / (stage + ".ready")).exists()

                lab._wait(ready, f"Missing group crash marker for {stage}")
        if stage == "prepare":
            changed = local / "14.bin"
            st = changed.stat()
            changed.write_bytes(b"x" * _FILE_SIZE)
            os.utime(changed, ns=(st.st_atime_ns, st.st_mtime_ns))
            (local / "15.bin").unlink()
        if stage != "finish":
            assert lab._pending_count(_CASE) == _COUNT
    with IntentJournal(lab._root() / "mixed.db") as journal:
        assert [row.path for row in journal.pending(*lab._scope(_CASE))] == ["14.bin", "15.bin"]
    target = lab._root() / "buckets" / _CASE
    for i, (name, digest) in enumerate(expected.items()):
        path = target / name
        if i < 14:
            assert hashlib.sha256(path.read_bytes()).hexdigest() == digest
        else:
            assert not path.exists()
    for stage, states, offsets in [
        ("recover", {"complete": 6, "resumable": 3, "new": 5}, {0: 5, _PREFIX: 3}),
        ("finish", {"complete": 14}, {}),
    ]:
        trace = lab._request_trace(_CASE, stage)
        assert all(row["http"] == "2" for row in trace)
        assert Counter(row["status"] for row in trace if row["event"] == "checkpoint") == states
        uploads = [r for r in trace if r["method"] == "POST" and r["path"].endswith("/files")]
        assert sum(r["event"] == "request" for r in uploads) == sum(offsets.values())
        assert (
            Counter(r["offset"] for r in uploads if r["event"] == "response" and r["status"] == 201)
            == offsets
        )
    print(
        json.dumps(
            {
                "case": _CASE,
                "initial_intents": _COUNT,
                "client_kills": 2,
                "posts_per_recovery": [8, 0],
                "verified_files": 14,
                "deferred": 2,
            }
        ),
        flush=True,
    )
