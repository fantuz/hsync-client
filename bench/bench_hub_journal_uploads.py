# SPDX-License-Identifier: BSD-3-Clause
"""Time upload intents against an isolated loopback TLS hub and verify every success."""

import argparse
import hashlib
import itertools
import json
import os
import random
import secrets
import socket
import subprocess
import sys
import tempfile
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, contextmanager
from pathlib import Path

from bench.check_hub_journal_restart import _environment
from bench.hub_journal_pilot import Intent, IntentJournal

MODES = ("off", "per-file", "group-16")


@contextmanager
def live_hub(root, protocol):
    import requests

    from hsync_client.config import CONFIG
    from hsync_client.hub_http2 import close_hub_pools
    from hsync_client.ssl_utils import load_or_create_master_cert
    from hsync_client.utils.http import get_http_session

    cert = load_or_create_master_cert()
    key = secrets.token_hex(32)
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
    address = f"127.0.0.1:{port}"
    url = f"https://{address}"
    remote = root / "buckets"
    remote.mkdir()
    env = dict(
        os.environ,
        HSYNC_BUCKETS=str(remote),
        HSYNC_STATE_DIR=str(root / "hub-state"),
        HSYNC_ADMIN_KEY=key,
        HSYNC_SCRYPT_N="16",
        HSYNC_SCRYPT_MAXMEM="33554432",
        HSYNC_MIN_FREE_DISK_SPACE="0",
        HSYNC_COMPRESSION_ENABLED="false",
        HSYNC_RATE_LIMIT_DEFAULT="100000/minute",
        HSYNC_RATE_LIMIT_UPLOAD="100000/minute",
    )
    settings = root / "hypercorn.toml"
    settings.write_text(
        "keep_alive_timeout=180\nkeep_alive_max_requests=100000\nmax_app_queue_size=256\n"
    )
    headers = {"Authorization": f"Bearer hs_HsyncAdminBuiltinId01_{key}"}
    CONFIG.update(
        HTTP2_HUB=url if protocol == "2" else None,
        CA_CERT=cert.cert_file,
        NO_VERIFY_SSL=False,
        SERVER_CERT_FINGERPRINT=None,
        MASTER_CERT_FINGERPRINT=None,
        API={"buckets": url + "/api/v1/buckets"},
        REQUEST_HEADERS=headers,
        CID="TestClientX1234567890",
        HTTP_TIMEOUT=15,
        COMPRESSION_ENABLED=False,
        SERVER_COMPRESSION_ENABLED=False,
        TRANSFER_RETRY_ATTEMPTS=5,
        TRANSFER_RETRY_MIN_WAIT=0.1,
        TRANSFER_RETRY_MAX_WAIT=0.4,
        DRYRUN=False,
    )
    with (root / "hub.log").open("w") as log:
        proc = subprocess.Popen(
            [
                sys.executable,
                "-m",
                "hypercorn",
                "--config",
                str(settings),
                "--bind",
                address,
                "--certfile",
                cert.cert_file,
                "--keyfile",
                cert.key_file,
                "hsync_server.main:app",
            ],
            cwd=root,
            env=env,
            stdout=log,
            stderr=log,
        )
        wire_version = 20 if protocol == "2" else 11
        try:
            for _ in range(160):
                if proc.poll() is not None:
                    raise RuntimeError(
                        "Lab hub exited during startup. Check the server dependencies."
                    )
                try:
                    response = get_http_session().get(
                        url + "/health", verify=cert.cert_file, timeout=1
                    )
                    if response.status_code == 200 and response.raw.version == wire_version:
                        break
                except requests.RequestException:
                    pass
                time.sleep(0.05)
            else:
                raise RuntimeError(f"Lab hub did not negotiate HTTP/{protocol}")
            yield url, cert, headers, remote, wire_version
        finally:
            close_hub_pools()
            if proc.poll() is None:
                proc.terminate()
            try:
                proc.wait(timeout=10)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait()


def trial(root, hub, payloads, workers, mode, rep):
    from hsync_common.models.file import File

    from hsync_client import sync, sync_state, transfer
    from hsync_client.config import CONFIG
    from hsync_client.state_backend import resolve_bucket_folder
    from hsync_client.utils.http import get_http_session

    url, cert, headers, remote, wire_version = hub
    size = len(payloads[0][0])
    bucket = f"j-{size}-{workers}-{rep}-{mode}"
    folder = root / "local" / bucket
    folder.mkdir(parents=True)
    response = get_http_session().post(
        url + "/api/v1/buckets",
        params={"bucket": bucket},
        headers=headers,
        verify=cert.cert_file,
        timeout=5,
    )
    assert response.status_code == 201
    CONFIG.update(LOCAL_BUCKET=str(folder), REMOTE_BUCKET=bucket)
    folder_id, db_path = resolve_bucket_folder(str(folder))
    rows, files = [], []
    for i, (data, digest) in enumerate(payloads):
        path = folder / f"sample-{i:03}.bin"
        path.write_bytes(data)
        stat = path.stat()
        files.append(
            File(
                filepath=str(path),
                size=size,
                sha256sum=digest,
                mtime=stat.st_mtime,
                ctime=stat.st_ctime,
                permissions="644",
            )
        )
        rows.append(Intent(folder_id, cert.fingerprint, bucket, path.name, f"v{i}", size, digest))
    sync_state.get_sync_state_store()
    with ExitStack() as stack:
        sync._sync_cycle_active.set()
        stack.callback(sync._sync_cycle_active.clear)
        journal = stack.enter_context(IntentJournal(Path(db_path))) if mode != "off" else None
        pool = stack.enter_context(ThreadPoolExecutor(workers))
        barrier = threading.Barrier(workers, timeout=15)
        warm_lock = threading.Lock()

        def warm(_):
            barrier.wait()
            with warm_lock:
                check = get_http_session().get(url + "/health", verify=cert.cert_file, timeout=8)
                assert check.status_code == 200 and check.raw.version == wire_version

        def upload(index):
            if mode == "per-file":
                journal.begin_many([rows[index]])
            ok = transfer.upload_file(files[index], check_size=False)
            if ok and mode == "per-file":
                journal.finish_many([rows[index]])
            return ok

        list(pool.map(warm, range(workers)))
        outcomes = []
        start = time.perf_counter()
        for offset in range(0, len(rows), 16):
            group = rows[offset : offset + 16]
            if mode == "group-16":
                journal.begin_many(group)
            results = list(pool.map(upload, range(offset, offset + len(group))))
            if mode == "group-16":
                journal.finish_many(row for row, ok in zip(group, results, strict=True) if ok)
            outcomes.extend(results)
        sync_state.flush()
        elapsed = time.perf_counter() - start
        if journal:
            assert {row.path for row in journal.pending(folder_id, cert.fingerprint, bucket)} == {
                row.path for row, ok in zip(rows, outcomes, strict=True) if not ok
            }
    # A lost response can leave a committed file. Independently inspect the hub
    # namespace even when the client exhausted its retries.
    remote_after_failure = 0
    for row, ok in zip(rows, outcomes, strict=True):
        target = remote / bucket / row.path
        if target.is_file():
            with target.open("rb") as fp:
                assert hashlib.file_digest(fp, "sha256").hexdigest() == row.sha256
            remote_after_failure += int(not ok)
        elif ok:
            raise AssertionError(f"Confirmed file missing from hub: {row.path}")
    return {
        "size": size,
        "n": len(rows),
        "workers": workers,
        "mode": mode,
        "rep": rep,
        "elapsed": elapsed,
        "verified": sum(outcomes),
        "remote_after_failure": remote_after_failure,
    }


def measure(root, size, files, workers, protocol):
    rng = random.Random(31415)
    orders = list(itertools.permutations(MODES))
    rng.shuffle(orders)
    payloads = []
    for _ in range(files):
        data = rng.randbytes(size)
        payloads.append((data, hashlib.sha256(data).hexdigest()))
    failures = False
    with live_hub(root, protocol) as hub:
        for rep, order in enumerate(orders):
            for mode in order:
                result = trial(root, hub, payloads, workers, mode, rep)
                failures |= result["verified"] != files
                print(json.dumps(result), flush=True)
    return int(failures)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path, help="Scratch directory on the storage under test")
    parser.add_argument("--size", type=int, default=4096)
    parser.add_argument("--files", type=int, default=96)
    parser.add_argument("--workers", type=int, default=16)
    parser.add_argument("--protocol", choices=("1.1", "2"), default="2")
    args = parser.parse_args()
    if min(args.size, args.files, args.workers) < 1:
        parser.error("Size, files and workers must be positive")
    with tempfile.TemporaryDirectory(dir=args.directory.resolve()) as temp:
        root = Path(temp)
        cmd = [
            sys.executable,
            "-m",
            "bench.bench_hub_journal_uploads",
            "_measure",
            str(args.size),
            str(args.files),
            str(args.workers),
            args.protocol,
        ]
        return subprocess.run(cmd, cwd=root, env=_environment(root, None), check=False).returncode


if __name__ == "__main__":
    if sys.argv[1:2] == ["_measure"]:
        sys.exit(measure(Path.cwd(), *map(int, sys.argv[2:5]), sys.argv[5]))
    sys.exit(main())
