# SPDX-License-Identifier: BSD-3-Clause
"""Opt-in process-crash checks for the benchmark-only upload journal.

Run with the current client, its sibling server and the development/blackbox
dependencies installed. The optional baseline is an existing compatible client
checkout. Each child uses a temporary device identity, state, files and hub.
Results are JSON lines on stdout. Processes are killed while the OS stays alive.
"""

import argparse
import asyncio
import gzip
import hashlib
import json
import os
import re
import secrets
import socket
import subprocess
import sys
import tempfile
import time
from contextlib import contextmanager
from pathlib import Path

_SCRIPT = Path(__file__).resolve()
_CLIENT = _SCRIPT.parents[1]
_FILENAME = "payload.bin"
_CID = "TestClientX1234567890"
_CASES = ("lost", "partial", "fresh", "changed", "missing", "unavailable", "both")
_SIZES = {"partial": 131072, "fresh": 131072}
_PREFIX = 16384


def _root():
    return Path(os.environ["PILOT_ROOT"])


def _trace(event, **fields):
    with (_root() / "trace.jsonl").open("a") as fp:
        print(json.dumps({"event": event, **fields}), file=fp)


async def _pause(bucket, point):
    (_root() / (bucket + ".paused")).write_text(str(point))
    await asyncio.Event().wait()


async def _asgi(scope, receive, send):
    from hsync_server.main import app

    if scope["type"] != "http":
        await app(scope, receive, send)
        return
    path = scope["path"]
    parts = path.split("/")
    bucket = parts[4] if len(parts) > 4 and parts[3] == "buckets" else ""
    role = dict(scope["headers"]).get(b"x-pilot-role", b"cli").decode()
    fields = {
        "bucket": bucket,
        "role": role,
        "method": scope["method"],
        "path": path,
        "http": scope["http_version"],
    }
    _trace("request", **fields)
    probe = path.endswith("/upload-status")
    if probe and (_root() / (bucket + ".unavailable")).exists():
        await send({"type": "http.response.start", "status": 503, "headers": []})
        await send({"type": "http.response.body", "body": b""})
        _trace("unavailable", **fields)
        return
    upload = scope["method"] == "POST" and path.endswith("/files")
    preamble = bytearray()
    checkpoint = bytearray()

    async def watch_body():
        msg = await receive()
        if upload and msg["type"] == "http.request":
            if preamble and role == "first" and bucket == "fresh":
                await _pause(bucket, "mid-multipart")
            preamble.extend(msg.get("body", b"")[: max(0, 4096 - len(preamble))])
        return msg

    async def watch_response(msg):
        if msg["type"] == "http.response.start":
            match = re.search(rb'name="offset"\r\n\r\n(\d+)', preamble)
            _trace(
                "response", status=msg["status"], offset=int(match[1]) if match else None, **fields
            )
            if upload and role == "first" and msg["status"] in (201, 202):
                await _pause(bucket, msg["status"])
        if probe and msg["type"] == "http.response.body":
            checkpoint.extend(msg.get("body", b""))
            if not msg.get("more_body"):
                # A full CLI control may advertise gzip; the instrumented worker
                # requests identity encoding. Keep the server response untouched.
                data = gzip.decompress(checkpoint) if checkpoint[:2] == b"\x1f\x8b" else checkpoint
                _trace("checkpoint", **json.loads(data), **fields)
        await send(msg)

    await app(scope, watch_body, watch_response)


def _serve():
    from hypercorn.asyncio import serve
    from hypercorn.config import Config

    conf = Config()
    conf.bind = ["127.0.0.1:" + os.environ["PILOT_URL"].rsplit(":", 1)[1]]
    conf.certfile = os.environ["PILOT_CA"]
    conf.keyfile = os.environ["PILOT_KEY"]
    asyncio.run(serve(_asgi, conf))


def _scope(case):
    fingerprint = hashlib.sha256(Path(os.environ["PILOT_CA"]).read_bytes()).hexdigest()
    return str(_root() / ("local-" + case)), os.environ["PILOT_URL"] + "|" + fingerprint, case


def _configure_client(case, role):
    from hsync_client import transfer
    from hsync_client.config import CONFIG
    from hsync_client.utils.http import get_http_session

    if not Path(transfer.__file__).resolve().is_relative_to(Path(os.environ["PILOT_CLIENT"])):
        raise RuntimeError("Worker imported the wrong client checkout")
    local, _, _ = _scope(case)
    url, ca = os.environ["PILOT_URL"], os.environ["PILOT_CA"]
    headers = {
        "Authorization": "Bearer " + os.environ["HSYNC_API_KEY"],
        "X-Pilot-Role": role,
        "Accept-Encoding": "identity",
    }
    CONFIG.update(
        HTTP2_HUB=url,
        CA_CERT=ca,
        NO_VERIFY_SSL=False,
        SERVER_CERT_FINGERPRINT=None,
        MASTER_CERT_FINGERPRINT=None,
        API={"buckets": url + "/api/v1/buckets"},
        REMOTE_BUCKET=case,
        LOCAL_BUCKET=local,
        REQUEST_HEADERS=headers,
        CID=_CID,
        COMPRESSION_ENABLED=False,
        SERVER_COMPRESSION_ENABLED=False,
        TRANSFER_RETRY_ATTEMPTS=1,
        HTTP_TIMEOUT=15,
        DRYRUN=False,
    )
    session = get_http_session()
    session.trust_env = False
    session.verify = ca
    session.headers.update(headers)
    return session


def _confirm(row):
    """Validate one current source and resolve its previous hub write."""
    from hsync_common.models.file import File

    from hsync_client import transfer
    from hsync_client.config import CONFIG

    if (row.folder_id, row.hub_id, row.bucket) != _scope(CONFIG["REMOTE_BUCKET"]):
        return False
    path = Path(CONFIG["LOCAL_BUCKET"]) / row.path
    if not path.is_file():
        return False  # Defer stale intents to normal inventory reconciliation.
    stat = path.stat()
    with path.open("rb") as fp:
        digest = hashlib.file_digest(fp, "sha256").hexdigest()
    if (str(stat.st_mtime_ns), stat.st_size, digest) != (row.version, row.size, row.sha256):
        return False
    file = File.get(str(path))
    assert file
    file.sha256sum = digest  # Verified afresh, including same-size/same-mtime changes.
    try:
        transfer._upload_file_attempt(file, confirm_checkpoint=True)
    except (transfer.RequestException, transfer.ServerError, transfer.PermanentUploadError):
        return False  # No confirmed receipt; leave the intent for a later restart.
    return True


def _worker(case, mode):
    from hsync_common.models.file import File

    from hsync_client import transfer

    role = "first" if mode.startswith("first") else "recovery"
    session = _configure_client(case, role)
    path = Path(_scope(case)[0]) / _FILENAME
    if mode in {"first-baseline", "baseline"}:
        file = File.get(str(path))
        assert file and transfer.upload_file(file, check_size=False)
        return
    from hub_journal_pilot import Intent, IntentJournal

    with IntentJournal(_root() / (case + ".db")) as journal:
        if role == "first":
            file = File.get(str(path))
            assert file and file.sha256sum
            row = Intent(
                *_scope(case), _FILENAME, str(path.stat().st_mtime_ns), file.size, file.sha256sum
            )
            journal.begin_many([row])
            if case in {"changed", "missing"}:
                asyncio.run(_pause(case, "intent-only"))
            elif case == "partial":
                # A complete short multipart request creates a real nonzero
                # checkpoint. An interrupted first POST need not create one.
                session.post(
                    os.environ["PILOT_URL"] + "/api/v1/buckets/" + case + "/files",
                    data={
                        "cid": _CID,
                        "sha256sum": row.sha256,
                        "size": row.size,
                        "offset": 0,
                        "permissions": "644",
                    },
                    files={
                        "file": (_FILENAME, path.read_bytes()[:_PREFIX], "application/octet-stream")
                    },
                    timeout=20,
                ).raise_for_status()
            else:
                assert transfer.upload_file(file, check_size=False)
            return
        [row] = journal.pending(*_scope(case))
        if _confirm(row):
            journal.finish_many([row])


def _environment(root, baseline):
    # Keep the Python installation/import paths, and Windows OS/library paths.
    # Do not inherit proxy settings, trust stores, user credentials or HSYNC config.
    runtime = {
        k: os.environ[k]
        for k in ("PATH", "SYSTEMROOT", "WINDIR", "LD_LIBRARY_PATH", "DYLD_LIBRARY_PATH", "LANG")
        if k in os.environ
    }
    roots = [_CLIENT, _CLIENT.parent / "hsync-common", _CLIENT.parent / "hsync-server"]
    import_paths = [str(p) for p in roots if p.is_dir()] + [
        str(Path(p).resolve()) for p in sys.path if p
    ]
    device = root / "device"
    home = root / "home"
    home.mkdir()
    temp = root / "tmp"
    temp.mkdir()
    return {
        **runtime,
        "PYTHONPATH": os.pathsep.join(dict.fromkeys(import_paths)),
        "PYTHONDONTWRITEBYTECODE": "1",
        "PILOT_ROOT": str(root),
        "PILOT_CLIENT": str(_CLIENT),
        "PILOT_BASELINE": str(baseline or ""),
        "HSYNC_DEVICE_DIR": str(device),
        "HSYNC_LOG_LEVEL": "WARNING",
        "HOME": str(home),
        "USERPROFILE": str(home),
        "APPDATA": str(home),
        "LOCALAPPDATA": str(home),
        "XDG_CONFIG_HOME": str(home),
        "XDG_DATA_HOME": str(home),
        "XDG_CACHE_HOME": str(home),
        "XDG_STATE_HOME": str(home),
        "TMP": str(temp),
        "TEMP": str(temp),
        "TMPDIR": str(temp),
        "NO_PROXY": "127.0.0.1",
    }


@contextmanager
def _process(args, log, env):
    with (_root() / (log + ".log")).open("ab") as fp:
        proc = subprocess.Popen([sys.executable, *args], cwd=_root(), env=env, stdout=fp, stderr=fp)
    try:
        yield proc
    finally:
        if proc.poll() is None:
            proc.kill()
        proc.wait(timeout=10)


def _wait(check, description):
    until = time.monotonic() + 20
    while time.monotonic() < until:
        if check():
            return
        time.sleep(0.05)
    raise TimeoutError(description)


def _finished(proc, log):
    if proc.wait(timeout=30):
        message = (_root() / (log + ".log")).read_text(errors="replace")[-1600:]
        for key in ("HSYNC_API_KEY", "HSYNC_ADMIN_KEY"):
            message = message.replace(os.environ[key], "[redacted]")
        raise RuntimeError(f"{log} failed: {message}")


def _request_trace(case, role):
    records = [json.loads(line) for line in (_root() / "trace.jsonl").read_text().splitlines()]
    return [r for r in records if r["bucket"] == case and r["role"] == role]


def _pending_count(case):
    from hub_journal_pilot import IntentJournal

    with IntentJournal(_root() / (case + ".db")) as journal:
        return len(journal.pending(*_scope(case)))


@contextmanager
def _server():
    import requests

    env = {
        **os.environ,
        "HSYNC_BUCKETS": str(_root() / "buckets"),
        "HSYNC_STATE_DIR": str(_root() / "server-state"),
        "HSYNC_MIN_FREE_DISK_SPACE": "0",
        "HSYNC_RATE_LIMIT_DEFAULT": "100000/minute",
        "HSYNC_RATE_LIMIT_UPLOAD": "100000/minute",
        "HSYNC_RATE_LIMIT_DOWNLOAD": "100000/minute",
        "HSYNC_SCRYPT_N": "16",
        "HSYNC_SCRYPT_MAXMEM": "33554432",
    }
    with _process([str(_SCRIPT), "_server"], "hub", env) as proc:

        def ready():
            if proc.poll() is not None:
                _finished(proc, "hub")
                raise RuntimeError("Hub exited before becoming ready")
            try:
                return requests.get(os.environ["PILOT_URL"] + "/health", timeout=0.5).ok
            except requests.RequestException:
                return False

        _wait(ready, "Hub did not become healthy")
        yield


def _run_client(case, env, mode):
    log = case + "-" + mode
    if mode == "cli":
        url = os.environ["PILOT_URL"]
        args = [
            "-m",
            "hsync_client.main",
            "server",
            "--once",
            "--server-url",
            url,
            "--ca-cert",
            os.environ["PILOT_CA"],
            "-b",
            case,
            "-p",
            _scope(case)[0],
        ]
        if env["PILOT_CLIENT"] == str(_CLIENT):
            args.append("--http2")
    else:
        args = [str(_SCRIPT), "_worker", case, mode]
    with _process(args, log, env) as proc:
        if mode.startswith("first"):

            def paused():
                if proc.poll() is not None:
                    _finished(proc, log)
                    raise RuntimeError("Worker exited before the requested crash")
                return (_root() / (case + ".paused")).exists()

            _wait(paused, f"No crash marker in {case}")
        else:
            _finished(proc, log)
        # _process kills the first client before returning. It waits for it
        # before the supervisor opens the DB or launches the replacement.


def _assert_received(case, after):
    base = case.endswith("base")
    assert all(row["http"] == ("1.1" if base else "2") for row in after), (case, after)
    posts = [
        (row["offset"], row["status"])
        for row in after
        if row["event"] == "response" and row["method"] == "POST" and row["path"].endswith("/files")
    ]
    requests_sent = [
        row
        for row in after
        if row["event"] == "request" and row["method"] == "POST" and row["path"].endswith("/files")
    ]
    assert len(requests_sent) == len(posts), (case, "unacknowledged extra POST", requests_sent)
    checkpoints = [(r["status"], r["offset"]) for r in after if r["event"] == "checkpoint"]
    expected = {
        "partial": [(_PREFIX, 201)],
        "fresh": [(0, 201)],
        "plainh2": [(0, 409)],
        "plainbase": [(0, 409)],
    }
    assert posts == expected.get(case, []), (case, posts)
    if case in {"lost", "both", "unavailable"}:
        assert checkpoints == [("complete", 0)]
    if case == "partial":
        assert checkpoints == [("resumable", _PREFIX)]
    if case == "fresh":
        assert checkpoints == [("new", 0)]
    if case in {"changed", "missing"}:
        assert not after
    if case.startswith("full"):
        assert any(r["method"] == "GET" and r["path"].endswith("/files") for r in after)
    return posts, checkpoints


def _case(case, servers):
    import requests

    baseline = case.startswith(("plain", "full"))
    local = Path(_scope(case)[0])
    local.mkdir()
    src = local / _FILENAME
    content = (b"0123456789abcdef" * 8192)[: _SIZES.get(case, 8192)]
    src.write_bytes(content)
    digest = hashlib.sha256(content).hexdigest()
    dest = _root() / "buckets" / case / _FILENAME
    r = requests.post(
        os.environ["PILOT_URL"] + "/api/v1/buckets",
        params={"bucket": case},
        headers={"Authorization": "Bearer " + os.environ["HSYNC_API_KEY"]},
        timeout=6,
    )
    assert r.status_code == 201, (case, r.status_code)
    env = {**os.environ, "HSYNC_STATE_DIR": str(_root() / ("client-state-" + case))}
    if case.endswith("base"):
        env["PILOT_CLIENT"] = env["PILOT_BASELINE"]
        env["PYTHONPATH"] = env["PILOT_CLIENT"] + os.pathsep + env["PYTHONPATH"]
    _run_client(case, env, "first-baseline" if baseline else "first")
    point = (_root() / (case + ".paused")).read_text()
    if point == "201":
        assert hashlib.sha256(dest.read_bytes()).hexdigest() == digest
    if point == "202":
        assert Path(str(dest) + ".part").stat().st_size == _PREFIX
    if point == "mid-multipart":
        assert not dest.exists()
    if not baseline:
        assert _pending_count(case) == 1
    if case == "both":
        servers.close()
        servers.enter_context(_server())
    if case == "changed":
        st = src.stat()
        src.write_bytes(b"X" * len(content))
        os.utime(src, ns=(st.st_atime_ns, st.st_mtime_ns))
    if case == "missing":
        src.unlink()
    marker = _root() / (case + ".unavailable")
    if case == "unavailable":
        marker.touch()
    mode = "cli" if case.startswith("full") else ("baseline" if baseline else "recover")
    _run_client(case, env, mode)
    if case == "unavailable":
        rows = _request_trace(case, "recovery")
        assert _pending_count(case) == 1 and any(r["event"] == "unavailable" for r in rows)
        assert not any(r["method"] == "POST" for r in rows)
        marker.unlink()
        _run_client(case, env, mode)
    after = _request_trace(case, "cli" if mode == "cli" else "recovery")
    posts, checkpoints = _assert_received(case, after)
    stale = case in {"changed", "missing"}
    count = None if baseline else _pending_count(case)
    assert baseline or count == int(stale)
    if stale:
        assert not dest.exists()
    else:
        assert hashlib.sha256(dest.read_bytes()).hexdigest() == digest
    print(
        json.dumps(
            {
                "case": case,
                "kill_point": point,
                "checkpoints": checkpoints,
                "file_posts_offset_status": posts,
                "pending_intents": count,
                "sha256": None if stale else digest,
                "recovery_requests": [
                    r["method"] + " " + r["path"] for r in after if r["event"] == "request"
                ],
            }
        ),
        flush=True,
    )


def _driver():
    from contextlib import ExitStack

    from hsync_client.ssl_utils import load_or_create_master_cert

    cert = load_or_create_master_cert()
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
    secret = secrets.token_hex(32)
    os.environ.update(
        PILOT_URL=f"https://127.0.0.1:{port}",
        PILOT_CA=cert.cert_file,
        PILOT_KEY=cert.key_file,
        HSYNC_ADMIN_KEY=secret,
        HSYNC_API_KEY="hs_HsyncAdminBuiltinId01_" + secret,
        REQUESTS_CA_BUNDLE=cert.cert_file,
    )
    (_root() / "buckets").mkdir()
    cases = (*_CASES, "plainh2", "fullh2")
    if os.environ["PILOT_BASELINE"]:
        cases += ("plainbase", "fullbase")
    with ExitStack() as servers:
        servers.enter_context(_server())
        for case in cases:
            _case(case, servers)
        from bench.hub_journal_group import run

        run()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--baseline-client", type=Path, help="Optional compatible pre-H2 client source checkout"
    )
    args = parser.parse_args()
    baseline = args.baseline_client.resolve() if args.baseline_client else None
    if baseline and not (baseline / "hsync_client" / "transfer.py").is_file():
        parser.error("--baseline-client must contain hsync_client/transfer.py")
    with tempfile.TemporaryDirectory(prefix="hsync-journal-check-") as tmp:
        root = Path(tmp)
        subprocess.run(
            [sys.executable, str(_SCRIPT), "_driver"],
            cwd=root,
            env=_environment(root, baseline),
            check=True,
        )


if __name__ == "__main__":
    match sys.argv[1:]:
        case ["_group", stage]:
            from bench.hub_journal_group import worker

            worker(stage)
        case ["_server"]:
            _serve()
        case ["_driver"]:
            _driver()
        case ["_worker", case, mode]:
            _worker(case, mode)
        case _:
            main()
