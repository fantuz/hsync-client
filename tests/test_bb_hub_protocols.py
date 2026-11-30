# SPDX-License-Identifier: BSD-3-Clause
"""Run the installed client against Caddy and a real hub over loopback TLS."""

import hashlib
import json
import os
import subprocess
import sys
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urlsplit

import pytest
import requests

from .conftest import BB_CLIENT_CID, _free_port

pytestmark = pytest.mark.skipif(
    os.environ.get("HSYNC_BB_HUB_PROTOCOLS") != "1",
    reason="set HSYNC_BB_HUB_PROTOCOLS=1 and install Caddy to test the hub wire protocols",
)

WORKERS = 16
FILE_SIZE = 4 * 1024 * 1024
PREFIX_SIZE = FILE_SIZE // 2
LOST_BUCKET = "lost-receipt"


class _BatchGate(BaseHTTPRequestHandler):
    """Release a batch only when every client worker has reached Caddy."""

    protocol_version = "HTTP/1.1"

    def do_GET(self):
        path = urlsplit(self.path).path
        if path.endswith("/files/download"):
            self._truncate_download()
            return
        try:
            self.server.batches[path].wait()
        except threading.BrokenBarrierError:
            self.send_error(504, "Fewer than 16 simultaneous transfers reached Caddy")
        else:
            self.send_response(204)
            self.end_headers()

    def log_message(self, *_args):
        pass

    def _truncate_download(self):
        """Drop the origin connection after a prefix reaches the real client."""
        hub = self.server.hub
        # The hub selects identity for Range requests. Fetch just the genuine
        # prefix even when this hub normally compresses .bin downloads.
        headers = {
            "Authorization": self.headers["Authorization"],
            "Range": f"bytes=0-{PREFIX_SIZE - 1}",
        }
        with requests.get(
            hub.base_url + self.path, headers=headers, verify=hub.cert_file, timeout=10, stream=True
        ) as response:
            assert response.status_code == 206, response.status_code
            self.send_response(200)
            self.send_header("Content-Type", response.headers["Content-Type"])
            # This route emulates an interrupted full GET of payload-00.bin.
            self.send_header("Content-Length", str(FILE_SIZE))
            self.end_headers()
            self.wfile.write(response.raw.read(PREFIX_SIZE))
            self.wfile.flush()
            deadline = time.monotonic() + 5
            while time.monotonic() < deadline:
                if self.server.partial.exists() and self.server.partial.stat().st_size:
                    break
                time.sleep(0.02)
        # Closing an incomplete HTTP/1.1 body makes Caddy reset the stream.
        self.close_connection = True


@pytest.fixture
def batch_gate(tmp_path, restartable_live_server):
    class GateServer(ThreadingHTTPServer):
        request_queue_size = 32

    with GateServer(("127.0.0.1", 0), _BatchGate) as server:
        server.hub = restartable_live_server
        server.partial = tmp_path / "destination" / "payload-00.bin.part"
        server.batches = {
            path: threading.Barrier(WORKERS, timeout=25) for path in ("/uploads", "/downloads")
        }
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            yield f"http://127.0.0.1:{server.server_port}"
        finally:
            for gate in server.batches.values():
                gate.abort()
            server.shutdown()
            thread.join(timeout=5)


@pytest.fixture
def edge(tmp_path, restartable_live_server, bb_restartable_bucket, batch_gate):
    hub = restartable_live_server
    base = f"https://127.0.0.1:{_free_port()}"
    access = tmp_path / "access.jsonl"
    log = tmp_path / "caddy.log"
    config = tmp_path / "Caddyfile"
    files = f"/api/v1/buckets/{bb_restartable_bucket}/files"
    config.write_text(
        f"""{{
    admin off
    auto_https off
    servers {{
        protocols h1 h2 h3
    }}
}}
(origin) {{
    transport http {{
        versions 1.1
        tls_trust_pool file "{Path(hub.cert_file).as_posix()}"
    }}
}}
{base} {{
    bind 127.0.0.1
    tls "{Path(hub.cert_file).as_posix()}" "{Path(hub.key_file).as_posix()}"
    log {{
        output file "{access.as_posix()}" {{
            roll_disabled
        }}
        format json
    }}
    @upload {{
        method POST
        path {files}
    }}
    @download {{
        method GET
        path {files}/download
        not header Range *
    }}
    forward_auth @upload {batch_gate} {{
        uri /uploads
    }}
    forward_auth @download {batch_gate} {{
        uri /downloads
    }}
    @lost {{
        method POST
        path /api/v1/buckets/{LOST_BUCKET}/files
    }}
    @truncated {{
        method GET
        path {files}/download
        query filename=payload-00.bin
        not header Range *
    }}
    handle @truncated {{
        reverse_proxy {batch_gate} {{
            flush_interval -1
        }}
    }}
    handle @lost {{
        reverse_proxy {hub.base_url} {{
            import origin
            @committed status 201
            handle_response @committed {{
                respond 503
            }}
        }}
    }}
    handle {{
        reverse_proxy {hub.base_url} {{
            import origin
        }}
    }}
}}
""",
        encoding="utf-8",
    )
    env = {
        **os.environ,
        "XDG_CONFIG_HOME": str(tmp_path / "config"),
        "XDG_DATA_HOME": str(tmp_path / "data"),
    }
    with log.open("w", encoding="utf-8") as output:
        proc = subprocess.Popen(
            [os.environ.get("CADDY_BIN", "caddy"), "run", "--config", str(config)],
            stdin=subprocess.DEVNULL,
            stdout=output,
            stderr=subprocess.STDOUT,
            env=env,
        )
        try:
            deadline = time.monotonic() + 12
            while proc.poll() is None and time.monotonic() < deadline:
                try:
                    ready = requests.get(base + "/health", verify=hub.cert_file, timeout=0.5)
                    if ready.ok:
                        break
                except requests.RequestException:
                    pass
                time.sleep(0.1)
            else:
                pytest.fail("Caddy failed to reach the hub:\n" + log.read_text(encoding="utf-8"))
            yield base, access
        finally:
            if proc.poll() is None:
                proc.terminate()
                try:
                    proc.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    proc.kill()
                    proc.wait(timeout=5)
            print(log.read_text(encoding="utf-8")[-4000:])


def _sync(hub, base, flag, directory, bucket, direction, *extra_flags):
    client = Path(sys.executable).with_name("hsync.exe" if os.name == "nt" else "hsync")
    env = {k: v for k, v in os.environ.items() if not k.startswith("HSYNC_")}
    env.update(
        HSYNC_API_KEY=hub.api_key,
        HSYNC_DEVICE_DIR=str(directory.parent / "device"),
        HSYNC_LOCKS_DIR=str(directory.parent / "locks"),
        HSYNC_STATE_DIR=str(directory.parent / (directory.name + "-state")),
        NO_PROXY="127.0.0.1,localhost",
        no_proxy="127.0.0.1,localhost",
    )
    result = subprocess.run(
        [
            str(client),
            "server",
            "--server-url",
            base,
            "--ca-cert",
            hub.cert_file,
            flag,
            "-b",
            bucket,
            "-p",
            str(directory),
            "--once",
            "--sync-direction",
            direction,
            "--no-autotune",
            "--max-concurrent-transfers",
            str(WORKERS),
            "--no-compression",
            "--no-delta",
            "--min-free-disk-space",
            "0",
            *extra_flags,
        ],
        capture_output=True,
        text=True,
        timeout=120,
        env=env,
    )
    # pytest includes this log if a later wire or digest assertion fails.
    print(result.stdout, result.stderr, sep="\n")
    assert result.returncode == 0


def _access_log(access, method, path):
    records = (json.loads(line) for line in access.read_text(encoding="utf-8").splitlines())
    return [
        row
        for row in records
        if row["request"]["method"] == method and urlsplit(row["request"]["uri"]).path == path
    ]


def _file_hash(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


@pytest.mark.parametrize(("flag", "wire"), [("--http2", "HTTP/2.0"), ("--http3", "HTTP/3.0")])
def test_hub_transfers(tmp_path, restartable_live_server, bb_restartable_bucket, edge, flag, wire):
    hub = restartable_live_server
    bucket = bb_restartable_bucket
    base, access = edge
    source, destination = tmp_path / "source", tmp_path / "destination"
    source.mkdir()
    destination.mkdir()
    expected = {}
    for i in range(WORKERS):
        path = source / f"payload-{i:02d}.bin"
        path.write_bytes(hashlib.shake_256(path.name.encode()).digest(FILE_SIZE + i))
        os.utime(path, (time.time() - 60,) * 2)
        expected[path.name] = _file_hash(path)

    first = "payload-00.bin"
    with (source / first).open("rb") as stream:
        prefix = stream.read(PREFIX_SIZE)
    files = f"/api/v1/buckets/{bucket}/files"
    headers = {"Authorization": f"Bearer {hub.api_key}"}
    auth = {"headers": headers, "verify": hub.cert_file, "timeout": 10}
    partial = requests.post(
        hub.base_url + files,
        data={"cid": BB_CLIENT_CID, "size": FILE_SIZE, "sha256sum": expected[first]},
        files={"file": (first, prefix)},
        **auth,
    )
    assert partial.status_code == 202, partial.text
    hub.restart()
    status = requests.get(
        hub.base_url + files + "/upload-status",
        params={"filename": first, "sha256sum": expected[first], "size": FILE_SIZE},
        **auth,
    )
    assert status.json()["offset"] == PREFIX_SIZE, status.text
    _sync(hub, base, flag, source, bucket, "upload-only")
    uploads = _access_log(access, "POST", files)
    assert len(uploads) == WORKERS
    assert all(r["request"]["proto"] == wire and r["status"] == 201 for r in uploads)
    assert len({r["request"]["remote_port"] for r in uploads}) == 1
    # The resumed request contains only the suffix plus multipart metadata.
    assert sum(PREFIX_SIZE < r["bytes_read"] < PREFIX_SIZE + 16_384 for r in uploads) == 1

    hub.restart()
    listing = requests.get(hub.base_url + files, **auth)
    assert listing.status_code == 200, listing.text
    assert {f["filepath"]: f["sha256sum"] for f in listing.json()} == expected
    _sync(hub, base, flag, destination, bucket, "download-only")
    downloads = _access_log(access, "GET", files + "/download")
    assert len(downloads) == WORKERS + 1
    assert all(r["request"]["proto"] == wire for r in downloads)
    assert len({r["request"]["remote_port"] for r in downloads if r["status"] == 200}) == 1
    assert sum(r["status"] == 200 for r in downloads) == WORKERS
    (resume,) = [r for r in downloads if r["status"] == 206]
    (byte_range,) = resume["request"]["headers"]["Range"]
    assert byte_range.startswith("bytes=") and byte_range.endswith("-")
    offset = int(byte_range[6:-1])
    assert 0 < offset <= PREFIX_SIZE and resume["size"] == FILE_SIZE - offset
    assert parse_qs(urlsplit(resume["request"]["uri"]).query)["filename"] == [first]
    assert {p.name: _file_hash(p) for p in destination.glob("payload-*.bin")} == expected
    assert not (destination / (first + ".part")).exists()

    # Replace just the origin's successful 201. A small file skips the ordinary
    # preflight, so its one status GET must be recovery after the missing receipt.
    made = requests.post(hub.base_url + "/api/v1/buckets", params={"bucket": LOST_BUCKET}, **auth)
    assert made.status_code == 201, made.text
    isolated = tmp_path / "lost"
    isolated.mkdir()
    sample = isolated / "receipt.bin"
    sample.write_bytes(b"commit before reply")
    os.utime(sample, (time.time() - 60,) * 2)
    _sync(hub, base, flag, isolated, LOST_BUCKET, "upload-only", "--upload-journal")
    lost_files = f"/api/v1/buckets/{LOST_BUCKET}/files"
    (post,) = _access_log(access, "POST", lost_files)
    (probe,) = _access_log(access, "GET", lost_files + "/upload-status")
    assert post["request"]["proto"] == probe["request"]["proto"] == wire
    assert post["status"] == 503 and probe["status"] == 200 and post["ts"] <= probe["ts"]
    assert parse_qs(urlsplit(probe["request"]["uri"]).query)["sha256sum"] == [_file_hash(sample)]
    actual = requests.get(
        hub.base_url + lost_files + "/download",
        params={"filename": sample.name, "cid": BB_CLIENT_CID},
        **auth,
    )
    assert actual.status_code == 200 and actual.content == sample.read_bytes()
