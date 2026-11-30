# SPDX-License-Identifier: BSD-3-Clause

"""Drive the hub adapter over real TLS sockets, including an HTTP/1.1-only peer."""

import asyncio
import hashlib
import io
from concurrent.futures import ThreadPoolExecutor
from contextlib import asynccontextmanager, suppress

import pytest
import requests
from hsync_common.compression import compress_data, decompress_stream
from hypercorn.asyncio import serve
from hypercorn.config import Config

from hsync_client.config import CONFIG
from hsync_client.hub_http2 import close_hub_pools
from hsync_client.ssl_utils import load_or_create_master_cert
from hsync_client.utils.http import get_http_session, get_ssl_verify


async def _read_fixture_body(path, receive, stored):
    digest = hashlib.sha256()
    while True:
        event = await receive()
        if event["type"] != "http.request":
            return None
        if path == "/digest":
            digest.update(event["body"])
        else:
            stored.extend(event["body"])
        if not event["more_body"]:
            break
    if path == "/digest":
        return digest.hexdigest().encode()
    if path == "/offset":
        return str(len(stored)).encode()
    return bytes(stored)


@pytest.fixture
def tls_hub(tmp_path, monkeypatch, unused_tcp_port):
    monkeypatch.setenv("HSYNC_DEVICE_DIR", str(tmp_path))
    monkeypatch.setenv("NO_PROXY", "127.0.0.1")
    identity = load_or_create_master_cert()
    port = unused_tcp_port
    url = f"https://127.0.0.1:{port}"
    monkeypatch.setitem(CONFIG, "HTTP2_HUB", url)
    monkeypatch.setitem(CONFIG, "MASTER_CERT_FINGERPRINT", None)
    monkeypatch.setitem(CONFIG, "SERVER_CERT_FINGERPRINT", None)
    monkeypatch.setitem(CONFIG, "NO_VERIFY_SSL", False)
    monkeypatch.setitem(CONFIG, "CA_CERT", identity.cert_file)
    requests_seen = []
    stored = bytearray()
    both_active = asyncio.Event()

    async def app(scope, receive, send):
        path = scope["path"]
        if path == "/parallel":
            if sum(p == path for p, _ in requests_seen) == 2:
                both_active.set()
            await asyncio.wait_for(both_active.wait(), timeout=5)
        body = await _read_fixture_body(path, receive, stored)
        if body is None:
            return
        headers = []
        if path == "/compressed":
            body = compress_data(body)
            headers.append((b"content-encoding", b"zstd"))
        headers.append((b"content-length", str(len(body)).encode()))
        await send(
            {
                "type": "http.response.start",
                "status": 200,
                "headers": headers,
            }
        )
        await send({"type": "http.response.body", "body": body})

    @asynccontextmanager
    async def start(*protocols, handler=app):
        async def dispatch(scope, receive, send):
            if scope["type"] == "lifespan":
                while True:
                    event = await receive()
                    if event["type"] == "lifespan.shutdown":
                        await send({"type": "lifespan.shutdown.complete"})
                        return
                    await send({"type": "lifespan.startup.complete"})
            requests_seen.append((scope["path"], scope["client"]))
            await handler(scope, receive, send)

        cfg = Config()
        cfg.bind = [f"127.0.0.1:{port}"]
        cfg.certfile, cfg.keyfile = identity.cert_file, identity.key_file
        cfg.alpn_protocols = list(protocols)
        stop = asyncio.Event()
        task = asyncio.create_task(serve(dispatch, cfg, shutdown_trigger=stop.wait))
        try:
            async with asyncio.timeout(5):
                while True:
                    if task.done():
                        await task
                    try:
                        _, writer = await asyncio.open_connection("127.0.0.1", port)
                    except OSError:
                        await asyncio.sleep(0.01)
                    else:
                        writer.close()
                        with suppress(OSError):
                            await writer.wait_closed()
                        break
            yield url, identity, requests_seen
        finally:
            close_hub_pools()
            stop.set()
            await task

    return start


@pytest.mark.parametrize(("protocol", "expected"), [("h2", 20), ("http/1.1", 11)])
async def test_resume_and_download(tls_hub, protocol, expected):
    original = bytes(range(251)) * 900
    async with tls_hub(protocol) as (url, _, _):

        def transfer():
            session = get_http_session()
            verify = get_ssl_verify()
            split = 2023
            first = session.post(url + "/upload", data=original[:split], verify=verify)
            assert first.raw.version == expected
            offset = int(session.get(url + "/offset", verify=verify).text)
            assert offset == split
            # A body of unknown length exercises H1 chunked and H2 DATA frames.
            session.post(
                url + "/upload", data=iter([original[offset:]]), verify=verify
            ).raise_for_status()
            with session.get(url + "/download", verify=verify, stream=True) as response:
                assert (
                    hashlib.sha256(b"".join(response.iter_content(1024))).digest()
                    == hashlib.sha256(original).digest()
                )
            with session.get(url + "/download", verify=verify, stream=True) as response:
                assert response.raw.read(37) == original[:37]
            with session.get(url + "/compressed", verify=verify, stream=True) as response:
                response.raw.decode_content = False
                decoded = decompress_stream(response.raw, max_output_size=len(original))
                assert (
                    hashlib.sha256(b"".join(decoded)).digest() == hashlib.sha256(original).digest()
                )

        await asyncio.to_thread(transfer)


async def test_short_h2_body_resumes_on_a_fresh_connection(tls_hub):
    loop = asyncio.get_running_loop()
    finish = asyncio.Event()

    async def serve_range(scope, receive, send):
        range_header = dict(scope["headers"]).get(b"range")
        if range_header:
            assert range_header == b"bytes=3-"
            headers = [(b"content-length", b"3"), (b"content-range", b"bytes 3-5/6")]
            await send({"type": "http.response.start", "status": 206, "headers": headers})
            await send({"type": "http.response.body", "body": b"def"})
            return
        headers = [(b"content-length", b"6")]
        await send({"type": "http.response.start", "status": 200, "headers": headers})
        await send({"type": "http.response.body", "body": b"abc", "more_body": True})
        await asyncio.wait_for(finish.wait(), timeout=8)
        await send({"type": "http.response.body", "body": b""})

    async with tls_hub("h2", handler=serve_range) as (url, _, seen):

        def download():
            session = get_http_session()
            verify = get_ssl_verify()
            with session.get(url, stream=True, verify=verify, timeout=10) as response:
                chunks = response.iter_content(3)
                assert next(chunks) == b"abc"
                loop.call_soon_threadsafe(finish.set)
                with pytest.raises(requests.RequestException, match="InvalidBodyLengthError"):
                    next(chunks)
            headers = {"Range": "bytes=3-"}
            with session.get(url, headers=headers, verify=verify, timeout=10) as rest:
                assert (rest.status_code, rest.raw.version, rest.content) == (206, 20, b"def")

        await asyncio.to_thread(download)
        assert len(seen) == 2 and seen[0][1] != seen[1][1]


async def test_two_workers_multiplex_on_one_connection(tls_hub):
    async with tls_hub("h2") as (url, _, requests_seen):

        def request():
            return get_http_session().get(url + "/parallel", verify=get_ssl_verify(), timeout=8)

        loop = asyncio.get_running_loop()
        with ThreadPoolExecutor(max_workers=2) as workers:
            results = await asyncio.gather(
                *(loop.run_in_executor(workers, request) for _ in range(2))
            )
        assert [r.raw.version for r in results] == [20, 20]
        assert len({peer for _, peer in requests_seen}) == 1


async def test_concurrent_streamed_uploads_preserve_every_digest(tls_hub):
    async with tls_hub("h2") as (url, _, requests_seen):

        def upload(index):
            payload = bytes([index]) * (1024 * 1024)
            with get_http_session().post(
                url + "/digest", data=io.BytesIO(payload), verify=get_ssl_verify(), timeout=30
            ) as response:
                response.raise_for_status()
                assert response.raw.version == 20
                assert response.text == hashlib.sha256(payload).hexdigest()

        loop = asyncio.get_running_loop()
        with ThreadPoolExecutor(max_workers=16) as workers:
            await asyncio.gather(*(loop.run_in_executor(workers, upload, i) for i in range(32)))
        assert len(requests_seen) == 32
        assert len({peer for _, peer in requests_seen}) == 1


async def test_pin_checked_before_credentials_are_sent(tls_hub, monkeypatch):
    async with tls_hub("h2") as (url, identity, requests_seen):

        def get():
            return get_http_session().get(
                url, verify=get_ssl_verify(), headers={"Authorization": "Bearer test"}, timeout=3
            )

        monkeypatch.setitem(CONFIG, "SERVER_CERT_FINGERPRINT", "ff" * 32)
        with pytest.raises(requests.exceptions.SSLError):
            await asyncio.to_thread(get)
        assert requests_seen == []
        monkeypatch.setitem(CONFIG, "SERVER_CERT_FINGERPRINT", identity.fingerprint)
        assert (await asyncio.to_thread(get)).raw.version == 20
        assert len(requests_seen) == 1


async def test_untrusted_chain_is_refused(tls_hub, monkeypatch):
    async with tls_hub("h2") as (url, _, seen):
        monkeypatch.setitem(CONFIG, "CA_CERT", None)
        with pytest.raises(requests.exceptions.SSLError):
            await asyncio.to_thread(lambda: get_http_session().get(url, verify=True))
        assert seen == []


def test_proxy_and_insecure_keep_requests_transport(tls_hub, monkeypatch):
    from unittest.mock import Mock

    session = get_http_session()
    url = CONFIG["HTTP2_HUB"]
    adapter = session.get_adapter(url + "/files")
    fallback = Mock(return_value=requests.Response())
    monkeypatch.setattr(adapter.fallback, "send", fallback)
    prepared = requests.Request("GET", url + "/files").prepare()
    for kwargs in (
        {"proxies": {"https": "http://proxy.example"}},
        {"verify": False},
        {"cert": ("client.pem", "client.key")},
    ):
        assert adapter.send(prepared, **kwargs) is fallback.return_value
    assert fallback.call_count == 3
    assert session.get_adapter("https://another.example/files") is not adapter
    monkeypatch.setitem(CONFIG, "HTTP2_HUB", None)
    assert not isinstance(get_http_session().get_adapter(url), type(adapter))


def test_invalid_ca_is_a_requests_error(tls_hub, tmp_path):
    ca = tmp_path / "malformed.pem"
    ca.write_text("invalid certificate")
    with pytest.raises(requests.exceptions.SSLError):
        get_http_session().get(CONFIG["HTTP2_HUB"], verify=str(ca), timeout=2)


def test_server_cli_opt_in():
    from unittest.mock import patch

    from typer.testing import CliRunner

    from hsync_client.cli import app

    for opts in ([], ["--http2"]):
        with patch("hsync_client.main_logic.run_sync") as run:
            result = CliRunner().invoke(
                app, ["server", *opts, "--server-url", "localhost", "-b", "test"]
            )
        assert result.exit_code == 0, result.output
        assert run.call_args.args[0].endpoints.http2 is bool(opts)


async def test_startup_health_uses_negotiated_transport(tls_hub):
    import logging

    from hsync_client.main_logic import _check_server_connectivity

    async with tls_hub("h2") as (url, _, seen):
        reachable = await asyncio.to_thread(
            _check_server_connectivity, url, 2, True, logging.getLogger(__name__)
        )
        assert reachable and [path for path, _ in seen] == ["/health"]


def test_refused_stream_cannot_send_the_tail_of_an_upload(monkeypatch):
    from requests.adapters import HTTPAdapter

    from hsync_client import hub_http2

    class ReassignStream:
        def handle_request(self, req):
            # httpcore can reassign a request to another connection after GOAWAY.
            assert next(iter(req.stream)) == b"prefix"
            return list(req.stream)

    monkeypatch.setattr(hub_http2, "_pool", lambda *args: ReassignStream())
    url = "https://hub.example/"
    request = requests.Request("POST", url, data=iter([b"prefix", b"suffix"])).prepare()
    adapter = hub_http2.HubAdapter(url, None, HTTPAdapter())
    with pytest.raises(requests.exceptions.ConnectionError, match="Cannot replay"):
        adapter.send(request)


@pytest.mark.parametrize("factory", [bytearray, memoryview])
def test_buffer_upload_uses_bounded_byte_chunks(factory):
    from hsync_client.hub_http2 import _content

    payload = bytes(range(251)) * 600
    chunks = list(_content(factory(payload)))
    assert max(map(len, chunks)) <= 64 * 1024
    assert b"".join(chunks) == payload
