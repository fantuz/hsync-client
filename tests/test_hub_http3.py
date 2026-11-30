# SPDX-License-Identifier: BSD-3-Clause
"""Exercise the Requests adapter against an actual TLS 1.3 / QUIC listener."""

import asyncio
import hashlib
import io
import ipaddress
from concurrent.futures import ThreadPoolExecutor
from functools import partial

import pytest
import requests
from aioquic.asyncio import QuicConnectionProtocol, serve
from aioquic.buffer import encode_uint_var
from aioquic.h3.connection import H3_ALPN, ErrorCode, FrameType, H3Connection, encode_frame
from aioquic.h3.events import DataReceived, HeadersReceived
from aioquic.quic.configuration import QuicConfiguration
from aioquic.quic.events import ProtocolNegotiated
from cryptography import x509
from hsync_common.ssl_utils import create_service_identity

from hsync_client.hub_http3 import HubHttp3Adapter, _pool, close_h3_pools

_LARGE = b"0123456789abcdef" * (512 * 1024)


class _Hub(QuicConnectionProtocol):
    def __init__(self, *args, received, **kwargs):
        super().__init__(*args, **kwargs)
        self.received = received
        self.requests = {}
        self.http = None

    def quic_event_received(self, event):
        if isinstance(event, ProtocolNegotiated):
            self.http = H3Connection(self._quic)
        if self.http is None:
            return
        for ev in self.http.handle_event(event):
            if isinstance(ev, HeadersReceived):
                headers = dict(ev.headers)
                self.requests[ev.stream_id] = (headers, hashlib.sha256())
                self.received.append((self, ev.stream_id, headers))
            elif isinstance(ev, DataReceived) and ev.stream_id in self.requests:
                self.requests[ev.stream_id][1].update(ev.data)
            else:
                continue
            headers, digest = self.requests[ev.stream_id]
            if headers[b":path"] == b"/reset" and isinstance(ev, DataReceived):
                self._quic.reset_stream(ev.stream_id, ErrorCode.H3_REQUEST_CANCELLED)
                self._quic.stop_stream(ev.stream_id, ErrorCode.H3_REQUEST_CANCELLED)
                del self.requests[ev.stream_id]
            elif ev.stream_ended:
                self._reply(ev.stream_id, headers, digest.hexdigest().encode())
                del self.requests[ev.stream_id]

    def _reply(self, stream_id, headers, digest):
        path = headers[b":path"]
        if path == b"/stall":
            return
        if path == b"/retry" and sum(h[b":path"] == path for _, _, h in self.received) == 1:
            self._quic.reset_stream(stream_id, ErrorCode.H3_REQUEST_REJECTED)
            return
        if path in (b"/metadata", b"/unchanged", b"/short", b"/long"):
            status = b"304" if path == b"/unchanged" else b"200"
            bodyless = headers[b":method"] == b"HEAD" or status == b"304"
            self.http.send_headers(
                stream_id,
                [(b":status", status), (b"content-length", b"64")],
                end_stream=bodyless,
            )
            if not bodyless:
                size = 65 if path == b"/long" else 32
                self.http.send_data(stream_id, b"x" * size, end_stream=True)
            return
        body, status = digest, b"200"
        out = []
        if path == b"/large":
            body = _LARGE
        elif path == b"/range":
            assert headers[b"range"] == b"bytes=17-"
            status, body = b"206", _LARGE[17:100]
            out.append((b"content-range", b"bytes 17-99/100"))
        elif path == b"/session":
            out = [(b"set-cookie", b"hub=a; Path=/"), (b"set-cookie", b"node=b; Path=/")]
        elif path == b"/goaway":
            self._quic.send_stream_data(
                self.http._local_control_stream_id,
                encode_frame(FrameType.GOAWAY, encode_uint_var(stream_id + 4)),
            )
        self.http.send_headers(
            stream_id,
            [(b":status", status), (b"content-length", str(len(body)).encode()), *out],
        )
        self.http.send_data(stream_id, body, end_stream=True)


@pytest.fixture
async def h3_hub(tmp_path, unused_udp_port):
    # The P2P identity contains a bare wildcard SAN for fingerprint pairing.
    # This CA-validation fixture needs a certificate naming its actual hub.
    ident = create_service_identity(
        tmp_path / "hub.pem",
        tmp_path / "hub.key",
        subject_attrs=[x509.NameAttribute(x509.NameOID.COMMON_NAME, "localhost")],
        san_list=[x509.DNSName("localhost"), x509.IPAddress(ipaddress.ip_address("127.0.0.1"))],
    )
    cfg = QuicConfiguration(is_client=False, alpn_protocols=H3_ALPN)
    cfg.load_cert_chain(ident.cert_file, ident.key_file)
    received = []
    server = await serve(
        "127.0.0.1",
        unused_udp_port,
        configuration=cfg,
        create_protocol=partial(_Hub, received=received),
    )
    url = f"https://127.0.0.1:{unused_udp_port}"
    try:
        yield url, ident, received
    finally:
        await asyncio.to_thread(close_h3_pools)
        server.close()


def _session(url, pin=None):
    session = requests.Session()
    session.trust_env = False
    session.mount(url + "/", HubHttp3Adapter(url, pin, session.get_adapter(url)))
    return session


async def test_multiplexed_streaming_uploads(h3_hub):
    url, ident, seen = h3_hub

    def upload(index):
        # Non-repeating chunks distinguish missing, duplicated and reordered bytes.
        size = (0, 4096, 1024 * 1024, 4 * 1024 * 1024)[index % 4]
        data = hashlib.shake_128(bytes([index])).digest(size)
        with (
            _session(url) as session,
            session.post(
                url + "/digest",
                data=io.BytesIO(data),
                verify=ident.cert_file,
                timeout=30,
            ) as reply,
        ):
            assert reply.raw.version == 30
            assert reply.text == hashlib.sha256(data).hexdigest()

    loop = asyncio.get_running_loop()
    with ThreadPoolExecutor(max_workers=8) as workers:
        await asyncio.gather(*(loop.run_in_executor(workers, upload, index) for index in range(16)))
    assert len(seen) == 16
    assert len({peer for peer, _, _ in seen}) == 1
    assert len({stream for _, stream, _ in seen}) == 16


async def test_pin_and_ca_before_credentials(h3_hub):
    url, ident, seen = h3_hub

    def request(pin, verify):
        with _session(url, pin) as session:
            return session.get(
                url + "/health", headers={"Authorization": "Bearer test"}, verify=verify, timeout=3
            )

    for pin, verify in [("ff" * 32, False), (None, True)]:
        with pytest.raises(requests.exceptions.SSLError):
            await asyncio.to_thread(request, pin, verify)
        assert seen == []
    for pin, verify in [(ident.fingerprint, False), (None, False), (None, ident.cert_file)]:
        assert (await asyncio.to_thread(request, pin, verify)).raw.version == 30
    assert [headers[b"authorization"] for _, _, headers in seen] == [b"Bearer test"] * 3


async def test_streaming_range_cookie_and_early_close(h3_hub):
    url, ident, seen = h3_hub

    def transfer():
        with _session(url) as session:
            session.verify = ident.cert_file
            with session.get(url + "/large", stream=True, timeout=8) as large:
                assert next(large.iter_content(123)) == _LARGE[:123]
                # Leave the first response outstanding while another request
                # consumes headers, cookies and a range on the same connection.
                assert session.get(url + "/session", timeout=8).ok
                assert session.cookies.get_dict() == {"hub": "a", "node": "b"}
                with session.get(url + "/range", headers={"Range": "bytes=17-"}, timeout=8) as r:
                    assert r.status_code == 206 and r.content == _LARGE[17:100]
            assert session.get(url + "/health", timeout=8).raw.version == 30
            with session.get(url + "/large", stream=True, timeout=20) as r:
                digest = hashlib.sha256()
                for chunk in r.iter_content(64 * 1024):
                    digest.update(chunk)
                assert digest.digest() == hashlib.sha256(_LARGE).digest()

    await asyncio.to_thread(transfer)
    assert len({peer for peer, _, _ in seen}) == 1
    assert seen[2][2][b"cookie"] == b"hub=a; node=b"


async def test_slow_reader_stops_server_credit_then_resumes_after_goaway(h3_hub):
    url, ident, seen = h3_hub
    with _session(url) as session:
        session.verify = ident.cert_file
        large = await asyncio.to_thread(session.get, url + "/large", stream=True, timeout=20)
        with large:
            server, stream_id, _ = seen[0]
            wire = server._quic._streams[stream_id]
            # Wait for the server to use the full advertised window. aioquic
            # can have already granted 16 * 64 KiB when the reader pauses.
            async with asyncio.timeout(10):
                while not (256 * 1024 <= wire.sender.highest_offset == wire.max_stream_data_remote):
                    await asyncio.sleep(0.01)
            assert wire.sender.highest_offset <= (256 + 1024) * 1024 + 4096
            assert (await asyncio.to_thread(session.get, url + "/goaway", timeout=5)).ok

            async def wait_goaway():
                async with asyncio.timeout(3):
                    while not pool.current.draining:
                        await asyncio.sleep(0.01)

            pool = _pool(url, None, ident.cert_file)
            await asyncio.to_thread(pool.owner.run, wait_goaway())
            assert (await asyncio.to_thread(session.get, url + "/health", timeout=5)).ok
            assert seen[0][0] is seen[1][0] and seen[2][0] is not server
            assert wire.sender.highest_offset < len(_LARGE)

            def drain():
                digest = hashlib.sha256()
                for part in large.iter_content(64 * 1024):
                    digest.update(part)
                return digest.digest()

            assert await asyncio.to_thread(drain) == hashlib.sha256(_LARGE).digest()


async def test_reset_does_not_replay_and_read_timeout_isolated(h3_hub):
    url, ident, seen = h3_hub
    data = b"request" * (256 * 1024)

    def transfer():
        with _session(url) as session:
            session.verify = ident.cert_file
            with pytest.raises(requests.exceptions.ConnectionError):
                session.post(url + "/reset", data=io.BytesIO(data), timeout=5)
            with pytest.raises(requests.exceptions.ReadTimeout):
                session.get(url + "/stall", timeout=(3, 0.2))
            assert session.get(url + "/retry", timeout=5).raw.version == 30
            assert (
                session.post(url + "/digest", data=io.BytesIO(data), timeout=10).text
                == hashlib.sha256(data).hexdigest()
            )

    await asyncio.to_thread(transfer)
    assert [headers[b":path"] for _, _, headers in seen] == [
        b"/reset",
        b"/stall",
        b"/retry",
        b"/retry",
        b"/digest",
    ]
    assert len({peer for peer, _, _ in seen}) == 1


async def test_bodyless_responses_and_malformed_length_leave_siblings_usable(h3_hub):
    url, ident, seen = h3_hub

    def transfer():
        with _session(url) as session:
            session.verify = ident.cert_file
            with session.get(url + "/large", stream=True, timeout=15) as sibling:
                cases = [("HEAD", "/metadata", 200), ("GET", "/unchanged", 304)]
                for method, path, status in cases:
                    with session.request(method, url + path, timeout=5) as response:
                        assert response.status_code == status
                        assert response.headers["Content-Length"] == "64"
                        assert response.content == b""
                for path in ["/short", "/long"]:
                    with pytest.raises(
                        requests.exceptions.RequestException, match="Content-Length"
                    ):
                        session.get(url + path, timeout=5)
                assert hashlib.sha256(sibling.content).digest() == hashlib.sha256(_LARGE).digest()
            assert session.get(url + "/health", timeout=5).ok

    await asyncio.to_thread(transfer)
    assert len({peer for peer, _, _ in seen}) == 1


async def test_tcp_only_hub_does_not_receive_credentials():
    tcp_connections = []

    async def accept(reader, writer):
        tcp_connections.append(writer.get_extra_info("peername"))
        writer.close()

    server = await asyncio.start_server(accept, "127.0.0.1", 0)
    port = server.sockets[0].getsockname()[1]
    url = f"https://127.0.0.1:{port}"
    async with server:
        try:
            with _session(url) as session, pytest.raises(requests.exceptions.ConnectionError):
                await asyncio.to_thread(
                    session.get,
                    url + "/health",
                    headers={"Authorization": "Bearer test"},
                    verify=False,
                    timeout=(0.3, 1),
                )
            assert tcp_connections == []
        finally:
            await asyncio.to_thread(close_h3_pools)


def test_unsupported_proxy_certificate_and_wrong_origin_fail_closed():
    url = "https://hub.example"
    with _session(url) as session:
        adapter = session.get_adapter(url + "/health")
        req = requests.Request("GET", url + "/health").prepare()
        with pytest.raises(requests.exceptions.ProxyError):
            adapter.send(req, proxies={"https": "http://proxy.example"})
        with pytest.raises(requests.exceptions.SSLError):
            adapter.send(req, cert=("client.pem", "client.key"))
        with pytest.raises(requests.exceptions.InvalidURL):
            adapter.send(requests.Request("GET", "https://other.example/").prepare())
