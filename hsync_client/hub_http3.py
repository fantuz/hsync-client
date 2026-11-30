# SPDX-License-Identifier: BSD-3-Clause
"""HTTP/3 for the configured HTTPS hub, shared by its synchronous Requests workers."""

import asyncio
import atexit
import os
import ssl
import threading
from collections.abc import Iterator
from functools import partial
from urllib.parse import urlsplit

import httpcore
from aioquic.asyncio import QuicConnectionProtocol, connect
from aioquic.h3.connection import H3_ALPN, ErrorCode, H3Connection
from aioquic.h3.events import DataReceived, GoAwayReceived, HeadersReceived
from aioquic.h3.exceptions import H3Error
from aioquic.quic import events
from aioquic.quic.configuration import QuicConfiguration
from cryptography.hazmat.primitives import hashes
from hsync_common.protocol.pairing import fingerprint_matches
from requests import adapters, exceptions
from requests.utils import DEFAULT_CA_BUNDLE_PATH, select_proxy
from urllib3.util import Timeout

from hsync_client.hub_http2 import _content, _response
from hsync_client.hub_io import HubLoop
from hsync_client.utils.http import _HTTP_RETRY_METHODS, _HTTP_RETRY_TOTAL

_BLOCK = 64 * 1024
_HIGH_WATER = 4 * _BLOCK
_pools: dict[tuple[str, str | None, bool | str], "_Pool"] = {}
_lock = threading.Lock()


def _configuration(host: str, pin: str | None, verify: bool | str) -> QuicConfiguration:
    cfg = QuicConfiguration(
        is_client=True, alpn_protocols=H3_ALPN, server_name=host, max_stream_data=_BLOCK
    )
    if pin or verify is False:
        cfg.verify_mode = ssl.CERT_NONE
    else:
        ca = verify if isinstance(verify, str) else DEFAULT_CA_BUNDLE_PATH
        cafile, capath = (None, ca) if os.path.isdir(ca) else (ca, None)
        try:
            # Validate the bundle before entering aioquic's datagram callbacks.
            ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT).load_verify_locations(cafile, capath)
        except OSError as exc:
            raise exceptions.SSLError(str(exc)) from exc
        cfg.verify_mode = ssl.CERT_REQUIRED
        cfg.load_verify_locations(cafile, capath)
    return cfg


class _ResponseConnection(H3Connection):
    def _check_content_length(self, stream) -> None:
        # aioquic 1.8 checks every response as a GET and closes the entire
        # connection on a mismatch. _Exchange validates this at each DATA/FIN
        # with the request method and status (RFC 9110 sections 8.6 and 9.3.2).
        pass


class _Exchange:
    def __init__(self, stream_id: int, head_request: bool):
        self.stream_id = stream_id
        self.head_request = head_request
        self.expected_length: int | None = None
        self.received_length = 0
        self.changed = asyncio.Event()
        self.body = bytearray()
        self.status = 0
        self.headers: list[tuple[bytes, bytes]] = []
        self.eof = False
        self.send_done = False
        self.error: exceptions.RequestException | None = None

    def fail(self, exc: exceptions.RequestException) -> None:
        if not self.eof:
            self.error = exc
        self.changed.set()

    def receive(self, event: DataReceived | HeadersReceived) -> None:
        if isinstance(event, DataReceived):
            self.received_length += len(event.data)
            if self.expected_length is None or self.received_length <= self.expected_length:
                self.body.extend(event.data)
        elif not self.status:
            status = int(dict(event.headers)[b":status"])
            if status >= 200:
                self.status = status
                self.headers = [(k, v) for k, v in event.headers if not k.startswith(b":")]
                if self.head_request or status in (204, 304):
                    self.expected_length = 0
                elif (length := dict(self.headers).get(b"content-length")) is not None:
                    # aioquic has already validated the field as a nonnegative integer.
                    self.expected_length = int(length)
        self.eof = event.stream_ended
        if self.expected_length is not None and (
            self.received_length > self.expected_length
            or (self.eof and self.received_length != self.expected_length)
        ):
            self.error = exceptions.ConnectionError(
                "HTTP/3 response body does not match Content-Length"
            )
        self.changed.set()

    async def wait(self, timeout: float | None) -> None:
        if self.error:
            raise self.error
        self.changed.clear()
        try:
            await asyncio.wait_for(self.changed.wait(), timeout)
        except TimeoutError as exc:
            raise exceptions.ReadTimeout("HTTP/3 hub response timed out") from exc


class _Protocol(QuicConnectionProtocol):
    def __init__(self, *args, pin: str | None, **kwargs):
        super().__init__(*args, **kwargs)
        self.pin = pin
        self.ready = asyncio.Event()
        self.error: exceptions.RequestException | None = None
        self.http: H3Connection | None = None
        self.draining = False
        self.streams: dict[int, _Exchange] = {}
        self.acked = asyncio.Event()

        # aioquic 1.8 has no consumer-driven receive window. Its default
        # MAX_STREAM_DATA follows bytes passed to handle_event(), even while
        # Requests has an unread response. Withhold additional credit for just
        # that stream, keeping the other multiplexed transfers independent.
        write_limits = self._quic._write_stream_limits

        def write_stream_limits(builder, space, stream):
            exchange = self.streams.get(stream.stream_id)
            if exchange is None or len(exchange.body) < _HIGH_WATER:
                write_limits(builder, space, stream)

        self._quic._write_stream_limits = write_stream_limits

    def _handshake(self, event: events.HandshakeCompleted) -> None:
        if event.alpn_protocol not in H3_ALPN:
            self.error = exceptions.SSLError("The hub did not negotiate HTTP/3")
        elif self.pin and (
            not event.peer_certificates
            or not fingerprint_matches(
                event.peer_certificates[0].fingerprint(hashes.SHA256()).hex(), [self.pin]
            )
        ):
            self.error = exceptions.SSLError("Hub certificate fingerprint mismatch")
        else:
            self.http = _ResponseConnection(self._quic)
        self.ready.set()

    def quic_event_received(self, event: events.QuicEvent) -> None:
        if isinstance(event, events.HandshakeCompleted):
            self._handshake(event)
        elif isinstance(event, events.ConnectionTerminated):
            reason = event.reason_phrase or f"QUIC connection closed (0x{event.error_code:x})"
            error = (
                exceptions.SSLError
                if not self.ready.is_set() and 0x100 <= event.error_code < 0x200
                else exceptions.ConnectionError
            )
            self.error = self.error or error(reason)
            for exchange in self.streams.values():
                exchange.fail(self.error)
            self.ready.set()
            self.acked.set()
        elif isinstance(event, (events.StreamReset, events.StopSendingReceived)):
            if exchange := self.streams.get(event.stream_id):
                if isinstance(event, events.StreamReset):
                    exchange.fail(
                        exceptions.ConnectionError(f"HTTP/3 stream reset (0x{event.error_code:x})")
                    )
                else:
                    # The peer may decline the rest of a POST and still return a
                    # normal HTTP error response on the opposite half-stream.
                    exchange.send_done = True
                self.acked.set()
        if self.http is not None:
            for received in self.http.handle_event(event):
                if isinstance(received, GoAwayReceived):
                    self.draining = True
                    for stream_id, exchange in self.streams.items():
                        if stream_id >= received.stream_id:
                            exchange.fail(
                                exceptions.ConnectionError("HTTP/3 hub refused the stream")
                            )
                    if not self.streams:
                        self.close()
                elif isinstance(received, (DataReceived, HeadersReceived)):
                    exchange = self.streams.get(received.stream_id)
                    if exchange is not None and not exchange.error:
                        exchange.receive(received)
                        if exchange.error:
                            self._quic.stop_stream(received.stream_id, ErrorCode.H3_MESSAGE_ERROR)
                            self.acked.set()

    def datagram_received(self, data, addr) -> None:
        super().datagram_received(data, addr)
        # An ACK frees the sender's retransmit buffer without a QuicEvent.
        self.acked.set()

    def start(self, headers, has_body: bool) -> _Exchange:
        assert self.http is not None
        stream_id = self._quic.get_next_available_stream_id()
        exchange = _Exchange(stream_id, head_request=dict(headers)[b":method"] == b"HEAD")
        self.streams[stream_id] = exchange
        try:
            self.http.send_headers(stream_id, headers, end_stream=not has_body)
            exchange.send_done = not has_body
            self.transmit()
        except H3Error as exc:
            self.streams.pop(stream_id)
            raise exceptions.ConnectionError(str(exc)) from exc
        return exchange

    async def write(self, exchange: _Exchange, piece: bytes, timeout: float | None) -> bool:
        assert self.http is not None
        stream_id = exchange.stream_id
        # send_data only enqueues bytes. Wait for ACKs before reading more
        # from the file so a stalled peer cannot accumulate an entire upload.
        clock = asyncio.get_running_loop()
        deadline = None
        previous = None
        while True:
            if exchange.error:
                raise exchange.error
            if self.error:
                raise self.error
            if exchange.send_done:
                return False
            if exchange.status >= 400:
                self._quic.reset_stream(stream_id, ErrorCode.H3_REQUEST_CANCELLED)
                exchange.send_done = True
                self.transmit()
                return False
            buffered = len(self._quic._streams[stream_id].sender._buffer)
            if buffered + len(piece) <= _HIGH_WATER:
                break
            if timeout is not None and (previous is None or buffered < previous):
                deadline = clock.time() + timeout
            previous = buffered
            self.acked.clear()
            try:
                await asyncio.wait_for(
                    self.acked.wait(), None if deadline is None else deadline - clock.time()
                )
            except TimeoutError as exc:
                raise exceptions.Timeout("HTTP/3 hub upload stalled") from exc
        try:
            self.http.send_data(stream_id, piece, end_stream=not piece)
        except H3Error as exc:
            raise exceptions.ConnectionError(str(exc)) from exc
        exchange.send_done = not piece
        self.transmit()
        return True

    async def read(self, exchange: _Exchange, timeout: float | None) -> bytes:
        while not exchange.body and not exchange.eof:
            await exchange.wait(timeout)
        if not exchange.body and exchange.error:
            raise exchange.error
        was_paused = len(exchange.body) >= _HIGH_WATER
        chunk = bytes(exchange.body[:_BLOCK])
        del exchange.body[: len(chunk)]
        if was_paused and len(exchange.body) < _HIGH_WATER:
            self.transmit()
        return chunk

    def release(self, exchange: _Exchange) -> None:
        if self.streams.pop(exchange.stream_id, None) is None:
            return
        if not self.error:
            if not exchange.eof:
                self._quic.stop_stream(exchange.stream_id, ErrorCode.H3_REQUEST_CANCELLED)
            if not exchange.send_done:
                self._quic.reset_stream(exchange.stream_id, ErrorCode.H3_REQUEST_CANCELLED)
            self.transmit()
        exchange.body.clear()
        if self.draining and not self.streams:
            self.close()


class _Pool:
    def __init__(self, host: str, port: int, pin: str | None, verify: bool | str):
        self.host, self.port, self.pin = host, port, pin
        self.cfg = _configuration(host, pin, verify)
        self.owner = HubLoop()
        self.dial = asyncio.Lock()
        self.current: _Protocol | None = None
        self.connections: dict[_Protocol, asyncio.Task] = {}
        self.closed = False

    async def _reap(self, protocol, context) -> None:
        try:
            await protocol.wait_closed()
            await context.__aexit__(None, None, None)
        finally:
            self.connections.pop(protocol, None)

    async def start(
        self, headers, has_body: bool, timeout: float | None
    ) -> tuple[_Protocol, _Exchange]:
        try:
            async with asyncio.timeout(timeout), self.dial:
                if self.closed:
                    raise exceptions.ConnectionError("HTTP/3 hub transport has closed")
                p = self.current
                if p is None or p.error or p.draining:
                    # Enter before sending any datagram so we own the socket
                    # even on timeout. No session tickets or 0-RTT request data.
                    context = connect(
                        self.host,
                        self.port,
                        configuration=self.cfg,
                        create_protocol=partial(_Protocol, pin=self.pin),
                        wait_connected=False,
                    )
                    p = await context.__aenter__()
                    self.connections[p] = asyncio.create_task(self._reap(p, context))
                    try:
                        if self.closed:
                            raise exceptions.ConnectionError("HTTP/3 hub transport has closed")
                        p.transmit()
                        await p.ready.wait()
                        if p.error:
                            raise p.error
                    except BaseException:
                        p.close()
                        raise
                    self.current = p
                return p, p.start(headers, has_body)
        except TimeoutError as exc:
            raise exceptions.ConnectTimeout("HTTP/3 hub handshake timed out") from exc
        except exceptions.RequestException:
            raise
        except OSError as exc:
            raise exceptions.ConnectionError(str(exc)) from exc

    async def shutdown(self) -> None:
        self.closed = True
        for protocol in self.connections:
            protocol.close()
        async with self.dial:
            await asyncio.gather(*self.connections.values())


def _pool(hub: str, pin: str | None, verify: bool | str) -> _Pool:
    key = (hub, pin, verify)
    with _lock:
        if key not in _pools:
            parsed = urlsplit(hub)
            assert parsed.hostname is not None
            _pools[key] = _Pool(parsed.hostname, parsed.port or 443, pin, verify)
        return _pools[key]


@atexit.register
def close_h3_pools() -> None:
    with _lock:
        pools = list(_pools.values())
        _pools.clear()
    for pool in pools:
        try:
            pool.owner.run(pool.shutdown())
        finally:
            pool.owner.close()


class _Download:
    def __init__(
        self, pool: _Pool, protocol: _Protocol, exchange: _Exchange, timeout: float | None
    ):
        self.pool, self.protocol, self.exchange, self.timeout = pool, protocol, exchange, timeout
        self.closed = False

    def __iter__(self) -> Iterator[bytes]:
        try:
            while chunk := self.pool.owner.run(self.protocol.read(self.exchange, self.timeout)):
                yield chunk
        finally:
            self.close()

    def close(self) -> None:
        if not self.closed:
            self.closed = True
            if not self.pool.owner.closed:
                self.pool.owner.run(self._release())

    async def _release(self) -> None:
        self.protocol.release(self.exchange)


def _headers(request) -> list[tuple[bytes, bytes]]:
    url = urlsplit(request.url)
    headers = [
        (b":method", request.method.encode("ascii")),
        (b":scheme", b"https"),
        (b":authority", url.netloc.rsplit("@", 1)[-1].encode("ascii")),
        (b":path", request.path_url.encode("ascii")),
    ]
    skip = {"host", "connection", "keep-alive", "proxy-connection", "transfer-encoding", "upgrade"}
    connection = request.headers.get("Connection", "")
    if isinstance(connection, bytes):
        connection = connection.decode("ascii")
    skip.update(name.strip().lower() for name in connection.split(","))
    for key, raw_value in request.headers.items():
        name = key.lower()
        value = raw_value.encode("latin-1") if isinstance(raw_value, str) else raw_value
        if name not in skip and (name != "te" or value.lower() == b"trailers"):
            headers.append((name.encode("ascii"), value))
    return headers


async def _await_headers(exchange: _Exchange, timeout: float | None) -> None:
    while not exchange.status:
        if exchange.eof:
            raise exceptions.ConnectionError("HTTP/3 stream ended before final headers")
        await exchange.wait(timeout)


def _pieces(body) -> Iterator[bytes]:
    for chunk in (body,) if isinstance(body, bytes) else body:
        view = memoryview(chunk.encode() if isinstance(chunk, str) else chunk)
        for offset in range(0, len(view), _BLOCK):
            yield bytes(view[offset : offset + _BLOCK])


def _request(pool: _Pool, request, connect_timeout, read_timeout) -> httpcore.Response:
    body = _content(request.body)
    protocol, exchange = pool.owner.run(
        pool.start(_headers(request), body is not None, connect_timeout)
    )
    download = _Download(pool, protocol, exchange, read_timeout)
    try:
        if body is not None:
            for piece in _pieces(body):
                if not pool.owner.run(protocol.write(exchange, piece, read_timeout)):
                    break
            else:
                pool.owner.run(protocol.write(exchange, b"", read_timeout))
        pool.owner.run(_await_headers(exchange, read_timeout))
        return httpcore.Response(
            exchange.status,
            headers=exchange.headers,
            content=download,
            extensions={"http_version": b"HTTP/3"},
        )
    except BaseException:
        download.close()
        raise


class HubHttp3Adapter(adapters.BaseAdapter):
    def __init__(self, hub: str, pin: str | None, fallback: adapters.HTTPAdapter):
        self.hub, self.pin, self.fallback = hub, pin, fallback

    def close(self) -> None:
        # Sessions share the process-owned hub pool.
        pass

    def send(self, request, stream=False, timeout=None, verify=True, cert=None, proxies=None):
        origin, url = urlsplit(self.hub), urlsplit(request.url)
        if url.scheme != "https" or (url.hostname, url.port or 443) != (
            origin.hostname,
            origin.port or 443,
        ):
            raise exceptions.InvalidURL(
                "HTTP/3 adapter requires its configured HTTPS hub origin", request=request
            )
        if select_proxy(request.url, proxies or {}):
            raise exceptions.ProxyError(
                "HTTP/3 hub transport does not support forward proxies", request=request
            )
        if cert:
            raise exceptions.SSLError(
                "HTTP/3 hub transport does not support client certificates", request=request
            )
        if isinstance(timeout, Timeout):
            limits = timeout.clone()
            limits.start_connect()
            connect_timeout = Timeout.resolve_default_timeout(limits.connect_timeout)
            read_timeout = Timeout.resolve_default_timeout(limits.read_timeout)
        else:
            connect_timeout, read_timeout = (
                timeout if isinstance(timeout, tuple) else (timeout, timeout)
            )
        pool = _pool(self.hub, self.pin, verify)
        retries = (
            _HTTP_RETRY_TOTAL
            if request.method in _HTTP_RETRY_METHODS and request.body is None
            else 0
        )
        for attempt in range(retries + 1):
            try:
                raw = _request(pool, request, connect_timeout, read_timeout)
                break
            except (exceptions.SSLError, exceptions.Timeout):
                raise
            except exceptions.ConnectionError:
                if attempt == retries:
                    raise
        try:
            response = self.fallback.build_response(request, _response(raw, request.method))
            response.connection = self
            return response
        except BaseException:
            raw.close()
            raise
