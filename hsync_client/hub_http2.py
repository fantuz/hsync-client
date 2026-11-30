# SPDX-License-Identifier: BSD-3-Clause

"""Negotiated HTTPS transport for the central hub's Requests sessions."""

import asyncio
import atexit
import io
import os
import ssl
import threading
from collections.abc import AsyncIterable, AsyncIterator, Iterable, Iterator
from email.message import Message
from http import HTTPStatus
from http.client import HTTPResponse as StdlibHTTPResponse
from typing import cast
from urllib.parse import urlsplit

import httpcore
from h2.exceptions import ProtocolError as H2ProtocolError
from requests import adapters, exceptions
from requests.utils import DEFAULT_CA_BUNDLE_PATH, select_proxy
from urllib3 import HTTPHeaderDict
from urllib3.response import HTTPResponse
from urllib3.util.ssl_ import create_urllib3_context

from hsync_client.hub_io import HubLoop
from hsync_client.ssl_utils import verify_peer_cert_fingerprint
from hsync_client.utils.http import _HTTP_RETRY_METHODS, _HTTP_RETRY_TOTAL

# Workers own their Requests sessions. Each shared pool has one owner for HPACK
# state, stream IDs and flow-control credit across all concurrent requests.
_pools: dict[tuple[str, str | None, bool | str], "_HubPool"] = {}
_lock = threading.Lock()
_BODY_BLOCK = 64 * 1024


class _PinnedObject(ssl.SSLObject):
    def do_handshake(self) -> None:
        super().do_handshake()
        context = cast(_PinnedContext, self.context)
        if not verify_peer_cert_fingerprint(self, context.fingerprint):
            raise ssl.SSLCertVerificationError("Hub certificate fingerprint mismatch")


class _PinnedContext(ssl.SSLContext):
    fingerprint: str
    # Async TLS uses memory BIOs. Verify the live leaf before the handshake
    # returns to httpcore and it can emit the first request headers.
    sslobject_class = _PinnedObject


def _context(pin: str | None, verify: bool | str) -> ssl.SSLContext:
    if pin:
        pinned = _PinnedContext(ssl.PROTOCOL_TLS_CLIENT)
        pinned.fingerprint = pin
        pinned.check_hostname = False
        pinned.verify_mode = ssl.CERT_NONE  # the negotiated leaf is pinned during the handshake
        return pinned
    ca = verify if isinstance(verify, str) else DEFAULT_CA_BUNDLE_PATH
    try:
        context = create_urllib3_context()
        if os.path.isdir(ca):
            context.load_verify_locations(capath=ca)
        else:
            context.load_verify_locations(cafile=ca)
        return context
    except OSError as exc:
        raise exceptions.SSLError(str(exc)) from exc


class _UploadStream:
    def __init__(self, chunks: Iterable[bytes]):
        self.chunks = chunks

    async def __aiter__(self) -> AsyncIterator[bytes]:
        iterator = iter(self.chunks)
        # File reads and compression may block. Request the next chunk only
        # when httpcore has finished sending the previous one.
        while (chunk := await asyncio.to_thread(next, iterator, None)) is not None:
            yield chunk


class _DownloadStream:
    def __init__(self, raw: httpcore.Response, owner: HubLoop):
        self.raw = raw
        self.owner = owner
        self.closed = False

    def __iter__(self) -> Iterator[bytes]:
        chunks = self.raw.aiter_stream()
        try:
            while (chunk := self.owner.run(anext(chunks, None))) is not None:
                yield chunk
        except H2ProtocolError as exc:
            # httpcore exposes hyper-h2's parser error directly during a body read.
            self.owner.run(self.raw.extensions["hub_connection"].discard())
            raise httpcore.RemoteProtocolError(str(exc)) from exc
        except httpcore.ConnectionNotAvailable as exc:
            # GOAWAY can also arrive after the response headers.
            raise httpcore.RemoteProtocolError("HTTP/2 connection is draining") from exc

    def close(self) -> None:
        if self.closed:
            return
        self.closed = True
        if not self.owner.closed:
            self.owner.run(self.raw.aclose())


class _HubConnection(httpcore.AsyncHTTPConnection):
    async def handle_async_request(self, request: httpcore.Request) -> httpcore.Response:
        try:
            response = await super().handle_async_request(request)
        except (H2ProtocolError, httpcore.LocalProtocolError) as exc:
            # While waiting for headers httpcore wraps the same parser failure.
            if any(isinstance(cause, H2ProtocolError) for cause in (exc, *exc.args)):
                await self.discard()
                raise httpcore.RemoteProtocolError(str(exc)) from exc
            raise
        response.extensions["hub_connection"] = self
        return response

    async def discard(self) -> None:
        if not self.is_closed():
            await self.aclose()


class _HubPool(httpcore.AsyncConnectionPool):
    def __init__(self, context: ssl.SSLContext):
        super().__init__()
        self.context = context
        self.owner = HubLoop()

    def create_connection(self, origin: httpcore.Origin) -> _HubConnection:
        return _HubConnection(origin, ssl_context=self.context, http2=True)

    def handle_request(self, request: httpcore.Request) -> httpcore.Response:
        if not isinstance(request.stream, AsyncIterable):
            request.stream = _UploadStream(request.stream)
        raw = self.owner.run(self.handle_async_request(request))
        return httpcore.Response(
            raw.status,
            headers=raw.headers,
            content=_DownloadStream(raw, self.owner),
            extensions=raw.extensions,
        )

    def close(self) -> None:
        try:
            self.owner.run(self.aclose())
        finally:
            self.owner.close()


def _pool(hub: str, pin: str | None, verify: bool | str) -> _HubPool:
    key = (hub, pin, verify)
    with _lock:
        if key not in _pools:
            _pools[key] = _HubPool(_context(pin, verify))
        return _pools[key]


@atexit.register
def close_hub_pools() -> None:
    with _lock:
        pools = list(_pools.values())
        _pools.clear()
    for pool in pools:
        pool.close()


class _Body(io.RawIOBase):
    """Adapt streamed DATA frames to the bounded reads used by urllib3's decoders."""

    def __init__(self, response: httpcore.Response):
        self.response = response
        self.chunks = response.iter_stream()
        self.pending = memoryview(b"")

    def readable(self) -> bool:
        return True

    def readinto(self, buf) -> int:
        if not buf:
            return 0
        while not self.pending:
            try:
                self.pending = memoryview(next(self.chunks))
            except StopIteration:
                self.response.close()
                return 0
            except (
                httpcore.NetworkError,
                httpcore.ProtocolError,
                httpcore.TimeoutException,
            ) as exc:
                self.response.close()
                raise exceptions.ConnectionError(str(exc)) from exc
        count = min(len(buf), len(self.pending))
        buf[:count] = self.pending[:count]
        self.pending = self.pending[count:]
        return count

    def close(self) -> None:
        try:
            self.response.close()
        finally:
            super().close()


class _SinglePassBody:
    """A consumed upload must be rebuilt by the transfer layer after a reconnect."""

    def __init__(self, chunks: Iterable[bytes]):
        self.chunks = chunks
        self.started = False

    def __iter__(self) -> Iterator[bytes]:
        if self.started:
            raise exceptions.ConnectionError("Cannot replay a streamed upload body")
        self.started = True
        return iter(self.chunks)


def _content(body) -> bytes | Iterable[bytes] | None:
    if isinstance(body, str):
        return body.encode()
    if isinstance(body, bytes) or body is None:
        return body
    if isinstance(body, (bytearray, memoryview)):
        view = memoryview(body)
        if view.c_contiguous:
            view = view.cast("B")
        block = max(1, _BODY_BLOCK // view.itemsize)
        return _SinglePassBody(
            view[offset : offset + block].tobytes() for offset in range(0, len(view), block)
        )
    if hasattr(body, "read"):
        return _SinglePassBody(iter(lambda: body.read(_BODY_BLOCK), b""))
    return _SinglePassBody(body)


class _Incoming(io.BufferedReader):
    """Expose the HTTPMessage and lifecycle expected by Requests' cookie jar and urllib3."""

    def __init__(self, response: httpcore.Response, headers: Message, method: str):
        super().__init__(_Body(response))
        self.msg = headers
        self._method = method

    def isclosed(self) -> bool:
        return self.closed


def _response(raw: httpcore.Response, method: str) -> HTTPResponse:
    headers = HTTPHeaderDict()
    message = Message()
    for name, value in raw.headers:
        key, text = name.decode("ascii"), value.decode("latin-1")
        headers.add(key, text)
        message[key] = text
    version = raw.extensions["http_version"].decode("ascii")
    reason = raw.extensions.get("reason_phrase", b"").decode("latin-1")
    if not reason and raw.status in HTTPStatus._value2member_map_:
        reason = HTTPStatus(raw.status).phrase
    body = _Incoming(raw, message, method)
    return HTTPResponse(
        body=body,
        status=raw.status,
        headers=headers,
        # urllib3 types this as the stdlib HTTPResponse. For streamed bodies it
        # needs its file lifecycle, the request method, and headers for cookies.
        original_response=cast(StdlibHTTPResponse, body),
        reason=reason,
        request_method=method,
        version={"HTTP/3": 30, "HTTP/2": 20}.get(version, 11),
        version_string=version,
        preload_content=False,
        decode_content=False,
    )


class HubAdapter(adapters.BaseAdapter):
    def __init__(self, hub: str, pin: str | None, fallback: adapters.HTTPAdapter):
        self.hub = hub
        self.pin = pin
        self.fallback = fallback

    def close(self) -> None:
        # The session owns its fallback adapter; the process owns shared pools.
        pass

    def send(self, request, stream=False, timeout=None, verify=True, cert=None, proxies=None):
        if cert or select_proxy(request.url, proxies or {}) or (not verify and not self.pin):
            return self.fallback.send(request, stream, timeout, verify, cert, proxies)
        connect, read = timeout if isinstance(timeout, tuple) else (timeout, timeout)
        headers = [
            (k.encode("ascii"), v.encode("latin-1") if isinstance(v, str) else v)
            for k, v in request.headers.items()
            if k.lower() not in {"connection", "keep-alive", "proxy-connection", "upgrade"}
        ]
        if "Host" not in request.headers:
            headers.append((b"Host", urlsplit(self.hub).netloc.encode("ascii")))
        req = httpcore.Request(
            request.method,
            request.url,
            headers=headers,
            content=_content(request.body),
            extensions={
                "timeout": {
                    "connect": connect,
                    "read": read,
                    "write": read,
                    "pool": connect,
                }
            },
        )
        retries = (
            _HTTP_RETRY_TOTAL
            if request.method in _HTTP_RETRY_METHODS and request.body is None
            else 0
        )
        for attempt in range(retries + 1):
            try:
                raw = _pool(self.hub, self.pin, verify).handle_request(req)
                break
            except httpcore.ConnectError as exc:
                if exc.args and isinstance(exc.args[0], ssl.SSLError):
                    raise exceptions.SSLError(str(exc), request=request) from exc
                if attempt == retries:
                    raise exceptions.ConnectionError(str(exc), request=request) from exc
            except httpcore.TimeoutException as exc:
                raise exceptions.Timeout(str(exc), request=request) from exc
            except (httpcore.NetworkError, httpcore.ProtocolError) as exc:
                if attempt == retries:
                    raise exceptions.ConnectionError(str(exc), request=request) from exc
        try:
            result = self.fallback.build_response(request, _response(raw, request.method))
            result.connection = self
            return result
        except BaseException:
            raw.close()
            raise
