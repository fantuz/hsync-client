# SPDX-License-Identifier: BSD-3-Clause

"""Negotiated HTTPS transport for the central hub's Requests sessions."""

import atexit
import io
import os
import ssl
import threading
from collections.abc import Iterable, Iterator
from email.message import Message
from http import HTTPStatus
from http.client import HTTPResponse as StdlibHTTPResponse
from typing import cast
from urllib.parse import urlsplit

import httpcore
from requests import adapters, exceptions
from requests.utils import DEFAULT_CA_BUNDLE_PATH, select_proxy
from urllib3 import HTTPHeaderDict
from urllib3.response import HTTPResponse
from urllib3.util.ssl_ import create_urllib3_context

from hsync_client.ssl_utils import verify_peer_cert_fingerprint
from hsync_client.utils.http import _HTTP_RETRY_METHODS, _HTTP_RETRY_TOTAL

# Sessions remain local to their worker. Only the thread-safe connection pool is
# shared; credentials, redirects and cookies still belong to Requests.
_pools: dict[tuple[str, str | None, bool | str], httpcore.ConnectionPool] = {}
_lock = threading.Lock()


class _PinnedContext(ssl.SSLContext):
    fingerprint: str

    def wrap_socket(self, *args, **kwargs):
        sock = super().wrap_socket(*args, **kwargs)
        try:
            if not verify_peer_cert_fingerprint(sock, self.fingerprint):
                raise ssl.SSLCertVerificationError("Hub certificate fingerprint mismatch")
        except BaseException:
            sock.close()
            raise
        return sock


def _context(pin: str | None, verify: bool | str) -> ssl.SSLContext:
    if pin:
        pinned = _PinnedContext(ssl.PROTOCOL_TLS_CLIENT)
        pinned.fingerprint = pin
        pinned.check_hostname = False
        pinned.verify_mode = ssl.CERT_NONE  # the leaf is verified in wrap_socket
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


def _pool(hub: str, pin: str | None, verify: bool | str) -> httpcore.ConnectionPool:
    key = (hub, pin, verify)
    with _lock:
        if key not in _pools:
            _pools[key] = httpcore.ConnectionPool(ssl_context=_context(pin, verify), http2=True)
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
    if hasattr(body, "read"):
        return _SinglePassBody(iter(lambda: body.read(64 * 1024), b""))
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
        version=20 if version == "HTTP/2" else 11,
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
