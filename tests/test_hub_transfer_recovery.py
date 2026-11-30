# SPDX-License-Identifier: BSD-3-Clause
"""Exercise the common H2/H3 response adapter across interrupted downloads."""

import hashlib
import random
from unittest.mock import Mock

import httpcore
import pytest
import requests
import zstandard
from hsync_common.models.file import File

from hsync_client import transfer
from hsync_client.hub_http2 import _response


@pytest.fixture(params=[b"HTTP/2", b"HTTP/3"])
def wire_response(request, tmp_path, monkeypatch):
    origin = "https://hub.example"
    for key, value in {
        "API": {"buckets": origin + "/api/v1/buckets"},
        "REMOTE_BUCKET": "test",
        "LOCAL_BUCKET": str(tmp_path),
        "P2P_MODE": False,
        "REQUEST_HEADERS": {},
        "CID": "client",
        "TRANSFER_RETRY_ATTEMPTS": 3,
        "TRANSFER_RETRY_MIN_WAIT": 0,
        "TRANSFER_RETRY_MAX_WAIT": 0,
    }.items():
        monkeypatch.setitem(transfer.CONFIG, key, value)
    monkeypatch.setattr(transfer, "_record_synced_base", Mock())

    def build(status, headers, chunks):
        raw = httpcore.Response(
            status, headers=headers, content=chunks, extensions={"http_version": request.param}
        )
        response = requests.Response()
        response.status_code = status
        response.raw = _response(raw, "GET")
        response.headers.update(response.raw.headers)
        assert response.raw.version_string.encode() == request.param
        return response

    return build


def test_compressed_reset_resumes_from_decoded_prefix(tmp_path, monkeypatch, wire_response):
    content = random.Random(21).randbytes(2 * 1024 * 1024)
    encoded = zstandard.ZstdCompressor().compress(content)
    dest = tmp_path / "received.bin"
    file = File(
        filepath=dest.name, sha256sum=hashlib.sha256(content).hexdigest(), size=len(content)
    )
    calls = []

    def interrupted():
        yield encoded[: len(encoded) // 2]
        raise httpcore.ReadError("stream reset")

    def get(url, *, headers, **kwargs):
        calls.append(headers.copy())
        if len(calls) == 1:
            return wire_response(
                200,
                {"Content-Encoding": "zstd", "Content-Length": str(len(encoded))},
                interrupted(),
            )
        prefix = (tmp_path / "received.bin.part").read_bytes()
        assert 0 < len(prefix) < len(content) and prefix == content[: len(prefix)]
        assert headers["Range"] == f"bytes={len(prefix)}-"
        assert headers["Accept-Encoding"] == "identity"
        return wire_response(
            206,
            {
                "Content-Range": f"bytes {len(prefix)}-{len(content) - 1}/{len(content)}",
                "Content-Length": str(len(content) - len(prefix)),
            },
            [content[len(prefix) :]],
        )

    monkeypatch.setattr(transfer, "get", get)
    assert transfer.download_file(file)
    assert len(calls) == 2
    assert hashlib.sha256(dest.read_bytes()).hexdigest() == file.sha256sum


def test_invalid_download_is_not_counted_as_completed(tmp_path, monkeypatch, wire_response):
    path = tmp_path / "existing.bin"
    path.write_bytes(b"old")
    file = File(filepath=path.name, sha256sum=hashlib.sha256(b"new").hexdigest(), size=3)
    response = wire_response(200, {"Content-Length": "3"}, [b"bad"])
    monkeypatch.setattr(transfer, "get", Mock(return_value=response))
    assert not transfer.download_file(file)
    assert path.read_bytes() == b"old"
    assert not (tmp_path / "existing.bin.part").exists()
