# SPDX-License-Identifier: BSD-3-Clause

"""Exercise ambiguous hub writes and interrupted downloads through the transfer API."""

import hashlib
import io
import json
import random
from unittest.mock import Mock

import pytest
import requests
import zstandard
from hsync_common.models.file import File
from urllib3.response import HTTPResponse

from hsync_client import transfer


def reply(code, payload):
    response = requests.Response()
    response.status_code = code
    response._content = json.dumps(payload).encode()
    return response


@pytest.fixture
def hub(tmp_path, monkeypatch):
    origin = "https://hub.example"
    for key, value in {
        "API": {"buckets": origin + "/api/v1/buckets"},
        "P2P_MODE": False,
        "UPLOAD_JOURNAL": False,
        "REMOTE_BUCKET": "test",
        "LOCAL_BUCKET": str(tmp_path),
        "REQUEST_HEADERS": {},
        "CID": "client",
        "TRANSFER_RETRY_ATTEMPTS": 3,
        "TRANSFER_RETRY_MIN_WAIT": 0,
        "TRANSFER_RETRY_MAX_WAIT": 0,
    }.items():
        monkeypatch.setitem(transfer.CONFIG, key, value)
    # The sync-state database is external to the request/retry boundary.
    monkeypatch.setattr(transfer, "_self_record_local_edit", Mock())
    monkeypatch.setattr(transfer, "_record_synced_base", Mock())
    monkeypatch.setattr(transfer, "_resolve_local_vclock", Mock(return_value=None))
    monkeypatch.setattr(transfer, "prepare_delta_upload", Mock(return_value=None))
    monkeypatch.setattr(transfer, "resolve_upload_version_fields", Mock(return_value=("{}", "", 0)))
    path = tmp_path / "item.bin"
    path.write_bytes(b"alpha-bravo-charlie")
    return File(
        filepath=str(path),
        sha256sum=hashlib.sha256(path.read_bytes()).hexdigest(),
        size=path.stat().st_size,
        mtime=1000,
        ctime=1000,
    )


@pytest.mark.parametrize("delta", [False, True])
def test_lost_commit_response_is_confirmed_without_reposting(hub, monkeypatch, delta):
    failure = requests.ConnectionError("response lost")
    post = Mock(side_effect=failure)
    monkeypatch.setattr(transfer, "post", post)
    if delta:
        monkeypatch.setattr(transfer, "prepare_delta_upload", Mock(return_value=object()))
        monkeypatch.setattr(transfer, "upload_file_delta", Mock(side_effect=failure))
    status = Mock(return_value=reply(200, {"status": "complete", "offset": 0}))
    monkeypatch.setattr(transfer, "get", status)
    assert transfer.upload_file(hub, check_size=False)
    assert post.call_count == (0 if delta else 1)
    if delta:
        transfer.upload_file_delta.assert_called_once()
    status.assert_called_once()
    assert status.call_args.kwargs["params"] == {
        "filename": "item.bin",
        "sha256sum": hub.sha256sum,
        "size": hub.size,
    }
    transfer._record_synced_base.assert_called_once()


@pytest.mark.parametrize(
    "checkpoint",
    [
        requests.Timeout("status timed out"),
        reply(503, {}),
        reply(404, {}),
        reply(200, []),
        reply(200, {"offset": 0}),
        reply(200, {"status": "resumable", "offset": -1}),
        reply(200, {"status": "new", "offset": 1}),
        reply(200, {"status": "other", "offset": 0}),
    ],
)
def test_no_post_when_commit_cannot_be_confirmed(hub, monkeypatch, checkpoint):
    post = Mock(side_effect=requests.ConnectionError("response lost"))
    monkeypatch.setattr(transfer, "post", post)
    status = (
        Mock(side_effect=checkpoint)
        if isinstance(checkpoint, Exception)
        else Mock(return_value=checkpoint)
    )
    monkeypatch.setattr(transfer, "get", status)
    assert not transfer.upload_file(hub, check_size=False)
    post.assert_called_once()
    assert status.called
    transfer._record_synced_base.assert_not_called()


def test_accepted_partial_uses_fresh_confirmed_offset(hub, monkeypatch):
    posts = []

    def post(url, *, data, **kwargs):
        posts.append(b"".join(data))
        # The acknowledged prefix may have changed before the next attempt.
        return reply(202, {"offset": 2}) if len(posts) == 1 else reply(201, {})

    monkeypatch.setattr(transfer, "post", post)
    monkeypatch.setattr(
        transfer, "get", Mock(return_value=reply(200, {"status": "resumable", "offset": 6}))
    )
    assert transfer.upload_file(hub, check_size=False)
    assert len(posts) == 2
    assert b'name="offset"\r\n\r\n6\r\n' in posts[1]
    assert b"\r\n\r\nbravo-charlie\r\n" in posts[1]


@pytest.mark.parametrize(
    ("code", "payload"),
    [
        (401, {}),
        (403, {}),
        (409, {"detail": "destination_changed"}),
        (409, {"detail": "path is being deleted"}),
    ],
)
def test_rejected_upload_is_not_counted_as_completed(hub, monkeypatch, code, payload):
    monkeypatch.setattr(transfer, "post", Mock(return_value=reply(code, payload)))
    completed = Mock()
    monkeypatch.setattr(transfer, "emit_completed_transfer", completed)
    assert not transfer.upload_file(hub, check_size=False)
    completed.assert_not_called()
    transfer._record_synced_base.assert_not_called()


def wire_response(status, headers, chunks):
    response = requests.Response()
    response.status_code = status
    response.raw = HTTPResponse(
        body=io.BytesIO(b"".join(chunks)),
        status=status,
        headers=headers,
        preload_content=False,
        decode_content=False,
        enforce_content_length=True,
        version=11,
    )
    response.headers.update(response.raw.headers)
    return response


def test_compressed_reset_resumes_from_decoded_prefix(hub, tmp_path, monkeypatch):
    content = random.Random(21).randbytes(2 * 1024 * 1024)
    encoded = zstandard.ZstdCompressor().compress(content)
    dest = tmp_path / "received.bin"
    file = File(
        filepath=dest.name, sha256sum=hashlib.sha256(content).hexdigest(), size=len(content)
    )
    calls = []

    def get(url, *, headers, **kwargs):
        calls.append(headers.copy())
        if len(calls) == 1:
            return wire_response(
                200,
                {"Content-Encoding": "zstd", "Content-Length": str(len(encoded))},
                [encoded[: len(encoded) // 2]],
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


def test_invalid_download_is_not_counted_as_completed(hub, tmp_path, monkeypatch):
    path = tmp_path / "existing.bin"
    path.write_bytes(b"old")
    file = File(filepath=path.name, sha256sum=hashlib.sha256(b"new").hexdigest(), size=3)
    response = wire_response(200, {"Content-Length": "3"}, [b"bad"])
    monkeypatch.setattr(transfer, "get", Mock(return_value=response))
    assert not transfer.download_file(file)
    assert path.read_bytes() == b"old"
    assert not (tmp_path / "existing.bin.part").exists()


def test_duplicate_response_accepts_a_filename_containing_a_conflict_reason(hub, monkeypatch):
    monkeypatch.setattr(
        transfer,
        "post",
        Mock(
            return_value=reply(
                409,
                {"info": "File already present", "file": "superseded.bin"},
            )
        ),
    )
    assert transfer.upload_file(hub, check_size=False)
    transfer._record_synced_base.assert_called_once()


@pytest.mark.parametrize("status", [401, 403, 404, 206])
def test_rejected_download_does_not_replace_existing_file(hub, tmp_path, monkeypatch, status):
    path = tmp_path / "existing.bin"
    path.write_bytes(b"old")
    file = File(filepath=path.name, sha256sum=hashlib.sha256(b"new").hexdigest(), size=3)
    monkeypatch.setattr(transfer, "get", Mock(return_value=wire_response(status, {}, [b"new"])))
    assert not transfer.download_file(file)
    assert path.read_bytes() == b"old"


def test_new_checkpoint_rebuilds_complete_body(hub, monkeypatch):
    posts = []

    def post(url, *, data, **kwargs):
        posts.append(b"".join(data))
        if len(posts) == 1:
            raise requests.ConnectionError("disconnected before commit")
        return reply(201, {})

    monkeypatch.setattr(transfer, "post", post)
    monkeypatch.setattr(
        transfer, "get", Mock(return_value=reply(200, {"status": "new", "offset": 0}))
    )
    assert transfer.upload_file(hub, check_size=False)
    assert len(posts) == 2
    assert all(b"\r\n\r\nalpha-bravo-charlie\r\n" in body for body in posts)


def test_missing_hash_does_not_authorize_a_retry(hub, monkeypatch):
    hub.sha256sum = None
    post = Mock(side_effect=requests.ConnectionError("lost response"))
    status = Mock()
    monkeypatch.setattr(transfer, "post", post)
    monkeypatch.setattr(transfer, "get", status)
    assert not transfer.upload_file(hub, check_size=False)
    post.assert_called_once()
    status.assert_not_called()


def test_unavailable_checkpoint_recovers_before_sending_again(hub, monkeypatch):
    post = Mock(side_effect=requests.ConnectionError("lost response"))
    status = Mock(
        side_effect=[
            requests.Timeout("lost status"),
            reply(200, {"status": "complete", "offset": 0}),
        ]
    )
    monkeypatch.setattr(transfer, "post", post)
    monkeypatch.setattr(transfer, "get", status)
    assert transfer.upload_file(hub, check_size=False)
    post.assert_called_once()
    assert status.call_count == 2


def test_uncertain_delta_result_does_not_fall_through_to_full_post(hub, monkeypatch):
    monkeypatch.setattr(transfer, "prepare_delta_upload", Mock(return_value=object()))
    monkeypatch.setattr(
        transfer,
        "upload_file_delta",
        Mock(side_effect=transfer.DeltaTransferError("apply response hash mismatch")),
    )
    post = Mock()
    monkeypatch.setattr(transfer, "post", post)
    monkeypatch.setattr(
        transfer, "get", Mock(return_value=reply(200, {"status": "complete", "offset": 0}))
    )
    assert transfer.upload_file(hub, check_size=False)
    post.assert_not_called()
    transfer._record_synced_base.assert_called_once()
