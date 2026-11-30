# SPDX-License-Identifier: BSD-3-Clause
"""Regressions for HTTP/1.1 multipart framing, file stability and marker scans."""

import os
from collections import Counter
from contextlib import contextmanager
from email import policy
from email.parser import BytesParser
from pathlib import Path
from unittest.mock import Mock

import pytest
import requests
import zstandard
from hsync_common.models.file import File

from hsync_client import sync, transfer
from hsync_client.exceptions import PermanentUploadError


@pytest.mark.parametrize(("size", "offset"), [(0, 0), (9, 0), (9, 9), (131_079, 11)])
def test_multipart_groups_metadata_and_bounds_each_read(tmp_path, monkeypatch, size, offset):
    payload = (bytes(range(251)) * ((size + 250) // 251))[:size]
    source = tmp_path / "source.bin"
    source.write_bytes(payload)
    chunksize = 32 * 1024
    reads = []
    progress = []
    throttle = Mock(return_value=0)

    @contextmanager
    def observed_open(path, mode):
        with Path(path).open(mode) as real:
            handle = Mock(wraps=real)
            yield handle
            reads.extend(call.args[0] for call in handle.read.call_args_list)

    monkeypatch.setattr(transfer, "open", observed_open, raising=False)
    monkeypatch.setattr(transfer, "_UPLOAD_CHUNK_SIZE", chunksize)
    monkeypatch.setattr(transfer, "get_throttle_delay", throttle)
    body, content_type = transfer._build_multipart_streaming(
        str(source),
        {"cid": "node", "path": "musica"},
        "hsync-test",
        filename='café"\r\n.bin',
        offset=offset,
        bandwidth_limit=8192,
        on_progress=progress.append,
    )
    preamble = (
        '--hsync-test\r\nContent-Disposition: form-data; name="cid"\r\n\r\nnode\r\n'
        '--hsync-test\r\nContent-Disposition: form-data; name="path"\r\n\r\nmusica\r\n'
        '--hsync-test\r\nContent-Disposition: form-data; name="file"; filename="café___.bin"\r\n'
        "Content-Type: application/octet-stream\r\n\r\n"
    ).encode()
    trailer = b"\r\n--hsync-test--\r\n"
    prepared = requests.Request(
        "POST", "https://localhost/files", data=body, headers={"Content-Type": content_type}
    ).prepare()
    assert "Transfer-Encoding" not in prepared.headers
    assert prepared.headers["Content-Length"] == str(len(preamble) + size - offset + len(trailer))
    assert prepared.headers["Content-Type"] == "multipart/form-data; boundary=hsync-test"
    pieces = list(body)
    assert pieces == [
        preamble,
        *(payload[i : i + chunksize] for i in range(offset, size, chunksize)),
        trailer,
    ]
    lengths = [len(piece) for piece in pieces[1:-1]]
    assert reads == lengths
    assert progress == [min(i + chunksize, size) - offset for i in range(offset, size, chunksize)]
    assert [call.args for call in throttle.call_args_list] == [
        (length, 8192, "upload") for length in lengths
    ]


def test_file_changes_cannot_break_declared_multipart_length(tmp_path):
    source = tmp_path / "changing.bin"
    source.write_bytes(b"original")
    body, _ = transfer._build_multipart_streaming(str(source), {}, "boundary")
    with source.open("ab") as writer:
        writer.write(b"unexpected growth")
    encoded = b"".join(body)
    assert len(encoded) == len(body)
    assert b"unexpected growth" not in encoded

    body, _ = transfer._build_multipart_streaming(str(source), {}, "boundary", offset=8)
    source.write_bytes(b"short")
    with pytest.raises(PermanentUploadError, match="shrank"):
        list(body)


def test_compressed_upload_streams_a_single_file_part(tmp_path, monkeypatch):
    source = tmp_path / "notes.txt"
    data = b"playing a record\n" * 30_000
    source.write_bytes(data)
    file = File(filepath=str(source), size=len(data))
    seen = []

    def accept(uri, headers, body):
        pieces = list(body)
        assert len(pieces) == 3
        assert sum(map(len, pieces)) == len(body)
        assert "Content-Encoding" not in headers
        message = BytesParser(policy=policy.default).parsebytes(
            f"Content-Type: {headers['Content-Type']}\r\n\r\n".encode() + b"".join(pieces)
        )
        parts = {
            part.get_param("name", header="content-disposition"): part
            for part in message.iter_parts()
        }
        compressed = parts["file"].get_payload(decode=True)
        assert parts["file"].get_filename() == "notes.txt"
        assert parts["compressed"].get_content() == "true"
        assert int(parts["compressed_size"].get_content()) == len(compressed)
        restored = zstandard.ZstdDecompressor().decompress(compressed, max_output_size=len(data))
        assert restored == data
        seen.append(uri)
        return Mock(status_code=201)

    monkeypatch.setattr(transfer, "_post_streaming_body", accept)
    monkeypatch.setattr(transfer, "_handle_upload_response", Mock())
    assert transfer._upload_compressed(file, {"cid": "node"}, {}, "https://localhost/files", 0)
    assert seen == ["https://localhost/files"]


def test_changed_file_gets_two_full_stability_observations(tmp_path, monkeypatch):
    source = tmp_path / "active"
    source.write_bytes(b"open")
    sleeps = []

    def advance(seconds):
        sleeps.append(seconds)
        if len(sleeps) == 1:
            source.write_bytes(b"finished")

    monkeypatch.setattr(transfer, "CONFIG", {"STABILITY_DELAY": 5, "MAX_WAIT_TIMEOUT": 12})
    monkeypatch.setattr(transfer, "monotonic", lambda: sum(sleeps))
    monkeypatch.setattr(transfer, "wall_time", lambda: source.stat().st_mtime)
    monkeypatch.setattr(transfer, "time_sleep", advance)
    assert transfer._wait_for_stable_file(File(filepath=str(source)))
    assert sleeps == [5, 5]


def test_marker_sweep_relists_only_directories_requiring_mutation(tmp_path, monkeypatch):
    marker = sync.HSYNCKEEP_FILENAME
    for folder in ("populated", "marked-empty", "new-empty", "stale", ".Trashes"):
        (tmp_path / folder).mkdir()
    (tmp_path / "populated" / "song").touch()
    (tmp_path / "marked-empty" / marker).touch()
    (tmp_path / "stale" / marker).touch()
    (tmp_path / "stale" / "song").touch()
    monkeypatch.setitem(sync.CONFIG, "LOCAL_BUCKET", str(tmp_path))
    listdir = Mock(wraps=os.listdir)
    monkeypatch.setattr(os, "listdir", listdir)

    sync.ensure_hsynckeep_files()
    assert Counter(Path(call.args[0]).name for call in listdir.call_args_list) == {
        "new-empty": 1,
        "stale": 1,
    }
    assert (tmp_path / "new-empty" / marker).is_file()
    assert (tmp_path / "marked-empty" / marker).is_file()
    assert not (tmp_path / "stale" / marker).exists()
    assert not (tmp_path / ".Trashes" / marker).exists()


@pytest.mark.parametrize("create_content", [True, False])
def test_marker_mutation_rechecks_a_directory_changed_after_walk(
    tmp_path, monkeypatch, create_content
):
    marker = tmp_path / sync.HSYNCKEEP_FILENAME
    item = tmp_path / "record"
    if not create_content:
        marker.touch()
        item.touch()

    def changing_walk(root):
        for snapshot in os.walk(root):
            if create_content:
                item.touch()
            else:
                item.unlink()
            yield snapshot

    monkeypatch.setitem(sync.CONFIG, "LOCAL_BUCKET", str(tmp_path))
    monkeypatch.setattr(sync, "walk", changing_walk)
    sync.ensure_hsynckeep_files()
    assert marker.exists() is not create_content
