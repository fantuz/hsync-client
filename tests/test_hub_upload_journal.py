# SPDX-License-Identifier: BSD-3-Clause
"""Crash boundaries for hub uploads, from the watcher through the next full sync."""

import hashlib
import json
import os
import sqlite3
from concurrent.futures import ThreadPoolExecutor
from email import policy
from email.parser import BytesParser
from unittest.mock import Mock

import pytest
import requests
from hsync_common.models.file import File
from hsync_common.models.sqlstore import get_state_db, reset_state_db_cache
from hsync_common.models.sync_action import SyncActionName

from hsync_client import remote_websocket, sync, sync_state, tombstones, transfer
from hsync_client.state_backend import reset_bucket_folder_cache, resolve_bucket_folder
from hsync_client.upload_journal import UploadJournal, reset_upload_state

CID = "x" * 21


def digest(body):
    return hashlib.sha256(body).hexdigest()


def reply(code, payload):
    response = requests.Response()
    response.status_code = code
    response._content = json.dumps(payload).encode()
    return response


@pytest.fixture
def source(tmp_path, monkeypatch):
    bucket = tmp_path / "bucket"
    bucket.mkdir()
    monkeypatch.setenv("HSYNC_STATE_DB", str(tmp_path / "state.db"))
    for key, value in {
        "LOCAL_BUCKET": str(bucket),
        "REMOTE_BUCKET": "home",
        "API": {"buckets": "https://hub.example/api/v1/buckets"},
        "REQUEST_HEADERS": {},
        "CID": CID,
        "UPLOAD_JOURNAL": True,
        "DRYRUN": False,
        "P2P_MODE": False,
        "SYNC_DIRECTION": "bidirectional",
        "COMPRESSION_ENABLED": False,
        "TRANSFER_RETRY_ATTEMPTS": 1,
        "TRANSFER_RETRY_MIN_WAIT": 0,
        "TRANSFER_RETRY_MAX_WAIT": 0,
        "MAX_CONCURRENT_TRANSFERS": 1,
    }.items():
        monkeypatch.setitem(transfer.CONFIG, key, value)
    monkeypatch.setattr(transfer, "prepare_delta_upload", Mock(return_value=None))
    monkeypatch.setattr(transfer, "_wait_for_stable_file", Mock(return_value=True))
    monkeypatch.setattr(sync, "_reconcile_tombstones", lambda files: ([], {}))
    monkeypatch.setattr(sync, "_dir_converge_enabled", lambda p2p: False)
    monkeypatch.setattr(sync, "_refresh_concurrency_from_queue", lambda *args: None)
    return bucket / "item.bin"


def content_file(path, body):
    path.write_bytes(body)
    # Bind the timestamp across rewrites, including same-size substitutions.
    os.utime(path, ns=(1_600_000_000_000_000_000,) * 2)
    return File(
        filepath=str(path),
        sha256sum=digest(body),
        size=len(body),
        permissions=File.get(str(path)).permissions,
        mtime=int(path.stat().st_mtime),
        ctime=int(path.stat().st_ctime),
    )


def manifest(path, body):
    return {
        "filepath": path.name,
        "sha256sum": digest(body),
        "size": len(body),
        "permissions": File.get(str(path)).permissions,
        "mtime": int(path.stat().st_mtime),
        "ctime": int(path.stat().st_ctime),
        "version": {"vclock": {CID: 1}},
    }


def reopen_state():
    sync_state._stores.clear()
    tombstones._stores.clear()
    reset_bucket_folder_cache()
    reset_state_db_cache()


def interrupt_overwrite(path, monkeypatch, *, watcher=False):
    content_file(path, b"aaaa")
    sync_state.record_base(str(path), digest(b"aaaa"), origin_cid=CID, vclock={CID: 1})
    sync_state.flush()
    edited = content_file(path, b"bbbb")

    def lose_reply(*args, **kwargs):
        # The durable intent and the advertised clock both predate the body/ACK.
        row = UploadJournal.configured().for_path(path.name)
        assert row.sha256 == edited.sha256sum and row.prior_base == digest(b"aaaa")
        assert sync_state.get_base_hash(str(path)) == edited.sha256sum
        raise requests.ConnectionError("connection lost before acknowledgement")

    post = Mock(side_effect=lose_reply)
    monkeypatch.setattr(transfer, "post", post)
    if watcher:
        with ThreadPoolExecutor(max_workers=1) as executor:
            monkeypatch.setattr(remote_websocket, "_get_remote_upload_executor", lambda: executor)
            handler = remote_websocket.RemoteFileEventHandler(None, None)
            handler._on_file_ready(edited, str(path), from_closed=True)
    else:
        assert not transfer.upload_file(edited, check_size=False)
    post.assert_called_once()

    # A new process reopens SQLite without the watcher's cached version or clock.
    reopen_state()
    journal = UploadJournal.configured()
    assert sync_state.get_base_hash(str(path)) == edited.sha256sum
    assert journal.for_path(path.name).prior_base == digest(b"aaaa")
    return edited, journal


def multipart_fields(headers, body):
    message = BytesParser(policy=policy.default).parsebytes(
        b"Content-Type: " + headers["Content-Type"].encode() + b"\r\n\r\n" + b"".join(body)
    )
    return {
        part.get_param("name", header="content-disposition"): part.get_payload(decode=True)
        for part in message.iter_parts()
    }


@pytest.mark.parametrize(("current", "offset"), [(b"bbbb", 0), (b"cccc", 2)])
async def test_full_sync_replans_interrupted_overwrite(source, monkeypatch, current, offset):
    interrupt_overwrite(source, monkeypatch)
    content_file(source, current)
    monkeypatch.setattr(sync, "get_files_remote", lambda: [manifest(source, b"aaaa")])
    status = Mock(
        return_value=reply(200, {"status": "resumable" if offset else "new", "offset": offset})
    )
    monkeypatch.setattr(transfer, "get", status)
    bodies = []

    def store(url, *, data, headers, **kwargs):
        bodies.append(multipart_fields(headers, data))
        row = UploadJournal.configured().for_path(source.name)
        assert row.sha256 == digest(current) and row.prior_base == digest(b"aaaa")
        return reply(201, {})

    monkeypatch.setattr(transfer, "post", store)
    result = await sync.sync()
    assert (result.uploaded, result.downloaded, result.failed) == (1, 0, 0)
    assert status.call_count == 1
    assert status.call_args.kwargs["params"] == {
        "filename": source.name,
        "size": len(current),
        "sha256sum": digest(current),
    }
    assert len(bodies) == 1
    assert bodies[0]["file"] == current[offset:] and bodies[0]["offset"] == str(offset).encode()
    assert source.read_bytes() == current
    assert sync_state.get_base_hash(str(source)) == digest(current)
    assert not UploadJournal.configured().pending()


async def test_full_sync_retires_lost_ack_from_both_inventories(source, monkeypatch):
    _, journal = interrupt_overwrite(source, monkeypatch)
    monkeypatch.setattr(sync, "get_files_remote", lambda: [manifest(source, b"bbbb")])
    get = Mock()
    post = Mock()
    monkeypatch.setattr(transfer, "get", get)
    monkeypatch.setattr(transfer, "post", post)
    result = await sync.sync()
    assert (result.downloaded, result.uploaded, result.failed) == (0, 0, 0)
    assert not journal.pending()
    get.assert_not_called()
    post.assert_not_called()


def test_incoming_old_hub_event_preserves_unacknowledged_local_edit(source, monkeypatch):
    _, journal = interrupt_overwrite(source, monkeypatch, watcher=True)
    download = Mock()
    monkeypatch.setattr(sync, "_download_remote_version", download)
    sync.update_file(manifest(source, b"aaaa"))
    download.assert_not_called()
    assert source.read_bytes() == b"bbbb" and journal.pending()


async def test_replacement_worker_dies_before_recording_its_new_edit(source, monkeypatch):
    _, journal = interrupt_overwrite(source, monkeypatch)
    # B was self-recorded before the first crash. A new worker reserved C
    # before its own crash, then the user restored their B on disk.
    journal.prepare_group([content_file(source, b"cccc")])
    content_file(source, b"bbbb")
    reopen_state()
    monkeypatch.setattr(sync, "get_files_remote", lambda: [manifest(source, b"aaaa")])
    monkeypatch.setattr(
        transfer, "get", Mock(return_value=reply(200, {"status": "new", "offset": 0}))
    )
    posted = Mock(return_value=reply(201, {}))
    monkeypatch.setattr(transfer, "post", posted)
    result = await sync.sync()
    assert (result.uploaded, result.downloaded, result.failed) == (1, 0, 0)
    posted.assert_called_once()
    assert source.read_bytes() == b"bbbb" and not UploadJournal.configured().pending()


async def test_out_of_scope_pending_upload_is_not_replayed(source, monkeypatch):
    _, journal = interrupt_overwrite(source, monkeypatch)
    monkeypatch.setitem(transfer.CONFIG, "FILTER_PATH", "another-directory")
    monkeypatch.setattr(sync, "get_files_remote", lambda: [])
    post = Mock()
    monkeypatch.setattr(transfer, "post", post)
    result = await sync.sync()
    assert (result.uploaded, result.downloaded) == (0, 0)
    assert journal.for_path(source.name).prior_base == digest(b"aaaa")
    post.assert_not_called()


@pytest.mark.parametrize(
    "status_reply",
    [reply(404, {}), reply(503, {}), reply(200, {"status": "resumable", "offset": True})],
)
def test_unknown_checkpoint_keeps_intent_without_another_body(source, monkeypatch, status_reply):
    file, journal = interrupt_overwrite(source, monkeypatch)
    monkeypatch.setattr(transfer, "get", Mock(return_value=status_reply))
    post = Mock()
    monkeypatch.setattr(transfer, "post", post)
    assert not transfer.upload_file(file, check_size=False)
    assert journal.for_path(source.name).prior_base == digest(b"aaaa")
    post.assert_not_called()


def test_late_worker_and_late_receipt_do_not_displace_current_owner(source, monkeypatch):
    file = content_file(source, b"aaaa")
    journal = UploadJournal.configured()
    (old,) = journal.prepare_group([file])
    (new,) = journal.prepare_group([file])
    journal.finish([old])
    status = Mock(return_value=reply(200, {"status": "complete", "offset": 0}))
    post = Mock()
    monkeypatch.setattr(transfer, "get", status)
    monkeypatch.setattr(transfer, "post", post)
    assert not transfer.upload_file(file, check_size=False, journal_intent=old, journal=journal)
    assert not old.confirmed and journal.owns(new)
    status.assert_not_called()
    assert transfer.upload_file(file, check_size=False, journal_intent=new, journal=journal)
    assert new.confirmed and journal.owns(new)
    journal.finish([new])
    assert not journal.pending()
    status.assert_called_once()
    post.assert_not_called()


@pytest.mark.parametrize("superseded", [False, True])
async def test_deferred_upload_keeps_its_owner_and_counts_only_a_receipt(
    source, monkeypatch, superseded
):
    file = content_file(source, b"aaaa")
    journal = UploadJournal.configured()
    timer = Mock()
    monkeypatch.setattr(transfer.threading, "Timer", timer)
    monkeypatch.setattr(transfer, "_wait_for_stable_file", Mock(side_effect=[False, True]))
    post = Mock(return_value=reply(201, {}))
    monkeypatch.setattr(transfer, "post", post)
    counters = {"uploaded": 0, "downloaded": 0, "failed": 0}
    await sync._execute_parallel_transfers([], [file], counters, journal=journal)
    assert counters == {"uploaded": 0, "downloaded": 0, "failed": 0}
    assert journal.pending()
    post.assert_not_called()
    if superseded:
        (new,) = journal.prepare_group([file])
    _, target = timer.call_args.args
    ok = target(*timer.call_args.kwargs["args"], **timer.call_args.kwargs["kwargs"])
    if superseded:
        assert not ok and journal.owns(new)
        post.assert_not_called()
    else:
        assert ok and not journal.pending()
        post.assert_called_once()


def test_empty_upload_accepts_a_confirmed_empty_prefix(source, monkeypatch):
    file = content_file(source, b"")
    journal = UploadJournal.configured()
    journal.prepare_group([file])
    monkeypatch.setattr(
        transfer, "get", Mock(return_value=reply(200, {"status": "resumable", "offset": 0}))
    )
    post = Mock(return_value=reply(201, {}))
    monkeypatch.setattr(transfer, "post", post)
    assert transfer.upload_file(file, check_size=False)
    post.assert_called_once()
    assert not journal.pending()


def test_snapshot_does_not_clear_new_generation_or_same_stat_changed_source(source):
    file = content_file(source, b"aaaa")
    journal = UploadJournal.configured()
    (old,) = journal.prepare_group([file])
    entry = manifest(source, b"aaaa")
    (new,) = journal.prepare_group([file])
    journal.retire_agreed([old], [entry], [entry])
    journal.retire_agreed([new], [entry], [dict(entry, filepath=str(source))])
    journal.retire_agreed([new], [entry], [dict(entry, type="symlink")])
    assert journal.owns(new)
    content_file(source, b"bbbb")
    journal.retire_agreed([new], [entry], [entry])
    assert journal.owns(new)
    source.unlink()
    journal.retire_agreed([new], [entry], [entry])
    assert journal.owns(new)
    content_file(source, b"aaaa")
    journal.retire_agreed([new], [entry], [entry])
    assert not journal.pending()


def test_stale_transfer_source_probes_neither_status_nor_body(source, monkeypatch):
    file, journal = interrupt_overwrite(source, monkeypatch)
    (owned,) = journal.prepare_group([file])
    status = Mock()
    post = Mock()
    monkeypatch.setattr(transfer, "get", status)
    monkeypatch.setattr(transfer, "post", post)
    content_file(source, b"cccc")
    assert not transfer.upload_file(file, check_size=False, journal_intent=owned, journal=journal)
    source.unlink()
    assert not transfer.upload_file(file, check_size=False, journal_intent=owned, journal=journal)
    assert journal.owns(owned) and not owned.confirmed
    status.assert_not_called()
    post.assert_not_called()


def test_group_failure_rolls_back_and_watcher_sends_no_unjournaled_body(source, monkeypatch):
    file = content_file(source, b"aaaa")
    journal = UploadJournal.configured()
    old = journal.prepare_group([file])
    bad = File(filepath=str(source.with_name("bad.bin")), sha256sum="invalid", size=0)
    with pytest.raises(ValueError):
        journal.prepare_group([file, bad])
    assert journal.owns(old[0])

    monkeypatch.setattr(
        UploadJournal, "prepare", Mock(side_effect=sqlite3.OperationalError("full"))
    )
    post = Mock()
    monkeypatch.setattr(transfer, "post", post)
    assert not transfer.upload_file(file, check_size=False)
    assert journal.owns(old[0])
    post.assert_not_called()


def test_reopen_early_journal_keeps_unknown_base_and_preserves_local_conflict(source):
    file = content_file(source, b"bbbb")
    sync_state.record_base(str(source), file.sha256sum, origin_cid=CID, vclock={CID: 2})
    sync_state.flush()
    folder, db_path = resolve_bucket_folder(str(source.parent))
    db = get_state_db(db_path)
    with db.transaction():
        db.conn.execute("""
            CREATE TABLE pending_hub_upload (
                folder_id TEXT NOT NULL REFERENCES folders(folder_id) ON DELETE CASCADE,
                hub TEXT NOT NULL, bucket TEXT NOT NULL, path TEXT NOT NULL,
                sha256 TEXT NOT NULL, size INTEGER NOT NULL, generation TEXT NOT NULL,
                PRIMARY KEY (folder_id, hub, bucket, path)
            ) WITHOUT ROWID
        """)
        db.conn.execute(
            "INSERT INTO pending_hub_upload VALUES (?,?,?,?,?,?,?)",
            (folder, "hub", "home", source.name, file.sha256sum, file.size, "original"),
        )
    reopen_state()
    journal = UploadJournal(get_state_db(db_path), folder, "hub", "home", str(source.parent))
    (old,) = journal.pending()
    assert (old.generation, old.sha256, old.size) == ("original", file.sha256sum, file.size)
    assert old.prior_base is None and old.prepared_base is None

    (send,) = sync.get_sync_actions(
        [manifest(source, b"aaaa")], [], persist_state=False, pending_upload=journal.for_path
    )
    assert send.name == SyncActionName.upload

    # An unrelated writer and an unknown common ancestor use the usual
    # conflict-copy rule when the hub's digest wins the deterministic tie.
    remote = manifest(source, b"cccc")
    remote["version"] = {"vclock": {"y" * 21: 1}}
    actions = sync.get_sync_actions(
        [remote], [], persist_state=False, pending_upload=journal.for_path
    )
    assert len(actions) == 1 and actions[0].name == SyncActionName.download and actions[0].conflict
    before = set(source.parent.iterdir())
    assert sync._preserve_conflicts(actions, Mock()) == 1
    (copy,) = set(source.parent.iterdir()) - before
    assert copy.read_bytes() == source.read_bytes() == b"bbbb"

    reopen_state()
    reopened = UploadJournal(get_state_db(db_path), folder, "hub", "home", str(source.parent))
    assert reopened.owns(old)


def test_scope_and_folder_reset(source, monkeypatch):
    file = content_file(source, b"aaaa")
    journal = UploadJournal.configured()
    journal.prepare_group([file])
    for key, value in (
        ("REMOTE_BUCKET", "other"),
        ("API", {"buckets": "https://another-hub.example/api/v1/buckets"}),
        ("SERVER_CERT_FINGERPRINT", "another-pin"),
    ):
        with monkeypatch.context() as patch:
            patch.setitem(transfer.CONFIG, key, value)
            assert not UploadJournal.configured().pending()
    for key in ("P2P_MODE", "DRYRUN"):
        with monkeypatch.context() as patch:
            patch.setitem(transfer.CONFIG, key, True)
            assert UploadJournal.configured() is None
    other_root = source.parent.parent / "other"
    other_root.mkdir()
    with monkeypatch.context() as patch:
        patch.setitem(transfer.CONFIG, "LOCAL_BUCKET", str(other_root))
        other = UploadJournal.configured()
        assert not other.pending()
        other.prepare_group([content_file(other_root / source.name, b"bbbb")])
    reset_upload_state(journal.db, journal.scope[0])
    assert not journal.pending()
    assert other.pending()[0].sha256 == digest(b"bbbb")
