# SPDX-License-Identifier: BSD-3-Clause
# Copyright (c) 2025 Alberto Basso

"""
Synchronization logic for HSYNC Client.

This module provides the core synchronization functionality including
file comparison, action determination, and sync execution.
"""

import asyncio
import os
import sqlite3
import sys
import threading
import time
import unicodedata
from collections import deque
from collections.abc import Callable, Coroutine, Iterable, Iterator, Mapping
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass
from errno import EACCES, EBUSY, EIO, ENOENT
from itertools import batched, chain
from os import cpu_count, walk
from os.path import basename
from pathlib import Path
from shutil import copy2
from sys import exc_info
from time import monotonic
from traceback import print_tb
from typing import Any, cast

from hsync_common.clock import (
    clamp_incoming_corrected_mtime,
    clamp_incoming_raw_mtime,
    offset_store,
    uncorrect_mtime,
)
from hsync_common.constants import CORRECTED_MTIME_TIE_BREAK_BOUND_SECONDS, PARTIAL_DOWNLOAD_SUFFIX
from hsync_common.disk import check_free_space
from hsync_common.format import format_bytes
from hsync_common.listing import iter_bucket_entries as _iter_bucket_entries
from hsync_common.models.dir import Dir, is_hidden_dir
from hsync_common.models.file import (
    File,
    invalidate_sha256_cache,
    is_hidden_file,
    is_partial_file,
)
from hsync_common.models.sentinel import ensure_sentinel as common_ensure_sentinel
from hsync_common.models.sentinel import prune_sentinel as common_prune_sentinel
from hsync_common.models.symlink import Symlink
from hsync_common.models.sync_action import SyncAction, SyncActionName
from hsync_common.models.tombstone import TombstoneEntry, relpath_in_bucket, tombstone_key
from hsync_common.models.version import (
    SyncDecision,
    VClockOrder,
    compare_vclocks,
    merge_vclocks,
    parse_version_info,
    resolve_three_way,
)
from hsync_common.path_validation import (
    is_internal_name,
    resolve_within,
    validate_remote_relpath,
)
from hsync_common.permissions import (
    has_owner_write,
    local_permissions_are_lossy,
    sanitize_remote_permissions,
)
from loguru import logger as log
from requests import RequestException

from hsync_client import sync_state
from hsync_client.autotune import update_bw_ema
from hsync_client.config import CONFIG, deletions_are_kept, is_debug
from hsync_client.constants import (
    HSYNCKEEP_FILENAME,
    HTTP_TIMEOUT_DEFAULT,
    TRANSFER_RETRY_ATTEMPTS_DEFAULT,
    TRANSFER_RETRY_MAX_WAIT_DEFAULT,
    TRANSFER_RETRY_MIN_WAIT_DEFAULT,
    WORKER_MEMORY_BUDGET_BYTES,
    ActionLabel,
)
from hsync_client.events import (
    UiEventName,
    begin_activity,
    emit_event,
    emit_warning,
    emit_warning_cleared,
    end_activity,
    event_channel_ready,
    set_link_status,
)
from hsync_client.exceptions import (
    AuthenticationError,
    BucketMissingError,
    DeclaredSizeMismatchError,
    NetworkError,
    PermanentDownloadError,
    ServerError,
)
from hsync_client.p2p_inventory import NOOP_INVENTORY_OBSERVER, InventoryObserver
from hsync_client.p2p_sources import P2PCandidateMap, P2PSourceResolver
from hsync_client.retry import retry_on_network_error
from hsync_client.state_backend import local_cid
from hsync_client.trash import TrashStore, delete_local_file, store_for_folder
from hsync_client.upload_journal import GROUP_SIZE, UploadIntent, UploadJournal
from hsync_client.utils import (
    classify_connection_error,
    get_permissions,
    get_ssl_verify,
    is_inflight_partial,
    set_permissions,
    set_permissions_on_dir,
)
from hsync_client.utils.fs_ops import remove_with_retry, replace_with_retry
from hsync_client.utils.paths import absolute_path_length_ok, is_case_insensitive

# ── Sync-cycle coordination flag ──────────────────────────────────────────
# A threading.Event (not a Lock) because the watcher must NOT be blocked:
# it still broadcasts events during a sync cycle. The flag only lets the
# periodic resync skip a redundant cycle when one is already in progress.

_sync_cycle_active = threading.Event()

# Cycle bookkeeping for the safety-net watchdog below. The flag alone cannot
# answer "is the safety net still working?": a cycle that never returns leaves
# the flag set forever and every later resync is skipped in silence.
_cycle_bookkeeping_lock = threading.Lock()
_sync_cycle_started_at: float | None = None
_last_cycle_ended_at: float | None = None

# Files the local scan could not read (permission/IO errors). A vanished file is
# a benign race that ``File.get`` hides by returning ``None`` and never reaches
# this counter, so a nonzero value means the path exists but cannot be synced:
# a tree restored with the wrong ownership would otherwise stay out of every
# cycle without a trace. The total is monotonic so concurrent scan batches each
# report their own delta, and the warning is emitted once per batch (one event
# per file would be a flood).
_unreadable_total = 0
_unreadable_lock = threading.Lock()


def _count_unreadable_file() -> None:
    """Record one file the local scan could not read."""
    global _unreadable_total
    with _unreadable_lock:
        _unreadable_total += 1


def _warn_invalid_names(names: list[str]) -> None:
    """Report entries the scan left out because of their names.

    The shared namespace must be representable identically on every device, so a
    name outside that policy is neither uploaded nor renamed: it stays on disk
    and the user renames it. The condition is standing until a scan finds none.
    """
    examples = ", ".join(f'"{name}"' for name in names[:3])
    more = f" (+{len(names) - 3} more)" if len(names) > 3 else ""
    message = (
        f"{len(names)} item(s) stay out of the sync because their names cannot be "
        f"stored identically on every device: {examples}{more}. Rename them to remove "
        '< > : " / \\ | ? *, trailing dots or spaces, and reserved names such as CON.'
    )
    log.warning(message)
    emit_warning(message, source="names", reason="invalid-name")


def _warn_unreadable_files(count: int) -> None:
    """Report a scan batch's unreadable files once, as a transient warning."""
    if count <= 0:
        return
    emit_warning(
        "Some files in the shared folder could not be read and stay out of the "
        "synchronisation: check their permissions or that no program is holding "
        "them open.",
        source="scan",
        reason="transient",
    )


def _warn_missing_bucket(bucket: str) -> None:
    """Report a shared folder that disappeared at runtime (unmounted, renamed).

    A cycle with an inaccessible bucket still "succeeds" with nothing to do, so
    without this the user cannot tell a healthy idle share from a dead one.
    """
    emit_warning(
        f"The shared folder '{bucket}' is not accessible: nothing can be "
        "synchronised until it is back (check the drive or network mount).",
        source="path",
        reason="missing",
    )


def _warn_disk_reserve(local_bucket: str) -> None:
    """Warn once per cycle when free space is below the configured reserve."""
    reserve = int(CONFIG.get("MIN_FREE_DISK_SPACE", 0) or 0)
    if reserve <= 0:
        # No reserve is configured, so the condition cannot hold.
        emit_warning_cleared("storage")
        return
    space = check_free_space(local_bucket, reserve_bytes=reserve)
    if space.error is not None:
        # The measurement failed: it says nothing about the condition either way.
        return
    if space.ok:
        # The reserve is met again: the condition the warning described is gone.
        emit_warning_cleared("storage")
        return
    log.warning(
        f"Free disk space below the reserve: {format_bytes(space.free_bytes)} available, "
        f"{format_bytes(space.required_bytes)} required; incoming files will be skipped"
    )
    emit_warning(
        "Free disk space is below the configured reserve: incoming files are "
        "skipped until space is freed.",
        source="storage",
        reason="disk_reserve",
    )


def is_sync_cycle_active() -> bool:
    """Return True while a full sync() cycle is in progress.

    The periodic resync task consults this to avoid scheduling a
    second concurrent sync() cycle. The flag is advisory (non-blocking):
    callers never wait on it.
    """
    return _sync_cycle_active.is_set()


def sync_cycle_age() -> float | None:
    """Seconds the current sync cycle has been running, or None when idle.

    Used by the periodic resync to tell "busy" apart from "stuck": a cycle
    that outlives the resync interval means the safety net is no longer
    firing (it is skipped every period), which is a silent loss of the only
    recovery mechanism for events missed by the watcher.
    """
    with _cycle_bookkeeping_lock:
        if _sync_cycle_started_at is None:
            return None
        return monotonic() - _sync_cycle_started_at


def seconds_since_last_cycle() -> float | None:
    """Seconds since the last sync cycle *ended* (success or failure), or None.

    Observability for the safety-net watchdog: together with
    :func:`sync_cycle_age` it answers "is the periodic recovery still running?".
    """
    with _cycle_bookkeeping_lock:
        if _last_cycle_ended_at is None:
            return None
        return monotonic() - _last_cycle_ended_at


async def periodic_resync(
    *,
    p2p_mode: bool = False,
    inventory_observer: InventoryObserver | None = None,
    source_resolver: P2PSourceResolver | None = None,
) -> None:
    """Run full sync cycles at ``CONFIG["RESYNC"]`` until cancelled.

    Shared by remote continuous mode and the P2P slave. ``CancelledError`` is
    re-raised so task cancellation actually stops the loop.

    A skipped cycle is DEBUG while the running one is still within its
    interval and **WARNING** once it outlives it: at that point this loop is
    no longer recovering anything and the operator had no signal at all — a
    DEBUG line made a permanently disabled safety net invisible.
    """
    label = "P2P force resync" if p2p_mode else "Force sync"
    skip_msg = (
        "P2P force resync skipped: sync already in progress"
        if p2p_mode
        else "Force sync skipped: a sync cycle is already in progress"
    )
    stop_msg = "P2P resync task stopped" if p2p_mode else "Resync task stopped"
    interval = CONFIG["RESYNC"] or 60
    try:
        while True:
            await asyncio.sleep(interval)
            if is_sync_cycle_active():
                age = sync_cycle_age()
                if age is not None and age > interval:
                    log.warning(
                        f"{skip_msg} for {age:.0f}s (interval {interval}s): the periodic "
                        "safety net is NOT running, so file-system events missed in the "
                        "meantime are not being recovered"
                    )
                    # A stuck cycle disables the only recovery for missed watcher
                    # events, and nothing else in the UI says so. The age stays in
                    # the log line: the event message is stable so the client-side
                    # dedup collapses a long stall into one notification.
                    emit_warning(
                        "A sync cycle is still running after the periodic resync "
                        "interval: changes the file watcher missed are not being "
                        "recovered until it finishes.",
                        source="sync",
                        reason="safety_net_stalled",
                    )
                else:
                    log.debug(skip_msg)
                    # The running cycle is still within its interval: a stall
                    # reported earlier is over.
                    emit_warning_cleared("sync")
                continue
            log.info(f"{label} ({CONFIG['RESYNC']} sec.)")
            await sync(
                p2p_mode=p2p_mode,
                inventory_observer=inventory_observer,
                source_resolver=source_resolver,
            )
            # A cycle completed: the safety net is running again.
            emit_warning_cleared("sync")
    except asyncio.CancelledError:
        raise
    except Exception as e:
        log.debug(f"{stop_msg}: {e}")


from hsync_client.utils import (
    http_get as get,
)
from hsync_client.utils import (
    http_post as post,
)

# =============================================================================
# Permanent failure skip-set
# =============================================================================

# Filepaths that hit a permanent download failure (e.g. declared size exceeds
# the configured cap) within the current sync cycle. Keyed by
# ``filepath|sha256sum`` so a file that legitimately changes on the remote
# (new content hash) is retried, while the identical hostile entry is not
# re-downloaded on every resync tick. Cleared at the start of each cycle.
_permanent_download_failures: set[str] = set()


def _permanent_skip_key(file: File) -> str:
    """Stable key for a permanently-failed download (path + content hash)."""
    return f"{file.filepath}|{file.sha256sum or ''}"


def _reset_permanent_failures() -> None:
    """Clear the skip-set at the beginning of each sync cycle."""
    _permanent_download_failures.clear()


def _is_permanently_failed(file: File) -> bool:
    """True if this exact file (path + hash) already failed permanently."""
    return _permanent_skip_key(file) in _permanent_download_failures


def _record_permanent_download_failure(file: File, e: PermanentDownloadError) -> None:
    """Record a download failure: skip-set entry + log + UI event.

    A :class:`DeclaredSizeMismatchError` is deliberately **not** added to the
    skip-set: the remote copy outgrew the size its listing declared, which
    means it is still being written. As soon as the writer finishes the peer
    emits a ``modified`` event and the download is re-queued immediately —
    marking the file failed for the whole cycle would only delay it until the
    next resync for no reason (the file will change again). Every other
    permanent failure keeps the skip-set behaviour so it is not retried on
    every resync tick; the UI event is emitted in both cases, so the retry is
    visible instead of silent.
    """
    if isinstance(e, DeclaredSizeMismatchError):
        log.info(
            f'Download of "{file.filepath}" deferred: the remote copy changed while '
            "transferring; it will be retried as soon as it stabilises"
        )
    else:
        _permanent_download_failures.add(_permanent_skip_key(file))
        log.warning(
            f'Permanent download failure for "{file.filepath}" (skipped for this cycle): {e}'
        )
    emit_event(UiEventName.transfer_failed, op="download", file=file.filepath, message=str(e))


# =============================================================================
# Main Sync Function
# =============================================================================


# Case-only renames hop through this marker: it ends with the partial suffix so
# a stranded one is never synchronised, but the startup sweep recognises it and
# moves the file back instead of deleting the user's content (see
# ``_cleanup_partial_files``).
_RENAME_TEMP_SUFFIX = f".hsync-rename{PARTIAL_DOWNLOAD_SUFFIX}"

# A collision is a steady state, not a transient: each (loser, winner) decision
# is logged once so a persistent collision does not flood the log every cycle.
# Bounded, so a hostile listing cannot grow it without limit.
_collision_warned: set[tuple[str, str]] = set()
_COLLISION_WARNED_CAP = 4096


def _cleanup_partial_files() -> int:
    """
    Clean up incomplete .part files from previous interrupted downloads.

    This is called at the start of each sync to remove any leftover
    partial files that may have been left behind by interrupted downloads.

    Artifacts currently being written by a live transfer are skipped: inbound
    downloads (P2P fan-out, remote event loop) run outside the sync cycle that
    owns this sweep, so without the check the sweep would delete the ``.part``
    of a stream in flight — the transfer then fails at its final atomic rename
    (logged as "Error saving file", no retry) and the path stays unsynced until
    the next cycle.

    Returns:
        Number of partial files removed.
    """
    removed_count = 0
    local_bucket = CONFIG["LOCAL_BUCKET"]

    for root, _dirs, files in walk(local_bucket):
        for file in files:
            if is_partial_file(file):
                partial_path = os.path.join(root, file)
                if is_inflight_partial(partial_path):
                    log.debug(f"Keeping in-flight partial: {partial_path}")
                    continue
                if file.endswith(_RENAME_TEMP_SUFFIX):
                    # An interrupted case-only rename: the bytes are the user's
                    # own file one rename away from its final name, so restore
                    # them instead of deleting them as an abandoned partial.
                    target_path = os.path.join(root, file[: -len(_RENAME_TEMP_SUFFIX)])
                    if not os.path.lexists(target_path):
                        try:
                            replace_with_retry(partial_path, target_path)
                            log.info(f"Recovered interrupted rename: {target_path}")
                        except OSError as e:
                            log.warning(f"Could not recover interrupted rename {partial_path}: {e}")
                        continue
                try:
                    remove_with_retry(partial_path)
                    log.debug(f"Removed incomplete download: {partial_path}")
                    removed_count += 1
                except OSError as e:
                    log.warning(f"Could not remove partial file {partial_path}: {e}")

    if removed_count > 0:
        log.info(f"Cleaned up {removed_count} incomplete download(s)")

    return removed_count


def _mass_deletion_blocked(
    delete_count: int, local_count: int, remote_count: int
) -> tuple[bool, str]:
    """
    Decide whether a cycle's deletions look like an accidental mass wipe.

    A master that transiently exposes an empty or wrong bucket must not be able
    to delete valid local data in a single reconciliation cycle. The guard trips
    when the master exposes 0 files while local data exists (always suspect), or
    when the deletions exceed the configured absolute count or percentage of the
    local files. When disabled via config the guard never trips.

    Args:
        delete_count: Number of files this cycle would delete.
        local_count: Total number of local files before deletion.
        remote_count: Number of files exposed by the remote/master.

    Returns:
        A ``(blocked, reason)`` tuple; ``reason`` is empty when not blocked.
    """
    if not CONFIG.get("MASS_DELETE_GUARD", True) or delete_count == 0:
        return False, ""

    # An empty master is treated as a suspect state, never a wipe command.
    if remote_count == 0 and local_count > 0:
        return True, "master exposes an empty bucket"

    threshold = CONFIG.get("MASS_DELETE_THRESHOLD", 0)
    if threshold and delete_count >= threshold:
        return True, f"{delete_count} deletions reach the absolute threshold ({threshold})"

    percent = CONFIG.get("MASS_DELETE_PERCENT", 0)
    if percent and local_count > 0 and (delete_count / local_count) * 100 >= percent:
        return True, f"{delete_count}/{local_count} deletions reach {percent}% of local files"

    return False, ""


@dataclass(frozen=True)
class SyncCycleResult:
    """Outcome of a single sync cycle — the single source of truth for it.

    Populated by :func:`sync` and mapped to a process exit code by
    :func:`hsync_client.exitcodes.exit_code_for_result`; the same counters
    travel on the ``sync_complete`` UI event so a front-end reports what the
    engine did instead of reconstructing it from the event stream (which never
    sees deletes, renames or metadata-only actions).
    """

    completed: bool
    downloaded: int
    uploaded: int
    deleted: int
    renamed: int
    skipped: int
    failed: int
    conflicts: int
    guard_tripped: bool

    @property
    def applied(self) -> int:
        """Actions applied this cycle: transfers, renames and deletions."""
        return self.downloaded + self.uploaded + self.deleted + self.renamed


def log_initial_sync_start() -> None:
    """Emit the colored ``[INITIAL SYNC]`` phase marker for a run's first sync.

    Called by the initial-sync entry points (P2P slave handler, remote reconnect
    loop, preview-confirm transition, one-shot CLI run) immediately before the
    first ``sync()``, so the log marks the "initial reconciliation" phase
    explicitly ahead of the per-file ``[DOWNLOAD]``/``[UPLOAD]`` lines and before
    the trailing "Initial sync complete" message. The structured channel carries
    the phase itself (``activity``, published by ``sync()``).
    """
    log.info(f"{ActionLabel.INITIAL_SYNC} Initial sync started")


_last_folder_size: tuple[int, int] | None = None


def _bucket_key(path: str, bucket_dir: str) -> str:
    """Return the bucket-relative key used to compare the two listings.

    The local listing carries **absolute** paths (``File.get`` keeps the path it
    was given) while the server/master listing is bucket-relative. Comparing the
    raw values made every local file look "local-only", so the sync-set total
    added the whole local copy a second time (exactly 2x once both sides are in
    sync). Normalise both to the bucket-relative form, with "/" separators.
    """
    if not path:
        return ""
    relative = relpath_in_bucket(path, bucket_dir)
    if relative is None:
        # Already relative (or outside the bucket): keep the entry as given.
        relative = path.lstrip("/")
    return relative.replace(os.sep, "/")


def folder_size_totals(local_files: list[dict], remote_files: list[dict]) -> tuple[int, int]:
    """Return ``(local_bytes, total_bytes)`` for a fetched listing pair.

    ``total_bytes`` is the sync-set union: remote listing sizes plus local-only
    files pending upload. For a path present on both sides the remote size is
    used (the served set), so a size conflict makes the number approximate.
    Symlinks carry no payload and ``.hsynckeep`` sentinels are internal: both
    are skipped.
    """
    bucket_dir = str(CONFIG.get("LOCAL_BUCKET") or "")
    remote_paths: set[str] = set()
    remote_total = 0
    for entry in remote_files:
        path = _bucket_key(str(entry.get("filepath", "") or ""), bucket_dir)
        if not path or entry.get("type") == "symlink" or basename(path) == HSYNCKEEP_FILENAME:
            continue
        remote_paths.add(path)
        remote_total += max(int(entry.get("size", 0) or 0), 0)

    local_total = 0
    local_only = 0
    for entry in local_files:
        path = _bucket_key(str(entry.get("filepath", "") or ""), bucket_dir)
        if not path or entry.get("type") == "symlink" or basename(path) == HSYNCKEEP_FILENAME:
            continue
        size = max(int(entry.get("size", 0) or 0), 0)
        local_total += size
        if path not in remote_paths:
            local_only += size

    return local_total, remote_total + local_only


def emit_folder_size(local_files: list[dict], remote_files: list[dict]) -> None:
    """Emit the aggregate folder sizes once per distinct value."""
    global _last_folder_size
    if CONFIG.get("FILTER_PATH") is not None:
        # Scoped run: a subfolder total must not replace the full-share values.
        return
    totals = folder_size_totals(local_files, remote_files)
    if totals == _last_folder_size:
        return
    _last_folder_size = totals
    emit_event(UiEventName.folder_size, local_bytes=totals[0], total_bytes=totals[1])


def _collect_listings(
    inventory_observer: InventoryObserver,
) -> tuple[list[dict], list[dict]]:
    """Snapshot local and remote file lists and publish folder-size status."""
    local_files = get_files_local()
    inventory_observer.replace_snapshot(local_files)
    remote_files = get_files_remote()
    emit_folder_size(local_files, remote_files)
    if not CONFIG.get("P2P_MODE") and event_channel_ready():
        # The REST round proves the data plane works, so report "connected" here
        # instead of waiting for the event channel, which connects *after* the
        # initial sync. A refused channel keeps the status at "waiting".
        set_link_status("connected")
    return local_files, remote_files


def mint_missing_base_deletions(
    remote_files: list[dict] | None = None,
) -> tuple[list[str], bool]:
    """Record a marker for every merge-base path the disk no longer has.

    A tracked path whose disk entry is gone was deleted by a writer that recorded
    no marker of its own: the watcher was inactive (a one-shot run), the event was
    lost, or the peer that deleted it was offline. The marker is keyed by the
    last-known content hash so the server can distinguish a true deletion from a
    path that was merely renamed or moved.

    ``remote_files`` is the cycle's remote listing. A deletion whose remote copy is
    byte-identical to the merge base is provably the version it descends from, so
    the marker inherits that copy's clock and dominates it (ADR-0003). This only
    applies to a base that records **no foreign component** (the base was written
    before the peer's clock was known); a base that already knows the peer is never
    re-interpreted, and a remote copy that changed keeps the marker's own clock —
    the peer's newer content wins (add-wins), so a fresh edit is never deleted by a
    stale marker. The serving role passes ``None``: it holds the reference copy, so
    its own clock is the authority.

    Returns:
        ``(existing_paths, minted)``: the ignore-agnostic on-disk snapshot (the
        caller's merge-base retention input) and whether anything was recorded.

    Consumers: ``hsync_client.sync._reconcile_tombstones`` (sync cycle) and
    ``hsync_client.master_maintenance.local_reconcile`` (serving-role pass).
    """
    # get_files_local() yields *absolute* filepaths while the store keys hash
    # *bucket-relative* paths: normalize through relpath_in_bucket (a raw path
    # hash would never match, mistaking every visible file for a deletion).
    existing_paths = _existing_file_paths(CONFIG["LOCAL_BUCKET"])
    existing_keys = {
        tombstone_key(rp)
        for p in existing_paths
        if (rp := relpath_in_bucket(p, CONFIG["LOCAL_BUCKET"]))
    }
    # The existence check uses the ignore-agnostic ``existing_keys`` snapshot
    # only: it is a superset of the syncable ``local_keys`` for on-disk files, so
    # dropping ``local_keys`` is behaviour-preserving in the steady state. It also
    # fixes a mid-scan race where the cycle's early listing snapshots a file that
    # is then deleted while the remote listing retries bridge a transiently
    # unreachable master: the stale listing would block minting and the file would
    # be resurrected. ``existing_keys`` is computed immediately before the loop,
    # so it reflects the live filesystem at mint time.
    remote_clock_by_key: dict[str, dict[str, int]] = {}
    remote_hash_by_key: dict[str, str] = {}
    for info in remote_files or []:
        rel = _raw_entry_relpath(info, CONFIG["LOCAL_BUCKET"])
        sha = str(info.get("sha256sum") or "")
        if not rel or not sha:
            continue
        remote_hash_by_key[tombstone_key(rel)] = sha
        clock, _corrected = _parse_advertised_version(info.get("version"))
        if clock:
            remote_clock_by_key[tombstone_key(rel)] = clock
    # Collect only the deletions first (usually a handful): materialising every
    # merge base as an extra list would cost O(N) memory on top of the store's own
    # snapshot.
    local_cid = str(CONFIG.get("CID") or "")
    offline_deletions: list[tuple[str, str, dict[str, int]]] = []
    for key, base_hash, vclock in sync_state.iter_merge_bases():
        if not key or key in existing_keys:
            continue
        inherited = vclock
        if (
            base_hash
            and remote_hash_by_key.get(key) == base_hash
            and (not local_cid or set(vclock) <= {local_cid})
        ):
            inherited = merge_vclocks(inherited, remote_clock_by_key.get(key))
        offline_deletions.append((key, base_hash, inherited))
    # ``keep`` never records a deletion: a file the user removed on this device
    # must not become a marker that makes the peers delete their copy (the live
    # watcher already returns before recording one).
    if not offline_deletions or deletions_are_kept(CONFIG):
        return existing_paths, False

    from hsync_client.tombstones import flush as flush_tombstones
    from hsync_client.tombstones import record_deletions_by_key

    origin_cid = _local_cid_or_none()
    record_deletions_by_key(
        (
            (key, base_hash or None, origin_cid, vclock, None)
            for key, base_hash, vclock in offline_deletions
        ),
        persist=False,
    )
    # One store resolution, one counter write and one SQLite transaction for the
    # whole bulk mint instead of one per marker.
    flush_tombstones()
    return existing_paths, True


def _reconcile_tombstones(
    remote_files: list[dict] | None = None,
) -> tuple[list[str], dict[str, dict]]:
    """Merge remote deletion markers, mint offline-deletion markers, push the union.

    Returns the ignore-agnostic on-disk path snapshot (used by merge-base
    retention) and the merged marker payload the reconciliation consumes.

    The mint itself lives in :func:`mint_missing_base_deletions`, which the
    serving role's local pass calls without a remote listing. ``remote_files``
    feeds it the cycle's listing so a deletion whose remote copy is byte-identical
    to the merge base inherits that copy's clock (ADR-0003).
    """
    tombstones = get_tombstones_remote()

    # Merge the remote markers into our persistent local store and push the
    # accumulated union back so the server / master converges to every known
    # deletion.  In P2P mode the master can change (elected), making gossip
    # mandatory; in remote mode the server is the single authority, but
    # pushing our local tombstones is necessary when this peer deleted files
    # while offline and is now reconnecting — otherwise those files would be
    # resurrected from the server.
    from hsync_client.tombstones import get_payload, merge_payload

    merge_payload(tombstones)
    union = get_payload()
    push_tombstones_remote(union)
    tombstones = cast("dict[str, dict]", union)

    existing_paths, minted = mint_missing_base_deletions(remote_files)
    if minted:
        # Push the union once after the bulk mint: the master only ever consumes
        # the final union, and each push is a full HTTP round-trip.
        union = get_payload()
        push_tombstones_remote(union)
        tombstones = cast("dict[str, dict]", union)
    return existing_paths, tombstones


def _raw_entry_relpath(info: dict, bucket: str) -> str | None:
    """Return a listing entry's bucket-relative path with its on-disk spelling.

    Unlike the version/tombstone identity this is NOT NFC-folded: collision
    detection must see the raw spelling, otherwise two canonically-equivalent
    local names already fold to one string before the grouping.
    """
    fp = str(info.get("filepath") or "")
    if not fp:
        return None
    if not os.path.isabs(fp):
        return fp
    try:
        rel = os.path.relpath(fp, bucket)
    except ValueError:  # a different drive on Windows
        return None
    if rel == os.pardir or rel.startswith(os.pardir + os.sep):
        return None
    return rel.replace(os.sep, "/")


def _collision_winner(rels: set[str]) -> str:
    """The spelling every peer picks for a case/normalization group.

    Deterministic over the *union* of the two listings so two case-insensitive
    peers whose local spellings differ still agree: the case-folded spelling
    first, the NFC form before its compatibility twin, the raw spelling last.
    """
    return min(
        rels,
        key=lambda rel: (
            unicodedata.normalize("NFC", rel).casefold(),
            0 if unicodedata.normalize("NFC", rel) == rel else 1,
            rel,
        ),
    )


def _replace_case_only(old_path: str, new_path: str) -> None:
    """Rename *old_path* to a spelling that differs only by case.

    On a case-insensitive filesystem both spellings address the same file, so a
    direct replace is a self-overwrite that leaves the stored name unchanged
    (NTFS). Moving through a marker first makes the new spelling the stored one;
    the startup sweep restores the original name if the process dies in between.
    """
    temporary = f"{new_path}{_RENAME_TEMP_SUFFIX}"
    replace_with_retry(old_path, temporary)
    try:
        replace_with_retry(temporary, new_path)
    except OSError:
        replace_with_retry(temporary, old_path)  # best-effort rollback
        raise


def _align_case_spelling(bucket: str, info: dict, winner: str) -> bool:
    """Rename a local file to *winner* when only the spelling differs.

    Safe only on a filesystem that folds case (the two spellings are the same
    file there). Returns False when the rename failed, so the caller can leave
    the group alone instead of planning a write that would loop.
    """
    old_abs = str(info.get("filepath") or "")
    new_abs = os.path.join(bucket, *winner.split("/"))
    if old_abs and os.path.lexists(old_abs):
        try:
            if old_abs != new_abs and old_abs.casefold() == new_abs.casefold():
                _replace_case_only(old_abs, new_abs)
            else:
                replace_with_retry(old_abs, new_abs)
        except OSError as exc:
            log.warning(f'{ActionLabel.SKIP} could not align "{old_abs}" to "{new_abs}": {exc}')
            return False
    info["filepath"] = new_abs
    info["name"] = winner.rsplit("/", 1)[-1]
    return True


def _warn_case_collision(rel: str, winner: str) -> None:
    """Warn (bounded, per pair) that *rel* collides with *winner* and is skipped."""
    if len(_collision_warned) >= _COLLISION_WARNED_CAP:
        _collision_warned.clear()
    if (rel, winner) not in _collision_warned:
        _collision_warned.add((rel, winner))
        log.warning(
            f'{ActionLabel.SKIP} "{rel}" collides with "{winner}" on this filesystem; skipping it'
        )


def _resolve_collision_groups(
    groups: dict, fold_case: bool, bucket: str, local_by_rel: dict
) -> tuple[dict, set, dict, set, list]:
    """Resolve every case/normalization collision group for one cycle."""
    losers: dict[str, str] = {}
    conflicted: set[str] = set()
    rewrites: dict[str, str] = {}
    local_winners: set[str] = set()
    conflicts: list[tuple[str, str]] = []
    for group in groups.values():
        distinct = {rel for rel, _ in group}
        if len(distinct) < 2:
            continue
        local_rels = {rel for rel, is_local in group if is_local}
        remote_rels = {rel for rel, is_local in group if not is_local}
        winner = _collision_winner(distinct)
        if len(remote_rels) >= 2 and fold_case:
            # Real twins: the bucket holds two files this device cannot both
            # materialise. Keep both sides untouched and report the group. On a
            # case-sensitive filesystem the two spellings are distinct files, so
            # the deterministic winner is reconciled instead.
            conflicted |= distinct
            conflicts.append((winner, min(distinct - {winner})))
            log.warning(
                f'{ActionLabel.SKIP} "{winner}" and another name differ only by case; '
                "both stay out of this device's sync"
            )
            continue
        aligned = True
        if local_rels and fold_case:
            for rel in local_rels:
                if rel == winner:
                    continue
                info = local_by_rel.get(rel)
                if info is None or not _align_case_spelling(bucket, info, winner):
                    aligned = False
                    break
                rewrites[rel] = winner
        if not aligned:
            conflicted |= distinct
            conflicts.append((winner, min(distinct - {winner})))
            continue
        if local_rels:
            local_winners.add(winner)
        for rel in distinct - {winner}:
            # A spelling rewritten in place is converged, not dropped.
            if rewrites.get(rel) == winner:
                continue
            losers[rel] = winner
            _warn_case_collision(rel, winner)
    return losers, conflicted, rewrites, local_winners, conflicts


def _emit_case_conflict_warning(conflicts: list[tuple[str, str]]) -> None:
    """Emit (or clear) the aggregated case-conflict warning for this cycle."""
    if not conflicts:
        emit_warning_cleared("case-conflict")
        return
    examples = ", ".join(f'"{a}" / "{b}"' for a, b in conflicts[:3])
    more = f" (+{len(conflicts) - 3} more)" if len(conflicts) > 3 else ""
    emit_warning(
        f"{len(conflicts)} name(s) differ only by letter case and cannot be stored "
        f"together on this device: {examples}{more}. They are left as they are; "
        "rename one of each pair on a device that supports both.",
        source="case-conflict",
        reason="case-conflict",
    )


def _drop_case_collisions(
    local_files: list[dict], remote_files: list[dict]
) -> tuple[list[dict], list[dict]]:
    """Converge names that collide on the local filesystem.

    The index is case-sensitive: ``foo`` and ``Foo`` are different files, and a
    device with a case-sensitive filesystem keeps both. A device whose
    filesystem folds case can hold one per group, so the group converges on a
    spelling every peer computes identically (``_collision_winner``):

    - one remote spelling: the local file is renamed to it when only the case
      differs (the same file on such a filesystem), then reconciled normally;
    - several remote spellings (real twins created on a case-sensitive peer): a
      device that folds case cannot hold both, and overwriting either loses
      content, so the group is left untouched and reported instead.

    Unicode-normalization twins are grouped as well (the engine's identity folds
    them); there the rename is skipped because the two spellings can be distinct
    files even on a case-insensitive filesystem.
    """
    bucket = CONFIG.get("LOCAL_BUCKET", "")
    if not bucket:
        return local_files, remote_files
    fold_case = is_case_insensitive(bucket)

    # Tag every entry once: the raw spelling is the on-disk name, while the
    # grouping key is the version/tombstone identity (NFC, case-folded only
    # where the filesystem itself folds).
    entries = [(info, True, _raw_entry_relpath(info, bucket)) for info in local_files]
    entries += [(info, False, _raw_entry_relpath(info, bucket)) for info in remote_files]

    groups: dict[str, list[tuple[str, bool]]] = {}
    for _info, is_local, rel in entries:
        if not rel:
            continue
        key = unicodedata.normalize("NFC", rel)
        groups.setdefault(key.casefold() if fold_case else key, []).append((rel, is_local))

    local_by_rel = {rel: info for info, is_local, rel in entries if is_local and rel}

    losers, conflicted, rewrites, local_winners, conflicts = _resolve_collision_groups(
        groups, fold_case, bucket, local_by_rel
    )
    _emit_case_conflict_warning(conflicts)

    if not losers and not conflicted:
        return local_files, remote_files

    kept_local = [
        info
        for info, is_local, rel in entries
        if is_local
        and rel
        and rewrites.get(rel, rel) not in losers
        and rewrites.get(rel, rel) not in conflicted
        and rel not in conflicted
    ]
    kept_remote_rels = {
        rel
        for _info, is_local, rel in entries
        if not is_local and rel and rel not in losers and rel not in conflicted
    }
    kept_remote: list[dict] = []
    repointed: set[str] = set()
    for info, is_local, rel in entries:
        if is_local:
            continue
        if not rel or rel in conflicted:
            continue
        if rel not in losers:
            kept_remote.append(info)
            continue
        winner = losers[rel]
        if winner not in local_winners:
            continue
        if winner in kept_remote_rels or winner in repointed:
            continue
        repointed.add(winner)
        kept_remote.append({**info, "filepath": winner, "name": winner.rsplit("/", 1)[-1]})
    return kept_local, kept_remote


def _is_case_only_rename(old_path: str, new_path: str) -> bool:
    """Whether *old_path* -> *new_path* differs only by case on this filesystem."""
    return (
        old_path != new_path
        and old_path.casefold() == new_path.casefold()
        and is_case_insensitive(CONFIG.get("LOCAL_BUCKET", ""))
    )


def _rename_abs_path(path: str) -> str:
    """Resolve a rename-pair path against the local bucket when it is relative.

    A rename pair mixes forms: the vacated path of a local rename is absolute,
    while a remote-derived path is bucket-relative. Resolving both before the
    move and the state update keeps the operation inside the tree instead of
    addressing the process working directory.
    """
    if Path(path).is_absolute():
        return path
    return str(Path(CONFIG["LOCAL_BUCKET"]) / path)


def _retain_merge_bases(local_files: list[dict], existing_paths: list[str]) -> None:
    """Drop merge bases for vanished files so the version store stays bounded."""
    # Drop merge-base records for files that no longer exist locally so the
    # version store stays bounded (downloads re-record after transfer).
    # ``local_files`` entries carry bucket-relative paths, so resolve them
    # against LOCAL_BUCKET: ``retain`` expects absolute paths and a bare
    # relative path would never match a recorded entry, silently dropping
    # every merge base at the end of each cycle. Files hidden by
    # .hsyncignore are added back via the ignore-agnostic existence
    # snapshot: "exclude protects" means their merge base also survives, so
    # re-including them later does not degrade to a false conflict.
    listed_abs = []
    for file_info in local_files:
        fp = str(file_info.get("filepath", ""))
        if not fp:
            continue
        p = Path(fp)
        listed_abs.append(str(p) if p.is_absolute() else str(Path(CONFIG["LOCAL_BUCKET"]) / fp))
    sync_state.retain(listed_abs + existing_paths)


@dataclass(frozen=True, slots=True)
class _SyncPartition:
    """One-pass buckets of the sync actions, ready for execution."""

    downloads: list
    uploads: list
    permission_uploads: list
    nothing: list
    symlink_uploads: list
    symlink_downloads: list
    tombstone_deletes: list
    guarded_deletes: list
    delete_remotes: list


def _partition_sync_actions(sync_actions: list[SyncAction]) -> _SyncPartition:
    """Bucket actions by type in a single pass; drop permanently-failed downloads."""
    # No raw ``deletes`` bucket: the value execution consumes is rebuilt after
    # the mass-deletion guard as ``tombstone_deletes + guarded_deletes``.
    downloads: list = []
    uploads: list = []
    permission_uploads: list = []
    nothing: list = []
    symlink_uploads: list = []
    symlink_downloads: list = []
    tombstone_deletes: list = []
    guarded_deletes: list = []
    delete_remotes: list = []
    for a in sync_actions:
        match a.name:
            case SyncActionName.download:
                downloads.append(a.file)
            case SyncActionName.upload:
                if a.permissions_only:
                    permission_uploads.append(a.file)
                else:
                    uploads.append(a.file)
            case SyncActionName.delete:
                if a.tombstone_confirmed:
                    tombstone_deletes.append(a.file)
                else:
                    guarded_deletes.append(a.file)
            case SyncActionName.delete_remote:
                delete_remotes.append(a.file)
            case SyncActionName.nothing:
                nothing.append(a.file)
            case SyncActionName.upload_symlink:
                symlink_uploads.append(a.file)
            case SyncActionName.download_symlink:
                symlink_downloads.append(a.file)

    # Drop downloads that already failed permanently earlier in this same
    # cycle (e.g. two sync_actions entries for the same file, or a real-time
    # event re-queuing it while the full sync is running).
    downloads = [f for f in downloads if not _is_permanently_failed(f)]
    return _SyncPartition(
        downloads=downloads,
        uploads=uploads,
        permission_uploads=permission_uploads,
        nothing=nothing,
        symlink_uploads=symlink_uploads,
        symlink_downloads=symlink_downloads,
        tombstone_deletes=tombstone_deletes,
        guarded_deletes=guarded_deletes,
        delete_remotes=delete_remotes,
    )


def _apply_offline_renames(
    downloads: list[File],
    tombstone_deletes: list[File],
    uploads: list[File],
    delete_remotes: list[File],
) -> tuple[list[File], list[File], list[File], list[File], int]:
    """Move tombstone-confirmed renames on both sides; return the mutated lists + count."""
    # A rename performed elsewhere arrives as a tombstone-confirmed delete
    # of the old path plus a download of the new one: move the file instead
    # of deleting and re-transferring identical bytes. A failed move puts
    # both halves back on the ordinary path.
    rename_pairs, downloads, tombstone_deletes = split_rename_pairs(downloads, tombstone_deletes)
    renamed = 0
    for old_file, new_file in rename_pairs:
        if _apply_local_rename(old_file, new_file):
            renamed += 1
        else:
            tombstone_deletes.append(old_file)
            downloads.append(new_file)

    # The mirror case: a rename performed HERE while this peer was offline
    # arrives as a tombstone-confirmed delete of the stale remote old path
    # plus an upload of the new one. Both entries advertise the same
    # content, so moving the remote copy converges without re-sending the
    # bytes. A refused move puts both halves back on the ordinary path.
    remote_rename_pairs, uploads, delete_remotes = split_rename_pairs(uploads, delete_remotes)
    for old_file, new_file in remote_rename_pairs:
        if _apply_remote_rename(old_file, new_file):
            renamed += 1
        else:
            delete_remotes.append(old_file)
            uploads.append(new_file)
    return downloads, tombstone_deletes, uploads, delete_remotes, renamed


def _trash_store_for_current_folder() -> TrashStore | None:
    """Return the trash store of this run's folder, or None when it has none.

    Built once per cycle, not per file; the store — and its refusal of a root
    inside the shared tree — is shared with the realtime handlers through
    ``hsync_client/trash.py::store_for_folder``.
    """
    return store_for_folder(str(CONFIG.get("LOCAL_BUCKET") or ""))


def _apply_deletions(
    tombstone_deletes: list[File],
    guarded_deletes: list[File],
    delete_remotes: list[File],
    local_files: list[dict],
    remote_files: list[dict],
    inventory_observer: InventoryObserver,
) -> tuple[int, bool]:
    """Apply the keep-policy, the mass-deletion guard and the delete executions."""
    # ``keep`` drops every local deletion **before** the guard runs: with
    # the policy on, no deletion is even a candidate, so the guard must
    # neither pause the cycle, nor report a batch, nor turn a clean run into
    # the deletion-guard exit code.
    kept_deletes = len(tombstone_deletes) + len(guarded_deletes)
    if kept_deletes and deletions_are_kept(CONFIG):
        log.info(
            f"{ActionLabel.GUARD} Keeping {kept_deletes} local deletion(s) (deletion policy: keep)"
        )
        tombstone_deletes = []
        guarded_deletes = []

    # Deletions were already split into tombstone-confirmed (backed by a
    # deletion marker proving the file was removed elsewhere) and
    # unconfirmed in the single partition pass above. The mass-deletion
    # guard must never block a tombstone-confirmed deletion: a tombstone
    # is positive proof the removal is intentional, so an empty master
    # bucket is the expected outcome, not a suspect transient state.
    # Only unconfirmed deletions are subject to the guard.
    blocked, reason = _mass_deletion_blocked(
        len(guarded_deletes), len(local_files), len(remote_files)
    )
    guard_tripped = blocked
    if blocked:
        log.warning(
            f"{ActionLabel.GUARD} Mass-deletion guard tripped ({reason}); "
            f"skipping {len(guarded_deletes)} unconfirmed deletion(s) this cycle "
            f"({len(tombstone_deletes)} tombstone-confirmed deletion(s) still applied)"
        )
        emit_event(
            UiEventName.sync_paused,
            reason=reason,
            deletes=len(guarded_deletes),
            local=len(local_files),
        )
        guarded_deletes = []

    # Merge the surviving deletions back for execution
    deletes = tombstone_deletes + guarded_deletes

    # Handle deletions (files that exist only locally in P2P mode). Each file is
    # parked in the device-local trash first (ADR-0056), so a confirmation is no
    # longer the only way back. The store is built once for the cycle; the
    # realtime delete handlers use the same pair of helpers.
    deleted = 0
    trash = _trash_store_for_current_folder()
    if trash is not None:
        trash.prune_if_due()
    for file in deletes:
        if file.filepath and Path(file.filepath).exists():
            try:
                delete_local_file(trash, file.filepath)
                deleted += 1
                inventory_observer.remove_file(file.filepath)
                sync_state.clear_base(file.filepath)
                log.info(f'{ActionLabel.DELETE} "{file.filepath}" (not on master)')
                emit_event(UiEventName.transfer, op="delete", file=file.filepath)
            except OSError as e:
                log.error(f'Error deleting "{file.filepath}": {e}')

    # Handle remote deletions: files that exist only on the server but carry
    # a matching local tombstone (deleted here while offline). The stale
    # server copy must be removed, not downloaded back. Rename pairs were
    # already executed above and their halves removed from this list.
    from hsync_client.transfer import delete_file_remote

    for file in delete_remotes:
        try:
            delete_file_remote(file)
        except Exception as e:
            # Best-effort: the tombstone stays in the local store, so
            # the next cycle will retry the remote deletion.
            log.error(f'Error deleting "{file.filepath}" on server: {e}')
    return deleted, guard_tripped


def _preserve_conflicts(
    sync_actions: list[SyncAction], inventory_observer: InventoryObserver
) -> int:
    """Save local copies of files a conflicting download is about to overwrite."""
    # Preserve locally-modified files before a conflicting download
    # overwrites them (concurrent clocks lost the causal tie-break —
    # there is never a wall-clock winner).
    conflicts = 0
    for action in sync_actions:
        if action.name == SyncActionName.download and action.conflict:
            conflicts += 1
            conflict_path = _save_conflict_copy(action.file)
            if conflict_path:
                conflict_file = File.get(conflict_path)
                if conflict_file is not None:
                    inventory_observer.upsert(conflict_file)
    return conflicts


def _replicate_symlinks(
    symlink_uploads: list,
    symlink_downloads: list,
    inventory_observer: InventoryObserver,
) -> None:
    """Inline structural symlink replication (sequential, best-effort)."""
    # Uploads and downloads of symlinks run inline (they carry no payload:
    # a single POST /symlinks or a local os.symlink each), so no thread
    # pool is needed. Execution is sequential and best-effort: a failure
    # leaves the action for the next cycle.
    if symlink_uploads or symlink_downloads:
        from hsync_client.transfer import download_symlink, upload_symlink

        for link in symlink_uploads:
            try:
                upload_symlink(link)
            except Exception as e:  # pragma: no cover - best-effort
                log.error(f'Error uploading symlink "{link.filepath}": {e}')
        for link in symlink_downloads:
            try:
                download_symlink(link, inventory_observer=inventory_observer)
            except Exception as e:  # pragma: no cover - best-effort
                log.error(f'Error downloading symlink "{link.filepath}": {e}')


def _finalize_cycle(
    transfer_counters: dict[str, int],
    deleted: int,
    renamed: int,
    nothing: list,
    conflicts: int,
    guard_tripped: bool,
    peer_direction_provider: Callable[[], Iterable[tuple[str, str]]] | None = None,
) -> SyncCycleResult:
    """Flush the version store, report the outcome and build the cycle result."""
    # Persist refreshed merge bases (in-sync refresh, retain, clear-on-delete,
    # and every _record_synced_base() from completed transfers) in a single
    # atomic write at the end of the cycle, avoiding redundant per-file
    # rewrites of the entire version map.
    sync_state.flush()

    # Reclaim freed pages from state DB (throttled; lightweight no-op
    # when nothing was pruned this cycle or the interval has not elapsed).
    from hsync_client.state_maintenance import incremental_vacuum_if_due

    incremental_vacuum_if_due()

    failed = transfer_counters["failed"]
    if failed:
        log.warning(f"Sync completed with {failed} failed transfer(s)")
    else:
        log.info("Sync completed successfully")
    skipped = len(nothing)
    # An upload-only run can be a plain no-op for the other devices: the file
    # reaches the master (the hub) and any peer that takes incoming files, while
    # a peer that is itself upload-only ignores it. Reporting the split is what
    # stops "sent" from meaning "everyone got it".
    send_report: dict[str, int] = {}
    if peer_direction_provider is not None and CONFIG.get("SYNC_DIRECTION") == "upload-only":
        others = list(peer_direction_provider())
        ignored = sum(1 for _cid, direction in others if direction == "upload-only")
        # The master always stores an upload, whatever its own direction.
        accepted = 1 + sum(1 for _cid, direction in others if direction != "upload-only")
        send_report = {"send_accepted": accepted, "send_ignored": ignored}
        if ignored:
            log.info(
                f"Upload-only run: {accepted} device(s) receive the files, "
                f"{ignored} ignore them (upload-only)"
            )
    emit_event(
        UiEventName.sync_complete,
        downloaded=transfer_counters["downloaded"],
        uploaded=transfer_counters["uploaded"],
        deleted=deleted,
        renamed=renamed,
        skipped=skipped,
        failed=failed,
        conflicts=conflicts,
        **send_report,
    )
    from hsync_client.utils import _write_ready_file as _signal_ready

    _signal_ready()
    return SyncCycleResult(
        completed=True,
        downloaded=transfer_counters["downloaded"],
        uploaded=transfer_counters["uploaded"],
        deleted=deleted,
        renamed=renamed,
        skipped=skipped,
        failed=failed,
        conflicts=conflicts,
        guard_tripped=guard_tripped,
    )


def _cycle_preflight() -> None:
    """Probe the disk reserve and clear leftover transfer artifacts."""
    # Pre-emptive storage guard: a per-file space check (transfer.py) can only
    # skip that file, and it reports nothing the user can act on until the
    # transfer fails. One probe per cycle is a statvfs call, and it is the
    # only place where "free some space" can reach the user before a batch of
    # downloads quietly skips.
    _warn_disk_reserve(CONFIG["LOCAL_BUCKET"])
    # The SHA-256 cache is intentionally NOT cleared per cycle anymore:
    # entries are keyed on the nanosecond stat identity (mtime_ns, ctime_ns,
    # size) validated on every hit, and watchers invalidate single entries
    # on observed mutations — so an unchanged file is never re-hashed by a
    # later cycle (continuous-mode force resyncs become metadata-only),
    # while any real write evicts the stale digest. One-shot runs get one
    # cycle per process, so the old clear was a no-op there.

    # Clean up any leftover partial downloads from previous sessions
    _cleanup_partial_files()

    # Reconcile the empty-directory markers: create one where a directory has no
    # syncable entry and drop the stale one a momentary emptiness left behind.
    ensure_hsynckeep_files()


def _report_sync_failure(e: Exception) -> None:
    """Log and surface a failed sync cycle (auth vs connection vs generic)."""
    if isinstance(e, BucketMissingError):
        # The bucket is missing (or unreachable for this account) and the cycle
        # cannot start: the GUI localizes this reason and offers to create it.
        log.error(f"Sync failed: {e}")
        emit_event(UiEventName.error, message=f"Sync failed: {e}", reason="share_missing")
    elif isinstance(e, AuthenticationError):
        # Authentication failures get a dedicated event so the GUI prompts
        # for the shared password instead of only logging a generic error.
        log.error(f"Sync failed: {e}")
        emit_event(UiEventName.auth_error, message=f"Sync failed: {e}")
    elif isinstance(e, (NetworkError, ServerError)):
        log.error(f"Sync failed: {e}")
        # Tag a connection-level failure so the GUI can say "could not reach the
        # server" instead of a generic error, and attach the stable cause so it
        # can show a localized reason instead of the raw exception.
        if isinstance(e, NetworkError) and not isinstance(e, ServerError):
            emit_event(
                UiEventName.error,
                message=f"Sync failed: {e}",
                reason="connection",
                code=classify_connection_error(e),
            )
        else:
            emit_event(UiEventName.error, message=f"Sync failed: {e}", reason="")
    else:
        log.error(f"Unexpected error during sync: {e}")
        emit_event(UiEventName.error, message=f"Unexpected error during sync: {e}")
    if is_debug():
        exc_tb = exc_info()[2]
        if exc_tb:
            print_tb(exc_tb)


async def sync(
    p2p_mode: bool = False,
    inventory_observer: InventoryObserver | None = None,
    source_resolver: P2PSourceResolver | None = None,
    reconcile_dirs: bool = False,
    peer_direction_provider: Callable[[], Iterable[tuple[str, str]]] | None = None,
) -> SyncCycleResult:
    """
    Perform a full synchronization between local and remote files.

    Compares local and remote file lists, determines required actions,
    and executes them in parallel (download, upload, delete, or skip).

    Uses a thread pool executor with semaphore to limit concurrent
    transfers and avoid overwhelming the server.

    Args:
        p2p_mode: If True, sync is coordinated against a P2P master peer.
            Local-only files are uploaded to the master in bidirectional and
            upload-only modes; they are deleted only in download-only mode
            (slave mirrors the master).
        reconcile_dirs: On the first cycle of a process, also create the
            directories that exist on only one side (see
            ``reconcile_directories``). Create-only; later changes travel as
            live events.
        peer_direction_provider: P2P only, upload-only only. Returns the
            ``(cid, sync_direction)`` of every other device currently in the
            group; the cycle then reports on ``sync_complete`` how many of them
            will receive the files and how many ignore them (a device that is
            itself upload-only takes nothing). ``None`` leaves the report out.

    Returns:
        The cycle outcome. Fatal failures (authentication, network, server
        or unexpected errors) are raised, not returned, so the caller can
        map them to a distinct exit status.
    """
    # Import here to avoid circular import
    from hsync_client.transfer import nothing_to_do

    # Rebinding the cycle bookkeeping is module state, not a local: without the
    # declaration Python would bind locals and the watchdog would always see
    # None (i.e. silently report "idle" for a stuck cycle).
    global _last_cycle_ended_at, _sync_cycle_started_at

    inventory_observer = inventory_observer or NOOP_INVENTORY_OBSERVER

    # Check if local directory exists before starting sync
    if not Path(CONFIG["LOCAL_BUCKET"]).exists():
        log.error(f"Local directory '{CONFIG['LOCAL_BUCKET']}' does not exist. Sync aborted.")
        _warn_missing_bucket(CONFIG["LOCAL_BUCKET"])
        return SyncCycleResult(
            completed=False,
            downloaded=0,
            uploaded=0,
            deleted=0,
            renamed=0,
            skipped=0,
            failed=0,
            conflicts=0,
            guard_tripped=False,
        )

    # The folder is reachable: whatever the missing-folder warning reported is over.
    emit_warning_cleared("path")

    with _cycle_bookkeeping_lock:
        _sync_cycle_started_at = monotonic()
    _sync_cycle_active.set()
    begin_activity()
    try:
        # Re-anchor an expired measurement before the cycle freezes the offset
        # (ADR-0055: a long-lived process must not silently degrade). Skipped
        # when nothing was ever measured, so a caller without a configured
        # authority (and unit tests) never pays a network round-trip here; the
        # startup/master/rendezvous probes set it in a real run.
        if offset_store.get() is not None:
            from hsync_client.timesync import refresh_authority_clock_offset

            stepped = offset_store.observe()
            if stepped:
                emit_warning(
                    "The system clock changed during the run; timestamps are "
                    "re-anchored to the time authority.",
                    source="clock",
                    reason="skew",
                )
            refresh_authority_clock_offset(log, force=stepped)
        offset_store.begin_epoch()
        _cycle_preflight()

        journal = None if p2p_mode else UploadJournal.configured()
        pending = journal.pending() if journal is not None else []
        for row in pending:
            # The source may have been rewritten with the same size and mtime.
            invalidate_sha256_cache(os.path.join(CONFIG["LOCAL_BUCKET"], row.path))
        local_files, remote_files = _collect_listings(inventory_observer)
        local_files, remote_files = _drop_case_collisions(local_files, remote_files)

        existing_paths, tombstones = _reconcile_tombstones(remote_files)

        # Determine what actions need to be taken
        sync_actions = get_sync_actions(
            remote_files,
            local_files,
            p2p_mode=p2p_mode,
            tombstones=tombstones,
            **({"pending_upload": journal.for_path} if journal is not None else {}),
        )

        # A fresh sync cycle starts — clear the per-cycle skip-set of
        # permanently-failed downloads so a file that failed last tick is
        # retried once (it may have been fixed on the remote).
        _reset_permanent_failures()

        log.info(f"Sync actions: {len(sync_actions)} files to process")

        _retain_merge_bases(local_files, existing_paths)

        partition = _partition_sync_actions(sync_actions)
        if journal is not None and pending:
            journal.retire_agreed(pending, local_files, remote_files)
        downloads = partition.downloads
        uploads = partition.uploads
        permission_uploads = partition.permission_uploads
        nothing = partition.nothing
        symlink_uploads = partition.symlink_uploads
        symlink_downloads = partition.symlink_downloads
        tombstone_deletes = partition.tombstone_deletes
        guarded_deletes = partition.guarded_deletes
        delete_remotes = partition.delete_remotes

        downloads, tombstone_deletes, uploads, delete_remotes, renamed = _apply_offline_renames(
            downloads, tombstone_deletes, uploads, delete_remotes
        )

        # Log files that are already in sync (no I/O needed)
        for file in nothing:
            nothing_to_do(file)

        deleted, guard_tripped = _apply_deletions(
            tombstone_deletes,
            guarded_deletes,
            delete_remotes,
            local_files,
            remote_files,
            inventory_observer,
        )

        conflicts = _preserve_conflicts(sync_actions, inventory_observer)

        _replicate_symlinks(symlink_uploads, symlink_downloads, inventory_observer)

        # Execute transfers in parallel using thread pool
        transfer_counters: dict[str, int] = {
            "failed": 0,
            "downloaded": 0,
            "uploaded": 0,
        }
        if downloads or uploads or permission_uploads:
            # Re-derive concurrency from the live transfer queue profile
            _refresh_concurrency_from_queue(downloads, uploads + permission_uploads)
            source_candidates = (
                source_resolver.resolve(downloads) if source_resolver is not None else None
            )
            await _execute_parallel_transfers(
                downloads,
                uploads,
                transfer_counters,
                permission_uploads,
                inventory_observer,
                source_resolver,
                source_candidates,
                **({"journal": journal} if journal is not None else {}),
            )

        # Directory permission convergence: the authoritative peer's mode
        # wins wherever this node accepts remote content (see
        # ``_dir_converge_enabled``). Directories never appear in the /files
        # listing, so the dedicated /dirs listing is fetched on demand
        # (best-effort: an older peer without the endpoint simply skips the
        # converge). It runs *after* the transfers because the download path
        # creates missing parents with ``mkdir`` defaults: only at this point
        # does the whole replicated tree exist, so a single reconcile repairs
        # the current cycle's creations as well as any earlier divergence —
        # including the modes of directories whose live event was dropped
        # while the WSS was down during a burst.
        if _dir_converge_enabled(p2p_mode):
            remote_dirs = get_dirs_remote()
            if remote_dirs is not None:
                # Sweep *before* the reconcile: the listing predates this
                # cycle's local→remote pushes, so a shell removed here must not
                # be published to the peer first (and a directory the peer no
                # longer has must not be re-created on it).
                sweep_empty_local_dirs(remote_dirs)
                if reconcile_dirs:
                    reconcile_directories(remote_dirs, p2p_mode=p2p_mode)
            converge_directory_permissions(remote_dirs or [])

        return _finalize_cycle(
            transfer_counters,
            deleted,
            renamed,
            nothing,
            conflicts,
            guard_tripped,
            peer_direction_provider,
        )

    except Exception as e:
        _report_sync_failure(e)
        raise
    finally:
        offset_store.end_epoch()
        with _cycle_bookkeeping_lock:
            _last_cycle_ended_at = monotonic()
            _sync_cycle_started_at = None
        _sync_cycle_active.clear()
        end_activity()


def _refresh_concurrency_from_queue(downloads: list[File], uploads: list[File]) -> None:
    """Re-derive concurrency from the live transfer queue profile (per cycle, zero I/O).

    No-op unless autotune is enabled **and** ``MAX_CONCURRENT_TRANSFERS`` is an
    autotune-managed key (i.e. resolved from autotune/default, not a CLI/env
    override): an explicit ``--max-concurrent-transfers`` / ``HSYNC_MAX_*`` must
    survive the per-cycle refresh, preserving the CLI > env > autotune > default
    precedence encoded in ``AUTOTUNE_MANAGED_KEYS``.
    """
    import hsync_client.autotune as autotune_mod
    from hsync_client.autotune import (
        StorageType,
        classify_bandwidth,
        derive_concurrency,
        profile_transfer_queue,
    )
    from hsync_client.constants import (
        MAX_CONCURRENT_TRANSFERS_MAX,
        MAX_CONCURRENT_TRANSFERS_MIN,
    )

    if not CONFIG.get("AUTOTUNE_ENABLED"):
        return
    if "MAX_CONCURRENT_TRANSFERS" not in CONFIG.get("AUTOTUNE_MANAGED_KEYS", []):
        return

    all_files = downloads + uploads
    if not all_files:
        return

    queue_profile = profile_transfer_queue(all_files)
    # AUTOTUNE_STORAGE_TYPE is "" when autotune is disabled (main_logic),
    # which is not a valid StorageType — map it to UNKNOWN.
    storage_type = StorageType(str(CONFIG.get("AUTOTUNE_STORAGE_TYPE") or "unknown"))
    bw_class = classify_bandwidth(autotune_mod._bw_ema)

    concurrency = derive_concurrency(
        storage_type,
        bw_class,
        queue_profile,
        MAX_CONCURRENT_TRANSFERS_MIN,
        MAX_CONCURRENT_TRANSFERS_MAX,
    )

    current = CONFIG.get("MAX_CONCURRENT_TRANSFERS")
    if current != concurrency:
        log.debug(f"autotune: queue={queue_profile.value} -> concurrency={concurrency}")
        CONFIG["MAX_CONCURRENT_TRANSFERS"] = concurrency


def _count_transfer_failure(counters: dict[str, int] | None) -> None:
    """Record one failed transfer in *counters* when statistics are collected."""
    if counters is not None:
        counters["failed"] = counters.get("failed", 0) + 1


# Process-wide transfer executor (see _get_transfer_executor). Kept across
# sync cycles so worker threads — and their per-thread requests.Session
# keep-alive connections — are not torn down at the end of every cycle.
# The lazy-singleton machinery is shared by every hsync pool:
# ``hsync_client.pools`` (the reference stays a module attribute so the
# test-suite isolation fixture can reset it).
_transfer_executor: ThreadPoolExecutor | None = None


def _get_transfer_executor(max_workers: int) -> ThreadPoolExecutor:
    """Return the process-wide transfer executor, resizing it if needed.

    A persistent pool keeps its worker threads (and therefore their
    per-thread ``requests.Session`` keep-alive connections) alive across sync
    cycles: recreating the pool per cycle discarded every warm TLS session
    and forced a fresh handshake for each worker's first transfer. The pool
    is resized (old instance shut down without waiting) when the requested
    worker count changes, e.g. after an autotune concurrency refresh.
    """
    from hsync_client.pools import get_singleton_executor

    return get_singleton_executor(
        sys.modules[__name__],
        "_transfer_executor",
        max_workers=max_workers,
        thread_name_prefix="hsync-transfer",
        resizable=True,
    )


async def _execute_parallel_transfers(
    downloads: list[File],
    uploads: list[File],
    counters: dict[str, int] | None = None,
    permission_uploads: list[File] | None = None,
    inventory_observer: InventoryObserver = NOOP_INVENTORY_OBSERVER,
    source_resolver: P2PSourceResolver | None = None,
    source_candidates: P2PCandidateMap | None = None,
    journal: UploadJournal | None = None,
) -> None:
    """
    Execute file transfers in parallel using a thread pool.

    Uses asyncio.Semaphore to limit concurrent transfers and
    run_in_executor to run synchronous transfer functions in threads.

    Args:
        downloads: List of files to download from remote.
        uploads: List of files to upload to remote.
        counters: Optional mutable mapping collecting per-cycle stats. When
            provided, the ``"failed"`` key is incremented for every transfer
            that raises (permanent or transient). Callers that do not need
            the stats (continuous loops) can omit it.
    """
    from hsync_client.constants import MAX_CONCURRENT_TRANSFERS_DEFAULT
    from hsync_client.transfer import download_file, upload_file

    # Success counters live in a non-optional view (callers that only track
    # failures pass ``None``).
    stats: dict[str, int] = counters if counters is not None else {}

    max_concurrent = CONFIG.get("MAX_CONCURRENT_TRANSFERS", MAX_CONCURRENT_TRANSFERS_DEFAULT)

    # Semaphore to limit concurrent transfers
    semaphore = asyncio.Semaphore(max_concurrent)

    # Get the current event loop
    loop = asyncio.get_running_loop()

    # Persistent process-wide thread pool for I/O-bound operations: keeping
    # the workers alive across cycles keeps their per-thread keep-alive
    # sessions warm instead of paying a fresh TLS handshake per worker at
    # the start of every sync cycle.
    executor = _get_transfer_executor(max_concurrent)

    async def transfer_with_semaphore(
        func: Callable[[File], bool],
        file: File,
        *,
        is_download: bool = False,
        intent: UploadIntent | None = None,
    ) -> None:
        """Execute a transfer function with semaphore limiting."""
        async with semaphore:
            # Skip downloads that already failed permanently in this
            # cycle (the skip-set is consulted here too because a realtime
            # event can enqueue a file after the full-sync pre-filter ran).
            if is_download and _is_permanently_failed(file):
                return
            t0 = monotonic()
            try:
                # Run synchronous function in thread pool
                transferred = await loop.run_in_executor(executor, func, file)
            except PermanentDownloadError as e:
                # Permanent failure (e.g. over the size cap): record it so
                # the file is not retried on every resync tick, and notify
                # the UI. The partial file is already dropped in transfer.py.
                _count_transfer_failure(counters)
                _record_permanent_download_failure(file, e)
            except Exception as e:
                _count_transfer_failure(counters)
                log.error(f"Transfer error for {file.filepath}: {e}")
            else:
                if transferred is False:
                    # The transfer swallowed a permanent failure (it already
                    # logged it and emitted ``transfer_failed``): count it so
                    # the cycle does not report "completed successfully".
                    _count_transfer_failure(counters)
                    return
                if intent is not None and not intent.confirmed:
                    # The stability timer owns the deferred attempt.
                    return
                counters_key = "downloaded" if is_download else "uploaded"
                stats[counters_key] = stats.get(counters_key, 0) + 1
                file_size = file.size or 0
                if file_size > 0:
                    elapsed = monotonic() - t0
                    if elapsed > 0:
                        update_bw_ema(file_size, elapsed)

    # Create tasks for all transfers
    tasks: list[Coroutine[Any, Any, None]] = []

    # Add download tasks
    from functools import partial

    observed_download: Callable[[File], bool] = partial(
        download_file,
        candidates=source_candidates,
        source_resolver=source_resolver,
        inventory_observer=inventory_observer,
    )
    tasks.extend(
        transfer_with_semaphore(observed_download, file, is_download=True) for file in downloads
    )

    # Add upload tasks
    observed_upload = partial(upload_file, inventory_observer=inventory_observer)
    if journal is None:
        tasks.extend(transfer_with_semaphore(observed_upload, file) for file in uploads)
    else:
        group_slots = asyncio.Semaphore(1 + (max_concurrent + GROUP_SIZE - 1) // GROUP_SIZE)

        async def upload_group(group: tuple[File, ...], active: UploadJournal) -> None:
            async with group_slots:
                try:
                    intents = await asyncio.to_thread(active.prepare_group, group)
                except (OSError, sqlite3.Error, ValueError) as exc:
                    stats["failed"] = stats.get("failed", 0) + len(group)
                    log.error(f"Could not journal {len(group)} uploads: {exc}")
                    return
                await asyncio.gather(
                    *(
                        transfer_with_semaphore(
                            partial(observed_upload, journal_intent=row, journal=active),
                            file,
                            intent=row,
                        )
                        for file, row in zip(group, intents, strict=True)
                    )
                )
                try:
                    await asyncio.to_thread(active.finish, (row for row in intents if row.confirmed))
                except (OSError, sqlite3.Error) as exc:
                    _count_transfer_failure(counters)
                    log.error(f"Could not retire confirmed uploads from the journal: {exc}")

        groups = batched(uploads, GROUP_SIZE)  # noqa: B911 - Python 3.12
        tasks.extend(upload_group(group, journal) for group in groups)

    # Permission-only uploads skip the content dedup on the peer (same-SHA
    # branch applies the new mode); they re-use the same upload machinery.
    if permission_uploads:
        perm_upload = partial(
            upload_file,
            permissions_only=True,
            inventory_observer=inventory_observer,
        )
        tasks.extend(transfer_with_semaphore(perm_upload, file) for file in permission_uploads)

    # Execute all transfers concurrently
    if tasks:
        log.info(
            f"Starting parallel transfers: {len(downloads)} downloads, "
            f"{len(uploads)} uploads ({len(permission_uploads or [])} permission-only), "
            f"max {max_concurrent} concurrent"
        )
        await asyncio.gather(*tasks, return_exceptions=True)


# =============================================================================
# Sentinel File for Empty Directories
# =============================================================================


def ensure_sentinel(dir_path: str, *, label: str | None = None) -> bool:
    """Create a ``.hsynckeep`` sentinel in *dir_path* if it has no syncable entry.

    A directory is considered empty when it has no syncable (non-hidden)
    entries. An already-present sentinel is never recreated. Returns True when a
    sentinel was created.

    *label* is an optional ``ActionLabel`` prefix for the debug log line
    (e.g. the slave watcher passes ``ActionLabel.LOCAL_KEEP``); callers that
    create sentinels outside the watcher leave it unset.

    The emptiness rule is shared with the server (``hsync_common.models.sentinel``),
    so a delete on the P2P master and on the central server leave the same tree.
    """
    if not common_ensure_sentinel(dir_path):
        return False
    prefix = f"{label} " if label else ""
    log.debug(f'{prefix}Created sentinel "{os.path.join(dir_path, HSYNCKEEP_FILENAME)}"')
    return True


def prune_sentinel(dir_path: str, *, label: str | None = None) -> bool:
    """Drop the ``.hsynckeep`` marker of *dir_path* once it holds content.

    The inverse of :func:`ensure_sentinel`: a directory that was empty when a
    marker was created (a copy materialises the directory before its files) is
    no longer empty, and a marker left there would keep making status passes
    read the directory as an empty one. Returns True when a marker was removed.

    *label* is the optional ``ActionLabel`` prefix for the debug log line, like
    :func:`ensure_sentinel`.
    """
    if not common_prune_sentinel(dir_path):
        return False
    prefix = f"{label} " if label else ""
    log.debug(f'{prefix}Removed stale sentinel "{os.path.join(dir_path, HSYNCKEEP_FILENAME)}"')
    return True


def prune_parent_sentinel(path: str, *, label: str | None = None) -> bool:
    """Drop the stale marker of *path*'s parent directory.

    A new entry — a file or a subdirectory — is content for the directory that
    receives it, exactly as :func:`ensure_sentinel` counts it. Callers are the
    watchers, on the event that created the entry.
    """
    parent = os.path.dirname(path)
    if not parent:
        return False
    return prune_sentinel(parent, label=label)


def ensure_hsynckeep_files() -> None:
    """
    Keep the empty-directory markers of the local tree in line with its content.

    A directory with no syncable entry gets a sentinel `.hsynckeep` file so that
    the directory structure is preserved during sync; a directory that received
    content loses the marker a momentary emptiness left behind (a stale marker is
    what makes a status pass report a populated directory as empty).

    A directory is considered "empty" when it contains no syncable files (after
    filtering out hidden files). Already-existing `.hsynckeep` files are not
    content, so they neither block a creation nor survive one.
    """
    local_bucket = CONFIG["LOCAL_BUCKET"]
    for root, dirs, files in walk(local_bucket):
        has_marker = HSYNCKEEP_FILENAME in files
        populated = any(
            name != HSYNCKEEP_FILENAME and not is_hidden_file(name) for name in chain(files, dirs)
        )
        dirs[:] = [d for d in dirs if not is_hidden_dir(d)]
        if populated and has_marker:
            prune_sentinel(root)
        elif not populated and not has_marker:
            ensure_sentinel(root)


# =============================================================================
# File List Retrieval
# =============================================================================


def _get_single_file_metadata(file_path: str) -> dict | None:
    """
    Get metadata for a single file or symlink (used for parallel processing).

    Retries up to 3 times with exponential backoff if the file is
    temporarily locked or inaccessible (common with files being written).

    Args:
        file_path: Full path to the file.

    Returns:
        File or Symlink metadata dictionary or None if file cannot be read.
    """
    # Symlink first: emit a symlink entry without computing a content hash.
    if os.path.islink(file_path):
        link = Symlink.get(file_path)
        if link is not None:
            return link.to_dict()
        return None

    # Retry up to 3 times for transient file access errors
    max_retries = 3
    retry_errors = (
        EACCES,
        EBUSY,
        EIO,
        ENOENT,
    )  # Permission denied, resource busy, I/O error, no such file

    for attempt in range(max_retries):
        try:
            file_obj = File.get(file_path)
            if file_obj:
                return file_obj.to_dict()
            # File doesn't exist (File.get returned None) - no retry needed
            return None
        except OSError as e:
            if e.errno in retry_errors and attempt < max_retries - 1:
                wait_time = 0.1 * (2**attempt)  # Exponential backoff: 0.1s, 0.2s, 0.4s
                log.debug(
                    f"Retry {attempt + 1}/{max_retries} for {file_path}: {e} (waiting {wait_time}s)"
                )
                time.sleep(wait_time)
                continue
            # Non-retryable error or max retries reached
            log.warning(f"Error reading file metadata for {file_path}: {e}")
            _count_unreadable_file()
            return None
        except Exception as e:
            # Unexpected error - log and return None
            log.warning(f"Error reading file metadata for {file_path}: {e}")
            _count_unreadable_file()
            return None

    return None


def _get_optimal_workers(file_count: int) -> int:
    """
    Calculate optimal number of worker threads for parallel file processing.

    Uses the effective CPU quota (cgroup-aware, reflects container limits)
    to determine parallelism, with a configurable maximum and sensible
    defaults for different workload sizes. When a cgroup memory limit is
    detected (containers), it additionally caps parallelism so the worker
    pool's combined memory footprint stays within the limit; on bare metal
    the memory probe is None and only the CPU quota applies.

    Args:
        file_count: Number of files to process.

    Returns:
        Optimal number of worker threads.
    """
    # Resolve the effective CPU core count.  Inside a container (Docker,
    # Podman, Kubernetes) the cgroup quota is authoritative; on bare metal
    # or when cgroups are unavailable, fall back to ``os.cpu_count()``.
    # Default to 4 if every probe fails.
    try:
        from hsync_common.runtime import get_cpu_quota_cores, get_memory_limit_bytes

        cpu_cores = int(get_cpu_quota_cores() or cpu_count() or 4)
        mem_limit = get_memory_limit_bytes()
    except Exception:
        cpu_cores = 4
        mem_limit = None

    # Memory-derived worker cap: bounded by the per-worker working set
    # (``WORKER_MEMORY_BUDGET_BYTES``). Floor of 1 worker; None (bare metal or
    # unknown) leaves the CPU-derived cap untouched.
    resource_cap = cpu_cores
    if mem_limit is not None:
        mem_workers = max(1, mem_limit // WORKER_MEMORY_BUDGET_BYTES)
        resource_cap = min(resource_cap, mem_workers)

    # Allow configuration via environment variable
    env_max = os.environ.get("HSYNC_MAX_FILE_WORKERS")
    if env_max:
        try:
            max_allowed = int(env_max)
            return min(max_allowed, file_count, resource_cap)
        except ValueError:
            pass

    # For small file counts, don't over-parallelize. The resource cap is
    # intentionally not applied to this trivial 2-worker floor (mirroring the
    # existing non-application of the CPU quota here).
    if file_count < 10:
        return min(2, file_count)

    # For medium file counts, use moderate parallelism
    if file_count < 100:
        return min(4, file_count, resource_cap)

    # For large file counts, use more parallelism but cap at 8
    # to avoid overwhelming the system with too many threads
    return min(8, file_count, resource_cap)


def iter_bucket_entries(bucket: str) -> Iterator[tuple[str, Symlink | None]]:
    """Yield ``(abs_path, symlink_or_none)`` for every syncable bucket entry.

    Thin wrapper over the shared ``hsync_common.listing.iter_bucket_entries``,
    which owns the walk, the hidden/ignored filters and the symlink-confinement
    check (a link whose target escapes the bucket is skipped, never
    dereferenced). Shared with the P2P master's listing and the central server so
    the three surfaces cannot drift on the security filter.

    Safe symlinks yield their :class:`Symlink`; regular files and unreadable
    symlinks yield ``None``.
    """
    yield from _iter_bucket_entries(bucket)


def _in_subdir_rel(rel: str, filter_path: str) -> bool:
    """Return whether a bucket-relative path sits inside the ``--subdir`` scope.

    ``filter_path`` is a bucket-relative prefix; a path matches when it is the
    subdirectory itself or a descendant (component-aware, so ``media`` never
    matches ``media2``). An empty prefix keeps every path.
    """
    prefix = str(filter_path).replace(os.sep, "/").strip("/")
    if not prefix:
        return True
    normalized = str(rel).replace(os.sep, "/").lstrip("/")
    return normalized == prefix or normalized.startswith(prefix + "/")


def _in_subdir(abs_path: str, filter_path: str) -> bool:
    """Return whether the absolute ``abs_path`` sits inside the ``--subdir`` scope."""
    rel = relpath_in_bucket(abs_path, CONFIG["LOCAL_BUCKET"])
    if rel is None:
        return False
    return _in_subdir_rel(rel, filter_path)


def get_files_local() -> list[dict]:
    """
    Get list of all local files with their metadata.

    Walks the local bucket directory recursively, skipping hidden
    files and directories. Returns file metadata sorted by mtime
    ascending (oldest first) to prioritize updating older files.

    Uses parallel processing for SHA-256 computation to improve performance
    on systems with multiple CPU cores. The number of worker threads
    is automatically determined based on CPU cores and file count.

    Returns:
        List of file metadata dictionaries.
    """
    # Check if local directory exists before walking
    if not Path(CONFIG["LOCAL_BUCKET"]).exists():
        log.warning(
            f"Local directory '{CONFIG['LOCAL_BUCKET']}' does not exist during synchronization"
        )
        _warn_missing_bucket(CONFIG["LOCAL_BUCKET"])
        return []

    # The walk already classifies every entry as a safe symlink (it yields the
    # Symlink) or a regular file (None). Reuse that classification: symlinks
    # need no second lstat/readlink and no worker task; only regular files go
    # through the metadata pool.
    filter_path = CONFIG.get("FILTER_PATH")
    symlink_entries: list[dict] = []
    regular_paths: list[str] = []
    invalid_names: list[str] = []
    for abs_path, link in iter_bucket_entries(CONFIG["LOCAL_BUCKET"]):
        if filter_path and not _in_subdir(abs_path, filter_path):
            continue
        relative = relpath_in_bucket(abs_path, CONFIG["LOCAL_BUCKET"])
        if relative and validate_remote_relpath(relative) is None:
            # A name one device cannot store must not travel: the copy that
            # arrived (or the one that could not) would stop matching the
            # sender's. Leave the entry on disk and report it instead.
            invalid_names.append(relative)
            continue
        if link is not None:
            symlink_entries.append(link.to_dict())
        else:
            regular_paths.append(abs_path)
    if invalid_names:
        _warn_invalid_names(invalid_names)
    else:
        emit_warning_cleared("names")

    # Early return if no files
    if not regular_paths and not symlink_entries:
        return []

    # Determine optimal number of workers based on file count and CPU cores
    max_workers = _get_optimal_workers(len(regular_paths))
    log.debug(f"Using {max_workers} workers for {len(regular_paths)} files")

    file_list = list(symlink_entries)

    with _unreadable_lock:
        unreadable_before = _unreadable_total

    if regular_paths:
        with ThreadPoolExecutor(max_workers=max_workers) as executor:
            # Submit all file metadata fetches in parallel
            futures = [executor.submit(_get_single_file_metadata, fp) for fp in regular_paths]

            # Collect results as they complete: as_completed avoids head-of-line
            # blocking on the first submitted (and potentially slowest) hash and
            # keeps every worker busy for the whole batch. The dict key in the old
            # future->path mapping was never read.
            for future in as_completed(futures):
                result = future.result()
                if result:
                    file_list.append(result)

    # Sort by mtime ascending (oldest first) to prioritize updating older files
    file_list.sort(key=lambda x: x.get("mtime", 0))

    with _unreadable_lock:
        unreadable = _unreadable_total - unreadable_before
    _warn_unreadable_files(unreadable)

    return file_list


def get_files_remote() -> list[dict]:
    """
    Get list of all remote files from the server.

    Makes an HTTP GET request to retrieve file metadata from the
    remote bucket, sorted by the configured sync order. Retries
    automatically on network errors with exponential backoff (attempt
    count, min/max wait read from CONFIG so autotune and env vars
    apply).

    Returns:
        List of file metadata dictionaries from server.

    Raises:
        NetworkError: If the request fails after retries.
        AuthenticationError: If authentication fails (401/403).
        ServerError: If server returns an error response.
    """
    max_attempts = cast(int, CONFIG.get("TRANSFER_RETRY_ATTEMPTS", TRANSFER_RETRY_ATTEMPTS_DEFAULT))
    min_wait = cast(float, CONFIG.get("TRANSFER_RETRY_MIN_WAIT", TRANSFER_RETRY_MIN_WAIT_DEFAULT))
    max_wait = cast(float, CONFIG.get("TRANSFER_RETRY_MAX_WAIT", TRANSFER_RETRY_MAX_WAIT_DEFAULT))

    def _attempt() -> list[dict]:
        uri = f"{CONFIG['API']['buckets']}/{CONFIG['REMOTE_BUCKET']}/files"
        try:
            # Build query parameters
            params: dict[str, str] = {}
            # Add path filter if specified
            if (filter_path := CONFIG.get("FILTER_PATH")) is not None:
                params["path"] = filter_path

            response = get(
                uri,
                headers=cast(Mapping[str, str], CONFIG["REQUEST_HEADERS"]),
                params=params,
                verify=get_ssl_verify(),
                timeout=CONFIG.get("HTTP_TIMEOUT", HTTP_TIMEOUT_DEFAULT),
            )

            _check_auth_status(response.status_code)
            if response.status_code == 404:
                # The server answers 404 both for a missing bucket and for one
                # the account cannot reach, and the listing is the first call of
                # a cycle: the upload that would create the bucket never runs.
                # Name the bucket and the fix instead of a bare status code.
                bucket = str(CONFIG["REMOTE_BUCKET"])
                raise BucketMissingError(
                    message=(
                        f"Bucket '{bucket}' does not exist on the server or the account "
                        f"has no access to it; create it with "
                        f"'hsync-server admin bucket create --bucket {bucket}'"
                    ),
                    details={"bucket": bucket, "status_code": 404},
                )
            if response.status_code != 200:
                raise ServerError(
                    message=f"Server returned status {response.status_code}",
                    details={"status_code": response.status_code, "response": response.text},
                )

            files: list[dict] = response.json()
            # The listing is streamed in path order (server) / walk order (P2P
            # master); restore the oldest-first priority the sync scheduler was
            # written against, and surface a truncated body (invalid JSON) as the
            # normal download error instead of an unhandled decode error.
            files.sort(key=lambda entry: entry.get("mtime", 0))
            return files
        except RequestException as e:
            raise NetworkError(
                message=f"Error downloading files list: {e}",
                details={"url": uri},
            ) from e
        except ValueError as e:
            # A truncated stream (mid-walk failure) or a non-JSON body: never a
            # silently partial listing acted upon as if it were complete.
            raise NetworkError(
                message=f"Invalid files list response: {e}",
                details={"url": uri},
            ) from e

    attempt = retry_on_network_error(max_attempts, min_wait, max_wait)(_attempt)
    return attempt()


def get_tombstones_remote() -> dict[str, dict]:
    """
    Get deletion markers (tombstones) from the server.

    Makes an HTTP GET request to retrieve the tombstone payload: a mapping
    of hashed bucket-relative path to the causal marker
    ``{"sha256", "version_id", "origin_cid", "ts", "vclock"}`` (ADR-0003).
    Clients use these markers to avoid resurrecting files deleted while
    they were offline: a marker whose vector clock dominates the local
    version is positive proof the deletion descends from the common history.

    Degrades gracefully: a server that does not expose the endpoint (older
    version) or any non-200 response yields an empty mapping, so the rest of
    the sync proceeds unchanged.

    Retries transient network errors with exponential backoff (attempt
    count, min/max wait read from CONFIG so autotune and env vars apply).

    Returns:
        Mapping of hashed path to tombstone entry (possibly empty).

    Raises:
        NetworkError: If the request fails after retries.
        AuthenticationError: If authentication fails (401/403).
    """
    max_attempts = cast(int, CONFIG.get("TRANSFER_RETRY_ATTEMPTS", TRANSFER_RETRY_ATTEMPTS_DEFAULT))
    min_wait = cast(float, CONFIG.get("TRANSFER_RETRY_MIN_WAIT", TRANSFER_RETRY_MIN_WAIT_DEFAULT))
    max_wait = cast(float, CONFIG.get("TRANSFER_RETRY_MAX_WAIT", TRANSFER_RETRY_MAX_WAIT_DEFAULT))

    def _attempt() -> dict[str, dict]:
        uri = f"{CONFIG['API']['buckets']}/{CONFIG['REMOTE_BUCKET']}/tombstones"
        try:
            response = get(
                uri,
                headers=cast(Mapping[str, str], CONFIG["REQUEST_HEADERS"]),
                verify=get_ssl_verify(),
                timeout=CONFIG.get("HTTP_TIMEOUT", HTTP_TIMEOUT_DEFAULT),
            )

            _check_auth_status(response.status_code)
            if response.status_code != 200:
                log.debug(
                    f"Tombstones unavailable (status {response.status_code}); "
                    "skipping deletion reconciliation"
                )
                return {}

            data = response.json()
            return data if isinstance(data, dict) else {}
        except RequestException as e:
            raise NetworkError(
                message=f"Error downloading tombstones: {e}",
                details={"url": uri},
            ) from e

    attempt = retry_on_network_error(max_attempts, min_wait, max_wait)(_attempt)
    return attempt()


def push_tombstones_remote(payload: Mapping[str, TombstoneEntry]) -> None:
    """
    Push this peer's deletion markers to the current P2P master (gossip up).

    Best-effort by design: a master that does not expose the endpoint (older
    version), an empty payload, or any transport/HTTP failure is swallowed so
    the rest of the sync proceeds unchanged. This is only used in P2P mode,
    where every peer persists its own store and a freshly elected master must
    converge to the union of all known deletions.

    Args:
        payload: Mapping of hashed path to tombstone entry to send.
    """
    if not payload:
        return

    uri = f"{CONFIG['API']['buckets']}/{CONFIG['REMOTE_BUCKET']}/tombstones"
    try:
        post(
            uri,
            json=cast(dict, dict(payload)),
            headers=cast(dict, CONFIG["REQUEST_HEADERS"]),
            verify=get_ssl_verify(),
            timeout=CONFIG.get("HTTP_TIMEOUT", HTTP_TIMEOUT_DEFAULT),
        )
    except RequestException as e:
        log.debug(f"Tombstone push failed (non-fatal): {e}")


# =============================================================================
# Sync Action Determination
# =============================================================================


def _check_auth_status(status_code: int) -> None:
    """Raise AuthenticationError on 401/403, shared by all HTTP call sites."""
    if status_code == 401:
        raise AuthenticationError(message="Invalid API key")
    if status_code == 403:
        raise AuthenticationError(message="API key required")


def _local_cid_or_none() -> str | None:
    """Return this node's cid if configured, else None.

    Used as the author of deletion markers minted by the sync engine when the
    only known identity for a path is its merge-base key (ADR-0003).
    """
    return local_cid() or None


def _existing_file_paths(bucket_dir: str) -> list[str]:
    """Absolute paths of every real file under ``bucket_dir``, ignore-agnostic.

    Deliberately bypasses the active :class:`hsync_common.ignore.IgnoreMatcher`:
    a file hidden by ``.hsyncignore`` still exists on disk and must never be
    mistaken for an offline deletion — "exclude protects, it does not delete"
    (rsync ``--exclude``, Syncthing ``.stignore`` semantics). Only internal
    engine artifacts are filtered out: they never hold a sync merge base and
    must never mint tombstones.

    Returns:
        Absolute paths of physically present, non-engine files.
    """
    paths: list[str] = []
    try:
        for root, dirs, files in walk(bucket_dir):
            # is_internal_name() covers engine side-cars AND the .part suffix.
            dirs[:] = [d for d in dirs if not is_internal_name(d)]
            for name in files:
                if is_internal_name(name):
                    continue
                paths.append(os.path.join(root, name))
    except OSError:
        # An unreadable bucket must not be treated as "everything deleted".
        return []
    return paths


def _tombstone_clock_dominates(entry: dict, other_vclock: dict[str, int] | None) -> bool:
    """True when the tombstone clock causally dominates ``other_vclock``.

    Dominance is positive proof that the deletion descends from the version
    ``other_vclock`` describes, i.e. that version is a stale ancestor of the
    deletion (ADR-0003). A marker without a structurally valid causal clock
    carries no proof at all and never dominates. The wall clock is never
    consulted.
    """
    tomb_vclock = entry.get("vclock")
    if not isinstance(tomb_vclock, dict):
        # A marker without a valid causal clock carries no proof of deletion
        # ancestry — never delete data on its say-so.
        return False
    return compare_vclocks(tomb_vclock, other_vclock) is VClockOrder.dominates


def split_rename_pairs(
    new_entries: list[File], old_entries: list[File]
) -> tuple[list[tuple[File, File]], list[File], list[File]]:
    """Pair each vacated path with the new path carrying the same content.

    A rename reaches a reconcile loop as two independent actions — the old path
    must disappear and the new one must appear — in one of two shapes:

    * the rename happened *elsewhere*: tombstone-confirmed delete + download;
    * the rename happened *here* while offline: ``delete_remote`` + upload.

    Pairing them on ``(sha256, size)`` collapses the pair into a single move on
    the side that still holds the bytes, so identical content never crosses the
    wire in either direction. Returns ``(pairs, new_entries, old_entries)`` with
    the paired entries removed; anything unpaired keeps its ordinary path.
    Shared with the preview, so the plan a confirmation shows is the plan the
    run executes.
    """

    # Zero-byte files are never paired: every empty file shares the same SHA-256,
    # so two unrelated empty paths would be indistinguishable (and moving an
    # empty file saves nothing over recreating it).
    by_content: dict[tuple[str, int], deque[File]] = {}
    for file in new_entries:
        if not file.sha256sum or int(file.size or 0) <= 0:
            continue
        by_content.setdefault((file.sha256sum, int(file.size or 0)), deque()).append(file)

    pairs: list[tuple[File, File]] = []
    paired: set[int] = set()
    remaining_old: list[File] = []
    for old_file in old_entries:
        candidates = by_content.get((old_file.sha256sum or "", int(old_file.size or 0)))
        if not old_file.sha256sum or int(old_file.size or 0) <= 0 or not candidates:
            remaining_old.append(old_file)
            continue
        new_file = candidates.popleft()
        paired.add(id(new_file))
        pairs.append((old_file, new_file))

    remaining_new = [file for file in new_entries if id(file) not in paired]
    return pairs, remaining_new, remaining_old


def _apply_local_rename(old_file: File, new_file: File) -> bool:
    """Move the local copy of a renamed file and record the new state.

    The content is identical on both sides (the pair is built on hash + size),
    so a rename is the whole operation: the destination directory is created if
    the rename also moved the file, the old path's base is dropped (its deletion
    marker stays) and the new path is recorded with the advertised version.
    Returns False when the move fails, so the caller can fall back to the plain
    delete + download pair.
    """

    old_path = old_file.filepath or ""
    new_path = new_file.filepath or ""
    if not old_path or not new_path:
        return False
    old_path = _rename_abs_path(old_path)
    new_path = _rename_abs_path(new_path)
    try:
        Path(new_path).parent.mkdir(parents=True, exist_ok=True)
        if _is_case_only_rename(old_path, new_path):
            _replace_case_only(old_path, new_path)
        else:
            replace_with_retry(old_path, new_path)
    except OSError as exc:
        log.warning(
            f'{ActionLabel.RENAME} Could not move "{old_path}" to "{new_path}" ({exc}); '
            "falling back to delete + download"
        )
        return False

    sync_state.clear_base(old_path)
    vclock, corrected_mtime = _parse_advertised_version(getattr(new_file, "version", None))
    sync_state.merge_and_record(new_path, new_file.sha256sum or "", vclock, corrected_mtime)
    log.info(f'{ActionLabel.RENAME} "{old_path}" -> "{new_path}"')
    emit_event(UiEventName.rename, src=old_path, dst=new_path)
    return True


def _apply_remote_rename(old_file: File, new_file: File) -> bool:
    """Move the remote copy of a file that was renamed locally while offline.

    The pair is built on identical content (hash + size), so the remote move is
    the whole operation and no bytes leave this host. The local file is re-hashed
    first: the listing was captured before the transfer phase, and moving the
    remote copy of a file that changed meanwhile would publish the *old* content
    at the new path, which the next cycle would then download back over the
    fresh local edit. Returns False when the move cannot be proven, so the
    caller falls back to the ordinary delete + upload pair.
    """
    from hsync_client.transfer import rename_file_remote

    old_path = old_file.filepath or ""
    new_path = new_file.filepath or ""
    if not old_path or not new_path or not new_file.sha256sum:
        return False

    current = File.get(new_path)
    if current is None or current.sha256sum != new_file.sha256sum:
        log.debug(f'[RENAME] "{new_path}" changed since the scan; uploading instead')
        return False

    try:
        response = rename_file_remote(old_file, current)
    except Exception as e:
        log.warning(
            f'{ActionLabel.RENAME} Could not move "{old_path}" -> "{new_path}" on the '
            f"remote ({e}); falling back to delete + upload"
        )
        return False
    if response is None:
        return False

    sync_state.clear_base(old_path)
    vclock, corrected_mtime = _parse_advertised_version(response.get("version"))
    sync_state.merge_and_record(new_path, current.sha256sum or "", vclock, corrected_mtime)
    log.info(f'{ActionLabel.RENAME} "{old_path}" -> "{new_path}" (on remote)')
    emit_event(UiEventName.rename, src=old_path, dst=new_path)
    return True


def _tombstone_deletes_local(entry: dict, local_vclock: dict[str, int] | None) -> bool:
    """Decide whether a tombstone causally justifies deleting a solo-local file.

    A local file that exists only on this peer is removed only when the
    tombstone's vector clock **dominates** the local version clock: the
    deletion provably descends from the common history (the local copy is a
    stale ancestor). A local edit concurrent with (not dominated by) the
    deletion is an intentional re-creation and the file is kept (uploaded).
    The wall clock is never consulted (ADR-0003).
    """
    return _tombstone_clock_dominates(entry, local_vclock)


def _parse_advertised_version(
    remote_version: object,
) -> tuple[dict[str, int] | None, int]:
    """Parse a wire ``version`` payload into ``(vclock, corrected_mtime)``.

    Absent or malformed metadata degrades to an empty clock and corrected
    mtime 0 (no error): the causal matrix handles the empty clock natively
    and the divergence tie-break falls back to the deterministic content
    hash (ADR-0022/ADR-0023).
    """
    if not isinstance(remote_version, dict):
        return None, 0
    parsed = parse_version_info(remote_version)
    if not parsed:
        return None, 0
    return parsed["vclock"], int(clamp_incoming_corrected_mtime(float(parsed["corrected_mtime"])))


# ── Directory permission converge (dir chmod) ─────────────────────────────
# Directories carry no content hash and never appear in the /files listing, so
# the reconcile compares the dedicated /dirs listing against the local tree and
# applies the authoritative peer's mode when it diverges. This runs only inside
# sync() — never in previews: a dry-run calls get_sync_actions(persist_state=False)
# directly and never reaches this path.


def _dir_converge_enabled(p2p_mode: bool) -> bool:
    """Whether the current cycle reconciles directory modes from the peer.

    The authoritative peer (central server in download-only, P2P master
    always) owns directory modes; this node mirrors them.

    * ``upload-only`` — never: this node pushes content and takes nothing
      back, so a remote mode must not be forced onto the local tree.
    * P2P (``p2p_mode``) — always otherwise. The master is the guaranteed
      source of the whole tree and the slave is its replica, but a directory
      mode has no representation in the /files listing: it travels as a live
      dir event only. Any dropped event (WSS drop during a burst, watcher
      gap, reconnect window) would therefore leave a divergence no later
      cycle could ever repair — the periodic reconcile makes mode parity
      eventually consistent instead of event-delivery dependent.
    * Remote central server — only in ``download-only``: there mirroring the
      server *is* the contract. In bidirectional mode the local modes are
      user intent (the server only stores file-backed parents whose modes are
      mkdir defaults), so they are never rewritten from the listing.
    """
    direction = CONFIG.get("SYNC_DIRECTION", "bidirectional")
    if direction == "upload-only":
        return False
    return p2p_mode or direction == "download-only"


def get_dirs_remote() -> list[dict] | None:
    """Fetch the remote directory metadata (path + permissions) listing.

    Returns ``None`` when the listing is unavailable (peer without the endpoint
    or a non-200 response), and an empty list for a genuinely empty bucket. The
    distinction matters to the directory reconcile: pushing the whole local
    tree to a peer that cannot accept ``/dirs`` would be pointless noise.
    Mirrors the tombstone listing availability contract.
    """
    uri = f"{CONFIG['API']['buckets']}/{CONFIG['REMOTE_BUCKET']}/dirs"
    try:
        response = get(
            uri,
            headers=cast(Mapping[str, str], CONFIG["REQUEST_HEADERS"]),
            verify=get_ssl_verify(),
            timeout=CONFIG.get("HTTP_TIMEOUT", HTTP_TIMEOUT_DEFAULT),
        )
    except RequestException as e:
        log.debug(f"Dirs listing unavailable: {e}")
        return None
    if response.status_code != 200:
        log.debug(f"Dirs listing unavailable (status {response.status_code})")
        return None
    data = response.json()
    return data if isinstance(data, list) else None


def _permissions_diverge(local_permissions: str, remote_permissions: str) -> bool:
    """Whether a local/remote permission pair needs to be applied at all.

    A lossy host (NTFS carries only the owner-write bit) — or a pair where the
    peer advertised ``readonly_permissions`` — can represent nothing beyond that
    bit, so a difference confined to the other bits is not a divergence:
    applying it would ping-pong a POSIX ``600`` against its canonical ``644`` on
    every cycle. The single definition of "permissions diverge" for the
    reconciliation, the directory converge and the event appliers.
    """
    if not local_permissions or not remote_permissions:
        return False
    if local_permissions == remote_permissions:
        return False
    if local_permissions_are_lossy() or CONFIG.get("REMOTE_READONLY_PERMISSIONS", False):
        return has_owner_write(local_permissions) != has_owner_write(remote_permissions)
    return True


def _directory_permissions_diverge(local_permissions: str, remote_permissions: str) -> bool:
    """Whether a directory permission difference needs to be applied.

    A lossy host (or a pair with a lossy peer) cannot represent a non-writable
    directory — it always keeps its tree traversable — so converging any
    directory mode would ping-pong 555/755 on every cycle.
    """
    if local_permissions == remote_permissions:
        return False
    if local_permissions_are_lossy() or CONFIG.get("REMOTE_READONLY_PERMISSIONS", False):
        return False
    return bool(local_permissions and remote_permissions)


def converge_directory_permissions(remote_dirs: list[dict]) -> None:
    """Apply divergent remote directory permissions locally.

    Each entry is validated (untrusted wire input) and compared against the
    local directory mode; on divergence the authoritative peer's mode wins.
    A directory that does not exist locally yet is skipped — the caller runs
    this after the transfers, so every directory of the replicated tree is
    already present and a missing entry can only be a directory the peer
    itself does not materialise. Every chmod is best-effort — a failure is
    logged and never aborts the cycle.
    """
    for info in remote_dirs:
        if not isinstance(info, dict):
            continue
        rel = info.get("path")
        remote_permissions = info.get("permissions")
        if not isinstance(rel, str) or not isinstance(remote_permissions, str):
            continue
        if validate_remote_relpath(rel) is None:
            log.warning(f"{ActionLabel.SECURITY} Ignoring unsafe remote directory entry: {rel!r}")
            continue
        # Hidden check on the ABSOLUTE path: the ignore matcher compares
        # slash-joined patterns, so a relative path could miss (or falsely
        # match) directory-prefix rules.
        if is_hidden_dir(str(Path(CONFIG["LOCAL_BUCKET"]) / rel)):
            continue
        local_dir = Dir.get(rel, CONFIG["LOCAL_BUCKET"])
        if local_dir is None or not local_dir.path:
            continue
        try:
            sanitized = sanitize_remote_permissions(remote_permissions)
        except ValueError:
            continue
        if local_dir.permissions == sanitized:
            continue
        if not _directory_permissions_diverge(local_dir.permissions, sanitized):
            # A lossy host cannot represent a non-writable directory (it always
            # keeps its tree traversable), so converging would ping-pong 555/755.
            log.debug(
                'Skipping directory permission converge on a lossy host: "{}" ({} -> {})',
                local_dir.path,
                local_dir.permissions,
                sanitized,
            )
            continue
        try:
            set_permissions_on_dir(local_dir.path, sanitized)
            log.debug('Permission-only converge (remote): "{}" ({})', local_dir.path, sanitized)
        except OSError as e:
            log.warning(f'Could not set directory permissions for "{local_dir.path}": {e}')


def _remote_dir_rels(remote_dirs: list[dict]) -> set[str]:
    """Return the safe, in-scope relative paths of a ``/dirs`` listing."""
    filter_path = CONFIG.get("FILTER_PATH")
    rels: set[str] = set()
    for info in remote_dirs:
        if not isinstance(info, dict):
            continue
        rel = info.get("path")
        if not isinstance(rel, str):
            continue
        rel = rel.replace("\\", "/").strip("/")
        if not rel or validate_remote_relpath(rel) is None:
            continue
        if filter_path and not _in_subdir_rel(rel, filter_path):
            continue
        rels.add(rel)
    return rels


def sweep_empty_local_dirs(remote_dirs: list[dict]) -> int:
    """Remove local directories that are empty and absent from the peer.

    A directory has no tombstone, so a folder whose last file was deleted on
    another device leaves an empty shell here. It runs before the directory
    reconcile of the same cycle, so the shell is removed rather than published
    back to the peer as a missing directory. The sweep runs only with a
    *successful* ``/dirs`` listing (fail-closed: an unreachable or older peer
    never triggers a removal), only removes a directory the OS refuses to keep
    because it is non-empty (``rmdir`` fails, nothing is touched), and is
    suspended when deletions are kept (``keep`` policy) or when this node is
    the source (``upload-only``, where a local empty folder is user intent).

    Consumers: hsync-client's ``sync()`` only (the desktop and Android drive the
    same engine, so they inherit it).

    Returns:
        The number of removed directories.
    """
    if deletions_are_kept(CONFIG):
        return 0
    direction = CONFIG.get("SYNC_DIRECTION", "bidirectional")
    if direction == "upload-only":
        return 0
    if CONFIG.get("DRYRUN"):
        return 0

    remote_rels = _remote_dir_rels(remote_dirs)
    local_bucket = CONFIG["LOCAL_BUCKET"]
    filter_path = CONFIG.get("FILTER_PATH")
    removed = 0
    for root, _dirs, _files in os.walk(local_bucket, topdown=False):
        rel = os.path.relpath(root, local_bucket).replace("\\", "/")
        if rel == "." or rel in remote_rels:
            continue
        if filter_path and not _in_subdir_rel(rel, filter_path):
            continue
        if validate_remote_relpath(rel) is None:
            continue
        # Fail-safe for a destructive operation: a dot-directory is never swept,
        # whatever the ignore matcher's root happens to be.
        if any(part.startswith(".") for part in rel.split("/")):
            continue
        if is_hidden_dir(root):
            continue
        try:
            os.rmdir(root)
        except OSError:
            # Non-empty (still holds content) or not removable: keep it.
            continue
        # Reconciled, not watched: that is why the label carries no origin
        # prefix. INFO because a folder the user could see is gone.
        log.info(f'{ActionLabel.DELETE} "{root}" (empty directory not on the peer)')
        removed += 1
    return removed


def _create_missing_local_dirs(
    remote_dirs: list[dict], *, direction: str, filter_path: Any, local_root: Path
) -> set[str]:
    """Create every safe remote directory missing locally; return the remote set.

    Skipped per-entry in ``upload-only``, where this node takes nothing back.
    """
    remote_paths: set[str] = set()
    for info in remote_dirs:
        if not isinstance(info, dict):
            continue
        rel = info.get("path")
        if not isinstance(rel, str):
            continue
        rel = rel.replace("\\", "/").strip("/")
        if not rel:
            continue
        if validate_remote_relpath(rel) is None:
            log.warning(f"{ActionLabel.SECURITY} Ignoring unsafe remote directory entry: {rel!r}")
            continue
        if filter_path and not _in_subdir_rel(rel, filter_path):
            continue
        remote_paths.add(rel)
        if direction == "upload-only":
            continue
        full = local_root / rel
        if is_hidden_dir(str(full)):
            continue
        if full.is_dir():
            continue
        if not absolute_path_length_ok(str(full)):
            log.warning(
                f'{ActionLabel.SKIP} Directory path exceeds this platform limit; skipping "{full}"'
            )
            continue
        try:
            full.mkdir(parents=True, exist_ok=True)
            log.debug(f'Reconciled directory (remote): "{full}"')
        except OSError as e:
            log.warning(f'Could not create directory "{full}": {e}')
    return remote_paths


def _post_missing_remote_dirs(
    local_bucket: str, remote_set: set[str], filter_path: Any, uri: str, cid: Any
) -> None:
    """POST every safe local directory missing remotely to the peer (P2P only)."""
    for root, dirs, _files in walk(local_bucket):
        # Hidden check on the absolute path: the matcher compares path
        # components, so a bare basename can miss (or falsely match) a rule.
        dirs[:] = [d for d in dirs if not is_hidden_dir(os.path.join(root, d))]
        rel = os.path.relpath(root, local_bucket).replace("\\", "/")
        if rel == "." or rel in remote_set:
            continue
        if filter_path and not _in_subdir_rel(rel, filter_path):
            continue
        if not rel or validate_remote_relpath(rel) is None:
            continue
        params: dict[str, str] = {"path": rel}
        if cid:
            params["cid"] = str(cid)
        try:
            # Canonical reader: on a lossy host the synthetic NTFS 666/777 must
            # never reach a POSIX peer (it would chmod its tree to them).
            params["permissions"] = get_permissions(root)
        except OSError:
            pass
        try:
            response = post(
                uri,
                params=params,
                headers=cast(Mapping[str, str], CONFIG["REQUEST_HEADERS"]),
                verify=get_ssl_verify(),
                timeout=CONFIG.get("HTTP_TIMEOUT", HTTP_TIMEOUT_DEFAULT),
            )
            if response.status_code not in (200, 201, 204):
                log.warning(f'Create directory request failed for "{rel}": {response.status_code}')
            else:
                log.debug(f'Reconciled directory (local): "{root}"')
        except RequestException as e:
            log.warning(f'Could not create remote directory "{rel}": {e}')


def reconcile_directories(remote_dirs: list[dict], *, p2p_mode: bool) -> None:
    """Create the directory entries that exist on only one side (create-only).

    Directories have no content hash and no tombstones, so a periodic
    bidirectional creation could resurrect one that a peer deleted while the
    other side still holds it. This runs only on the first cycle of a process
    (``sync(reconcile_dirs=True)``): it closes the startup gap — directories
    that existed before the realtime channel connected — while later changes
    keep travelling as live events. Nothing is ever deleted here.

    * remote → local: create every safe remote directory missing locally
      (skipped in ``upload-only``, where this node takes nothing back).
    * local → remote: POST every safe local directory missing remotely to the
      peer's ``/dirs`` endpoint (P2P only; skipped in ``download-only``).
    """
    direction = CONFIG.get("SYNC_DIRECTION", "bidirectional")
    filter_path = CONFIG.get("FILTER_PATH")
    local_bucket = CONFIG["LOCAL_BUCKET"]
    local_root = Path(local_bucket)

    remote_paths = _create_missing_local_dirs(
        remote_dirs, direction=direction, filter_path=filter_path, local_root=local_root
    )
    if not p2p_mode or direction == "download-only":
        return
    uri = f"{CONFIG['API']['buckets']}/{CONFIG['REMOTE_BUCKET']}/dirs"
    _post_missing_remote_dirs(
        local_bucket, {p.rstrip("/") for p in remote_paths}, filter_path, uri, CONFIG.get("CID")
    )


# ── Direction-filter exclusion sets (module-level, pre-computed once) ─────
_UPLOAD_ONLY_EXCLUDE: frozenset[SyncActionName] = frozenset(
    {
        SyncActionName.download,
        SyncActionName.download_symlink,
        SyncActionName.delete,
        SyncActionName.delete_remote,
    }
)
_DOWNLOAD_ONLY_EXCLUDE: frozenset[SyncActionName] = frozenset(
    {
        SyncActionName.upload,
        SyncActionName.upload_symlink,
        SyncActionName.delete_remote,
    }
)
# Excluded actions per SYNC_DIRECTION. Bidirectional has no entry (nothing is
# excluded), so an unknown direction degrades to "no filter" like the default.
_EXCLUDED_BY_DIRECTION: dict[str, frozenset[SyncActionName]] = {
    "upload-only": _UPLOAD_ONLY_EXCLUDE,
    "download-only": _DOWNLOAD_ONLY_EXCLUDE,
}


def _apply_local_mtime(abs_path: str, corrected_mtime: int) -> None:
    """Adopt a peer's corrected mtime on the local file (metadata-only).

    The value is an ADR-0023 *corrected* time, so it is converted back to this
    node's raw clock before ``utime`` (otherwise the next ``correct_mtime``
    re-adds the offset and the file stays divergent). Content is untouched; the
    merge-base refresh that follows records the adopted mtime as the agreed
    version.
    """
    try:
        raw = uncorrect_mtime(corrected_mtime)
        os.utime(abs_path, (raw, raw))
        # INFO (not DEBUG): the operator must see the replicated mtime change,
        # mirroring the sender's ``[TOUCH]`` line. Log the raw value actually
        # written, so the on-disk mtime can be compared with the peer's.
        log.info(f'[TOUCH] metadata converge (mtime): "{abs_path}" ({raw})')
    except OSError as exc:
        log.debug(f'Could not apply mtime to "{abs_path}": {exc}')


def _apply_local_raw_mtime(abs_path: str, raw_mtime: int) -> None:
    """Mirror a peer's *raw* mtime locally (metadata-only, no clock conversion).

    Used when no reference measured the clocks (``corrected_mtime`` is 0): the
    replica adopts the source's advertised raw mtime verbatim, exactly as the
    download path already does with ``utime(file.mtime)`` — never a wall-clock
    ordering. The value is clamped to a sane upper bound
    (``clamp_incoming_raw_mtime``, ADR-0023) so a far-future or absurd peer
    value cannot win every later tie-break nor overflow ``os.utime``.
    """
    try:
        raw = int(clamp_incoming_raw_mtime(raw_mtime))
        os.utime(abs_path, (raw, raw))
        log.info(f'[TOUCH] metadata converge (raw mtime): "{abs_path}" ({raw})')
    except (OSError, ValueError, OverflowError) as exc:
        log.debug(f'Could not apply raw mtime to "{abs_path}": {exc}')


def _raw_local_mtime_diverges(abs_path: str, remote_raw_mtime: int) -> bool:
    """Whether the on-disk raw mtime differs from the advertised raw mtime."""
    try:
        local_raw = int(os.stat(abs_path).st_mtime)
    except OSError:
        return False
    return sync_state.mtime_diverges(local_raw, int(remote_raw_mtime))


def _raw_local_mtime(abs_path: str) -> int | None:
    """On-disk raw mtime, or ``None`` when the path cannot be stat'd."""
    try:
        return int(os.stat(abs_path).st_mtime)
    except OSError:
        return None


def _remote_metadata_wins(
    *,
    abs_path: str,
    remote_raw_mtime: int,
    local_vclock: dict[str, int] | None,
    remote_vclock: dict[str, int] | None,
) -> bool:
    """Whether a content-identical remote *touch* is adopted (degraded clock).

    The remote wins causally when its vector clock dominates the local one.
    Otherwise — with no measured clock every replica advertises
    ``corrected_mtime = 0`` (ADR-0054) and a bare ``touch`` mints no new version
    (``sync_state.note_local_edit``), so both sides carry the *same* vclock —
    the advertised raw mtime decides: the greater value wins. That choice is
    deterministic and symmetric (both replicas pick the same winner from the
    same pair of claims), so a touch converges with no ping-pong. Content
    identity is already proven upstream (the hashes match), so this picks a
    scalar among identical bytes, never a file's name (ADR-0023 is unchanged for
    real content divergence).
    """
    order = compare_vclocks(remote_vclock, local_vclock)
    if order is VClockOrder.dominates:
        return True
    if order is VClockOrder.dominated:
        return False
    local_raw = _raw_local_mtime(abs_path)
    if local_raw is None:
        return False
    return int(remote_raw_mtime) > local_raw


def _metadata_only_decision(
    *,
    direction: str,
    adopt_on_tie: bool,
    local_vclock: dict[str, int] | None,
    remote_vclock: dict[str, int] | None,
    local_corrected: int,
    remote_corrected: int,
    abs_path: str,
    remote_raw_mtime: int,
) -> tuple[bool | None, bool]:
    """Single source of the content-identical metadata-only (``touch``) policy.

    Shared by the reconcile (``_actions_from_remote``) and the realtime event
    path (``update_file``) so the composition, divergence test and direction
    handling can never drift apart. Returns ``(adopt_remote, apply_corrected)``:
    ``(True, True)`` adopt the peer's corrected mtime, ``(True, False)`` adopt
    its raw mtime, ``(False, _)`` keep local, ``(None, _)`` no divergence.

    ``adopt_on_tie`` resolves a content-identical divergence with *trusted*
    clocks whose versions are concurrent/equal (neither dominates). It is a
    property of the caller's role, not a preference: ``update_file`` (the peer
    just announced a change) adopts the peer's value (True), while the reconcile
    — where this replica is the local writer — keeps its own and pushes it
    (False). With an unknown clock (``corrected_mtime = 0``) the winner is
    causal dominance, else the newer advertised *raw* mtime
    (``_remote_metadata_wins``), which is already symmetric and needs no flag.
    """
    if int(remote_corrected) > 0 and int(local_corrected) > 0:
        if not sync_state.mtime_diverges(int(local_corrected), int(remote_corrected)):
            return None, False
        if direction == "download-only":
            return True, True
        if direction == "upload-only":
            return False, True
        order = compare_vclocks(local_vclock, remote_vclock)
        if order is VClockOrder.dominated:
            return True, True
        if order is VClockOrder.dominates:
            return False, True
        return adopt_on_tie, True
    remote_raw = int(remote_raw_mtime)
    # A far-future advertised value is *rejected*, never adopted clamped: the
    # bound is relative to a moving ``now``, so the clamped value would differ
    # from the value the peer keeps re-advertising and re-diverge every cycle.
    if remote_raw > 0 and remote_raw > int(clamp_incoming_raw_mtime(remote_raw)):
        return None, False
    if _raw_local_mtime_diverges(abs_path, remote_raw):
        if direction == "download-only":
            return True, False
        if direction == "upload-only":
            return False, False
        return (
            _remote_metadata_wins(
                abs_path=abs_path,
                remote_raw_mtime=remote_raw,
                local_vclock=local_vclock,
                remote_vclock=remote_vclock,
            ),
            False,
        )
    return None, False


def _apply_decided_metadata(
    abs_path: str, *, apply_corrected: bool, corrected_mtime: int, raw_mtime: int
) -> None:
    """Apply the metadata winner chosen by ``_metadata_only_decision``.

    Shared by the reconcile and the realtime event path so the
    ``apply_corrected`` flag is interpreted in one place only.
    """
    if apply_corrected:
        _apply_local_mtime(abs_path, corrected_mtime)
    else:
        _apply_local_raw_mtime(abs_path, raw_mtime)


def _actions_from_local(
    local_files: list[dict],
    remote_filepaths: set[str],
    *,
    tombstones: dict[str, dict],
    p2p_mode: bool,
    direction: str,
) -> list[SyncAction]:
    """Classify local entries that never appeared in the remote listing.

    The second half of reconciliation: a local-only path is uploaded, unless a
    P2P download-only slave must mirror the master (delete) or a causally
    dominant tombstone proves the local copy is a stale ancestor of a remote
    deletion (ADR-0003, causal delete-vs-recreate).
    """
    bucket_root = CONFIG["LOCAL_BUCKET"]
    actions: list[SyncAction] = []
    for local_file_dict in local_files:
        # .hsynckeep is a per-peer local sentinel: never propagate to remote.
        if basename(str(local_file_dict.get("filepath", ""))) == HSYNCKEEP_FILENAME:
            continue
        # Symlink entry: replicate the LINK (pair path+target), never the bytes
        # of its target. Escaping targets were already skipped by
        # get_files_local; the upload path re-validates the target anyway.
        if local_file_dict.get("type") == "symlink":
            link = Symlink.from_dict(local_file_dict, bucket_root)
            if link.filepath and str(link.filepath) not in remote_filepaths:
                actions.append(SyncAction(link, SyncActionName.upload_symlink))
            continue
        local_file_info = File.from_dict(local_file_dict, bucket_root)
        if local_file_info.filepath and local_file_info.filepath not in remote_filepaths:
            file = File.get(local_file_dict["filepath"])
            if file:
                if p2p_mode and direction == "download-only":
                    # P2P download-only slave mirrors master - delete local-only files
                    actions.append(SyncAction(file, SyncActionName.delete))
                elif entry := tombstones.get(tombstone_key(local_file_info.filepath)):
                    # Causal delete-vs-recreate (ADR-0003): compare the tombstone
                    # clock against the *effective* local clock — ticked when the
                    # current content differs from the recorded base, so a local
                    # edit concurrent with the deletion is never mistaken for a
                    # stale ancestor. The wall clock is never consulted.
                    local_eff = sync_state.local_version_for_compare(
                        file.filepath or "", file.sha256sum
                    )
                    if _tombstone_deletes_local(entry, local_eff["vclock"] if local_eff else None):
                        # The deletion provably descends from the common history:
                        # remove the local copy instead of resurrecting it.
                        log.info(
                            f'{ActionLabel.TOMBSTONE} "{file.filepath}" deleted remotely while offline; '
                            "removing local copy"
                        )
                        actions.append(
                            SyncAction(file, SyncActionName.delete, tombstone_confirmed=True)
                        )
                    else:
                        actions.append(SyncAction(file, SyncActionName.upload))
                else:
                    # Default: upload local-only files (server mode and P2P
                    # bidirectional/upload-only converge toward shared state)
                    actions.append(SyncAction(file, SyncActionName.upload))
    return actions


def _local_hash_index(local_files: list[dict], bucket_root: str) -> dict[str, str]:
    """``{bucket-relative path: content hash}`` for the cycle's local listing.

    The listing is the witness of what this device held a moment ago: a file it
    names and the disk no longer has was removed while this pass ran.
    """
    index: dict[str, str] = {}
    for info in local_files:
        rel = _raw_entry_relpath(info, bucket_root)
        sha = str(info.get("sha256sum") or "")
        if rel and sha:
            index[rel] = sha
    return index


def _precheck_remote_entry(
    remote_file_info: dict, bucket_root: str, remote_filepaths: set[str], actions: list[SyncAction]
) -> bool:
    """Validate/route one remote entry before comparison; True when handled here.

    Returns True when the entry was consumed (skipped, or a symlink action added),
    so the caller must continue to the next entry.
    """
    remote_path = str(remote_file_info.get("filepath", ""))
    # .hsynckeep is a per-peer local sentinel: never exchange it across peers.
    if basename(remote_path) == HSYNCKEEP_FILENAME:
        return True
    # The remote listing is untrusted input (hostile server or P2P master): drop
    # entries whose path is unsafe or names an internal engine artifact.
    if validate_remote_relpath(remote_path) is None:
        log.warning(
            f"{ActionLabel.SECURITY} Ignoring unsafe remote listing entry: "
            f'"{remote_file_info.get("filepath")}"'
        )
        return True
    # Symlink entry: replicate STRUCTURALLY (the link, never the target content).
    if remote_file_info.get("type") == "symlink":
        link = Symlink.from_dict(remote_file_info, bucket_root)
        if link.filepath:
            remote_filepaths.add(str(link.filepath))
        actions.append(SyncAction(link, SyncActionName.download_symlink))
        return True
    return False


def _resolve_permissions_only(
    action, local_file, remote_file, direction: str, persist_state: bool
) -> tuple[Any, bool]:
    """Converge a permission-only (chmod) divergence; return ``(action, permissions_only)``.

    The causal matrix compares content hashes, so an identical content with
    different permissions resolves to ``nothing``; permissions then propagate as an
    ordinary ``modified`` change. Gated on *persist_state* so a dry-run/preview
    never mutates the local filesystem.
    """
    if action != SyncActionName.nothing or not persist_state:
        return action, False
    local_perms = local_file.permissions
    remote_perms = remote_file.permissions
    if not _permissions_diverge(local_perms, remote_perms):
        return action, False
    if direction != "download-only":
        return SyncActionName.upload, True
    if local_file.filepath:
        set_permissions(local_file.filepath, remote_perms)
        log.debug('Permission-only converge (remote): "{}" ({})', local_file.filepath, remote_perms)
    return action, False


def _version_for_listing(
    local: File, remote: dict, pending_upload: Callable[[str], UploadIntent | None] | None
) -> tuple[dict | None, str | None]:
    version, base = sync_state.local_version_and_base(local.filepath or "", local.sha256sum)
    if pending_upload and base and local.sha256sum != remote.get("sha256sum"):
        intent = pending_upload(remote["filepath"])
        if intent is not None:
            base = intent.agreed_base(base)
    return version, base


def _actions_from_remote(
    remote_files: list[dict],
    local_files: list[dict],
    *,
    tombstones: dict[str, dict],
    persist_state: bool,
    direction: str,
    pending_upload: Callable[[str], UploadIntent | None] | None = None,
) -> tuple[list[SyncAction], set[str]]:
    """Classify the remote listing against local state.

    Returns the actions for entries the remote still has, plus the set of remote
    paths (bucket-relative) so the local pass can tell which local entries are
    local-only. The listing is untrusted input: unsafe or malformed entries are
    logged and skipped, never acted on.

    ``local_files`` is this cycle's local listing. A remote entry the disk no
    longer holds is re-read once (:func:`File.get`) to see its current content,
    and the listing supplies the content the device held when the pass started:
    equal hashes prove the copy was the one the peer advertises, so its removal
    is a deletion that descends from that version (ADR-0003).
    """
    bucket_root = CONFIG["LOCAL_BUCKET"]
    actions: list[SyncAction] = []
    remote_filepaths: set[str] = set()
    # Built on the first remote-only entry: a cycle where the two listings agree
    # has none, and the index costs one pass over the local listing.
    observed_local: dict[str, str] | None = None

    # Process remote files
    for remote_file_info in remote_files:
        if _precheck_remote_entry(remote_file_info, bucket_root, remote_filepaths, actions):
            continue
        # One malformed entry (bogus types for size/mtime, unreadable local
        # stat) must not stall the whole reconciliation cycle.
        try:
            remote_file = File.from_dict(remote_file_info, bucket_root)
            local_file = File.get(remote_file_info["filepath"], bucket_root)
        except (ValueError, TypeError, OverflowError, AttributeError, OSError) as e:
            log.warning(
                f"{ActionLabel.SECURITY} Ignoring malformed remote listing entry "
                f'"{remote_file_info.get("filepath")}": {e}'
            )
            # The entry IS on the remote (the listing says so) even though it
            # cannot be compared: skipping it as "absent" would queue the
            # local copy for deletion in download-only mode (or a spurious
            # re-upload otherwise). Count it as remotely present instead.
            remote_filepaths.add(str(remote_file_info["filepath"]))
            continue

        # Track remote paths for later comparison
        if remote_file.filepath:
            remote_filepaths.add(remote_file.filepath)

        if local_file:
            abs_local = local_file.filepath or ""
            # Compute the effective version for comparison (pure: no store
            # mutation). The tick is applied in-memory when the local content
            # differs from the stored base, so the advertised version is
            # causally honest without destroying the recorded common ancestor.
            # Persistence happens only after a successful sync (merge_and_record).
            eff, base_hash = _version_for_listing(local_file, remote_file_info, pending_upload)
            local_vclock = eff["vclock"] if eff else None
            local_corrected = eff.get("corrected_mtime", 0) if eff else 0
            # Extract the remote advertised version (absent ⇒ empty clock).
            remote_vclock, remote_corrected = _parse_advertised_version(
                remote_file_info.get("version")
            )
            action, timedelta = _compare_files(
                remote_file,
                local_file,
                local_vclock,
                remote_vclock,
                base_hash,
                local_corrected_mtime=int(local_corrected),
                remote_corrected_mtime=int(remote_corrected),
            )

            # Permission-only divergence (chmod): the causal matrix above
            # compares content hashes, so an identical content with different
            # permissions resolves to ``nothing``. Permissions still propagate
            # as a normal `modified` change (no special policy):
            # - bidirectional / upload-only: the local mode wins → upload the
            #   file (the server/master same-SHA branch applies only the
            #   permissions and notifies the other clients);
            # - download-only: the remote mode wins → converge locally.
            # Gated on persist_state so a dry-run/preview never mutates the
            # local filesystem (same purity contract as merge_and_record).
            action, permissions_only = _resolve_permissions_only(
                action, local_file, remote_file, direction, persist_state
            )

            # mtime-only divergence: the content hashes match (the causal
            # matrix resolved to ``nothing``) but the mtimes differ. A ``touch``
            # is metadata that must converge by *logical version*, never by the
            # wall clock (ADR-0054): the winning version pushes the value
            # (metadata-only upload, no bytes) and the other adopts it. The
            # winner comes from ``_metadata_only_decision``, shared with the
            # realtime event path so both always agree.
            if action == SyncActionName.nothing and persist_state and abs_local:
                adopt_remote, apply_corrected = _metadata_only_decision(
                    direction=direction,
                    adopt_on_tie=False,
                    local_vclock=local_vclock,
                    remote_vclock=remote_vclock,
                    local_corrected=int(sync_state._corrected_mtime_of(abs_local)),
                    remote_corrected=int(remote_corrected),
                    abs_path=abs_local,
                    remote_raw_mtime=int(remote_file.mtime or 0),
                )
                if adopt_remote:
                    if local_file.filepath:
                        _apply_decided_metadata(
                            local_file.filepath,
                            apply_corrected=apply_corrected,
                            corrected_mtime=int(remote_corrected),
                            raw_mtime=int(remote_file.mtime),
                        )
                elif adopt_remote is False:
                    # Local wins: push it as a metadata-only upload. It carries
                    # the corrected value when a clock was measured, else the raw
                    # on-disk mtime (``_patch_permissions_only``), so a clock-free
                    # touch converges too.
                    action = SyncActionName.upload
                    permissions_only = True

            # A download with timedelta == 0 is a conflict_download: the remote
            # won the tie-break, so the local copy must be preserved before
            # being overwritten.
            is_conflict = action == SyncActionName.download and timedelta == 0

            # Content identity is the agreement proof: whenever both sides hold
            # the same bytes the merge base is recorded with a merged clock, also
            # when this cycle still has metadata to converge (the permissions-only
            # upload/download above). A base written only on a ``nothing`` action
            # leaves every path whose metadata still differs — a fresh device's
            # ``664`` against the share's ``644`` — without one, and a later
            # one-sided edit then cannot resolve causally (ADR-0022 §5) nor can a
            # deletion prove it descends from the version the peer advertises
            # (ADR-0003), so the peer's copy would be downloaded back.
            # Skipped in preview mode (persist_state=False) so a dry-run never
            # mutates the persisted installation store.
            if (
                local_file.sha256sum
                and local_file.sha256sum == remote_file.sha256sum
                and persist_state
            ):
                sync_state.merge_and_record(abs_local, local_file.sha256sum, remote_vclock)

            actions.append(
                SyncAction(
                    remote_file if action == SyncActionName.download else local_file,
                    action,
                    timedelta,
                    conflict=is_conflict,
                    permissions_only=permissions_only,
                )
            )
        else:
            # File exists only on remote. Before downloading it, check the
            # deletion markers: the marker is a tombstone recorded by THIS peer
            # when it deleted the path (live, with the master unreachable, or
            # offline between sync cycles). The remote copy is deleted only on
            # positive causal proof — the tombstone clock dominating the
            # remote's advertised version clock (ADR-0003) — which proves the
            # remote copy is a stale ancestor of the deletion.
            #
            # Content equality is deliberately NOT a delete proof. A file
            # re-created byte-for-byte identically (an empty file being the
            # trivial case) carries a hash equal to the tombstone's, but it is
            # an intentional re-creation, so it must be downloaded, not
            # deleted (add-wins semantics, mirroring Syncthing's
            # modification-beats-deletion policy). A marker without a valid
            # causal clock carries no proof of ancestry and never deletes.
            rel = str(remote_file_info.get("filepath", "")).lstrip("/")
            entry = tombstones.get(tombstone_key(rel))
            remote_vclock, _remote_corrected = _parse_advertised_version(
                remote_file_info.get("version")
            )
            causal_match = bool(entry and _tombstone_clock_dominates(entry, remote_vclock))
            # ``keep`` never deletes, on either side: a marker (possibly minted
            # before the policy was switched) must not remove the copy that
            # still exists remotely. The additive fallback downloads it here
            # instead, so the backup converges upward. ``download-only`` is a
            # mirror of the peer: the same rule restores the file.
            deletions_allowed = direction != "download-only" and not deletions_are_kept(CONFIG)
            if persist_state and deletions_allowed and not causal_match:
                # The removal happened while this pass ran: the listing named the
                # path with the peer's exact content and the disk no longer has
                # it. Content identity proves the deleted copy is the version the
                # peer advertises, so the marker may inherit that clock and the
                # remote copy is its stale ancestor — the outcome the watcher
                # produces for a deletion it observes, recorded here because the
                # watcher did not exist yet when the user removed the file.
                if observed_local is None:
                    observed_local = _local_hash_index(local_files, bucket_root)
                removed_hash = observed_local.get(rel)
                if removed_hash is not None and removed_hash == str(remote_file.sha256sum or ""):
                    log.info(
                        f'{ActionLabel.TOMBSTONE} "{rel}" was removed after this cycle '
                        "listed it; deleting the stale copy on remote"
                    )
                    from hsync_client.tombstones import record_deletion_by_key

                    record_deletion_by_key(
                        tombstone_key(rel),
                        sha256sum=removed_hash,
                        origin_cid=_local_cid_or_none(),
                        prev_vclock=remote_vclock or None,
                    )
                    causal_match = True
            if causal_match and deletions_allowed:
                log.info(
                    f'{ActionLabel.TOMBSTONE} "{rel}" was deleted locally while offline; '
                    "deleting stale copy on remote"
                )
                actions.append(SyncAction(remote_file, SyncActionName.delete_remote))
            else:
                # File exists only on remote - download it
                actions.append(SyncAction(remote_file, SyncActionName.download))

    return actions, remote_filepaths


def get_sync_actions(
    remote_files: list[dict] | None = None,
    local_files: list[dict] | None = None,
    p2p_mode: bool = False,
    tombstones: dict[str, dict] | None = None,
    persist_state: bool = True,
    pending_upload: Callable[[str], UploadIntent | None] | None = None,
) -> list[SyncAction]:
    """
    Determine sync actions by comparing local and remote file lists.

    Uses the causal vector-clock matrix (ADR-0022): content identity is
    checked first (hash), then causal dominance via the vector clocks, then
    the corrected-mtime tie-break on true divergence (ADR-0023) with the
    deterministic SHA-256 fallback. The raw wall clock is never consulted,
    so clock skew cannot cause an incorrect direction.

    Args:
        remote_files: List of file metadata from server.
        local_files: List of file metadata from local filesystem.
        p2p_mode: If True, sync targets a P2P master peer. Local-only files
            are uploaded in bidirectional/upload-only modes and deleted only
            when SYNC_DIRECTION is "download-only".
        tombstones: Optional deletion-marker payload from the server, keyed by
            hashed bucket-relative path. When a file exists only locally and a
            matching tombstone shows it was deleted elsewhere, the local copy
            is removed instead of being re-uploaded (resurrection guard).
        persist_state: When False (preview/dry-run), the store is never
            mutated — ``merge_and_record`` on in-sync files is skipped so the
            installation ``state DB`` stays unchanged. Comparison is always pure
            via ``local_version_for_compare``.
        pending_upload: Scoped lookup for an upload that may have advertised its
            local clock and digest before obtaining a hub acknowledgement.

    Returns:
        List of SyncAction objects describing required operations.
    """
    if remote_files is None:
        remote_files = []
    if local_files is None:
        local_files = []
    if tombstones is None:
        tombstones = {}

    # Pre-compute the direction filter: excluded actions never enter the list.
    _direction = CONFIG.get("SYNC_DIRECTION", "bidirectional")
    _excluded = _EXCLUDED_BY_DIRECTION.get(_direction, frozenset())

    # Process remote files, then local-only entries; each pass owns one
    # half of the reconciliation and is unit-testable on its own.
    sync_actions, remote_filepaths = _actions_from_remote(
        remote_files,
        local_files,
        tombstones=tombstones,
        persist_state=persist_state,
        direction=_direction,
        pending_upload=pending_upload,
    )

    # Find local files not present on remote
    sync_actions.extend(
        _actions_from_local(
            local_files,
            remote_filepaths,
            tombstones=tombstones,
            p2p_mode=p2p_mode,
            direction=_direction,
        )
    )

    # ── Filter actions based on sync direction (pre-computed frozenset) ────
    if _excluded:
        sync_actions[:] = [a for a in sync_actions if a.name not in _excluded]

    return sync_actions


def _chronological_inputs(
    local_corrected_mtime: int, remote_corrected_mtime: int
) -> tuple[int, int, int]:
    """Return the corrected mtimes the tie-break may use, and the shared bound.

    A pure comparator: neither side's producer trust is re-evaluated here. The
    local corrected mtime is already 0 when this host could not vouch for its
    clock (``sync_state._corrected_mtime_of``), and a peer's wire value is 0 when
    *it* could not, so an unknown side simply fails the ``> 0`` matrix. The bound
    is the same fixed guard every replica uses, so two nodes order the same pair
    identically and converge (ADR-0054); content identity decides within it
    (ADR-0023).
    """
    return (
        local_corrected_mtime,
        remote_corrected_mtime,
        CORRECTED_MTIME_TIE_BREAK_BOUND_SECONDS,
    )


def _compare_files(
    remote_file: File,
    local_file: File,
    local_vclock: dict[str, int] | None,
    remote_vclock: dict[str, int] | None,
    base_hash: str | None = None,
    local_corrected_mtime: int = 0,
    remote_corrected_mtime: int = 0,
) -> tuple[SyncActionName, int]:
    """
    Compare two files using the causal vector-clock matrix (ADR-0022).

    Content identity is checked first (hash), then causal dominance, then the
    corrected-mtime tie-break on true divergence (ADR-0023), with the
    deterministic SHA-256 fallback when either corrected mtime is unknown or
    the two tie. The raw wall clock is never consulted.

    Args:
        remote_file: File metadata from remote/server.
        local_file: File metadata from local filesystem.
        local_vclock: Stored local clock (honest via self-record, §3.4.7).
        remote_vclock: Advertised remote clock (None ⇒ empty).
        base_hash: Last-synced common-ancestor content hash, if known.
        local_corrected_mtime: Corrected mtime of the local version (0 ⇒ unknown).
        remote_corrected_mtime: Corrected mtime of the remote version (0 ⇒ unknown).

    Returns:
        Tuple of (action, timedelta). ``timedelta == 0`` flags a conflict
        (``conflict_download``: preserve local + download remote).
    """
    local_corrected_mtime, remote_corrected_mtime, mtime_uncertainty = _chronological_inputs(
        local_corrected_mtime, remote_corrected_mtime
    )
    decision = resolve_three_way(
        local_file.sha256sum or None,
        local_vclock,
        remote_file.sha256sum or None,
        remote_vclock,
        base_hash,
        local_corrected_mtime=local_corrected_mtime,
        remote_corrected_mtime=remote_corrected_mtime,
        mtime_uncertainty=mtime_uncertainty,
    )
    if decision is SyncDecision.in_sync:
        return SyncActionName.nothing, 0
    if decision is SyncDecision.download:
        return SyncActionName.download, 1
    if decision is SyncDecision.upload:
        return SyncActionName.upload, 1
    if decision is SyncDecision.conflict_upload:
        # Local wins tie-break: upload; the receiver preserves its losing copy.
        return SyncActionName.upload, 1
    # conflict_download: remote wins tie-break, preserve local + download.
    log.debug(
        'Causal conflict for "{}": both local and remote changed since the '
        "last sync (tie-break: remote wins)",
        remote_file.filepath,
    )
    return SyncActionName.download, 0


def _save_conflict_copy(file: File) -> str | None:
    """
    Preserve a locally-modified file before a conflicting download overwrites it.

    Invoked on ``conflict_download`` (the remote won the causal tie-break):
    local and remote diverged concurrently and the remote content is taken, so
    the local content is copied to
    ``<stem>_conflicted_copy_<ISO8601-UTC>_<cid>.<ext>`` — the same naming
    convention the server uses (``arbitration.py``) so conflict copies are
    consistent regardless of which side detected the divergence.

    Args:
        file: The file whose local content is about to be overwritten.

    Returns:
        The path of the conflict copy, or None if nothing was saved.
    """
    if not file.filepath:
        return None

    # ``file.filepath`` may be bucket-relative (files parsed from a remote
    # listing in get_sync_actions) or absolute (real-time events). The guard
    # and the copy below must operate on the *actual local file*, so a
    # relative path is resolved against LOCAL_BUCKET first — a raw relative
    # path would be evaluated against the process cwd and silently skip the
    # preservation, losing the divergent local content.
    raw = Path(file.filepath)
    if raw.is_absolute():
        src_path = raw
    else:
        from hsync_client.transfer import _local_dest_path

        resolved = _local_dest_path(file)
        if resolved is None:
            log.warning(
                f"{ActionLabel.SECURITY} Refusing to preserve unsafe conflict path "
                f'"{file.filepath}"'
            )
            return None
        src_path = Path(resolved)

    if not src_path.exists():
        return None
    from hsync_common.time_utils import conflict_timestamp

    from hsync_client.arbitration import conflicted_copy_name

    ts = conflict_timestamp()
    conflict_path = conflicted_copy_name(str(src_path), CONFIG.get("CID", ""), ts)
    try:
        copy2(str(src_path), conflict_path)
        log.warning(
            f'{ActionLabel.CONFLICT} "{src_path}" lost the causal tie-break; '
            f'local copy saved as "{conflict_path}"'
        )
        emit_event(
            UiEventName.conflict_resolved,
            file=str(src_path),
            conflict_copy=conflict_path,
            winner="remote",
        )
        return conflict_path
    except OSError as e:
        log.error(f'Could not save conflict copy for "{src_path}": {e}')
        return None


def update_dir(data: dict, *, create: bool = True) -> Dir | None:
    """
    Update a local directory based on remote event data.

    Creates the directory if it doesn't exist, or updates its
    permissions if they differ from remote.

    Args:
        data: Dictionary with directory metadata from remote event.
        create: Whether a missing directory may be materialised. Callers pass
            ``False`` for a ``modified`` event: it presupposes the directory
            exists, so a stale one (the ``IN_ATTRIB`` burst a deletion emits on
            each directory it empties) must never bring back a removed tree.

    Returns:
        Dir object representing the local directory, or None if invalid or
        absent while ``create`` is False.
    """
    # Remote event data is untrusted input: refuse unsafe paths.
    if validate_remote_relpath(str(data.get("path", ""))) is None:
        log.warning(
            f'{ActionLabel.SECURITY} Rejected unsafe remote directory: "{data.get("path")}"'
        )
        return None
    # Lexical safety is not enough: a symlink *inside* the bucket could still
    # redirect the mkdir/permission change outside it.
    if resolve_within(CONFIG["LOCAL_BUCKET"], str(data.get("path", ""))) is None:
        log.warning(
            f'{ActionLabel.SECURITY} Rejected remote directory escaping bucket: "{data.get("path")}"'
        )
        return None

    # Get local directory if it exists
    dir = Dir.get(data["path"], CONFIG["LOCAL_BUCKET"])

    if dir:
        # Directory exists - check if permissions need updating
        dir_data = Dir.from_dict(data, CONFIG["LOCAL_BUCKET"])
        if dir.path and _directory_permissions_diverge(dir.permissions, dir_data.permissions):
            dir.permissions = dir_data.permissions
            set_permissions_on_dir(dir.path, dir.permissions)
    else:
        if not create:
            log.debug(
                f"{ActionLabel.SKIP} Directory absent, not re-created by a modification: "
                f'"{data.get("path")}"'
            )
            return None
        # Directory doesn't exist - create it
        dir = Dir.from_dict(data, CONFIG["LOCAL_BUCKET"])
        if dir.path:
            if not absolute_path_length_ok(dir.path):
                log.warning(
                    f"{ActionLabel.SKIP} Directory path exceeds this platform limit; "
                    f'skipping "{dir.path}"'
                )
                return dir
            Path(dir.path).mkdir(parents=True, exist_ok=True)
            emit_event(UiEventName.dir_created, path=dir.path)
            if dir.permissions:
                set_permissions_on_dir(dir.path, dir.permissions)

    return dir


def _download_remote_version(
    file_data: File,
    inventory_observer: InventoryObserver,
    source_resolver: P2PSourceResolver | None,
) -> bool:
    """Download one remote version; True on success, False when skipped/failed.

    Skips a file that already failed permanently in this cycle (a realtime event
    re-queuing while the full sync runs) and records new permanent failures.
    """
    if _is_permanently_failed(file_data):
        log.debug('Skipping permanently-failed download: "{}"', file_data.filepath)
        return False
    # Import here to avoid circular import
    from hsync_client.transfer import download_file

    try:
        download_file(
            file_data,
            inventory_observer=inventory_observer,
            source_resolver=source_resolver,
            refresh_peer_sources=source_resolver is not None,
        )
    except PermanentDownloadError as e:
        _record_permanent_download_failure(file_data, e)
        return False
    return True


def _replace_local_with_remote(
    file: File,
    data: dict,
    file_data: File,
    inventory_observer: InventoryObserver,
    source_resolver: P2PSourceResolver | None,
    pending: UploadIntent | None = None,
) -> None:
    """Content differs: decide via the causal matrix (ADR-0022), then download."""
    # The remote side is the advertised version (if any) on the event's src
    # File; the local side is the effective stored version. The wall clock is
    # never consulted.
    remote_vclock, remote_corrected = _parse_advertised_version(data.get("version"))
    local_vclock = None
    local_corrected = 0
    base_hash = None
    if file.filepath:
        eff, base_hash = sync_state.local_version_and_base(file.filepath, file.sha256sum)
        if pending is not None:
            base_hash = pending.agreed_base(base_hash)
        local_vclock = eff["vclock"] if eff else None
        local_corrected = eff.get("corrected_mtime", 0) if eff else 0
    local_corrected, remote_corrected, mtime_uncertainty = _chronological_inputs(
        int(local_corrected), int(remote_corrected)
    )
    decision = resolve_three_way(
        file.sha256sum or None,
        local_vclock,
        file_data.sha256sum or None,
        remote_vclock,
        base_hash,
        local_corrected_mtime=local_corrected,
        remote_corrected_mtime=remote_corrected,
        mtime_uncertainty=mtime_uncertainty,
    )
    # conflict_upload: local wins tie-break — skip the download; the local change
    # is uploaded on the next reconcile. No conflict copy is saved.
    if decision is SyncDecision.conflict_upload or (
        pending is not None and decision is SyncDecision.upload
    ):
        log.debug(
            'Causal conflict for "{}": local wins tie-break, skipping '
            "download (will upload on next reconcile)",
            file_data.filepath,
        )
        inventory_observer.upsert(file)
        return
    # conflict_download: remote wins tie-break — preserve the local copy first.
    if decision is SyncDecision.conflict_download:
        _save_conflict_copy(file)
    # download / dominance: take the remote version silently.
    file_data = File.from_dict(data, CONFIG["LOCAL_BUCKET"])
    if not _download_remote_version(file_data, inventory_observer, source_resolver):
        return
    # Invalidate cached SHA-256 — file content has changed
    if file_data.filepath:
        invalidate_sha256_cache(file_data.filepath)


def _converge_identical_content(
    file: File, data: dict, file_data: File, inventory_observer: InventoryObserver
) -> None:
    """Content identical: converge metadata by logical version, then upsert.

    A plain ``touch`` announced by a peer still converges by *logical version*,
    never by the wall clock (ADR-0054): adopt the peer's mtime when it wins,
    decided by the same helper as the reconcile (``_metadata_only_decision``) so
    the realtime and reconcile paths never disagree. An ahead local side pushes
    its own metadata on the next reconcile.
    """
    remote_vclock, remote_corrected = _parse_advertised_version(data.get("version"))
    if file.filepath:
        local_eff, _base = sync_state.local_version_and_base(file.filepath, file.sha256sum)
        adopt, apply_corrected = _metadata_only_decision(
            direction=CONFIG.get("SYNC_DIRECTION", "bidirectional"),
            adopt_on_tie=True,
            local_vclock=local_eff["vclock"] if local_eff else None,
            remote_vclock=remote_vclock,
            # The live on-disk corrected mtime is the local claim (the stored
            # snapshot can be stale).
            local_corrected=int(sync_state._corrected_mtime_of(file.filepath)),
            remote_corrected=int(remote_corrected),
            abs_path=file.filepath,
            remote_raw_mtime=int(file_data.mtime or 0),
        )
        if adopt:
            _apply_decided_metadata(
                file.filepath,
                apply_corrected=apply_corrected,
                corrected_mtime=int(remote_corrected),
                raw_mtime=int(file_data.mtime),
            )
            sync_state.merge_and_record(file.filepath, file.sha256sum, remote_vclock)
            inventory_observer.upsert(file)
            return
    if _permissions_diverge(file.permissions, file_data.permissions):
        # Only permissions differ - update them
        if file_data.permissions:
            set_permissions(file_data.filepath, file_data.permissions)
    else:
        log.debug('File not changed: "{}"', file_data.filepath)
    inventory_observer.upsert(file)


def update_file(
    data: dict,
    inventory_observer: InventoryObserver = NOOP_INVENTORY_OBSERVER,
    source_resolver: P2PSourceResolver | None = None,
) -> None:
    """
    Update a local file based on remote event data.

    Downloads the file if it doesn't exist locally or if the
    SHA-256 checksum differs. Updates permissions if only they differ.

    Args:
        data: Dictionary with file metadata from remote event.
    """
    # Remote event data is untrusted input: refuse unsafe paths.
    if validate_remote_relpath(str(data.get("filepath", ""))) is None:
        log.warning(f'{ActionLabel.SECURITY} Rejected unsafe remote file: "{data.get("filepath")}"')
        return
    # Lexical safety is not enough: a symlink *inside* the bucket could still
    # redirect local metadata operations outside it.
    if resolve_within(CONFIG["LOCAL_BUCKET"], str(data.get("filepath", ""))) is None:
        log.warning(
            f'{ActionLabel.SECURITY} Rejected remote file escaping bucket: "{data.get("filepath")}"'
        )
        return

    file_data = File.from_dict(data, CONFIG["LOCAL_BUCKET"], False)

    if not file_data.filepath:
        log.error("Invalid file data: missing filepath")
        return

    if not Path(file_data.filepath).exists():
        # File doesn't exist locally - download it
        _download_remote_version(
            File.from_dict(data, CONFIG["LOCAL_BUCKET"]), inventory_observer, source_resolver
        )
        return

    journal = UploadJournal.configured()
    pending = journal.for_path(data["filepath"]) if journal is not None else None
    if pending is not None:
        invalidate_sha256_cache(file_data.filepath)
    file = File.get(file_data.filepath)
    if file and file.sha256sum != file_data.sha256sum:
        _replace_local_with_remote(
            file, data, file_data, inventory_observer, source_resolver, pending
        )
    elif file is not None:
        _converge_identical_content(file, data, file_data, inventory_observer)
