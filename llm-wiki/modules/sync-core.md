# HSYNC Client — Sync core

Mode-agnostic engine: list/diff/transfer + the watcher pipeline. Shared by remote
and p2p modes.

Mode dispatch (`main_logic.run_sync`) imports the mode-specific stacks **lazily**,
not at module level: `run_p2p_mode` is imported inside the `P2P_MODE` branch
(`hsync_client/main_logic.py::run_sync`) and `remote_connect` inside `_run_with_stdin_commands`
(`hsync_client/main_logic.py::_run_with_stdin_commands`). So `import hsync_client.main_logic` pulls only the shared
engine (requests/loguru) and never `zeroconf`/`watchdog` (LAN-only) or
`websockets` (remote-only); pinned by `tests/test_startup_imports.py`.

## sync.py — reconcile loop

| Symbol | Line | Role |
| ------ | ---- | ---- |
| `sync` | `hsync_client/sync.py::sync` | one full reconcile cycle (p2p_mode flag); an orchestrator over the phase helpers in this table (`_cycle_preflight`, `_collect_listings`, `_reconcile_tombstones`, `_retain_merge_bases`, `_partition_sync_actions`, `_apply_offline_renames`, `_apply_deletions`, `_preserve_conflicts`, `_replicate_symlinks`, `_finalize_cycle`). Every cycle is bracketed on the `activity` axis (`hsync_client/events.py::begin_activity` … `end_activity` in the `finally`), so the phase reaches the front-end whatever the outcome and never touches the link state |
| `log_initial_sync_start` | `hsync_client/sync.py::log_initial_sync_start` (above `sync`) | emits the colored `[INITIAL SYNC]` phase marker; called by the initial-sync entry points (`p2p_handler._run_as_slave`, `remote_websocket.remote_connect`, the preview-confirm transition, `main_logic` one-shot) right before the first `sync()` of a run. Log only: the structured phase is the `activity` axis |
| `periodic_resync` | `hsync_client/sync.py::periodic_resync` | shared RESYNC loop for remote + p2p slave; re-raises `CancelledError`. **Safety-net watchdog**: the skip branch consults `sync_cycle_age()` and escalates to WARNING when the running cycle is older than the RESYNC interval — at that point the loop recovers nothing, and the WARNING is what keeps a permanently stuck cycle from silently disabling the only recovery for missed watcher events. Cycle timing is module bookkeeping (`_sync_cycle_started_at` / `_last_cycle_ended_at` under `_cycle_bookkeeping_lock`, exposed by `sync_cycle_age()` / `seconds_since_last_cycle()`); `sync()` rebinds it under an explicit `global` (a missing declaration would silently bind locals and the watchdog would always read "idle"). Measured cost of the loop itself: a quiescent cycle is **0.23–0.43 s on 2000 files** (0.7 s at 6000, extrapolated) against a 300 s interval, so the safety net is cheap — its risk is silence, not overhead |
| `get_files_local` | `hsync_client/sync.py::get_files_local` | scan local tree (parallel, adaptive workers `_get_optimal_workers:816`); rejects file-symlinks whose target escapes `LOCAL_BUCKET` via `is_safe_symlink_target` (security: prevents exfiltrating out-of-bucket targets such as `secret -> /etc/passwd`). `os.walk` (followlinks=False) never descends into symlinked dirs, so an in-bucket dir-symlink pointing outside is not traversed. `_get_optimal_workers` bounds the `ThreadPoolExecutor` by the cgroup CPU quota **and**, when a cgroup memory limit is detected (containers), by `get_memory_limit_bytes` / `WORKER_MEMORY_BUDGET_BYTES` (8 MiB/worker); on bare metal the memory probe is `None` and only the CPU quota applies. **Unchanged files are never re-hashed across cycles**: `File.get`'s SHA-256 cache is keyed on the nanosecond stat identity (see `hsync-common` data-models) and `sync()` keeps it across cycles — continuous-mode force resyncs are metadata-only. Applies the `--subdir` scope (`CONFIG["FILTER_PATH"]` through `_in_subdir`) so a scoped run restricts the **local** listing too — component-aware (`media` never matches `media2`); without it an upload/bidirectional `--subdir` run would still push files outside the subtree. Entries whose bucket-relative path fails `validate_remote_relpath` (a name some device cannot store: forbidden characters, trailing dot/space, a reserved name) are **left out of the run** and reported once per scan (`emit_warning`, `source="names"`, `reason="invalid-name"`), retracted by the next clean scan (`emit_warning_cleared`) — never renamed, because a renamed copy would stop matching the sender's |
| `get_files_remote` | `hsync_client/sync.py::get_files_remote` | fetch remote file list |
| `get_tombstones_remote` / `push_tombstones_remote` | `hsync_client/sync.py::get_tombstones_remote` / `hsync_client/sync.py::push_tombstones_remote` | tombstone exchange |
| offline-deletion tombstone minting | `hsync_client/sync.py::mint_missing_base_deletions`, called by `hsync_client/sync.py::_reconcile_tombstones` | a merge-base entry missing from the local filesystem is tombstoned (deleted while offline, or below the watcher's radar in a one-shot run). The existence check uses the ignore-agnostic `_existing_file_paths` (`sync.py`) snapshot only — it enumerates every real file bypassing the active `IgnoreMatcher`, so a file hidden by `.hsyncignore` is never mistaken for a deletion ("exclude protects, it does not delete", rsync `--exclude`, Syncthing `.stignore`); it is a superset of the syncable listing for on-disk files, so no separate syncable `local_keys` set is kept: it would race a mid-scan deletion (a file deleted while `get_files_remote` retries bridge a transiently-unreachable master would survive in the stale listing and be resurrected). The same snapshot keeps the merge base alive across `retain`, so re-including the file later reconciles with full causal history instead of a false conflict. Paths are normalized via `relpath_in_bucket` before hashing (absolute-path hashes never match the relative-keyed store). The mint inherits the peer's advertised clock (`_parse_advertised_version` over the cycle's remote listing) when that copy is byte-identical to the merge base **and** the base records no foreign component: the base then provably descends from the deleted version, so the marker dominates it instead of looking concurrent and re-downloading the file; a base that already knows the peer, or a remote copy whose hash changed, keeps the marker's own clock (add-wins, ADR-0003). The serving role runs the same mint with no remote listing (`hsync_client/master_maintenance.py::local_reconcile`): its replica is the reference, so there is no peer clock to inherit and its own is the authority |
| `get_sync_actions` | `hsync_client/sync.py::get_sync_actions` | diff → `SyncAction`s; applies `--sync-direction` filter; skips unsafe/internal listing entries (`validate_remote_relpath`); `persist_state=False` (preview/dry-run) skips `merge_and_record` so the state DB is never mutated. The base is recorded whenever both sides hold the **same content**, not only when the action is `nothing`: a metadata-only cycle (a fresh device's `664` against the share's `644`) is a permissions-only upload and still leaves the agreement recorded, which is what lets a later removal be proved. A remote entry the disk no longer has is compared against this cycle's local listing (`hsync_client/sync.py::_local_hash_index`): an equal hash proves the copy was the advertised version, so the marker is minted with that clock (`hsync_client/tombstones.py::record_deletion_by_key`) and the same pass queues `delete_remote` instead of a download. A preview does neither: the marker may not be written. The two passes are delegated to `hsync_client/sync.py::_actions_from_remote` (returns the actions plus the set of remote paths) and `hsync_client/sync.py::_actions_from_local`, so each half is unit-testable on its own. **Symlink entries** (`"type": "symlink"`, local or remote listing) are routed to `SyncActionName.upload_symlink` / `download_symlink` — the pair (path,target) is replicated STRUCTURALLY, never as File content (regola 1); direction filters treat them as uploads/downloads |
| remote-only tombstone proofs | `hsync_client/sync.py::sync` | the remote-only branch decides **download vs `delete_remote`** on positive causal proof only: `_tombstone_clock_dominates(entry, remote_vclock)` (`hsync_client/sync.py::_tombstone_clock_dominates`) — the tombstone clock dominating the remote advertised version proves the remote copy is a stale ancestor (ADR-0003). Content equality is **not** a delete proof: a file re-created byte-for-byte identically (an empty file being the trivial case — every empty file shares the same SHA-256) is an intentional re-creation and is downloaded (add-wins, mirroring Syncthing's modification-beats-deletion policy). A marker without a valid causal clock never deletes. `delete_remote` is executed best-effort per cycle (`hsync_client/sync.py::_apply_deletions`) and retried by the next reconcile because the tombstone stays in the local store |
| applied deletions keep their bytes | `hsync_client/trash.py::delete_local_file` | before the unlink, every local deletion is moved into the device-local trash (`hsync_client/trash.py::TrashStore.move`, ADR 0056). A store that cannot take the file is reported on the log and the unlink still runs: an aborted deletion would resurrect the file on every cycle. The store comes from `hsync_client/trash.py::store_for_folder` — built once per cycle, refusing a root inside the synced folder (the CLI check cannot see an env-file change, and a store in the shared tree would upload its bytes to every peer). The same pair serves the realtime handlers, so a deletion keeps its bytes whichever path applies it. The store never opens the state DB, so the cycle adds no second writer; `prune_if_due` applies the retention/budget sweep at most hourly from the same loop (`hsync trash prune` applies it on demand) |
| rename shortcut (inbound) | `hsync_client/sync.py::split_rename_pairs` / `hsync_client/sync.py::_apply_local_rename` | a tombstone-confirmed delete plus a download carrying the same content hash and size are one rename: the local file is moved (the destination directory is created when the rename also moved it, and a local `os.replace` failure puts both halves back on the ordinary delete + download path), the old path's base is dropped (its marker stays) and the new path is recorded with the advertised clock. `split_rename_pairs` is the single pairing definition: `preview.py` calls it too, so the plan a confirmation shows and the plan the cycle executes cannot disagree (ADR-0043) |
| rename shortcut (outbound) | `hsync_client/sync.py::_apply_remote_rename` + `hsync_client/transfer.py::rename_file_remote` | the mirror case, i.e. a rename performed *here* while the peer was unreachable: a tombstone-confirmed `delete_remote` of the stale remote path plus an `upload` of the new one. Same `(sha256, size)` pairing; the cycle then asks the peer to move its own copy (`PATCH …/files?src&dst`, identical contract on the central server and the p2p master) instead of deleting and re-sending the bytes. The local file is re-hashed before the call (the listing predates the transfer phase: moving stale remote bytes would publish the pre-edit content at the new path), `expected_sha256` makes the peer verify, and `mtime`/`permissions` converge the metadata an upload would have applied. Any refusal (409 destination/checksum, 404/405 unsupported) or transport error returns False and both halves go back on the ordinary path. On success `sync_state.clear_base(old)` + `merge_and_record(new, …, version from the response)` are recorded, `renamed` is incremented and `UiEventName.rename` is emitted (ADR-0044) |
| `_parse_advertised_version` | `hsync_client/sync.py::_parse_advertised_version` | shared wire `version` parser (vclock + corrected mtime) used by the remote-only branch, the two-sided compare, and `update_file` — third use extracted per the Rule of Three |
| `_compare_files` | `hsync_client/sync.py::_compare_files` | per-file decision via `resolve_three_way` (ADR-0022/0023): content identity → causal dominance → **corrected_mtime** tie-break on true concurrency → SHA-256 if mtime missing or tied. Raw wall clock is never consulted |
| `_save_conflict_copy` | `hsync_client/sync.py::_save_conflict_copy` | write a conflict copy on `conflict_download` (remote won the causal tie-break); resolves bucket-relative action paths against `LOCAL_BUCKET` before reading/preserving the local file (a raw relative path is silently skipped) |
| `_execute_parallel_transfers` | `sync.py` | run downloads+uploads via `asyncio.Semaphore`; resolves one bounded peer-source wantlist for initial downloads, passes an immutable candidate map explicitly to each worker, and catches `PermanentDownloadError`. Threads come from a process-wide persistent executor so per-thread, per-fingerprint HTTP sessions remain warm across cycles |
| directory sweep | `hsync_client/sync.py::sweep_empty_local_dirs` | after a successful `get_dirs_remote()` listing (so `None` = peer unreachable → no removal) removes local directories that are empty and absent from the peer, deepest first (`os.walk(topdown=False)` + `os.rmdir()` as the emptiness test); skipped for dot-directories, `DELETION_POLICY=keep`, `SYNC_DIRECTION=upload-only`, `DRYRUN`, and outside `FILTER_PATH`. Directories have no tombstone, so this is the only path that converges a removed folder, and the peer's absence is what it reads: `hsync_client/p2p_server.py::_handle_delete` prunes the directory a remote file delete emptied (`_prune_empty_ancestors`), so `GET /dirs` cannot keep advertising the folder; it runs **before** `reconcile_directories` in the same cycle, because that listing predates the reconcile's local→remote pushes (a shell must not be re-published, a folder the peer dropped must not be re-created) |
| deletion policy | `hsync_client/config.py::deletions_are_kept` | the single read of `DELETION_POLICY` (`propagate` default, `keep` for an additive backup), asked by every delete path: `hsync_client/file_event_handler.py::BaseFileEventHandler.on_deleted` (outbound, and the marker is not recorded), `hsync_client/event_dispatch.py::_apply_delete` (inbound event), the p2p master's delete handler and `sync()` queued deletions. `keep` therefore means *no* deletion in either direction, and it also stops the cycle's offline-deletion scan from minting markers (`iter_merge_bases` → `record_deletion_by_key`), so a file removed here is never propagated as a deletion; `get_sync_actions` also stops emitting `delete_remote` under `keep` (a historical marker must not delete the copy that survives on the peer — the remote-only branch downloads it instead) |
| cycle result | `hsync_client/sync.py::SyncCycleResult` | the single source of truth for what a cycle did: `downloaded`/`uploaded`/`deleted`/`renamed`/`skipped`/`failed`/`conflicts` plus `completed`/`guard_tripped`, with `applied` summing the actions that changed state. The same counters travel on `sync_complete` (`hsync_common.protocol.events`), so a front-end reports the engine's result instead of counting transfer events (a rename moves no bytes) |
| `_mass_deletion_blocked` | `hsync_client/sync.py::_mass_deletion_blocked` | §12 guard: pause when deletions exceed threshold/percent or empty master |
| `_permanent_download_failures` / `_reset_permanent_failures` / `_is_permanently_failed` | `hsync_client/sync.py::_permanent_download_failures` | H8 per-cycle skip-set of permanently-failed downloads (keyed `filepath\|sha256`); cleared at the start of each cycle |
| `update_file` / `update_dir` | `hsync_client/sync.py::update_file` / `hsync_client/sync.py::update_dir` | apply inbound metadata; reject unsafe remote paths |
| `ensure_hsynckeep_files` | `hsync_client/sync.py::ensure_hsynckeep_files` | reconcile the empty-dir markers of the local tree in one walk: create one where nothing syncable exists, drop the one a momentary emptiness left behind (`sync.prune_sentinel`). The serving role runs it from `hsync_client/master_maintenance.py::local_reconcile`, since the p2p master's watcher is the only other writer of a sentinel |
| `prune_sentinel` / `prune_parent_sentinel` | `hsync_client/sync.py::prune_sentinel` / `hsync_client/sync.py::prune_parent_sentinel` | inverse of `ensure_sentinel`: remove a stale `.hsynckeep` once the directory holds content (a file or a subdirectory). Called by the walk above and by both watchers on the creation of an entry; the marker's own delete is never propagated to a peer (`file_event_handler.py::BaseFileEventHandler.on_deleted`, `p2p_websocket.py::P2PSlaveFileEventHandler.on_deleted`) |
| `_cleanup_partial_files` | `hsync_client/sync.py::_cleanup_partial_files` | drop stale `.part` files **except the ones a live transfer owns**: inbound downloads run outside the sync cycle that owns this sweep (both receive loops), so a sweep that ignored the in-flight registry deleted the `.part` of a stream mid-flight — the transfer then failed at its final atomic rename, logged as "Error saving file" with no retry, and the path stayed unsynced until the next cycle. Writers mark their artifacts via `utils.register_inflight_partial` (`transfer._download_from_source_attempt` for `<final>.part`, `delta_transfer` for `<final>.delta.part` + its parked `.lit` payload) and release them in their `finally`; `utils.is_inflight_partial` is the read side |
| `incremental_vacuum_if_due` | `hsync_client/state_maintenance.py::incremental_vacuum_if_due` | end-of-cycle compaction of the state DB (ADR-0025), called by `hsync_client/sync.py::_finalize_cycle` after `sync_state.flush()`; throttled to `INCREMENTAL_VACUUM_INTERVAL_S` and bounded to `INCREMENTAL_VACUUM_PAGES` free pages. A full `VACUUM` runs once at process exit via `vacuum_on_shutdown` (`hsync_client/state_maintenance.py::vacuum_on_shutdown`), wired in `main_logic.run_sync`'s `finally` |

Tombstone-vs-local decision: `_tombstone_deletes_local` (`hsync_client/sync.py::_tombstone_deletes_local`,
delegating to `hsync_client/sync.py::_tombstone_clock_dominates`). The decision is used **only** by the
tombstone resurrection guard — content comparison is causal (vector clocks)
and never consults the wall clock.

## Causal conflict resolution (ADR-0022)

`_compare_files` calls `hsync_common.models.version.resolve_three_way` with
hashes, vclocks, `base_hash`, and `local_corrected_mtime` /
`remote_corrected_mtime` (ADR-0023). The two timestamps reach it through
`_chronological_inputs` (`hsync_client/sync.py::_chronological_inputs`), which
returns `(0, 0, 0)` when no reference measured the local clock
(`ClockOffsetStore.is_trusted` false): an unsynchronised host cannot rank
concurrent versions by time, so the SHA-256 fallback decides (ADR-0054). The
third value is the combined error bound (`2 * ClockOffsetStore.uncertainty`):
a difference inside it is not an order either (ADR-0055).

| Decision | Meaning | Action |
| -------- | ------- | ------ |
| `in_sync` | content identical | nothing |
| `upload` | local causally ahead (or remote at base) | upload |
| `download` | remote causally ahead (or local at base) | download |
| `conflict_upload` | concurrent; local wins corrected_mtime (SHA-256 fallback) | upload (receiver preserves its loser) |
| `conflict_download` | concurrent; remote wins tie-break | preserve local + download |

**Metadata-only divergence (content identical).** `resolve_three_way` checks
content identity first, so a content-identical file whose corrected mtime
diverges (a plain `touch`) would otherwise resolve to `nothing` and never
converge. The reconcile adds an explicit pass (server mode): when the on-disk
corrected mtime differs from the remote advertised corrected mtime by more than
`hsync_common.constants.MTIME_PROPAGATION_TOLERANCE_SECONDS`, the side whose
version is causally ahead wins — the editor pushes the new mtime as a
metadata-only upload (`transfer.patch_permissions_remote`, first choice) and the
other side adopts it locally (`sync._apply_local_mtime`). Direction is resolved
first: `download-only` always adopts the remote, `upload-only` always pushes the
local, and only `bidirectional` uses the causal order to pick the winner. The
wire value is an ADR-0023 *corrected* time, so adoption converts it back to the
local raw clock (`clock.uncorrect_mtime`) before `utime`; the PATCH sends the
corrected value plus the effective vclock/version id so the server records the
change as a real version. In p2p mode the master's watcher drives it instead:
`file_event_handler._on_metadata_changed` is emitted for a content-identical
mtime change, the master records the touch (`sync_state.note_local_edit`) and
broadcasts the `File` with the mtime in its `version`
(`p2p_websocket._attach_effective_version`), and the slave adopts it in
`sync.update_file`. The reverse direction is symmetric: the slave's `on_modified`
tracks the mtime alongside the mode and, on a content-identical touch, pushes a
metadata-only PATCH to the master (`_propagate_metadata_change`); inbound
adoptions hold the receiving mark so they never echo back. Either way a `touch`
propagates without transferring bytes.

**Metadata-only touch with no measured clock.** An untrusted clock (ADR-0054)
makes every replica advertise `corrected_mtime = 0`, so the corrected-time pass
cannot order the change. A content-identical `touch` then mints a new *causal*
version at the touching replica: `sync_state.note_local_edit` takes
`touch=True` (`p2p_websocket._publish_modified` for a `metadata edit`), because
`mtime_diverges` on two
unknown (0) values is blind to the change. The advanced vclock lets the peer
adopt it by causal dominance in `sync.update_file` /
`sync._actions_from_remote`. The whole branch — divergence test, direction
override, corrected-clock tie and raw fallback — is one helper,
`sync._metadata_only_decision`, shared by both call sites so they never drift.
With trusted clocks and a non-comparable (equal/concurrent) version the tie
follows the caller's role (`adopt_on_tie`): the realtime event (`update_file`)
adopts the peer's value, while the reconcile keeps and pushes the local one.
With no measured clock the advertised *raw* mtime is the deterministic last
resort (`sync._remote_metadata_wins`), symmetric on both replicas and clamped
(`hsync_common.clock::clamp_incoming_raw_mtime`) so a far-future value cannot win
every tie-break. The local claim compared is the **live on-disk** corrected mtime
(`sync_state._corrected_mtime_of`), not the stored snapshot, which can be stale.
A clock-free node that touches a file pushes the value through the metadata
`PATCH …/files/permissions`: the corrected `mtime` when a clock was measured,
else the `raw_mtime` field, applied verbatim (clamped) by both
`p2p_server._handle_patch_permissions` and the central server
(`hsync_server.api.files.permissions.patch_file_permissions`, which records the
corrected equivalent so trusted clients keep ordering it). This applies to **files only**:
directories sync their existence and permissions (`update_dir`), never their
mtime — a directory's mtime changes on every child create/delete/rename, so
replicating it would be pure churn (and would echo against the peer's own
writes).

### Cross-platform local mutations

| Concern | Implementation |
| --- | --- |
| lossy permission host | `update_file` (`hsync_client/sync.py::update_file`) compares only the owner-write bit when the local host is lossy (`hsync_common/permissions.py::local_permissions_are_lossy`) or the peer advertised `readonly_permissions` (`CONFIG["REMOTE_READONLY_PERMISSIONS"]`, `hsync_client/config.py::HsyncConfig`), so a POSIX `600` and a Windows canonical `644` never re-apply each other |
| case-insensitive destination | `_drop_case_collisions` (`hsync_client/sync.py::_drop_case_collisions`) runs before the download phase and folds names by NFC on every filesystem (and by case when `is_case_insensitive` (`hsync_client/utils/paths.py::is_case_insensitive`, a probe of the volume) reports that it folds): the winner is `_collision_winner` (`hsync_client/sync.py::_collision_winner`), computed over the **union** of both listings (NFC form first, then case-folded order) so every peer agrees. With a single remote spelling the local file is renamed to it by `_align_case_spelling` (`hsync_client/sync.py::_align_case_spelling`) when only the case differs (the same file there). Real twins (two remote spellings on a folding filesystem) are left untouched — no rename, overwrite or delete — and reported with the standing `case-conflict` warning (`emit_warning`, cleared by a clean cycle). On a case-sensitive filesystem the spellings are distinct files and only the NFC twins converge (the NFC spelling kept) |
| case-only rename | `_apply_local_rename` (`hsync_client/sync.py::_apply_local_rename`) resolves both pair paths against `LOCAL_BUCKET` first (a local vacated path is absolute, a remote-derived one is relative), then a case-only pair goes through `_replace_case_only` (`hsync_client/sync.py::_replace_case_only`), the marker-based two-step move shared with `_align_case_spelling` and built on `replace_with_retry` (`hsync_client/utils/fs_ops.py::replace_with_retry`): it survives a transient Windows lock and a case-insensitive self-replace, and never addresses the process CWD |
| long paths | `absolute_path_length_ok` (`hsync_client/utils/paths.py::absolute_path_length_ok`) guards downloads and directory creation (`sync.py::update_file`), `local_path_length_ok` (`hsync_client/utils/paths.py::local_path_length_ok`) guards uploads (`hsync_client/transfer.py::upload_file`); an over-limit path is skipped with a warning |
| symlink privilege | `create_symlink_or_skip` (`hsync_client/utils/fs_ops.py::create_symlink_or_skip`) creates a link where the platform allows it and otherwise skips it with one warning |
| read-only cleanup | `clear_read_only` (`hsync_client/utils/fs_ops.py::clear_read_only`) and `remove_with_retry` (`hsync_client/utils/fs_ops.py::remove_with_retry`) clear the Read-only attribute before an overwrite or delete that would otherwise raise `PermissionError` |


The local vclock is resolved **purely** (no store mutation) via
`sync_state.local_version_for_compare` (ticks the stored clock by this node's
cid when the content differs from the recorded base). Persistence happens only
after a successful sync (`merge_and_record` on `in_sync`, `_record_synced_base`
on transfer). `get_sync_actions(persist_state=False)` skips the
`merge_and_record` step so a dry-run/preview never mutates the state DB.

**Every mint is seeded from the path's deletion marker**
(`hsync_client/sync_state.py::_mint_clock`, reading
`hsync_client/tombstones.py::marker_vclock`): a path re-created after a deletion
has no stored version but keeps the marker, and minting from an empty clock
would make the fresh version a causal *ancestor* of the marker — so any peer
still holding the marker proves the re-creation stale and issues `delete_remote`
(a re-created file disappearing on both peers). Seeding from the marker keeps
the re-creation causally after the deletion, which is exactly the ADR-0003
delete-vs-recreate rule. The broadcaster must therefore clear its own marker
**after** the mint (the version is resolved inside the broadcast), never before.

With **no history at all** (no version row *and* no marker: a file that vanished
outside the watcher, e.g. an unmounted volume, then came back) the mint reserves
a value from the installation-wide counter
(`hsync_common.models.version_store.SyncStateStore.next_clock_counter`, SQLite
`counters` table) instead of restarting at 1. A counter this node already
published for the path is thus never re-minted, so a peer's surviving marker
cannot dominate the fresh version — the node-scope anti-aliasing invariant
(ADR-0022 §6); every persisted clock raises the floor.

Preview (`hsync_client/preview.py::_run_preview`) and sync (`sync.py`) report failures through
the UI-event channel: an `AuthenticationError` is emitted as
`UiEventName.auth_error` (so the desktop prompts for the shared password), while
any other failure stays a generic `UiEventName.error`.

The preview also reports the two plan facts a confirmation cannot derive:
`UiEventName.preview_skipped` (`reason="deletion_policy"`, `count`, `size`) when
the configured policy drops the planned deletions, and
`UiEventName.preview_warning` (`reason="mass_delete_guard"`, `deletes`, `local`)
when the plan trips the guard that `sync()` applies to unconfirmed deletions
(`hsync_client/sync.py::_mass_deletion_blocked`, called with the same partition). A front-end
never infers either from the absence of a `to_delete` row (ADR 0043). Renames are
reported exactly as the cycle will apply them, in both directions, because the
pairing is the shared `hsync_client/sync.py::split_rename_pairs`; tombstone-backed
`delete_remote` rows are listed as `to_delete` too, since the run performs them
(the keep policy and the mass-deletion guard still never see them).

The plan's text log mirrors those events: one INFO line per pending action and a
closing one-line summary, while a file already in sync is DEBUG detail (`-v`) and
built lazily — it is the steady-state majority, so one INFO line per such file
would drown the plan. The `file_status` event is emitted at every level: the row
a front-end renders comes from it, never from the text log.

An empty directory is synchronised as its internal `.hsynckeep` sentinel, which
stays out of the plan (never user content). The directory itself is user
content, so `hsync_client/empty_dirs.py::empty_dir_states` derives its own verdict from the
sentinel identity the peer’s listing holds and it is emitted through the
`UiEventName.dir_status` event (`state` `synced` / `to_upload` / `to_download`,
`path` the directory): it is what settles the folder row of a directory that is
in sync on every device, which no transfer ever names. The marker only *suggests*
emptiness — a copy creates the directory before its files — so the verdict is
emitted only for a directory that is empty on both sides, from the listings and
from the local tree on disk (`dir_has_syncable_entry`: a subdirectory is content),
and the bucket root has no row. **Both roles must keep a
sentinel and must report the verdict when they materialise a directory**: on the
serving side `hsync_client/p2p_server.py::P2PEndpointMixin._handle_create_dir`
creates it with the directory (the local pass
`hsync_client/master_maintenance.py::local_reconcile` would only reach it at the
next resync interval, leaving the folder pending until then), and the slave's request path
(`hsync_client/p2p_websocket.py::P2PSlaveFileEventHandler._create_dir_on_master`)
does the same locally and announces it in the inventory immediately — the peers'
verdict matches that identity, and the watcher never uploads the sentinel, so
without the announcement it would only reach the master at the next full sync
cycle (minutes later), leaving the folder "to upload" in the meantime. The
converged no-op branch of the inbound apply
(`hsync_client/event_dispatch.py::_apply_add_or_modify`) reports it too: the peer
announced a directory this node already holds. The markers are kept honest the
same way: the watchers drop a parent's marker when an entry appears
(`sync.prune_parent_sentinel`) and `sync.ensure_hsynckeep_files` reconciles both
directions on each cycle, so a marker always means "empty here".

### Warning channel (`hsync_client/events.py::emit_warning`)

A warning is a condition the engine keeps running through — a watcher that
degraded to polling because inotify/descriptor limits ran out, a rendezvous that
could not be reached while rendezvous retried. The engine already logs each
occurrence (`[WATCHER FALLBACK]`, `[FD EXHAUSTED]`, the rendezvous line); the
structured counterpart is `emit_warning` (`hsync_client/events.py::emit_warning`), which
publishes `UiEventName.warning` with `message` and a stable `source` identifier
(`watcher`, `rendezvous`). It is **never** an `error`: a consumer must not report a
failure, and the desktop surfaces it as a warning banner/notification.

The emitter deduplicates: at most one event per `(source, message)` per
`hsync_client/events.py::_WARNING_DEDUP_WINDOW_S` (10 min, bounded map, `reset_warning_dedup`
for a new run). A flapping condition must not become a notification storm — that
would be worse than the silence it replaces. `reason="transient"` marks a
condition that heals itself, which a front-end shows as an ephemeral notice and
never as a persistent problem. `needed`/`limit` carry the measured size of a
bounded resource when the caller knows it (inotify watches, open descriptors), so
the consumer can localize "needs N, limit M" itself instead of receiving English
prose; they are payload only and never part of the dedup key.

Sources wired today (`emit_warning` call sites):

| `source` | Condition | `reason` | Level |
| --- | --- | --- | --- |
| `watcher` | the file watcher degraded to `PollingObserver` (`watcher.py`, startup downgrade and runtime swap) | `polling_fallback` / the `WatcherLimit` value | persistent |
| `watcher` | the shared folder is at or past the inotify watch limit, or the tree cannot fit it at all (`hsync_client/utils/resources.py::warn_if_inotify_watch_limit_low`, carries `needed`/`limit`) | `inotify_watches` | persistent |
| `watcher` | the process is close to its soft `RLIMIT_NOFILE` (`hsync_client/utils/resources.py::warn_if_open_fds_high`, carries `needed`/`limit`) | `fd_exhaustion` | persistent |
| `rendezvous` | the rendezvous is unreachable in the lease loop (`p2p_rendezvous_rdv.py`) | `unreachable` | persistent |
| `sync` | a cycle outlived the resync interval, so the safety net recovers nothing (`hsync_client/sync.py::periodic_resync`) | `safety_net_stalled` | persistent |
| `path` | the shared folder is not accessible at runtime — unmounted, renamed (`sync.py`) | `missing` | persistent |
| `storage` | free space below `MIN_FREE_DISK_SPACE` (`hsync_client/sync.py::_warn_disk_reserve`, once per cycle) | `disk_reserve` | persistent |
| `scan` | files that exist but cannot be read, aggregated per scan batch (`hsync_client/sync.py::_warn_unreadable_files`) | `transient` | transient |
| `events` | real-time events dropped by a full queue (`hsync_client/event_queue.py::EventQueue._drop_event`) | `transient` | transient |
| `upload` | a file never stabilised, so its upload was skipped (`hsync_client/transfer.py::_reschedule_upload`) | `transient` | transient |

A file skipped for insufficient space is *not* a warning: it is a terminal
`transfer_failed` (`hsync_client/transfer.py::_has_download_space`), because that file will
not arrive. A refused p2p master without HTTPS/fingerprint is a
`security_rejected` (`p2p_handler.py`), not a warning: it is a security decision.

A persistent condition also has a **retraction**: `emit_warning_cleared`
(`hsync_client/events.py::emit_warning_cleared`) publishes `UiEventName.warning_cleared` with
the same `source`, so a front-end drops the entry instead of reporting a problem
that is gone. Only the transition is published — the emitter tracks the sources
currently standing and drops a retraction that was never raised, so a consumer
never has to guard against one. Wired today: the watcher restore
(`hsync_client/watcher.py::_try_upgrade`, the counterpart of the polling downgrade), a
rendezvous lease succeeding again (`p2p_rendezvous_rdv.py`, which also covers a
`token_required`/`untrusted` refusal because it fires only on a successful
lease), and the p2p election giving the group a primary again
(`p2p_handler.py`, the counterpart of `no_master`). The relay follows the same
rule from both edges: a tunnel that pairs retracts it
(`hsync_client/p2p_master_connect.py::_relay_master_endpoint`, where the hint is already discarded),
and so does the master answering on a direct candidate again (the same function's
caller, where the premise — "unreachable directly" — is gone). No probe of its
own is needed: the relay attempt *is* the probe, and the rendezvous loop already
re-enters it under `RELAY_RETRY_BACKOFF_S`. The other two persistent sources
retract where their condition is re-checked: the disk reserve
(`hsync_client/sync.py::_warn_disk_reserve`, on the cycle that finds the space again, and when
the reserve is disabled) and the stalled safety net (`hsync_client/sync.py::periodic_resync`,
on a cycle that completes or is still within its interval). `no_master` is the
one bespoke condition: it emits its own event, so its producer marks the source
standing (`hsync_client/events.py::note_condition_standing`) for the retraction to be
publishable. `path` needs none — the desktop stops the run on the missing folder,
and the run boundary clears the registry.

In-flight transfers emit throttled `UiEventName.progress` events
(`hsync_client/progress.py::ProgressReporter`, coalesced to at most one per 0.25 s plus a
final update at completion) from **every** data mover, in both transports:

- the full-file download loops
  (`hsync_client/transfer.py::_download_from_source_attempt`), the delta download payload
  stream (`hsync_client/delta_transfer.py::download_file_delta`, measured against the
  peer-declared literal size) and the upload streams — the standard/compressed
  body (`hsync_client/transfer.py::_build_multipart_streaming`, throttled via
  `hsync_client/utils/throttle.py::get_throttle_delay`) and the **delta-apply**
  payload (`hsync_client/delta_transfer.py::upload_file_delta`);
- the P2P server: serving a full file (`hsync_client/p2p_server.py::_write_served_chunk`,
  against the file size — the compressed branch counts the source bytes it has
  read, the same scale the receiver measures), serving a parked delta payload
  (`hsync_client/p2p_delta.py::handle_delta_data`) and receiving a peer's upload or
  delta-apply (`hsync_client/progress.py::ProgressWriter`), the latter against the
  `payload_size` the sender declares in the delta metadata.

`op` is the *local* direction: bytes that arrived are a `download` (a received
file has no local row yet, so the desktop needs the direction to create one),
bytes that left are an `upload`. A master serving a peer therefore reports
`upload`, and a master receiving a peer's push reports `download`.

Every committed transfer then ends with exactly one terminal
`UiEventName.transfer` carrying the **file** size
(`hsync_client/progress.py::emit_completed_transfer`): the desktop closes the row and counts
the file and its bytes only from that event, so a progress stream without it
would leave the row open. Engine sentinels (`.hsynckeep`) are skipped at the
source (`hsync_client/progress.py::progress_reporter`).

An **aborted** transfer ends with exactly one `UiEventName.transfer_failed`
instead (`hsync_client/progress.py::emit_failed_transfer`, `hsync_client/transfer.py::_emit_transfer_failed`).
Every path that started moving bytes and then gave up must publish a terminal
event: the retry-exhausted upload/download, a local file that disappears or
becomes unreadable mid-upload (`hsync_client/transfer.py::_upload_file_attempt`), and the
serving-side aborts in `p2p_server.py` (peer gone, file changed mid-serve,
socket error). A **committed upload publishes it on every path that ends it** —
201 (created), 200 (same content, permissions updated), the delta upload
(`hsync_client/transfer.py::_upload_file_attempt`), the preflight "already present on server"
(`status == "complete"`), and the legacy 409 `File already present`
(`hsync_client/transfer.py::_handle_upload_conflict_response`) — because a row ends only on a
terminal event. The no-op paths matter under a relay: a connection that drops
after the master committed makes the retry land on one of them, so without the
event the Desktop row would sit in flight forever. Every terminal upload event
goes through `hsync_client/progress.py::emit_completed_transfer`, not a bare `emit_event`, so
it also clears the path's delivery mark (`hsync_client/progress.py::forget_delivery_progress`)
and its next upload reports progress again.

**The merge base after a committed upload mirrors the peer's clock.** The `201`
body carries `version` (`vclock` + `corrected_mtime`) — the clock the server or
the P2P master recorded — and `hsync_client/transfer.py::_record_201_upload`
stores it as the base instead of the local clock. A base that carries only the
local clock makes a later deletion marker *concurrent* with the peer's version,
so the deletion cannot prove itself and the file is downloaded again
(`sync.py::_tombstone_clock_dominates`); the P2P master must therefore answer
with the same `version` field as the FastAPI server
(`hsync_client/p2p_server.py::_handle_upload`).

**The sender always reports its own counter; the receiver's echo upgrades it.**
Every data mover above owns a local `ProgressReporter`, so a row leaves its
planned status on the first chunk even when no echo exists — the control
WebSocket is established only *after* a peer's initial sync (so a first-cycle
upload has none), a reconnect or a relay pause drops it, and a delta-apply has no
echo at all. The echo is an accuracy upgrade, never a dependency:

- a peer's **upload** is echoed by the master — the bytes it stored, unicast as
  a ``file_progress`` frame on that peer's session
  (``hsync_client/p2p_server.py::P2PServer._upload_progress_echo``, wired to
  ``hsync_client/p2p_websocket.py::P2PWebSocketServer.send_to_sync`` by the serving role) —
  and the uploading slave turns it into a local ``progress`` sample
  (``hsync_client/p2p_websocket.py::_apply_master_progress``);
- a master's **serve** is echoed by the receiving slave — the bytes it stored,
  sent up its session (``hsync_client/transfer.py::_download_delivery_echo`` →
  ``hsync_client/p2p_inventory_publisher.py::P2PInventoryPublisher.report_received``; only a
  canonical-master download echoes, a seeder-served one has nothing the master
  serves) — and the serving master turns it into a local ``progress`` sample
  (``hsync_client/p2p_websocket.py::_apply_slave_progress``), but only for the serve
  *that peer* requested: the registry is keyed by ``(rel, cid)``
  (``hsync_client/progress.py::note_serving`` / ``mark_delivery_if_serving`` /
  ``stop_serving``), so a concurrent serve of the same file, another peer's frame,
  or a stale one cannot drive the row.

While an echo keeps arriving, the sender marks the path and its own counter
stands down (``hsync_client/progress.py::note_delivery_progress`` /
``hsync_client/progress.py::delivery_progress_active``), so the row shows the
receiver's scale. The mark **expires** after
``hsync_client/progress.py::DELIVERY_HOLD_SECONDS`` unless refreshed: an echo
that stops hands the row back to the local counter instead of freezing it, and a
resumed echo takes it over again. A serve owns its mark until the last serve of
the path ends (the terminal event's
``hsync_client/progress.py::forget_delivery_progress`` defers while one is in
flight, and ``stop_serving`` clears it). The scales each counter reports:
identity transfers use the file size on both ends; a compressed upload/serve
reports the wire (zstd) size until the echo replaces it with the file size; a
delta upload/serve and the delta-apply receiver report the literal payload
(``payload_size``). A central server publishes no echoes, so there the local
counter is the signal in both directions.

The upload request itself is bounded by an **inactivity window** derived from
the body size (`hsync_client/utils/http.py::upload_timeout` →
`hsync_client/utils/http.py::upload_stall_timeout`), not a total budget and not a fixed
number: the socket timer resets on every byte, so a slow link uploads to
completion, while the window is what the body takes at
`hsync_client/constants.py::MIN_BANDWIDTH_BPS` plus `hsync_client/constants.py::UPLOAD_STALL_TIMEOUT_S`,
capped by `hsync_client/constants.py::UPLOAD_STALL_TIMEOUT_MAX_S` — the same policy family as
the WebSocket drain budget (`hsync_client/p2p_websocket.py::wait_pending`). A peer that stops
accepting — or a relay that stops forwarding the body — fails the request after
that silence and hands it to the retry policy, instead of leaving the transfer,
and its Desktop row, in flight forever.

`progress` samples travel on a non-blocking, lock-free path
(`hsync_client/events.py::EventEmitter.emit_progress`: one `os.write` on a duplicated
non-blocking fd, atomic up to `PIPE_BUF`, sample dropped on `EAGAIN`), so a
stalled consumer can never block the thread moving the bytes — a serving master
holds up to `hsync_client/p2p_server.py::P2P_SERVER_MAX_THREADS` transfers in flight, and a
blocking write under the emitter lock would stall the whole data plane.
Structured events keep the lossless blocking path. The delta **upload** streams
its literal payload from disk through `_build_multipart_streaming` like the
full-upload bodies and reports the payload's own progress
(`hsync_client/delta_transfer.py::upload_file_delta`): the delta-apply endpoint
has no delivery echo, and the receiving side counts the same literal bytes
against the `payload_size` it declares, so both rows share one scale.

Bandwidth caps (`MAX_BANDWIDTH_UPLOAD`/`MAX_BANDWIDTH_DOWNLOAD`) are applied by
`get_throttle_delay` (`hsync_client/utils/throttle.py::get_throttle_delay`) from
`_build_multipart_streaming`/`_CountingReader` through `get_throttle_delay`, plus
`p2p_server._throttle_upload`. It
paces every chunk on a per-direction timeline, so the sustained rate is the cap
from the first byte (an idle period grants no burst) and the budget is shared by
all transfers running in that direction instead of one limit each.

Completed transfers emit `UiEventName.transfer` (`op="download"`/`"upload"` with
`size`), which the desktop renders as the session Sent/Received files and bytes.
The P2P serving side (`p2p_server.py`, `_handle_download`) emits `op="upload"`
for a completed full-file serve (identity or zstd body), so the master's Sent
counter reflects the files it sends to peers; range/resume responses are partial
and are not counted.

Status (`UiEventName.status`) reports the **link**, not the sync activity, and is
published through `hsync_client/events.py::set_link_status`, which drops a repeat
of the current state (consumers act on `connected` — the desktop starts a preview
— so a per-cycle repetition would restart it on every cycle). Remote mode: a
successful REST round publishes `connected` as soon as the cycle has fetched both
listings (`hsync_client/sync.py::sync`), so the initial sync — whose event channel connects
*afterwards* (`hsync_client/remote_websocket.py::remote_connect`) — and the re-sync after a
drop show `connected` before the channel attaches and never report
"waiting"/"connecting" while transferring; `waiting`
is published when the event channel closes (`hsync_client/remote_websocket.py::remote_events`)
and `connected` when it (re)connects. p2p mode keeps its peer-based state:
`connecting` on connection teardown, `connected` once the slave link is ready
(`hsync_client/p2p_websocket.py::p2p_websocket_client`) and, for a serving master, `connected`
only when at least one slave is linked — a lone master is `waiting`
(`hsync_client/p2p_master_channel.py::_p2p_status`, kept in sync by the WS client-count callback), so
the desktop status bar tracks the real p2p link.

`no_peers` (`UiEventName.no_peers`, `hsync_client/p2p_handler.py::NO_PEERS_MESSAGE`) is emitted
when a p2p one-shot aborts because no peer was discovered (`ExitCode.P2P_NO_PEER`)
so a GUI can say "no devices to send to" instead of inferring from the exit code.
The generic `error` event carries `reason="connection"` for a connection-level
failure (`NetworkError`, not `ServerError`) in preview/sync, so a GUI can name the
cause ("could not reach the server"); `auth_error` stays separate. A missing
bucket is its own case: `hsync_client/sync.py::get_files_remote` raises
`hsync_client/exceptions.py::BucketMissingError` (a `ServerError` subclass, error
code `HSYNC-C2005`) on the 404 of the first listing — the server answers 404 both
for a missing bucket and for one the account cannot reach, and the listing comes
before any upload, so the bucket is never created implicitly. The retry decorator
excludes it (`hsync_client/retry.py::retry_on_network_error`), and
`hsync_client/sync.py::_report_sync_failure` publishes it as
`reason="share_missing"` so a front-end can localize the remedy. The console
line for a failed comparison is deduplicated
(`hsync_client/preview.py::_log_preview_failure`): the comparison is retried until the link is
back, so only the first failure of an episode is an `ERROR` and the repeats stay
at `DEBUG` until a comparison answers (`hsync_client/preview.py::_note_preview_success`).

`folder_size` (`UiEventName.folder_size`, `hsync_client/sync.py::emit_folder_size`) is emitted
after a full-share sync/preview fetches both listings: `local_bytes` is the sum of
the local regular files and `total_bytes` is the sync-set union (remote/master
listing sizes plus local-only files pending upload). For a path present on both
sides the remote size wins, so the total is an approximate indicator on size
conflicts. Symlinks and `.hsynckeep` sentinels are excluded. Scoped runs
(`FILTER_PATH` set) skip it, so a subfolder total never replaces the full-share
values; identical pairs are deduplicated (`hsync_client/sync.py::_last_folder_size`).

No node is authoritative: the server and the elected p2p master are transport
hubs. Upload arbitration is the shared decision in
`hsync-common/hsync_common/models/arbitration.py::decide_arbitration` (bound client-side in
`hsync_client/arbitration.py` and server-side in `hsync-server/hsync_server/arbitration.py`);
the tie-break is deterministic by highest
SHA-256 so every node converges without a central authority.

## delta_transfer.py — rsync-style block sync

Delta transfer reduces bandwidth for large files with small changes by transferring
only changed blocks. Integrated transparently into `transfer.py` upload/download paths.

| Symbol | Line | Role |
| ------ | ---- | ---- |
| `upload_file_delta` | `hsync_client/delta_transfer.py::upload_file_delta` | GET signatures → rolling match → POST apply; the literal payload streams from disk and reports its own `progress` (wire total = `payload_size`, sent with the metadata); fallback to full upload on failure |
| `download_file_delta` | `hsync_client/delta_transfer.py::download_file_delta` | POST signatures → GET data → rebuild; fallback to full download on failure |
| `_peer_supports_delta` | `hsync_client/delta_transfer.py::_peer_supports_delta` | gate: size threshold, base hash exists, capability check, direction logic |

**Delta duration logging**: the `[DELTA ↑]`/`[DELTA ↓]` success logs include
the wall-clock duration via `format_duration(..., subsecond=True)` — e.g.
`[DELTA ↑] "/path" 512 KB literal (saved 1.0 MB) in 120ms`.

Delta transfer is **enabled by default** (`HSYNC_DELTA_ENABLED=true`). Size thresholds:
≥ 256 KB server mode, ≥ 1 MB p2p mode (configurable via `HSYNC_DELTA_MIN_FILE_SIZE`
and `HSYNC_DELTA_MIN_FILE_SIZE_P2P`). Falls back to full transfer on any failure
(network error, hash mismatch, peer doesn't support delta).

**TOCTOU protection**: After the rolling scan, the client re-checks mtime+size. For
files smaller than 10 MB (`DELTA_TOCTOU_REHASH_THRESHOLD`), it also does a full SHA-256
re-hash to catch content changes that mtime+size alone miss (e.g., rapid edits within
the same second). If the file changed during the scan, the delta is aborted and the
caller falls back to a full transfer.

## transfer.py — file I/O over HTTP(S)

| Symbol | Line | Role |
| ------ | ---- | ---- |
| `download_file` / `_download_file_attempt` | `transfer.py` | per-path lock + retry wrapper around the frozen source order: master delta, ranked exact-hash peer full downloads, canonical master full fallback. Peer failures advance immediately; only final master transient errors reach retry. Every source uses an explicit certificate fingerprint/session, a completed body must match listing size + SHA-256, and peer success adds `source_cid` to the transfer event |
| `_download_from_source_attempt` | `transfer.py` | shared peer/master streaming implementation; an 80-line orchestrator over named phases: `_prepare_download_target` (`_DownloadTarget`: destination, `.part` path, `existed_at_start` + marker snapshot), pre-flight shortcuts (`_already_up_to_date` (mtime shortcut + hash proof), `_try_delta_download`, `_resolve_resume_offset`, `_has_download_space`, the `MAX_INBOUND_SIZE` gate), `_open_download_stream` (`_OpenedDownload`: `_build_download_request` + GET + `_accept_download_response` status/`Content-Range`), and `_stream_download_body` (in-flight `.part` registration, `_validate_download_headers` (`_DownloadPlan`), the body stream, digest verify, pre-commit re-validation, `_finalize_download`, `finally` cleanup). `_peer_only_failure` is the single two-channel branch: a defect raises `_PeerSourceFailure` on a seeder and is logged/swallowed on the master. A valid interrupted prefix survives across sources; `206` requires the exact start/total `Content-Range`; range requests force `identity`; fresh peers may negotiate zstd. `Content-Length` is checked against wire bytes while decoded bytes are checked against listing size. Malformed range/total/source hash or completed hash mismatch deletes `.part`; a resumed master hash mismatch retries that master once from byte zero. The destination is **pre-commit re-validated**: `existed_at_start` + `deletion_marker_snapshot` captured before the body, re-checked with `tombstones.destination_mutation_since` right before `replace` — a destination deleted, renamed away or recreated while the body streamed is never resurrected or clobbered (the `.part` is discarded so the next cycle re-plans) |
| download read chunk | `adaptive_chunk_size` (hsync-common) | tier chosen from the listing size (`CHUNK_SIZE_SMALL/MEDIUM/LARGE`). The sub-1MB tier is 256 KB so a typical burst file is read in **one** iteration: each iteration pays a frame read, the throttle wrapper, one `hash.update` and a write, which at an 8 KB tier would make a 200 KB file pay 26 iterations. A/B on the HTTPS apply path with incompressible payloads: 5.5 ms CPU/file at 8 KB vs 4.3 ms at 256 KB; above ~1 MB the tier is neutral, so it only bounds buffering (`CHUNK_SIZE_LARGE × MAX_CONCURRENT_TRANSFERS`). The end-to-end burst probe could not resolve the saving (the LAN apply path spends ~15 ms CPU/file for reasons still unattributed) |
| `upload_file` / `_upload_file_attempt` | `hsync_client/transfer.py::upload_file` / `hsync_client/transfer.py::_upload_file_attempt` | retry wrapper + one attempt; resumable via `.part` + offset, but the resumable-upload status probe is skipped below `UPLOAD_STATUS_PREFLIGHT_MIN_SIZE` (1 MiB) for non-permission uploads — a fresh transfer is cheaper than the extra round trip, a stale server-side partial is discarded by the offset=0 POST and an already-complete file is caught by the 409 dedup, while resume is kept for large files; delta upload attempted first via `delta_transfer.upload_delta`. The compressed branch **stream-compresses to a temp file** (`_compress_to_temp_file` → `hsync_common.compress_file_to_file`) and streams it as a regular file part: neither the source nor the zstd frame is ever fully resident in RAM. A `202` partial on the standard branch is a **retryable, resumable outcome**: `_upload_file_attempt` raises `ServerError` so the wrapper re-probes `_get_upload_status` and resumes, and the terminal `transfer_failed` is published once the retries are exhausted (the Desktop row never stays frozen). A resumed upload **anchors** its first progress sample at the resuming offset before the first chunk (`hsync_client/progress.py::ProgressReporter.update`), so the Desktop's short rate window never reads the jump as an instantaneous burst. Both branches own a local reporter in p2p too (the wire size for the compressed one): the master's delivery echo only supersedes it while its frames keep arriving, and a 401/403 answer closes the in-flight row with `transfer_failed` |
| `_get_upload_status` | `hsync_client/transfer.py::_get_upload_status` | query server for resume offset; not called for small non-permission uploads (see `upload_file`) |
| `delete_file_remote` / `rename_file_remote` / `wire_relpath` | `hsync_client/transfer.py::delete_file_remote` / `hsync_client/transfer.py::rename_file_remote` / `hsync_client/transfer.py::wire_relpath` | the two outbound mutations of the reconcile. `wire_relpath` normalises a `File` (remote listing or local scan) to the bucket-relative path a peer may touch. `delete_file_remote` speaks each transport's DELETE contract (server form fields, p2p query params). `rename_file_remote` sends the single shared rename contract (`PATCH …/files?src&dst&expected_sha256&mtime&permissions`) and returns the decoded `{file, version}` payload, or `None` on 404/405/409 so the caller falls back to delete + upload; any other non-200 is a `ServerError` |
| `is_file_stable` / `_file_stats` / `_file_already_settled` / `_wait_for_stable_file` | `transfer.py` | size+mtime stability gate: `_file_stats` is the single `(size, mtime)` probe (an unreadable/deleted file counts as stable so the caller's `open` reports it); `from_closed` → 0.3s re-check; conservative path skips the 5s poll when mtime is already older than `STABILITY_DELAY` (reconcile / atomic rename); otherwise poll until `MAX_WAIT_TIMEOUT` **seconds elapse on a monotonic deadline** (each probe costs `STABILITY_DELAY`, so the budget is not an iteration count) |
| `_reschedule_upload` | `hsync_client/transfer.py::_reschedule_upload` | §15: defer torn-file uploads (bounded) |
| `_build_multipart_streaming` / `_SizedStreamingBody` | `hsync_client/transfer.py::_build_multipart_streaming` / `hsync_client/transfer.py::_build_multipart_streaming` | streaming multipart |
| `_CountingReader` | `hsync_client/transfer.py::_CountingReader` | counts and throttles the compressed download stream; upload pacing lives in `_build_multipart_streaming` via `get_throttle_delay` |
| `_record_synced_base` | `hsync_client/transfer.py::_record_synced_base` | persist merge base after success (sync_state); resolves relative action paths to absolute before recording (a raw relative path is a silent no-op that degrades every later cycle to the mtime heuristic); accepts the merged `vclock` to record (convergence invariant, ADR-0022 §5). **Durability**: for real-time transfers (watcher uploads / inbound event downloads, detected via `is_sync_cycle_active()` being False) the merge base is flushed to the state DB immediately, so a process kill cannot lose it and resurrect a file deleted while offline; during a full reconcile cycle the record stays in memory and is flushed once by the single end-of-cycle `sync_state.flush()` (batch, avoids per-file rewrites of the whole version map) |
| `_handle_upload_conflict_response` | `transfer.py` | handle 409 upload responses: `superseded`/`conflict_lost` → download needed (next cycle); `409 File already present` → record base as in-sync |
| `resolve_upload_version_fields` (`hsync_client/sync_state.py::resolve_upload_version_fields`) / `_resolve_local_version_pair` (`hsync_client/transfer.py::_resolve_local_version_pair`) | `transfer.py` | resolve the effective local `vclock`/`version_id` for the upload form and merge-base recording. Both the full-upload and the delta channel call the `sync_state` SSOT directly; `_resolve_local_version_pair` resolves `(vclock, corrected_mtime)` once for the merge-base record instead of twice |
| `_emit_transfer_failed` | `hsync_client/transfer.py::_emit_transfer_failed` | emit `transfer_failed` UI event on exhaustion |
| `_local_dest_path` | `hsync_client/transfer.py::_local_dest_path` | confine remote path to `LOCAL_BUCKET` via `resolve_within` (returns `None` on unsafe input) |
| `open_partial_no_follow` | `hsync_client/utils/paths.py::open_partial_no_follow` | `.part` writes with `O_NOFOLLOW` where supported (anti-TOCTOU) |
| `register_inflight_partial` / `unregister_inflight_partial` / `is_inflight_partial` | `hsync_client/utils/paths.py::register_inflight_partial` | lock-guarded set of artifacts a live transfer is writing (`<final>.part`, `<final>.delta.part`, `<final>.delta.part.lit`); the read side is `sync._cleanup_partial_files`, so the per-cycle leftover sweep never deletes an in-flight stream. **Every writer registers**: the serving role's local pass runs the same sweep (`hsync_client/master_maintenance.py::local_reconcile`), so the master's inbound-upload `.part` announces itself in `hsync_client/p2p_server.py::P2PEndpointMixin._open_upload_destination` and is released by `P2PEndpointMixin._release_inflight_partial` in the request's `finally` (which also frees the artifact a resumable `202` keeps, and the path lock is still held at that point), and the delta rebuild does the same around `hsync_client/p2p_delta.py::handle_delta_apply`. A writer that skips the registration loses its stream to the next sweep |
| escaping-symlink upload guard | `upload_file` `transfer.py` | refuses (before any hashing/read) a symlink whose target escapes `LOCAL_BUCKET` via `is_safe_symlink_target` (realtime watch/LAN path; the reconcile routes links structurally instead — see symlink replication below). Emits `security_rejected` |
| `upload_symlink` / `download_symlink` / `materialize_symlink_local` | `transfer.py` (symlink section) | **Structural replication**: `upload_symlink` POSTs `(path, target)` to `/symlinks` (central server AND p2p master — same surface, transport-agnostic); an ABSOLUTE local target is relativized against the link's parent via `hsync_common.wire_symlink_target` (rsync `munge` semantics: the sender's absolute paths must never reach peers; escaping targets → security_rejected). `download_symlink` → `materialize_symlink_local` recreates the LINK locally (confined `resolve_within(..., resolve_final=False)`, target validated `is_safe_symlink_target`), replacing an existing file/link but refusing a non-empty directory. `upload_file` is never used for links in the reconcile path |

**Full-length filenames (transfer artifacts)**: every sibling artifact a transfer
writes — the download `.part`, the delta `.delta.part` and its parked `.lit`
payload — is named by `transfer_sidecar`
(`hsync-common/hsync_common/transfer_paths.py::transfer_sidecar`). A filename at
the 255-byte component limit therefore stays downloadable: the artifact becomes
`.<digest><suffix>.part.part` in the same directory (internal, so the scan and
the leftover sweep ignore it) instead of `<final><suffix>`, which the filesystem
refuses with `ENAMETOOLONG`. The download gate measures those bounded names
(`hsync_client/transfer.py::download_file`), so a legal name is never skipped for
an artifact it no longer carries, and `_cleanup_partial_files` recognises both
shapes through `is_partial_file`.

One artifact keeps the readable shape on purpose: the case-only rename marker
(`hsync_client/sync.py::_RENAME_TEMP_SUFFIX`) must be reversible by the startup
sweep, so a name whose marker would exceed the component limit is skipped with a
warning (the stored spelling keeps its current form) instead of gaining a digest
the sweep could not invert.

After `_wait_for_stable_file` succeeds, `upload_file` snapshots
`(size, st_mtime_ns)` before the wait and compares it after. If both match and
the `File` already carries a digest (watcher / reconcile scan), that digest is
reused. Otherwise it rehashes with `compute_sha256` — `File.get`'s cache is
keyed on `int(mtime)+size` and would miss a same-second same-size rewrite.

**Transfer duration logging**: every `[DOWNLOAD]`/`[UPLOAD]` success log
includes the per-attempt wall-clock duration via
`format_duration(monotonic() - t0, subsecond=True)` — e.g.
`[DOWNLOAD] "/path" 1.5 MB in 320ms`. The `t0` is captured at the start of
`_download_file_attempt` / `_upload_file_attempt` (covers the delta-fallback
path too: a failed delta attempt's time is included in the full-transfer
duration).

Compressed downloads stream through `decompress_stream` with a hard output cap
(anti decompression-bomb, `hsync_client/transfer.py::_upload_file_attempt`); the payload is never fully
buffered in memory. The cap is `min(declared size, MAX_INBOUND_SIZE)`
(`utils.inbound_size_cap` — the single implementation shared with LAN-master
received uploads): the declared size alone is not a
safe bound because a hostile server/master can declare an arbitrary size and
expand a bomb up to it on disk before the SHA-256 check discards the content.
The same cap also bounds uncompressed bodies, so an over-cap download (hostile
or simply larger than the configured maximum) is aborted and the `.part`
dropped. `MAX_INBOUND_SIZE` defaults to 10 GB (`--max-inbound-size`,
mirroring the server's `max_upload_size`; `0` = declared size only). The
declared-size guard is a *separate* check with a distinct message: if the
streamed body exceeds the size the remote listing declared (`file.size`
printed as the number), the remote copy changed while it was being transferred
— never read that number as the configured cap. That condition raises
`DeclaredSizeMismatchError` (under `PermanentDownloadError`, so the retry
policy never retries it in the same instant), and `sync._record_permanent_download_failure`
treats it as a **deferral, not a permanent skip**: the path is *not* written
into the per-cycle skip-set, so the peer's next `modified` event re-queues the
download immediately once the writer stabilises — no wait for the next resync
cycle. Every other permanent failure (e.g. the absolute cap) keeps the
skip-set behaviour. Wire-supplied permissions go through
`utils.set_permissions` (`hsync_client/utils/permissions.py::set_permissions`) which strips setuid/setgid/sticky bits
(`sanitize_remote_permissions`).

Transfers are serialized per local path via `utils.path_lock` (`hsync_client/utils/paths.py::path_lock`, §14).
Retry policy: `retry.retry_on_transient_transfer_error` (`hsync_client/retry.py::retry_on_transient_transfer_error`); params
from `hsync_client/constants.py::TRANSFER_RETRY_ATTEMPTS_DEFAULT`–`hsync_client/constants.py::TRANSFER_RETRY_MAX_WAIT_DEFAULT`.
A 429 (``RateLimitedError``, `hsync_client/exceptions.py::RateLimitedError`) is
transient, not a permanent 4xx: both the master download and the upload raise it
and the wait is `retry._RetryAfterWait` (`hsync_client/retry.py::_RetryAfterWait`),
which takes the server's `Retry-After` when present, capped at the per-file
`max_wait`. A peer 429 is deferred like a 503 (`PeerFailureKind.busy`).

## event_dispatch.py — apply inbound events

`apply_inbound_event` (`hsync_client/event_dispatch.py::apply_inbound_event`) routes a remote event dict to
`_apply_add_or_modify` (`hsync_client/event_dispatch.py::_apply_add_or_modify`, also receives `event_name` to log `[REMOTE CREATE]` vs
`[REMOTE MODIFY]` for the directory branch — the log is gated on `update_dir` returning
non-`None`, so a security-rejected directory is not pre-logged as created), `_apply_rename` (`hsync_client/event_dispatch.py::_apply_rename`), `_apply_delete` (`hsync_client/event_dispatch.py::_apply_delete`,
locked via `_remove_locked` (`hsync_client/event_dispatch.py::_remove_locked`, which parks the bytes with `hsync_client/trash.py::delete_local_file` before unlinking, so a realtime deletion is as recoverable as a cycle's); the directory branch parks the tree's files with `hsync_client/trash.py::delete_local_tree` before the `rmtree`)), `_apply_symlink` (`hsync_client/event_dispatch.py::_apply_symlink`). Echo suppression uses
the `EventDispatchContext` (`hsync_client/event_dispatch.py::EventDispatchContext`) marking (`_mark` (`hsync_client/event_dispatch.py::_mark`) / `_unmark` (`hsync_client/event_dispatch.py::_unmark`)).
Path resolution: `_resolve_local_path` (`hsync_client/event_dispatch.py::_resolve_local_path`).

`_apply_rename` emits the `rename` UI event **after** the local rename is applied,
so consumers that read the destination from the filesystem (e.g. the desktop's
modified-date column) never observe a transiently missing file.

Two rules keep a directory event from resurrecting a removed tree, and they are
the receiver's guarantee (the sender cannot provide it: an encrypted `$HOME`
delivers the `IN_ATTRIB` of a move-out while the vacated path is still
`stat`-able):

- **A `modified` never materialises a directory.** `update_dir`
  (`hsync_client/sync.py::update_dir`) takes `create=`, which the directory
  branch of `_apply_add_or_modify` passes only for `added`. A `modified` for an
  absent directory is a DEBUG skip: the metadata burst a deletion emits on every
  directory it empties must not recreate the tree.
- **An in-flight recursive delete owns its subtree.** Every materialising event
  (`added`/`modified`/`symlink`, plus a rename's destination) is dropped when it
  lands inside a tree an open `delete` window owns
  (`hsync-common/hsync_common/deletions.py::covered_by_tree_delete`).

A directory this node materialised is reported through
`EventDispatchContext.record_inbound_dir`
(`hsync_client/event_dispatch.py::EventDispatchContext`), so the watcher does not
announce it back to the peer that owns it.

Each event is applied to completion by the dispatcher: the `added`/`modified` file
branch awaits `update_file` on a worker thread with the **mark/unmark** echo
suppression bracketing the write. Scheduling, per-path ordering and the
concurrency bound of the applied events belong to the receive loop, not to the
dispatcher — see [inbound_queue.py](#inbound_queuepy--scheduling-inbound-mutations).

**Inbound directory dedup** (`_apply_add_or_modify` + `_DirDedup`): the master
broadcasts a burst of near-identical `added`/`modified` directory events per
`mkdir` (its watcher fires several `IN_ATTRIB` ~1ms apart). There are two
suppression layers, both keyed on the **absolute** local path:

1. **Converged no-op degradation**: before the apply, the local directory is
   snapshotted (`Dir.get`); if it already exists with the same permissions the
   event carries (or the event carries no permissions to adjust), `update_dir`
   mutates nothing and the event degrades to a DEBUG `Already converged` line,
   with **no** `transfer` UI event. This makes the echo loopback of the node's
   own `POST /dirs` (visible when no `P2P_KEY` enables CID echo suppression)
   truthful instead of a fake INFO `[REMOTE CREATE]`. A directory that did not
   exist before is a real creation and stays INFO.
2. **`_DirDedup` cache** (`dir path -> permissions`, threaded through
   `EventDispatchContext.dir_dedup`, default per-context): suppresses the
   repeat of a genuine apply — it is keyed on the **absolute** local path
   (matching the delete/rename invalidation), records before acting so a
   concurrently-dispatched sibling is caught, and is invalidated on `deleted`
   (`_apply_delete`) and `renamed` (`_rename_path`) so a re-created directory
   with the same permissions is applied fresh. A genuine change carries
   different permissions and is never skipped; a security-rejected path
   (`update_dir` → `None`) is never recorded or degraded.

The LAN WebSocket loop builds **one context per connection** via
`_build_p2p_dispatch_ctx` (`hsync_client/p2p_websocket.py::_build_p2p_dispatch_ctx`) and hands it to the connection's
`InboundEventQueue`; the context-scoped `dir_dedup` factory guarantees the
cache lives for the whole connection. Remote mode reuses a module-level
`REMOTE_DISPATCH_CTX` (`hsync_client/remote_websocket.py::REMOTE_DISPATCH_CTX`).

**Symlink echo marking + idempotency** (`_apply_symlink`,
`hsync_client/event_dispatch.py::_apply_symlink`): the mutation section (unlink/rmdir cleanup +
`os_symlink`) is wrapped in `_mark(ctx, local)`/`finally: _unmark(ctx, local)`
— placed *after* mkdir of the parent and *after* all validations, so a rejected
(unsafe) path is never marked. Without the mark, a p2p peer materialising an
inbound link re-broadcasts its own `deleted`/`created` watcher events to the
master (its `_receiving_files` echo filter never sees the path), which
broadcasts back: an infinite ping-pong loop across peers. On top of the mark,
the function is **idempotent**: a link already present with the SAME target
(`readlink == target`) is a converged echo and is skipped before any mutation,
so no watcher events fire at all. This breaks the loop even when inotify
delivers the `deleted`/`created` pair after the mark/unmark window (the window
only covers the instant syscall, while watchdog events arrive later). A
different target — or a missing link — is a real change and goes through. In
remote mode the `REMOTE_DISPATCH_CTX` has no marking callbacks, so
`_mark`/`_unmark` are no-ops (the central server never echoes an event back to
its sender via `ConnectionManager.send_message`).

**Benign-echo degradation** (`_apply_delete`, dir branch `hsync_client/event_dispatch.py::_apply_delete` / file branch
`hsync_client/event_dispatch.py::_apply_delete`): when an inbound `deleted` event targets a path already absent locally,
the delete has nothing to act on (the originator removed it, a peer's delete
converged after a local deletion, or the path never existed here). This is logged
at **DEBUG**, not WARNING — mirroring the master's "File already deleted" success
branch (`p2p_server.py:_handle_delete`) and the rename 404-echo degradation
(`_rename_on_master`). WARNINGs here are noise because echo suppression can miss
when the master has no `P2P_KEY` set (the `mark_inbound_origin` cid gate is a
security measure) or when a directory's children are removed by `rmtree` without
being individually marked.

**Recursive inbound delete echo** (`_apply_delete` dir branch,
`event_dispatch.py`): before `rmtree`, the confined absolute root path is
passed to `EventDispatchContext.record_inbound_delete` (new callback; `None`
in remote mode). `_mark`/`_unmark` only cover the tree root, so the applying
node's own watcher still fires `deleted` per descendant removed by `rmtree`:
the p2p slave caches the root with a 10 s TTL (`record_inbound_delete` /
`is_inbound_delete_echo` in `p2p_websocket.py`, exact + descendant match with
the same `/`-suffix guard as the rename echo) and its `on_deleted` drops those
echoes instead of re-sending them to the master (where each would 404 as a
benign echo). Remote mode never installs the callback — the central server
never echoes an event back to its sender.

**Inbound path security gate** (`hsync_client/event_dispatch.py::apply_inbound_event`): every src/dst path is validated with
`hsync_common.path_validation.validate_remote_relpath` before dispatch —
traversal, absolute paths, backslashes and internal engine files
(`.hsync*`/`*.part`) are dropped, logged with `ActionLabel.SECURITY` and
surfaced as a `security_rejected` UI event (`_reject_unsafe:207`). When a
payload carries both `filepath` and `path`, *every* present key is validated
(`hsync_common.wire_relpaths`, SSOT shared with the server relay gate) so a
malicious second key cannot smuggle past the gate.
Delete/rename/symlink targets are additionally **confined** with
`resolve_within` (`_confined_local:177`): lexical safety alone cannot stop a
symlink *inside* the bucket (e.g. `docs -> /home/user`) from redirecting the
operation outside it. Delete/rename/symlink-materialisation use
`resolve_final=False` (the final component is NOT dereferenced): deleting or
replacing an existing link acts on the LINK entry — a dangling link is a real
directory entry and must be removable (`_path_present` = `is_symlink() or
exists()`). `_apply_symlink` also validates the link target with
`is_safe_symlink_target`; `update_dir`/`update_file` (`sync.py`) apply the
full-resolve confinement before mkdir/metadata writes.

**Log labels** (`_tag:166`): every bracketed label in this module is resolved
through `hsync_common.labels.resolve_label` (the SSOT shared with
`BaseFileEventHandler._label`), so the watchdog handlers and the inbound
dispatcher emit identical, colorizable tags. Inbound events are always
peer-caused, so the prefix is the module constant `INBOUND_PREFIX = "REMOTE "`
(`hsync_client/file_event_handler.py::BaseFileEventHandler._label`) and every dispatch label is `REMOTE_*` (`[REMOTE RENAME]`,
`[REMOTE DELETE]`, `[REMOTE SECURITY]`, `[REMOTE ECHO]`, …). There is no
project-local label table, and `EventDispatchContext` carries no `log_prefix`
field — both inbound contexts share the
same value).

## inbound_queue.py — scheduling inbound mutations

`InboundEventQueue` (`hsync_client/inbound_queue.py::InboundEventQueue`) is what
a WebSocket receive loop submits every accepted frame to. `submit`
(`hsync_client/inbound_queue.py::InboundEventQueue.submit`) schedules the
mutation and returns, so the loop goes straight back to `recv`: a
multi-gigabyte download never delays a later event, an instant delete included.
One queue per connection, built and drained by
`remote_websocket._process_remote_events`
(`hsync_client/remote_websocket.py::_process_remote_events`) and
`p2p_websocket.p2p_websocket_client`
(`hsync_client/p2p_websocket.py::p2p_websocket_client`).

| Property | Rule |
| -------- | ---- |
| Ordering | mutations touching the same path never interleave: each task first awaits the pending task of every path it carries (`event_path_keys`, `hsync_client/event_dispatch.py::event_path_keys`). A **rename** occupies both source and destination — applied before the pending download of its source it would find the source missing, re-download the destination, and then the pending download would re-create the source |
| Concurrency | `asyncio.Semaphore(MAX_CONCURRENT_TRANSFERS)`, so the live stream and the reconcile share one bandwidth budget. The per-path wait happens **before** a slot is taken, which is what keeps a chained task from deadlocking |
| Backpressure | `INBOUND_MAX_PENDING_EVENTS_DEFAULT` (`hsync_client/constants.py::INBOUND_MAX_PENDING_EVENTS_DEFAULT`) bounds the outstanding mutations; `submit` waits once it is reached, pushing back on the socket instead of buffering a backlog it could never apply |
| Isolation | a mutation that raises is logged and the stream continues |
| Teardown | `drain` (`hsync_client/inbound_queue.py::InboundEventQueue.drain`) awaits everything still outstanding before the connection returns to its outer loop, so the reconnect's full sync never races a half-applied tree |

Ordering is per path only: mutations of **distinct** paths run concurrently, so
their log and UI events arrive in execution order, not in wire order. The event
stream stays the causal order for each path, and `periodic_resync` is the safety
net for anything a burst loses.

## file_event_handler.py — watchdog adapter

**Watcher lifecycle (limits, Linux)** — every watcher in the client (p2p master
`hsync_client/p2p_websocket.py::P2PMasterFileEventHandler`, p2p slave `hsync_client/p2p_websocket.py::P2PSlaveFileEventHandler`, remote continuous
`hsync_client/remote_websocket.py::RemoteFileEventHandler`, `.hsyncignore` hot-reload `hsync_client/main_logic.py::_start_hsyncignore_watcher`) is
owned by a `WatcherManager` (`hsync_client/watcher.py::WatcherManager`), which records every `(handler,
path, recursive)` registration so a backend swap can replay the full watch set
onto a fresh observer. Before the first inotify attempt the startup checks size
the tree against the kernel budget (`hsync_client/utils/resources.py::inotify_watch_budget` →
`WatchBudget`): when the folder alone needs more watches than
`fs.inotify.max_user_watches` allows, no released watch can make it fit, so the
manager starts directly in polling mode and skips the doomed attempt (a partial
success would leave shadow watches behind) — the supervisor still probes, so
raising the limit restores inotify. On an inotify-limit `OSError` (`EMFILE` instances /
`ENOSPC` watches) or a descriptor-exhaustion `EMFILE`/`ENFILE`
(`watcher.watcher_oserror_class`, `hsync_client/watcher.py::watcher_oserror_class`), the manager logs the
parsable `[WATCHER FALLBACK]` / `[FD EXHAUSTED]` line and **downgrades to a
`PollingObserver`** (no inotify resources, higher CPU, ~1 s event latency)
instead of blocking realtime sync. A limit hit at runtime (adding a watch for a
new directory, `WatcherManager.schedule_directory` `hsync_client/watcher.py::WatcherManager.schedule_directory`) is detected inline,
the single watch is skipped (RESYNC reconciles it) and the downgrade is
performed at a safe point by a supervisor thread (the manager remembers the
triggering `WatcherLimit` in `_last_limit`, so the swap's structured warning names
the real cause instead of a generic one). Swaps are adopted only while
the manager is not `stop()`ed: an observer whose build raced a `stop()` is torn
down instead, so no live watcher can outlive `stop()` (and a swap failure —
e.g. polling defeated by true descriptor exhaustion — keeps the current backend
and retries at the grown cadence). While degraded, the supervisor periodically
probes inotify and restores it (`[WATCHER RESTORE]`) once the limits free up;
failed probes and downgrade retries grow the same exponential backoff
(`WATCHER_UPGRADE_PROBE_*`, `constants.py`), and a successful upgrade drops a
stale downgrade request. Only if the polling fallback also fails does the manager
log `[WATCHER ERROR]` and raise `exceptions.WatcherStartError` (carrying the
raw kernel error in `.original`), which the retry policies treat specially
because a kernel limit never clears at the normal cadence: the p2p slave
(`p2p_handler._run_as_slave`)
and the p2p master (tearing down the half-started WSS server,
`p2p_handler._run_as_master`) sleep `WATCHER_START_RETRY_DELAY_S` (60 s,
`constants.py`) before re-entering their loops; remote mode reuses its
exponential backoff with a dedicated log line. User-facing diagnosis/remedies:
`docs/troubleshooting.md`; parsable log rows in `hsync-common/docs/log-labels.md`
(`[WATCHER FALLBACK]`, `[WATCHER RESTORE]`, `[FD EXHAUSTED]`, client-only).

**Inotify event-filter trim** (`watcher.py:_INOTIFY_EVENT_FILTER`, passed as
`event_filter` at every inotify `schedule`): the watch excludes
`FileOpenedEvent` and `FileClosedNoWriteEvent` — pure reads (the master's own
HTTP downloads above all) are never sync-relevant, yet the default mask
parsed/queued/dispatched tens of thousands of them per burst, flooding the
watcher thread and stalling real events behind them (measured ~7× more
events parsed, ~6× slower dispatch with downloads running; the replica with
the filter drains ~2.7× faster under the same load). `FileClosedEvent`
(IN_CLOSE_WRITE) stays: it is the file-ready signal after a save. The polling
backend is unaffected (no filter passed).

`FileAttribEvent`/`DirAttribEvent` are **required** in the filter since
watchdog 7: the library reports `IN_ATTRIB` (a chmod or a touch) as a dedicated
``attrib`` event class instead of a `modified` one, and
`watchdog.observers.api.BaseObserver.queue_event` drops any event matching no
filter class. Omitting them silently discarded every chmod/touch before the
handler ran, so metadata converged only at the periodic RESYNC. `IN_ATTRIB`
stays in the *kernel* mask regardless, because watchdog's
`get_event_mask_from_filter` still maps the `DirModifiedEvent`/
`FileModifiedEvent` entries to `IN_ATTRIB`; the Attrib entries widen the queue
filter and every handler now routes `on_attrib` to `on_modified`.

`BaseFileEventHandler` (`hsync_client/file_event_handler.py::BaseFileEventHandler`) maps watchdog callbacks to the
transfer pipeline. On Linux with the inotify backend, content propagates via
`on_closed` (`SUPPORTS_ON_CLOSED`, `hsync_client/file_event_handler.py::SUPPORTS_ON_CLOSED`); other platforms fall back to
`on_modified`. `on_attrib` (`hsync_client/file_event_handler.py::BaseFileEventHandler.on_attrib`) handles the watchdog ≥ 7
metadata-only ``attrib`` event and delegates to `on_modified`, so the chmod/touch
classification below is reached on every platform. **Backend-aware propagation** (`_uses_polling_backend`,
`hsync_client/file_event_handler.py::_uses_polling_backend`, feeding on `WatcherManager.backend`,
`hsync_client/watcher.py::WatcherManager.backend`): the polling fallback observer emits no close-write event,
so file content is propagated from `on_created`/`on_modified` there (inotify
keeps the close-write path — a plain `IN_CREATE` fires mid-write and must not
broadcast partial content; a repeated mid-write poll diff is collapsed by the
two-stage dedup). Subclasses implement `_on_file_ready` and, for a
content-identical `touch`, `_on_metadata_changed` (remote/LAN-master variants). `_label` (`hsync_client/file_event_handler.py::BaseFileEventHandler._label`) resolves bracketed log labels
through `hsync_common.labels.resolve_label` with an **origin-aware prefix**:
`"REMOTE "` when `_origin_cid(src, dst)` attributes the event to a peer (the
master's inbound-origin map), `"LOCAL "` otherwise. `RemoteFileEventHandler` never overrides
`_origin_cid`, so its lines are always `LOCAL_*`; on the p2p master the same
hook produces `REMOTE_*` for peer-caused events, so the master's watchdog
output is colorized identically to the slave's inbound dispatcher. The `[MOVE]`
debug trace (`hsync_client/p2p_websocket.py::peek_inbound_origin`) is deliberately unprefixed (internal trace, not the
propagated event).

**Safe-save handling** (`on_moved` file branch, `hsync_client/file_event_handler.py::BaseFileEventHandler.on_moved`): when an editor
safe-saves (writes to a temp like `.goutputstream-*` or `*.tmp` then atomically
renames over the final file), the temp is hidden (`DEFAULT_IGNORE_PATTERNS`)
so the rename is reframed as a content `modified` of the destination via
`_process_file_ready(dest, trigger="safe-save")` — not a user-initiated
`renamed`.

**Move-in / move-out propagation** (`on_moved`, `hsync_client/file_event_handler.py::BaseFileEventHandler.on_moved`; observer creation
`hsync_client/watcher.py::_new_observer`, `hsync_client/file_event_handler.py::BaseFileEventHandler.on_moved`): the inotify observer runs with
`generate_full_events=True`, so a move whose other end lies **outside** the
watched tree arrives as a move event with an empty source (move-in) or empty
destination (move-out) instead of being collapsed into a create/delete event.
The kwarg is inotify-only: off Linux `watchdog.observers.Observer` is the
platform-native observer (`WindowsApiObserver`/FSEvents/kqueue), which has no
such parameter, so `_new_observer` builds it without the kwarg (gated by
`hsync_client/watcher.py::_HAS_INOTIFY`) — passing it there raised a `TypeError`
that aborted the watcher start.
`on_moved` maps them explicitly: empty source → the file is propagated exactly
like a close (`_process_file_ready(dest, trigger="move-in")`; directories via
`on_created`), empty destination → routed through `on_deleted` (tombstones,
coalescing, delete broadcast). This closes the gap where a file moved into the
folder from elsewhere (drag & drop, `mv`, extraction tools, atomic publishers)
would be silently dropped: the standard emitter produces a `FileCreatedEvent`, which
`on_created` deliberately ignores on inotify (a plain `IN_CREATE` fires while
the file is still being written — content propagates via `on_closed`, which a
move-in never emits).

**Local rename UI event** (`on_moved`, `hsync_client/file_event_handler.py::BaseFileEventHandler.on_moved`): when a
real rename is broadcast to peers/server, the originating side also emits
`UiEventName.rename` with the **absolute** `src_path`/`dst_path`
(`hsync_client/events.py::emit_event`) — mirroring what the receiver emits when it applies the
event (`hsync_client/event_dispatch.py::_rename_path`). Without it the sender's own UI saw no
rename (only inbound renames reached the desktop), so consumers tracking file
identity could count a locally renamed-then-edited file twice. `Event.__init__`
already strips the bucket prefix from `message.src`/`dst`, hence the raw
`src_path`/`dst_path` are used. Emitted for files and directories alike; a no-op
when no events fd is attached.

**Stdin command reader guard** (`hsync_client/stdin_commands.py::_BoundedLineReader`): `epoll` cannot
register every file type — `/dev/null` and regular files fail with `EPERM`,
and Python 3.14 propagates that failure (it surfaces as an unhandled
`Exception in callback _UnixReadPipeTransport._add_reader()` and leaves the
transport half-broken). The
reader therefore skips itself up front unless stdin is a pipe, socket or
terminal (the documented channel contract is a parent-process pipe / TTY).

On Windows neither polling primitives work: `select` cannot wait on a pipe and
the Proactor loop can only read an *overlapped* pipe, while a parent's stdin pipe
is synchronous (`ReadFile(OVERLAPPED)` → `ERROR_INVALID_PARAMETER` 87). There
`StdinCommandHandler.run` uses a blocking reader thread
(`hsync_client/stdin_commands.py::StdinCommandHandler._run_blocking_reader`) that
hands each line to the loop with `call_soon_threadsafe`;
`hsync_client/stdin_commands.py::_BoundedLineReader.readline_blocking` is the
synchronous counterpart of its async `readline`.


**Symlink broadcast guard** (`on_created`, `hsync_client/file_event_handler.py::BaseFileEventHandler.on_created`): the
shared watchdog handler (remote + p2p master) refuses to broadcast a `symlink`
event whose target escapes `LOCAL_BUCKET` via `is_safe_symlink_target` — an
escaping link such as `secret -> /etc/passwd` must never reach peers (the
server/master would re-create the out-of-bucket link, and a p2p slave that
materialises links as files would copy the target's content). In-bucket
symlinks are broadcast normally.

**Content-aware dedup** (`_process_file_ready`, `hsync_client/file_event_handler.py::_process_file_ready`): a two-stage filter
suppresses spurious broadcasts without a naive time-based debounce (which is
counterproductive: it suppresses the real safe-save rename while keeping the
preceding no-op close):

1. **Stat pre-check** — compares `(mtime, size, mode)` with the last broadcast
   for the path (`_last_broadcast_stat`, `_stat_key` masks `st_mode` to the
   permission bits `0o7777`). If identical, skips without hashing (catches an
   editor open/close with no write; cost: one `stat()`).
2. **Hash compare** — if the stat changed, computes the SHA-256 (via
   `File.get`, which the code already did) and compares with
   `_last_broadcast_hash`. If the content is identical (e.g. mtime touched
   but bytes unchanged), skips the broadcast. Only a genuine content change
   propagates.

**Permission-only changes (chmod)** propagate as a normal `modified` change
(no special policy), driven by the mode half of the stat key:

- **Linux (inotify)**: a `chmod` fires only `IN_ATTRIB` (no `IN_CLOSE_WRITE`),
  delivered as an ``attrib`` event and routed by `on_attrib` to `on_modified`,
  which calls `_process_permission_only` (`file_event_handler.py`),
  which tracks the mode **and** the mtime: on a real mode change it refreshes the
  cached mode and invokes the transport hook `_on_permissions_changed(file,
  path)`, and on a plain `touch` (content hash unchanged, mtime newer) it invokes
  `_on_metadata_changed(file, path)`. The mtime branch only fires when the
  content hash still equals the last propagated one, so a mid-write `IN_MODIFY`
  burst is never mistaken for a touch. Content bytes are NEVER read from this
  path (a concurrent partial write would be torn). The mode and mtime baselines
  live in the dedicated `_last_mode`/`_last_mtime` maps — deliberately SEPARATE
  from `_last_broadcast_stat`: writing the first-observed stat there poisoned
  stage 1 of `_process_file_ready` (a fast single-syscall write reaches its final
  size before the handler runs, so `on_closed` saw the same stat and skipped the
  file as "unchanged", silently losing the upload); both are kept in step with
  the last *propagated* content in `_record_broadcast` and invalidated on
  rename/delete/eviction.
- **``[TOUCH]`` line, content guard and fold window**: a metadata-only touch
  propagates only while the bytes still match the version the peers hold —
  `hsync_client/file_event_handler.py::content_unchanged`, evaluated against the in-memory
  `_last_broadcast_hash` in Server Mode and on the p2p master (both through
  `BaseFileEventHandler`) and against the recorded merge base
  (`sync_state.get_base_hash`) on the p2p slave. A writer's mid-write burst
  therefore never advertises a version that never corresponded to real content;
  the content path (`on_closed` → upload) owns those events. The line carries
  the file's *current* on-disk size (`hsync_client/file_event_handler.py::touch_log_line`,
  `format_bytes`), never a final one — a writer may still be appending, and the
  growing figure tells an operator the event is a write in progress rather than
  a settled touch. Repeated mtime changes for the same path (each with a
  **distinct** mtime, so the stat dedup cannot collapse them) fold inside
  `hsync_client/file_event_handler.py::TOUCH_FOLD_WINDOW` (0.5s) through
  `hsync_client/file_event_handler.py::fold_metadata_touch`: one line and one propagation per
  window, mirroring the directory `DIR_MODIFY_WINDOW`. The final mtime still
  propagates on the close event (`on_closed` → `_process_file_ready`) or on the
  first change after the window.
- **Non-inotify platforms**: the same mode comparison lives in stage 2 of
  `_process_file_ready` — a hash match with a different mode triggers the hook
  instead of the skip.
- **Transports**: the Remote handler uploads the file with
  `permissions_only=True`; when the upload-status precheck reports
  `complete`, the `PATCH …/files/permissions` endpoint is tried first
  (`patch_permissions_remote` / `_patch_permissions_only`, `transfer.py`):
  the mode travels alone, NO file bytes cross the wire. When the peer does
  not expose the endpoint (older peer), the same-SHA full-upload
  branch is the fallback. The p2p master broadcasts `modified` so slaves
  converge via `update_file`. The p2p slave handler
  (`P2PSlaveFileEventHandler.on_modified` Linux branch, reached from the
  watchdog ≥ 7 ``attrib`` event via `P2PSlaveFileEventHandler.on_attrib`) keeps its own
  `_last_mode` map and uploads on mode change so the master re-applies the
  permissions to itself and re-broadcasts.
- **One-shot reconcile** (`get_sync_actions`, `sync.py`): when content hashes
  agree but permissions differ, the `nothing` action is reclassified —
  `upload` in bidirectional/upload-only (local permissions win) or local
  `set_permissions(remote)` in download-only (remote wins). The permission
  mutation is gated on `persist_state` so a dry-run never chmods anything.

**Directory permission-only changes (chmod on a dir)** propagate through the
directory metadata surface (directories carry no content hash and never
appear in the `/files` listing):

- **Remote / LAN-master watcher** (`BaseFileEventHandler.on_modified`,
  directory branch, `file_event_handler.py`): a directory `chmod` fires only
  `IN_ATTRIB`, which watchdog ≥ 7 delivers as a `DirAttribEvent` routed through
  `on_attrib` into this branch. The
  branch detects a mode-only change — `st_mode` changed but `st_mtime` and
  `st_size` unchanged — and logs `[PERMISSION] mode change: "<path>" (dir)`
  (with the `(CID:)` suffix when peer-attributed on the master) instead of
  `[LOCAL/REMOTE MODIFY]`. The `modified` event with the `Dir` (including the
  new `permissions`) is broadcast unchanged. This mirrors the file-chmod path
  (`_process_permission_only`, logged `[PERMISSION] mode change`) and the LAN
  slave's directory-chmod line.
- **p2p slave watcher** (Linux IN_ATTRIB): the slave keeps a `_last_dir_mode`
  map and, on a mode change, pushes the directory through `POST /dirs` with
  `permissions` set (`_propagate_dir_permission_change`, `p2p_websocket.py`);
  the master applies the mode (owner rwx floor) and its watcher re-broadcasts
  the change.
- **Inbound events**: `update_dir` (`sync.py`) applies the remote mode with
  the owner rwx floor via `set_permissions_on_dir` (`utils/permissions.py`) — a peer mode
  like `000` can never lock the receiver out of its own storage.
- **One-shot reconcile**: `converge_directory_permissions`
  (`sync.py`) compares the dedicated `GET /dirs` listing (exposed by both the
  server and the p2p master) against the local tree and applies the remote
  mode where it diverges. When either side is a lossy host
  (`local_permissions_are_lossy` or `CONFIG["REMOTE_READONLY_PERMISSIONS"]`) a
  divergence is skipped instead: such a host cannot represent a non-writable
  directory, so converging would only ping-pong `555`/`755`. Gate is
  `_dir_converge_enabled` (`sync.py`): it runs
  in p2p mode (both directions) **and** server download-only — never in
  upload-only or previews. It runs **after** `_execute_parallel_transfers`
  inside `sync()`: directories materialized by the same cycle's downloads
  (whose `mkdir(parents=True)` creates them with the process umask, since
  directory entries are never part of the file listing) are corrected within
  the cycle instead of staying divergent until an event-driven fix.

This correctly handles the no-op-close-before-safe-save scenario: the first
close (content unchanged) is skipped at stage 2, and the subsequent rename
(content changed) is broadcast. The hash is already computed by `File.get`,
so the comparison adds zero I/O cost.

**Delete invalidates the dedup cache** (`on_deleted`, `file_event_handler.py`):
after broadcasting `deleted`, the handler pops the path from both
`_last_broadcast_stat` and `_last_broadcast_hash`. Without this, a re-created
file sharing `mtime_ns` + `size` (and even `sha256`) with its pre-deletion
version would be silently skipped at stage 1 as "Skip unchanged (stat)",
dropping the create → delete → **re-create** third event so peers never
receive the re-creation.

**Rename invalidates the dedup cache for the source path** (`on_moved`,
`file_event_handler.py`): a visible→visible rename pops `src_path` from both
dedup dicts — the file branch after building the `renamed` event, the
directory branch before logging it. Without this, a path later re-created at
the original source location with an identical stat (and hash) would be
skipped at stage 1 the same way as the delete case. Renaming preserves the
directory's mtime, so the directory invalidation is what lets an undone
rename (dir back to its old path) re-broadcast instead of being
stat-suppressed by the directory-create dedup.

**Delete buffering dedup** (`on_deleted`, `file_event_handler.py`): the
coalescing buffer rejects an identical `(path, is_directory)` pair already
pending in the same window. A directory with its own watch reports its
deletion twice (`IN_DELETE` from the parent's watch and `IN_DELETE_SELF` from
its own watch on the same path); without the guard the flush emits two
identical `[LOCAL DELETE]` lines and two identical `deleted` broadcasts. The
p2p slave's own buffer (`p2p_websocket.py`) applies the same dedup before
sending the single recursive DELETE to the master.

**Stale-delete guard at flush** (`split_stale_deletes`,
`file_event_handler.py`): the coalescing window can outlive the path it refers
to. `rm <f>` immediately followed by a rewrite of the same name — an ordinary
atomic-writer pattern — leaves the delete queued while the fresh file already
exists, and a flush without the guard broadcasts a delete for a **live** file:
the peer removes the re-created file and its own delete echo comes back through
the master's DELETE API, wiping the source too (a permanently diverged path).
Both flushes (base class broadcast and the LAN
slave's DELETE request) re-check existence at flush time and drop the stale
entry; the slave additionally clears the causal tombstone it had recorded when
buffering, so the marker does not outlive the deletion it refers to. Because the
folding prefixes are built from the surviving entries only, a re-created
directory never swallows the deletes of genuinely removed descendants. The
existence check is `hsync_client.utils.path_present` (symlink-aware: a dangling
link is still a directory entry). Guarded by
`tests/test_file_event_handler_base.py::TestFileEventHandler::test_stale_delete_*`
and
`tests/test_p2p_websocket_slave.py::TestSlaveFileEventHandler::test_stale_delete_dropped_when_path_recreated_inside_window`.

**Directory modify dedup** (`on_modified`, directory branch,
`file_event_handler.py`): inotify fires `IN_ATTRIB` on a directory whenever a
child is created, written, renamed or removed, so a single file save can
emit several identical directory `MODIFY` lines. The directory branch applies
the same stat pre-check as the file stage-1 filter (`(mtime_ns, size, mode)`
against `_last_broadcast_stat`) and suppresses the duplicate broadcast + log
line. The stat is recorded **before** the broadcast (not after): `mkdir` emits
a burst of `IN_ATTRIB` ~1ms apart and the second can be dispatched while
`Dir.get` + broadcast of the first is still in flight, so recording up front
lets the pre-check catch the sibling immediately. A later genuine content
change updates the directory mtime and is never skipped. The log carries a
`(dir)` annotation to distinguish these directory-level metadata events from
file content changes.

**Directory-modify time window** (same branch): the stat check alone cannot
collapse the burst of a recursive operation — each child create/remove bumps
the directory mtime, so every `IN_ATTRIB` has a *distinct* `(mtime_ns, size,
mode)` and passes the stat check. A second guard folds a follow-up `MODIFY`
for the same path within `DIR_MODIFY_WINDOW` (0.1s, `file_event_handler.py`)
**only when the mode is unchanged**: pure mtime/size churn (an inbound
`rmtree` applied on the receiving side, a deep download, a `mkdir` burst) is
noise, while a `chmod` (mode change) is the one meaningful directory signal
and always falls through to broadcast. When it does, the branch detects a
mode-only change (`st_mode` changed, `st_mtime`/`st_size` unchanged) and logs
`[PERMISSION] mode change: "<path>" (dir)` instead of `[LOCAL/REMOTE MODIFY]`
(see "Directory permission-only changes" above). The timestamp lives in a
parallel `_last_broadcast_ts` map, written in `_record_broadcast` and
evicted/invalidated in lockstep with `_last_broadcast_stat`/`_last_broadcast_hash`.

**Directory create dedup** (`on_created`, directory branch,
`file_event_handler.py`): mirrors the directory-modify dedup. Watchdog emits
a synthetic `DirCreatedEvent` for children already present whenever a watch
is scheduled on a fresh directory (the `observer.schedule` below), so a
chain of mkdirs can fire two `DirCreatedEvent` for the same directory within
milliseconds. The branch applies the same `(mtime_ns, size)` stat pre-check
against `_last_broadcast_stat` and records before logging/broadcasting, so
the duplicate is suppressed (one `[LOCAL/REMOTE CREATE]` line + one broadcast
per directory). The delete flush and the directory-rename branch both
invalidate the entry (`_flush_pending_deletes` / `on_moved`), so a
re-created directory with an identical stat is never skipped. If the
directory is already gone at event time (`stat()` raises), the event is
noise and is dropped.

**Recursive-delete MODIFY suppression** (same branch): before the stat
pre-check, two guard clauses drop the `IN_ATTRIB` noise of an `rmtree` —
(a) `_is_covered_by_pending_delete` (`file_event_handler.py`): the path
equals or descends from a directory already buffered in `_pending_deletes`
(snapshot under `_delete_lock`, because the flush timer drains it from
another thread); (b) `stat()` raising OSError: the directory is already gone.
During `rm -rf` the removed ancestors are buffered before the surrounding
MODIFY burst is delivered, so both guards suppress the spurious per-child
MODIFY lines that mtime changes would otherwise keep "fresh". A path inside
the coalescing window but NOT covered by a delete (e.g. a sibling dir) still
broadcasts normally.

## event_queue.py — outbound WS event retries

`EventQueue` (`hsync_client/event_queue.py::EventQueue`) buffers `QueuedEvent` (`hsync_client/event_queue.py::QueuedEvent`) and retries
sending over the WS with exponential backoff (`MAX_RETRIES` `hsync_client/event_queue.py::MAX_RETRIES`, `INITIAL/MAX/_
MULTIPLIER` `hsync_client/event_queue.py::INITIAL_BACKOFF`–`hsync_client/event_queue.py::BACKOFF_MULTIPLIER`). `WebSocketProtocol` (`hsync_client/event_queue.py::WebSocketProtocol`) is the minimal send interface.

`_send_event` (`hsync_client/event_queue.py::_send_event`) serializes **before** sending: a payload
that cannot be JSON-serialized (`TypeError`/`ValueError` from `dumps`) is a
**permanent** failure — retries would re-serialize the same broken payload and
stall the queue with head-of-line blocking — so the event is dropped immediately
(terminal outcome) and the next event proceeds; the affected file is picked up
by the next full sync. Transient `send` failures are retried.

`_await_event` (`hsync_client/event_queue.py::_await_event`) races `queue.get()` against `_stop_event`. Both waiters
are always cancelled-and-awaited via `_await_cancelled` (`hsync_client/event_queue.py::_await_cancelled`), including when
`process()` itself is cancelled in the same tick as `stop()` (`remote_events`
finally). A `Queue.get()` task left pending makes the queue
log `Task was destroyed but it is pending!` during later GC (e.g. after a large
upload).

> Human-facing: event processing + stability + parallel transfers in
> `../../docs/internal/architecture.md`; modes in `../../docs/sync-modes-server.md` and `../../docs/sync-modes-p2p.md`.
