# SPDX-License-Identifier: BSD-3-Clause
# Copyright (c) 2025 Alberto Basso

"""Tests for upload max-wait timeout, reschedule, stable-file, and nothing-to-do."""

from pathlib import Path
from unittest.mock import MagicMock, patch

from hsync_common.models.file import File

from hsync_client.p2p_inventory import NOOP_INVENTORY_OBSERVER
from hsync_client.transfer import upload_file

_BASE_CONFIG = {
    "API": {"buckets": "http://localhost:8000/api/v1/buckets"},
    "REMOTE_BUCKET": "test",
    "REQUEST_HEADERS": {"X-API-Key": "test"},
    "CID": "test-client",
    # Disable retry/backoff so error-status paths resolve in one attempt.
    "TRANSFER_RETRY_ATTEMPTS": 1,
}


class TestUploadFileMaxWaitTimeout:
    """Tests for max wait timeout in upload_file function."""

    def test_upload_waits_for_file_stability(self, tmp_path):
        """Upload waits for file to stabilize before uploading."""
        test_file = tmp_path / "file.txt"
        test_file.write_text("test content")

        file = File(
            filepath=str(test_file),
            sha256sum="abc123",
            size=12,
            mtime=1000,
            ctime=1000,
            permissions="644",
        )

        mock_response = MagicMock()
        mock_response.status_code = 201

        with (
            patch(
                "hsync_client.transfer.CONFIG",
                {
                    "API": {"buckets": "http://localhost:8000/api/v1/buckets"},
                    "REMOTE_BUCKET": "test",
                    "LOCAL_BUCKET": str(tmp_path),
                    "REQUEST_HEADERS": {"X-API-Key": "test"},
                    "CID": "test-client",
                    "MAX_WAIT_TIMEOUT": 120,
                },
            ),
            patch("hsync_client.transfer.is_file_stable", return_value=True),
            patch("hsync_client.transfer.post", return_value=mock_response),
            patch("hsync_client.transfer.get_ssl_verify", return_value=False),
        ):
            upload_file(file, check_size=True)

    def test_upload_reschedules_after_max_wait(self, tmp_path):
        """An unstable file is rescheduled (not force-uploaded) after timeout."""
        test_file = tmp_path / "file.txt"
        test_file.write_text("test content")

        file = File(
            filepath=str(test_file),
            sha256sum="abc123",
            size=12,
            mtime=1000,
            ctime=1000,
            permissions="644",
        )

        # is_file_stable always returns False to simulate an unstable file
        now = [0.0]

        def fake_monotonic() -> float:
            """Deterministic clock: every read advances one second."""
            value = now[0]
            now[0] += 1.0
            return value

        with (
            patch(
                "hsync_client.transfer.CONFIG",
                {
                    "API": {"buckets": "http://localhost:8000/api/v1/buckets"},
                    "REMOTE_BUCKET": "test",
                    "LOCAL_BUCKET": str(tmp_path),
                    "REQUEST_HEADERS": {"X-API-Key": "test"},
                    "CID": "test-client",
                    "MAX_WAIT_TIMEOUT": 2,  # Short timeout for test
                },
            ),
            patch("hsync_client.transfer.is_file_stable", return_value=False),
            patch("hsync_client.transfer.monotonic", side_effect=fake_monotonic),
            patch("hsync_client.transfer.time_sleep"),
            patch("hsync_client.transfer.post") as mock_post,
            patch("hsync_client.transfer._reschedule_upload") as mock_reschedule,
            patch("hsync_client.transfer.get_ssl_verify", return_value=False),
        ):
            upload_file(file, check_size=True)
            # The file never stabilized, so the upload must be deferred, not forced.
            mock_post.assert_not_called()
            args = mock_reschedule.call_args.args
            assert args[:3] == (file, None, False)

    def test_max_wait_budget_is_wall_clock_seconds(self, tmp_path):
        """The cap is seconds even though each probe sleeps ``STABILITY_DELAY``.

        Counting iterations (the previous behaviour) stretched the documented
        value by the stability delay: 120 "seconds" were ~12 minutes. Each probe
        here costs 5 s, so a 12 s budget admits exactly three probes.
        """
        test_file = tmp_path / "file.txt"
        test_file.write_text("test content")
        file = File(
            filepath=str(test_file),
            sha256sum="abc123",
            size=12,
            mtime=1000,
            ctime=1000,
            permissions="644",
        )

        now = [0.0]
        probes: list[float | None] = []

        def probe(_file, interval=None):
            probes.append(interval)
            now[0] += 5.0
            return False

        with (
            patch(
                "hsync_client.transfer.CONFIG",
                {
                    "API": {"buckets": "http://localhost:8000/api/v1/buckets"},
                    "REMOTE_BUCKET": "test",
                    "LOCAL_BUCKET": str(tmp_path),
                    "REQUEST_HEADERS": {"X-API-Key": "test"},
                    "CID": "test-client",
                    "MAX_WAIT_TIMEOUT": 12,
                },
            ),
            patch("hsync_client.transfer.is_file_stable", side_effect=probe),
            patch("hsync_client.transfer.monotonic", side_effect=lambda: now[0]),
            patch("hsync_client.transfer.time_sleep"),
            patch("hsync_client.transfer.post") as mock_post,
            patch("hsync_client.transfer._reschedule_upload") as mock_reschedule,
            patch("hsync_client.transfer.get_ssl_verify", return_value=False),
        ):
            upload_file(file, check_size=True)

        assert len(probes) == 3
        assert now[0] == 15.0
        mock_post.assert_not_called()
        args = mock_reschedule.call_args.args
        assert args[:3] == (file, None, False)

    def test_upload_uses_default_max_wait_timeout(self, tmp_path):
        """Upload uses default timeout when not configured."""
        test_file = tmp_path / "file.txt"
        test_file.write_text("test content")

        file = File(
            filepath=str(test_file),
            sha256sum="abc123",
            size=12,
            mtime=1000,
            ctime=1000,
            permissions="644",
        )

        mock_response = MagicMock()
        mock_response.status_code = 201

        # CONFIG without MAX_WAIT_TIMEOUT should use default (120)
        with (
            patch(
                "hsync_client.transfer.CONFIG",
                {
                    "API": {"buckets": "http://localhost:8000/api/v1/buckets"},
                    "REMOTE_BUCKET": "test",
                    "LOCAL_BUCKET": str(tmp_path),
                    "REQUEST_HEADERS": {"X-API-Key": "test"},
                    "CID": "test-client",
                },
            ),
            patch("hsync_client.transfer.is_file_stable", return_value=True),
            patch("hsync_client.transfer.post", return_value=mock_response),
            patch("hsync_client.transfer.get_ssl_verify", return_value=False),
        ):
            # Should not raise, uses default timeout
            upload_file(file, check_size=True)


class TestRescheduleUpload:
    """Tests for _reschedule_upload deferred-upload logic."""

    def _make_file(self, tmp_path):
        test_file = tmp_path / "file.txt"
        test_file.write_text("test content")
        return File(
            filepath=str(test_file),
            sha256sum="abc123",
            size=12,
            mtime=1000,
            ctime=1000,
            permissions="644",
        )

    def test_schedules_timer_and_decrements(self, tmp_path):
        """A deferred upload arms a daemon Timer with one fewer attempt left."""
        from hsync_client.transfer import _reschedule_upload

        file = self._make_file(tmp_path)

        with (
            patch(
                "hsync_client.transfer.CONFIG",
                {"UPLOAD_RESCHEDULE_DELAY": 7},
            ),
            patch("hsync_client.transfer.threading.Timer") as mock_timer,
        ):
            _reschedule_upload(file, reschedules_left=3)

            args, kwargs = mock_timer.call_args
            # delay, target callable
            assert args[0] == 7
            assert args[1] is upload_file
            # re-arms upload_file(file, _reschedules_left=2, permissions_only=False)
            assert kwargs["args"] == (file,)
            assert kwargs["kwargs"] == {
                "_reschedules_left": 2,
                "permissions_only": False,
                "inventory_observer": NOOP_INVENTORY_OBSERVER,
            }
            assert mock_timer.return_value.daemon is True
            mock_timer.return_value.start.assert_called_once()

    def test_resolves_max_from_config_when_none(self, tmp_path):
        """A first deferral (None) resolves the bound from CONFIG."""
        from hsync_client.transfer import _reschedule_upload

        file = self._make_file(tmp_path)

        with (
            patch(
                "hsync_client.transfer.CONFIG",
                {"UPLOAD_MAX_RESCHEDULES": 4, "UPLOAD_RESCHEDULE_DELAY": 1},
            ),
            patch("hsync_client.transfer.threading.Timer") as mock_timer,
        ):
            _reschedule_upload(file, reschedules_left=None)

            # Resolved 4 from CONFIG, then decremented to 3 for the next attempt.
            assert mock_timer.call_args.kwargs["args"] == (file,)
            assert mock_timer.call_args.kwargs["kwargs"] == {
                "_reschedules_left": 3,
                "permissions_only": False,
                "inventory_observer": NOOP_INVENTORY_OBSERVER,
            }

    def test_exhausted_does_not_schedule(self, tmp_path):
        """Once reschedules are exhausted the file is skipped, not deferred."""
        from hsync_client.transfer import _reschedule_upload

        file = self._make_file(tmp_path)

        with (
            patch("hsync_client.transfer.CONFIG", {}),
            patch("hsync_client.transfer.threading.Timer") as mock_timer,
        ):
            _reschedule_upload(file, reschedules_left=0)
            mock_timer.assert_not_called()


class TestWaitForStableFile:
    """Tests for the hybrid on_closed fast-path stability guard."""

    def _make_file(self, tmp_path):
        test_file = tmp_path / "file.txt"
        test_file.write_text("test content")
        return File(
            filepath=str(test_file),
            sha256sum="abc123",
            size=12,
            mtime=1000,
            ctime=1000,
            permissions="644",
        )

    def test_from_closed_uses_short_recheck(self, tmp_path):
        """An on_closed trigger trusts the close after one short re-check."""
        from hsync_client.constants import STABILITY_DELAY_ON_CLOSED
        from hsync_client.transfer import _wait_for_stable_file

        file = self._make_file(tmp_path)

        with (
            patch("hsync_client.transfer.is_file_stable", return_value=True) as mock_stable,
            patch("hsync_client.transfer.time_sleep") as mock_sleep,
        ):
            assert _wait_for_stable_file(file, from_closed=True) is True
            # Single re-check with the fast interval, no conservative polling.
            mock_stable.assert_called_once_with(file, STABILITY_DELAY_ON_CLOSED)
            mock_sleep.assert_not_called()

    def test_from_closed_falls_back_when_still_changing(self, tmp_path):
        """If the short re-check still sees changes, the full guard takes over."""
        from hsync_client.transfer import _wait_for_stable_file

        file = self._make_file(tmp_path)

        # Fast re-check fails, conservative poll then settles.
        with (
            patch(
                "hsync_client.transfer.is_file_stable",
                side_effect=[False, True],
            ) as mock_stable,
            patch("hsync_client.transfer.CONFIG", {"MAX_WAIT_TIMEOUT": 5}),
            patch("hsync_client.transfer.time_sleep"),
        ):
            assert _wait_for_stable_file(file, from_closed=True) is True
            assert mock_stable.call_count == 2

    def test_non_closed_skips_fast_path(self, tmp_path):
        """Without an on_closed trigger only the conservative poll runs."""
        from hsync_client.transfer import _wait_for_stable_file

        file = self._make_file(tmp_path)

        with (
            patch("hsync_client.transfer.is_file_stable", return_value=True) as mock_stable,
            patch("hsync_client.transfer.CONFIG", {"MAX_WAIT_TIMEOUT": 5}),
            patch("hsync_client.transfer.time_sleep"),
        ):
            assert _wait_for_stable_file(file, from_closed=False) is True
            # Polled with the default interval (no fast-path argument).
            mock_stable.assert_called_once_with(file)

    def test_returns_false_when_never_settles(self, tmp_path):
        """A file that never stabilizes within the window defers the upload."""
        from hsync_client.transfer import _wait_for_stable_file

        file = self._make_file(tmp_path)

        with (
            patch("hsync_client.transfer.is_file_stable", return_value=False),
            patch("hsync_client.transfer.CONFIG", {"MAX_WAIT_TIMEOUT": 2}),
            patch("hsync_client.transfer.time_sleep"),
        ):
            assert _wait_for_stable_file(file, from_closed=False) is False

    def test_already_settled_skips_conservative_poll(self, tmp_path):
        """An old mtime skips the 5s poll on the conservative path."""
        import os

        from hsync_client.transfer import _wait_for_stable_file

        file = self._make_file(tmp_path)
        past = 1_000_000.0
        os.utime(file.filepath, (past, past))

        with (
            patch("hsync_client.transfer.CONFIG", {"STABILITY_DELAY": 5, "MAX_WAIT_TIMEOUT": 120}),
            patch("hsync_client.transfer.is_file_stable") as mock_stable,
            patch("hsync_client.transfer.time_sleep") as mock_sleep,
        ):
            assert _wait_for_stable_file(file, from_closed=False) is True
            mock_stable.assert_not_called()
            mock_sleep.assert_not_called()

    def test_fresh_mtime_still_polls(self, tmp_path):
        """A just-written file still takes the conservative poll."""
        from hsync_client.transfer import _wait_for_stable_file

        file = self._make_file(tmp_path)

        with (
            patch("hsync_client.transfer.CONFIG", {"STABILITY_DELAY": 5, "MAX_WAIT_TIMEOUT": 120}),
            patch("hsync_client.transfer.is_file_stable", return_value=True) as mock_stable,
            patch("hsync_client.transfer.time_sleep"),
        ):
            assert _wait_for_stable_file(file, from_closed=False) is True
            mock_stable.assert_called_once_with(file)

    def test_from_closed_does_not_use_already_settled_shortcut(self, tmp_path):
        """IN_CLOSE_WRITE always does the 0.3s re-check, even on an old mtime."""
        import os

        from hsync_client.constants import STABILITY_DELAY_ON_CLOSED
        from hsync_client.transfer import _wait_for_stable_file

        file = self._make_file(tmp_path)
        os.utime(file.filepath, (1_000_000.0, 1_000_000.0))

        with (
            patch("hsync_client.transfer.CONFIG", {"STABILITY_DELAY": 5, "MAX_WAIT_TIMEOUT": 120}),
            patch("hsync_client.transfer.is_file_stable", return_value=True) as mock_stable,
        ):
            assert _wait_for_stable_file(file, from_closed=True) is True
            mock_stable.assert_called_once_with(file, STABILITY_DELAY_ON_CLOSED)

    def test_upload_reuses_hash_when_size_and_mtime_ns_unchanged(self, tmp_path):
        """Unchanged size+st_mtime_ns reuses the digest already on the File."""
        file = self._make_file(tmp_path)
        known = "b" * 64
        file.sha256sum = known
        mock_response = MagicMock()
        mock_response.status_code = 201

        with (
            patch(
                "hsync_client.transfer.CONFIG",
                {
                    **_BASE_CONFIG,
                    "LOCAL_BUCKET": str(tmp_path),
                    "MAX_WAIT_TIMEOUT": 120,
                    "STABILITY_DELAY": 5,
                },
            ),
            patch("hsync_client.transfer._wait_for_stable_file", return_value=True),
            patch("hsync_client.transfer.compute_sha256") as mock_hash,
            patch("hsync_client.transfer.post", return_value=mock_response),
            patch("hsync_client.transfer.get_ssl_verify", return_value=False),
            patch("hsync_client.transfer.prepare_delta_upload", return_value=None),
            patch("hsync_client.transfer._record_synced_base"),
        ):
            upload_file(file, check_size=True)
            mock_hash.assert_not_called()
            assert file.sha256sum == known

    def test_upload_rehashes_when_identity_changes_during_wait(self, tmp_path):
        """A size or ns-mtime change during the wait forces a fresh hash."""
        file = self._make_file(tmp_path)
        file.sha256sum = "c" * 64
        mock_response = MagicMock()
        mock_response.status_code = 201

        def _mutate_then_stable(_file, _from_closed=False):
            Path(file.filepath).write_text("changed-same-second")
            return True

        with (
            patch(
                "hsync_client.transfer.CONFIG",
                {
                    **_BASE_CONFIG,
                    "LOCAL_BUCKET": str(tmp_path),
                    "MAX_WAIT_TIMEOUT": 120,
                    "STABILITY_DELAY": 5,
                },
            ),
            patch(
                "hsync_client.transfer._wait_for_stable_file",
                side_effect=_mutate_then_stable,
            ),
            patch("hsync_client.transfer.compute_sha256", return_value="d" * 64) as mock_hash,
            patch("hsync_client.transfer.post", return_value=mock_response),
            patch("hsync_client.transfer.get_ssl_verify", return_value=False),
            patch("hsync_client.transfer.prepare_delta_upload", return_value=None),
            patch("hsync_client.transfer._record_synced_base"),
        ):
            upload_file(file, check_size=True)
            mock_hash.assert_called_once_with(file.filepath)
            assert file.sha256sum == "d" * 64


class TestUploadTerminalEvents:
    """Every finished upload ends the Desktop row exactly once.

    A row that started moving bytes stays in flight until one terminal event
    arrives (``transfer`` on success, ``transfer_failed`` on abort), so every
    outcome of the upload path must publish one — including the same-content
    response and a local file that disappears mid-stream.
    """

    @staticmethod
    def _file(tmp_path) -> File:
        path = tmp_path / "f.bin"
        path.write_bytes(b"x" * 8)
        return File(
            filepath=str(path),
            sha256sum="a" * 64,
            size=8,
            mtime=1000,
            ctime=1000,
            permissions="644",
        )

    def test_the_same_content_response_still_ends_the_row(self, tmp_path, monkeypatch):
        from hsync_client import progress as progress_mod
        from hsync_client import transfer as transfer_mod

        file = self._file(tmp_path)
        response = MagicMock()
        response.status_code = 200
        emitted: list[tuple[str, dict]] = []
        # The terminal ``transfer`` event is emitted by the progress module's
        # ``emit_completed_transfer`` (the single terminal seam), so observe it
        # there rather than on the transfer module's own ``emit_event`` binding.
        monkeypatch.setattr(
            progress_mod, "emit_event", lambda event, **payload: emitted.append((event, payload))
        )
        monkeypatch.setattr(transfer_mod, "_record_synced_base", lambda *a, **k: None)

        transfer_mod._handle_upload_response(file, response, 0.0)

        assert emitted == [
            (transfer_mod.UiEventName.transfer, {"op": "upload", "file": file.filepath, "size": 8})
        ]

    def test_an_already_present_upload_still_ends_the_row(self, tmp_path, monkeypatch):
        from hsync_client import progress as progress_mod
        from hsync_client import transfer as transfer_mod

        file = self._file(tmp_path)
        file.size = 10 * 1024 * 1024  # above the preflight floor: the status probe runs
        emitted: list[tuple[str, dict]] = []
        monkeypatch.setattr(
            progress_mod, "emit_event", lambda event, **payload: emitted.append((event, payload))
        )
        monkeypatch.setattr(transfer_mod, "CONFIG", {**_BASE_CONFIG, "LOCAL_BUCKET": str(tmp_path)})
        monkeypatch.setattr(transfer_mod, "prepare_delta_upload", lambda *a, **k: None)
        monkeypatch.setattr(transfer_mod, "_get_upload_status", lambda *a, **k: ("complete", 0))
        monkeypatch.setattr(transfer_mod, "_record_synced_base", lambda *a, **k: None)

        transfer_mod._upload_file_attempt(file)

        assert emitted == [
            (
                transfer_mod.UiEventName.transfer,
                {"op": "upload", "file": file.filepath, "size": file.size},
            )
        ]

    def test_a_duplicate_conflict_still_ends_the_row(self, tmp_path, monkeypatch):
        from hsync_client import progress as progress_mod
        from hsync_client import transfer as transfer_mod

        file = self._file(tmp_path)
        response = MagicMock()
        response.text = "file already present"
        emitted: list[tuple[str, dict]] = []
        monkeypatch.setattr(
            progress_mod, "emit_event", lambda event, **payload: emitted.append((event, payload))
        )
        monkeypatch.setattr(transfer_mod, "_record_synced_base", lambda *a, **k: None)

        superseded = transfer_mod._handle_upload_conflict_response(file, response)

        assert superseded is False
        assert emitted == [
            (transfer_mod.UiEventName.transfer, {"op": "upload", "file": file.filepath, "size": 8})
        ]

    def test_a_conflict_log_line_is_brace_safe(self, tmp_path, monkeypatch):
        """A JSON error body must survive loguru's dynamic formatter.

        The sink formatter re-applies ``str.format_map`` to the rendered line, so
        literal braces in a log message are read as format fields and the record
        is dropped ("key ... not found") unless escaped. This is the 409 conflict
        path that logs the raw error body.
        """
        from hsync_client import transfer as transfer_mod

        file = self._file(tmp_path)
        response = MagicMock()
        response.text = (
            '{"error":"HSYNC-4006","message":"Upload lost a conflict tie-break",'
            '"details":{"sha256sum":"dfc28705c2bf"},"resolution":"conflict_lost"}'
        )
        messages: list[str] = []

        class _Recorder:
            def info(self, message: str, *args, **kwargs) -> None:
                messages.append(message)

        monkeypatch.setattr(transfer_mod, "log", _Recorder())
        monkeypatch.setattr(transfer_mod, "emit_event", lambda *a, **k: None)

        assert transfer_mod._handle_upload_conflict_response(file, response) is True
        assert messages
        # Exactly what the sink formatter does: format_map over the rendered line.
        rendered = messages[0].format_map({})
        assert '{"error":"HSYNC-4006"' in rendered

    def test_a_file_that_disappears_mid_upload_ends_the_row(self, tmp_path, monkeypatch):
        from hsync_client import transfer as transfer_mod

        file = self._file(tmp_path)
        emitted: list[tuple[str, dict]] = []
        monkeypatch.setattr(
            transfer_mod, "emit_event", lambda event, **payload: emitted.append((event, payload))
        )
        monkeypatch.setattr(transfer_mod, "CONFIG", {**_BASE_CONFIG, "LOCAL_BUCKET": str(tmp_path)})
        monkeypatch.setattr(transfer_mod, "is_file_stable", lambda *a, **k: True)
        monkeypatch.setattr(transfer_mod, "get_ssl_verify", lambda: False)
        monkeypatch.setattr(transfer_mod, "prepare_delta_upload", lambda *a, **k: None)
        monkeypatch.setattr(transfer_mod, "post", MagicMock(side_effect=FileNotFoundError("gone")))

        assert transfer_mod.upload_file(file, check_size=False) is False

        assert [event for event, _ in emitted] == [transfer_mod.UiEventName.transfer_failed]
        assert emitted[0][1]["op"] == "upload"
        assert emitted[0][1]["file"] == file.filepath


class TestNothingToDo:
    """Tests for nothing_to_do function."""

    def test_logs_filepath(self):
        """Logs the filepath for debugging."""
        from hsync_client.transfer import nothing_to_do

        file = File(filepath="/path/to/file.txt", sha256sum="abc123", size=100)
        # Just verify it doesn't raise
        nothing_to_do(file)
