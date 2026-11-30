"""
Regression tests for resumable upload support in P2P master mode.

Verifies that the P2P master's _handle_upload supports offset-based resume,
mirroring the central hsync-server's behavior:
- GET /files/upload-status reports .part size for resume
- POST /files with offset > 0 appends to .part (not truncate)
- Incomplete uploads return 202 with the new offset
- Complete resumed uploads return 201 with correct SHA-256
- Compressed + offset > 0 is rejected
- Offset mismatch (the .part grew past the probed offset, or it is gone)
  returns 202 with the true offset and keeps the .part, so the peer resumes
- Concurrent uploads of the same path are serialized per destination
"""

import time
from pathlib import Path
from unittest.mock import patch

import pytest

from hsync_client.p2p_peers import get_free_port
from hsync_client.p2p_server import P2PServer

from .p2p_helpers import unauth_write_config


def _wait_for_release(part_file) -> bool:
    """Wait for the handler's ``finally`` to release the artifact.

    The response is sent before the request handler returns, so the client can
    observe the 201/202 while the server thread is still in its cleanup.
    """
    from hsync_client.utils.paths import is_inflight_partial

    deadline = time.monotonic() + 5.0
    while time.monotonic() < deadline:
        if not is_inflight_partial(str(part_file)):
            return True
        time.sleep(0.01)
    return False


class TestLANResumableUpload:
    """Tests for resumable upload in P2P master mode."""

    @pytest.fixture
    def server(self):
        """Create and start a test server."""
        port = get_free_port()
        server = P2PServer(port=port)
        server.start()
        yield server, port
        server.stop()

    @pytest.fixture
    def config(self, tmp_path):
        """Base CONFIG for P2P master tests."""
        return unauth_write_config(tmp_path)

    def _upload_url(self, port: int) -> str:
        return f"http://localhost:{port}/api/v1/buckets/test/files"

    def _status_url(self, port: int) -> str:
        return f"http://localhost:{port}/api/v1/buckets/test/files/upload-status"

    def test_upload_status_new_file(self, server, tmp_path, config):
        """upload-status returns 'new' when no file or .part exists."""
        import requests

        _, port = server
        with patch("hsync_client.p2p_server.CONFIG", config):
            resp = requests.get(
                self._status_url(port),
                params={"filename": "newfile.txt", "sha256sum": "a" * 64, "size": 100},
                timeout=5,
            )
            assert resp.status_code == 200
            data = resp.json()
            assert data["status"] == "new"
            assert data["offset"] == 0

    def test_upload_status_complete(self, server, tmp_path, config):
        """upload-status returns 'complete' when file exists with matching SHA."""
        import requests

        _, port = server
        content = b"hello world"
        test_file = tmp_path / "complete.txt"
        test_file.write_bytes(content)

        import hashlib

        sha = hashlib.sha256(content).hexdigest()

        with patch("hsync_client.p2p_server.CONFIG", config):
            resp = requests.get(
                self._status_url(port),
                params={"filename": "complete.txt", "sha256sum": sha, "size": len(content)},
                timeout=5,
            )
            assert resp.status_code == 200
            data = resp.json()
            assert data["status"] == "complete"

    def test_partial_upload_returns_202(self, server, tmp_path, config):
        """Uploading less data than declared size returns 202 with offset."""
        import requests

        _, port = server
        content = b"partial content chunk 1"
        declared_size = 1000  # much larger than actual content

        import hashlib

        sha = hashlib.sha256(
            b"partial content chunk 1" + b"\x00" * (declared_size - len(content))
        ).hexdigest()

        with patch("hsync_client.p2p_server.CONFIG", config):
            # Upload first chunk with offset=0
            files = {"file": ("bigfile.txt", content)}
            data = {
                "cid": "test_cid_12345678901",
                "path": "",
                "size": str(declared_size),
                "sha256sum": sha,
                "permissions": "644",
                "offset": "0",
                "mtime": str(int(time.time())),
                "ctime": str(int(time.time())),
                "vclock": "",
                "version_id": "",
                "corrected_mtime": "0",
            }
            resp = requests.post(self._upload_url(port), files=files, data=data, timeout=5)

            # Should return 202 (partial)
            assert resp.status_code == 202, f"Expected 202, got {resp.status_code}: {resp.text}"
            result = resp.json()
            assert "offset" in result
            assert result["offset"] == len(content)
            assert "remaining" in result

            # .part file should exist
            part_file = tmp_path / "bigfile.txt.part"
            assert part_file.exists()
            assert part_file.stat().st_size == len(content)

    def test_resume_upload_completes(self, server, tmp_path, config):
        """Resuming an interrupted upload completes the file."""
        import requests

        _, port = server
        chunk1 = b"first chunk of data "
        chunk2 = b"second chunk of data"
        full_content = chunk1 + chunk2

        import hashlib

        sha = hashlib.sha256(full_content).hexdigest()

        with patch("hsync_client.p2p_server.CONFIG", config):
            # Step 1: Upload first chunk (partial)
            files = {"file": ("resume.txt", chunk1)}
            data = {
                "cid": "test_cid_12345678901",
                "path": "",
                "size": str(len(full_content)),
                "sha256sum": sha,
                "permissions": "644",
                "offset": "0",
                "mtime": str(int(time.time())),
                "ctime": str(int(time.time())),
                "vclock": "",
                "version_id": "",
                "corrected_mtime": "0",
            }
            resp = requests.post(self._upload_url(port), files=files, data=data, timeout=5)
            assert resp.status_code == 202

            # Step 2: Check upload-status
            resp = requests.get(
                self._status_url(port),
                params={"filename": "resume.txt", "sha256sum": sha, "size": len(full_content)},
                timeout=5,
            )
            assert resp.status_code == 200
            status_data = resp.json()
            assert status_data["status"] == "resumable"
            assert status_data["offset"] == len(chunk1)

            # Step 3: Resume with second chunk
            files = {"file": ("resume.txt", chunk2)}
            data["offset"] = str(len(chunk1))
            resp = requests.post(self._upload_url(port), files=files, data=data, timeout=5)

            # Should return 201 (created)
            assert resp.status_code == 201, f"Expected 201, got {resp.status_code}: {resp.text}"

            # Final file should exist with correct content
            final_file = tmp_path / "resume.txt"
            assert final_file.exists()
            assert final_file.read_bytes() == full_content

            # .part file should be gone
            part_file = tmp_path / "resume.txt.part"
            assert not part_file.exists()

    def test_a_full_length_name_resumes_through_a_compact_part(self, server, tmp_path, config):
        """A 255-byte filename streams, resumes and commits like any other.

        The sibling artifact cannot carry the suffix at the component limit, so
        the master must resolve the bounded name for the append, the status probe
        and the final cleanup alike.
        """
        import hashlib

        import requests
        from hsync_common.path_validation import is_internal_name
        from hsync_common.transfer_paths import transfer_sidecar

        from hsync_client.constants import PARTIAL_DOWNLOAD_SUFFIX

        _, port = server
        name = "f" * 255
        chunk1 = b"first chunk of data "
        chunk2 = b"second chunk of data"
        full = chunk1 + chunk2
        sha = hashlib.sha256(full).hexdigest()
        part = Path(transfer_sidecar(str(tmp_path / name), PARTIAL_DOWNLOAD_SUFFIX))
        data = {
            "cid": "test_cid_12345678901",
            "path": "",
            "size": str(len(full)),
            "sha256sum": sha,
            "permissions": "644",
            "offset": "0",
            "mtime": str(int(time.time())),
            "ctime": str(int(time.time())),
            "vclock": "",
            "version_id": "",
            "corrected_mtime": "0",
        }

        with patch("hsync_client.p2p_server.CONFIG", config):
            resp = requests.post(
                self._upload_url(port),
                files={"file": (name, chunk1)},
                data=data,
                timeout=5,
            )
            assert resp.status_code == 202, resp.text
            assert part.exists() and part.stat().st_size == len(chunk1)
            assert is_internal_name(part.name)
            assert len(part.name.encode()) <= 255

            resp = requests.get(
                self._status_url(port),
                params={"filename": name, "sha256sum": sha, "size": len(full)},
                timeout=5,
            )
            assert resp.status_code == 200
            assert resp.json()["status"] == "resumable"
            assert resp.json()["offset"] == len(chunk1)

            data["offset"] = str(len(chunk1))
            resp = requests.post(
                self._upload_url(port),
                files={"file": (name, chunk2)},
                data=data,
                timeout=5,
            )
            assert resp.status_code == 201, resp.text

        assert (tmp_path / name).read_bytes() == full
        assert not part.exists()

    def test_the_streamed_part_is_registered_while_the_upload_runs(self, server, tmp_path, config):
        """The serving role's sweep must never delete a live upload.

        The local pass runs ``_cleanup_partial_files`` on the resync interval: an
        inbound upload announces its ``.part`` for the whole request, so the sweep
        skips it, and the registration does not outlive the writer.
        """
        import hashlib

        import requests

        from hsync_client.p2p_server import P2PEndpointMixin
        from hsync_client.utils.paths import is_inflight_partial

        _, port = server
        content = b"payload"
        sha = hashlib.sha256(content).hexdigest()
        part_file = tmp_path / "inflight.txt.part"
        registered: list[bool] = []
        original = P2PEndpointMixin._finalize_upload

        def _spy(handler, ctx, form_fields):
            registered.append(is_inflight_partial(str(part_file)))
            return original(handler, ctx, form_fields)

        with (
            patch("hsync_client.p2p_server.CONFIG", config),
            patch.object(P2PEndpointMixin, "_finalize_upload", _spy),
        ):
            resp = requests.post(
                self._upload_url(port),
                files={"file": ("inflight.txt", content)},
                data={
                    "cid": "test_cid_12345678901",
                    "path": "",
                    "size": str(len(content)),
                    "sha256sum": sha,
                    "permissions": "644",
                    "offset": "0",
                    "mtime": str(int(time.time())),
                    "ctime": str(int(time.time())),
                    "vclock": "",
                    "version_id": "",
                    "corrected_mtime": "0",
                },
                timeout=5,
            )

        assert resp.status_code == 201, resp.text
        assert registered == [True]
        assert _wait_for_release(part_file)

    def test_a_kept_part_is_released_for_a_later_sweep(self, server, tmp_path, config):
        """A 202 answer keeps the ``.part`` but no writer owns it any more."""
        import hashlib

        import requests

        _, port = server
        chunk = b"first chunk"
        declared = 1000
        sha = hashlib.sha256(chunk + b"\x00" * (declared - len(chunk))).hexdigest()
        part_file = tmp_path / "kept.txt.part"

        with patch("hsync_client.p2p_server.CONFIG", config):
            resp = requests.post(
                self._upload_url(port),
                files={"file": ("kept.txt", chunk)},
                data={
                    "cid": "test_cid_12345678901",
                    "path": "",
                    "size": str(declared),
                    "sha256sum": sha,
                    "permissions": "644",
                    "offset": "0",
                    "mtime": str(int(time.time())),
                    "ctime": str(int(time.time())),
                    "vclock": "",
                    "version_id": "",
                    "corrected_mtime": "0",
                },
                timeout=5,
            )

        assert resp.status_code == 202, resp.text
        assert part_file.exists()
        assert _wait_for_release(part_file)

    def test_compressed_offset_rejected(self, server, tmp_path, config):
        """Compressed upload with offset > 0 is rejected."""
        import requests

        _, port = server
        content = b"some compressed content"

        with patch("hsync_client.p2p_server.CONFIG", config):
            files = {"file": ("compressed.txt", content)}
            data = {
                "cid": "test_cid_12345678901",
                "path": "",
                "size": "100",
                "sha256sum": "a" * 64,
                "permissions": "644",
                "offset": "50",
                "compressed": "true",
                "compressed_size": str(len(content)),
                "mtime": str(int(time.time())),
                "ctime": str(int(time.time())),
                "vclock": "",
                "version_id": "",
                "corrected_mtime": "0",
            }
            resp = requests.post(self._upload_url(port), files=files, data=data, timeout=5)
            assert resp.status_code == 400

    def test_offset_mismatch_returns_202_with_the_true_offset(self, server, tmp_path, config):
        """A diverged .part is answered with its true offset (resync).

        When the .part grew past the offset the peer probed (a duplicate
        uploader appended bytes), the master consumes and discards the body
        and answers 202 with the .part's true offset so the peer re-probes
        and resumes; the partial file is never deleted.
        """
        import requests

        _, port = server
        part_file = tmp_path / "mismatch.txt.part"
        part_file.write_bytes(b"x" * 100)

        with patch("hsync_client.p2p_server.CONFIG", config):
            files = {"file": ("mismatch.txt", b"new data")}
            data = {
                "cid": "test_cid_12345678901",
                "path": "",
                "size": "200",
                "sha256sum": "a" * 64,
                "permissions": "644",
                "offset": "50",  # stale — .part holds 100 bytes
                "mtime": str(int(time.time())),
                "ctime": str(int(time.time())),
                "vclock": "",
                "version_id": "",
                "corrected_mtime": "0",
            }
            resp = requests.post(self._upload_url(port), files=files, data=data, timeout=5)
            assert resp.status_code == 202, f"Expected 202, got {resp.status_code}: {resp.text}"
            body = resp.json()
            assert body["offset"] == 100
            assert body["remaining"] == 100
            # The .part survives for the follow-up resume attempt.
            assert part_file.exists()
            assert part_file.stat().st_size == 100

    def test_resume_without_part_resyncs_to_zero(self, server, tmp_path, config):
        """offset>0 with no .part is a stale probe too: 202 offset 0, not a
        permanent 400 (the peer re-probes and starts fresh or finds the file
        already complete)."""
        import requests

        _, port = server
        with patch("hsync_client.p2p_server.CONFIG", config):
            files = {"file": ("noresume.txt", b"new data")}
            data = {
                "cid": "test_cid_12345678901",
                "path": "",
                "size": "200",
                "sha256sum": "a" * 64,
                "permissions": "644",
                "offset": "50",
                "mtime": str(int(time.time())),
                "ctime": str(int(time.time())),
                "vclock": "",
                "version_id": "",
                "corrected_mtime": "0",
            }
            resp = requests.post(self._upload_url(port), files=files, data=data, timeout=5)
            assert resp.status_code == 202, f"Expected 202, got {resp.status_code}: {resp.text}"
            body = resp.json()
            assert body["offset"] == 0
            assert body["remaining"] == 200

    def test_concurrent_uploads_of_the_same_path_are_serialized(self, server, tmp_path, config):
        """Two uploads of one path cannot append to the same .part at once.

        A duplicate trigger (watcher + full sync racing the master) would give
        the second writer a stale offset; the per-path lock serializes them so
        the loser re-probes instead of corrupting the partial file.
        """
        import hashlib
        import threading

        import requests

        from hsync_client.p2p_server import _path_lock_for

        _, port = server
        lock = _path_lock_for(str(tmp_path / "locked.txt"))
        lock.acquire()
        finished = threading.Event()

        def upload() -> None:
            try:
                with patch("hsync_client.p2p_server.CONFIG", config):
                    requests.post(
                        self._upload_url(port),
                        files={"file": ("locked.txt", b"data")},
                        data={
                            "cid": "test_cid_12345678901",
                            "path": "",
                            "size": "4",
                            "sha256sum": hashlib.sha256(b"data").hexdigest(),
                            "permissions": "644",
                            "offset": "0",
                            "mtime": str(int(time.time())),
                            "ctime": str(int(time.time())),
                            "vclock": "",
                            "version_id": "",
                            "corrected_mtime": "0",
                        },
                        timeout=5,
                    )
            finally:
                finished.set()

        thread = threading.Thread(target=upload)
        thread.start()
        assert not finished.wait(0.5), "the upload bypassed the per-path lock"
        lock.release()
        assert finished.wait(5.0)
        thread.join()
