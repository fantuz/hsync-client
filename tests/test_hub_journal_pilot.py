# SPDX-License-Identifier: BSD-3-Clause
"""Recovery invariants for the benchmark-only upload intent table."""

import os
import sqlite3
import subprocess
import sys
from pathlib import Path

import pytest

from bench.hub_journal_pilot import Intent, IntentJournal


def intent() -> Intent:
    return Intent("folder", "hub", "bucket", "one.bin", "v1", 32, "a" * 64)


@pytest.mark.parametrize(
    "field,value",
    [("folder_id", "other-folder"), ("hub_id", "other-hub"), ("bucket", "other-bucket")],
)
def test_same_path_on_other_target_is_independent(tmp_path, field, value):
    first = intent()
    other = first._replace(**{field: value})
    with IntentJournal(tmp_path / "state.db") as journal:
        journal.begin_many([first, other, first])
        assert journal.pending(*first[:3]) == [first]
        assert journal.pending(*other[:3]) == [other]
        journal.finish_many([first])
        assert not journal.pending(*first[:3])
        assert journal.pending(*other[:3]) == [other]


@pytest.mark.parametrize("field,value", [("version", "v2"), ("size", 34), ("sha256", "b" * 64)])
def test_stale_completion_keeps_new_intent(tmp_path, field, value):
    old = intent()
    new = old._replace(**{field: value})
    path = tmp_path / "state.db"
    with IntentJournal(path) as journal:
        journal.begin_many([old])
        journal.begin_many([new])
        journal.finish_many([old])
    with IntentJournal(path) as reopened:
        assert reopened.pending(*old[:3]) == [new]
        reopened.finish_many([new, new])
        assert not reopened.pending(*old[:3])


def test_failed_group_rolls_back(tmp_path):
    row = intent()
    with IntentJournal(tmp_path / "state.db") as journal:
        # The failing binding arrives after the first INSERT has executed.
        with pytest.raises(sqlite3.IntegrityError):
            journal.begin_many([row, row._replace(path=None)])
        assert not journal.pending(*row[:3])
        journal.begin_many([row])
        assert journal.pending(*row[:3]) == [row]


def test_process_exit_before_group_commit_preserves_last_commit(tmp_path):
    row = intent()
    db_path = tmp_path / "state.db"
    with IntentJournal(db_path) as journal:
        journal.begin_many([row])
    worker = """
import os, sys
from pathlib import Path
from bench.hub_journal_pilot import IntentJournal

with IntentJournal(Path(sys.argv[1])) as journal:
    first, = journal.pending('folder', 'hub', 'bucket')
    def acknowledgements():
        yield first
        os._exit(73)
    journal.finish_many(acknowledgements())
"""
    result = subprocess.run(
        [sys.executable, "-c", worker, str(db_path)],
        env={**os.environ, "PYTHONPATH": str(Path(__file__).resolve().parents[1])},
        cwd=tmp_path,
        timeout=10,
        check=False,
    )
    assert result.returncode == 73
    with IntentJournal(db_path) as reopened:
        assert reopened.pending(*row[:3]) == [row]
