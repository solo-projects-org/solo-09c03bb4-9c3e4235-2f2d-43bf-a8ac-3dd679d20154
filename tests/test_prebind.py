"""Unit tests for the pre-binding (发布前查码绑定) phase.

These drive :mod:`app.service` directly against a SQLite file so the
pre-binding invariants can be asserted precisely:

* old names are bound before the final write transaction, in short
  transactions, and reused codes are never re-minted;
* a failure after pre-binding keeps the old detail and issues no codes;
* a name another lot mints while we pre-bind is reused in the final commit,
  ``first_import_id`` stays with the issuing lot and only codes this lot
  actually inserts count towards ``new_code_count``.
"""
from __future__ import annotations

import sqlite3
from pathlib import Path

import pytest

from app.arrow_ingest import StageCounts
from app.config import Settings
from app.db import connect, init_db, utcnow, write_txn
from app.service import (
    begin_staging,
    commit_import,
    prebind_codes,
    submit_import,
)
from tests.helpers import make_batch, make_stream

ARROW = "application/vnd.apache.arrow.stream"


@pytest.fixture()
def settings(tmp_path: Path) -> Settings:
    return Settings(
        db_path=tmp_path / "casting.db",
        tmp_dir=tmp_path / "tmp",
    )


@pytest.fixture()
def conn(settings: Settings) -> sqlite3.Connection:
    c = connect(settings.db_path, busy_timeout_ms=5_000)
    init_db(c)
    yield c
    c.close()


def _seed_committed_lot(
    conn: sqlite3.Connection,
    *,
    lot_no: str,
    names: list[str],
    import_id: int = 1,
) -> None:
    """Create an already-published import owning codes for ``names``."""
    with write_txn(conn):
        conn.execute(
            "INSERT INTO import_record(import_id, lot_no, version, status, created_at)"
            " VALUES (?, ?, 1, 'committed', ?)",
            (import_id, lot_no, utcnow()),
        )
        for local_id, name in enumerate(names, start=1):
            code = local_id
            conn.execute(
                "INSERT INTO defect_code(code, name, first_import_id, created_at)"
                " VALUES (?, ?, ?, ?)",
                (code, name, import_id, utcnow()),
            )
            conn.execute(
                "INSERT INTO import_name(import_id, local_id, name, code)"
                " VALUES (?, ?, ?, ?)",
                (import_id, local_id, name, code),
            )
        conn.execute(
            "INSERT INTO lot(lot_no, current_import_id, updated_at) VALUES (?, ?, ?)",
            (lot_no, import_id, utcnow()),
        )


def _stage_names(conn: sqlite3.Connection, import_id: int, names: list[str]) -> None:
    with write_txn(conn):
        for local_id, name in enumerate(names, start=1):
            conn.execute(
                "INSERT INTO import_name(import_id, local_id, name) VALUES (?, ?, ?)",
                (import_id, local_id, name),
            )


def test_prebind_attaches_existing_codes_in_short_transactions(conn):
    _seed_committed_lot(conn, lot_no="LOT-OLD", names=["气孔", "砂眼", "缩松"])
    import_id, _, _ = begin_staging(conn, "LOT-NEW")
    # two names already coded, one brand new; deliberately tiny pages/batches
    _stage_names(conn, import_id, ["气孔", "缩松", "全新缺陷", "砂眼"])

    bound = prebind_codes(conn, import_id=import_id, lookup_rows=2, chunk_rows=1)

    rows = {
        r["name"]: r["code"]
        for r in conn.execute(
            "SELECT name, code FROM import_name WHERE import_id = ?", (import_id,)
        )
    }
    assert bound == 3
    assert rows == {"气孔": 1, "砂眼": 2, "缩松": 3, "全新缺陷": None}
    # pre-binding never inserts into the global code table
    assert conn.execute("SELECT COUNT(*) FROM defect_code").fetchone()[0] == 3


def test_commit_only_touches_unbound_names_and_appends_in_order(conn):
    _seed_committed_lot(conn, lot_no="LOT-OLD", names=["气孔", "砂眼", "缩松"])
    import_id, version, expected = begin_staging(conn, "LOT-NEW")
    # first-appearance order: two old, two new, one old again
    names = ["气孔", "全新A", "砂眼", "全新B", "缩松"]
    _stage_names(conn, import_id, names)
    prebind_codes(conn, import_id=import_id, lookup_rows=2, chunk_rows=2)

    result = commit_import(
        conn,
        import_id=import_id,
        lot_no="LOT-NEW",
        version=version,
        expected_import_id=expected,
        counts=StageCounts(row_count=5, null_defect_count=0, distinct_name_count=5),
    )

    # only the two genuinely new codes are charged to this import
    assert result.new_code_count == 2
    global_codes = {
        r["name"]: (r["code"], r["first_import_id"])
        for r in conn.execute("SELECT name, code, first_import_id FROM defect_code")
    }
    # reused codes keep their original numbers and first_import_id = LOT-OLD (1)
    assert global_codes["气孔"] == (1, 1)
    assert global_codes["砂眼"] == (2, 1)
    assert global_codes["缩松"] == (3, 1)
    # new codes appended contiguously at the table tail, in first-appearance order
    assert global_codes["全新A"] == (4, import_id)
    assert global_codes["全新B"] == (5, import_id)


def test_failure_after_prebind_keeps_old_detail_and_issues_no_codes(
    conn, settings: Settings, tmp_path: Path
):
    _seed_committed_lot(conn, lot_no="LOT-X", names=["气孔", "砂眼"], import_id=1)
    old_detail = conn.execute(
        "SELECT lot_no, current_import_id FROM lot"
    ).fetchall()
    old_codes = conn.execute("SELECT code, name FROM defect_code").fetchall()

    import_id, version, expected = begin_staging(conn, "LOT-X")
    _stage_names(conn, import_id, ["气孔", "砂眼", "新缺陷X"])
    prebind_codes(conn, import_id=import_id)
    # pre-bound rows reference pre-existing codes; the new name is still NULL
    assert conn.execute(
        "SELECT COUNT(*) FROM import_name WHERE import_id = ? AND code IS NOT NULL",
        (import_id,),
    ).fetchone()[0] == 2

    # Simulate a storage fault at the final commit by forbidding new code
    # inserts (e.g. a disk-full policy).  Pre-bound UPDATEs are unaffected.
    conn.execute(
        "CREATE TRIGGER trg_block_inserts BEFORE INSERT ON defect_code"
        " BEGIN SELECT RAISE(ABORT, 'simulated storage fault'); END"
    )
    with pytest.raises(sqlite3.Error):
        commit_import(
            conn,
            import_id=import_id,
            lot_no="LOT-X",
            version=version,
            expected_import_id=expected,
            counts=StageCounts(row_count=3, null_defect_count=0, distinct_name_count=3),
        )
    conn.execute("DROP TRIGGER trg_block_inserts")

    # the failed import's private rows are gone ...
    rec = conn.execute(
        "SELECT status, error FROM import_record WHERE import_id = ?", (import_id,)
    ).fetchone()
    assert rec["status"] == "failed"
    assert rec["error"]
    assert conn.execute(
        "SELECT COUNT(*) FROM import_name WHERE import_id = ?", (import_id,)
    ).fetchone()[0] == 0
    # ... while the previous detail and the code table are untouched
    assert conn.execute("SELECT lot_no, current_import_id FROM lot").fetchall() == old_detail
    assert conn.execute("SELECT code, name FROM defect_code").fetchall() == old_codes
    names = {r["name"] for r in conn.execute("SELECT name FROM defect_code")}
    assert "新缺陷X" not in names


def test_name_issued_by_another_lot_during_prebind_is_reused(
    conn, settings: Settings, tmp_path: Path
):
    # LOT-A publishes first and owns 气孔 (code 1)
    _seed_committed_lot(conn, lot_no="LOT-A", names=["气孔"], import_id=1)

    import_id_b, version_b, expected_b = begin_staging(conn, "LOT-B")
    _stage_names(conn, import_id_b, ["气孔", "共享新缺陷"])
    # Pre-binding resolves only what exists so far; 共享新缺陷 stays unbound.
    prebind_codes(conn, import_id=import_id_b)

    # LOT-C now commits the shared brand-new name before LOT-B's final commit.
    import_id_c, version_c, expected_c = begin_staging(conn, "LOT-C")
    _stage_names(conn, import_id_c, ["共享新缺陷"])
    result_c = commit_import(
        conn,
        import_id=import_id_c,
        lot_no="LOT-C",
        version=version_c,
        expected_import_id=expected_c,
        counts=StageCounts(row_count=1, null_defect_count=0, distinct_name_count=1),
    )
    assert result_c.new_code_count == 1

    # LOT-B's final commit must reuse LOT-C's code rather than mint another.
    result_b = commit_import(
        conn,
        import_id=import_id_b,
        lot_no="LOT-B",
        version=version_b,
        expected_import_id=expected_b,
        counts=StageCounts(row_count=2, null_defect_count=0, distinct_name_count=2),
    )
    assert result_b.new_code_count == 0  # everything reused, nothing issued

    rows = {
        r["name"]: (r["code"], r["first_import_id"])
        for r in conn.execute("SELECT name, code, first_import_id FROM defect_code")
    }
    assert rows["共享新缺陷"] == (2, import_id_c)  # first issuer keeps ownership
    bound = {
        r["name"]: r["code"]
        for r in conn.execute(
            "SELECT name, code FROM import_name WHERE import_id = ?", (import_id_b,)
        )
    }
    assert bound == {"气孔": 1, "共享新缺陷": 2}


def test_submit_import_end_to_end_with_old_code_reuse(settings: Settings, tmp_path: Path):
    """Full HTTP-less pipeline: a big re-report mostly reuses old codes."""
    bootstrap = connect(settings.db_path)
    try:
        init_db(bootstrap)
    finally:
        bootstrap.close()
    first_stream = make_stream(
        [
            make_batch(
                ["P-1", "P-2", "P-3"],
                [None, None, None],
                dictionary=["气孔", "砂眼"],
                indices=[0, 1, 0],
            )
        ]
    )
    first = submit_import(settings, "LOT-1", _write(tmp_path, "v1.arrow", first_stream))
    assert first.new_code_count == 2

    # Re-report: old names plus one brand-new name; only the new one is issued.
    second_stream = make_stream(
        [
            make_batch(
                ["Q-1", "Q-2", "Q-3", "Q-4"],
                [None] * 4,
                dictionary=["气孔", "砂眼", "冷隔"],
                indices=[0, 1, 0, 2],
            )
        ]
    )
    second = submit_import(settings, "LOT-1", _write(tmp_path, "v2.arrow", second_stream))
    assert second.status == "committed"
    assert second.new_code_count == 1

    c = connect(settings.db_path)
    try:
        rows = {
            r["name"]: (r["code"], r["first_import_id"])
            for r in c.execute("SELECT name, code, first_import_id FROM defect_code")
        }
        assert rows["气孔"] == (1, first.import_id)
        assert rows["砂眼"] == (2, first.import_id)
        assert rows["冷隔"] == (3, second.import_id)
    finally:
        c.close()


def _write(tmp_path: Path, name: str, payload: bytes) -> Path:
    path = tmp_path / name
    path.write_bytes(payload)
    return path
