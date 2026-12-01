"""Import orchestration: staging, commit and failure handling."""
from __future__ import annotations

import sqlite3
from dataclasses import dataclass
from pathlib import Path

from .arrow_ingest import ImportProblem, StageCounts, stage_stream
from .config import Settings
from .db import connect, utcnow, write_txn


class LotConflict(Exception):
    """A concurrent import already owns the lot, or the expected base moved."""

    def __init__(self, message: str, *, import_id: int | None = None) -> None:
        super().__init__(message)
        self.import_id = import_id


@dataclass(frozen=True)
class ImportResult:
    import_id: int
    lot_no: str
    version: int
    status: str
    row_count: int
    null_defect_count: int
    distinct_name_count: int
    new_code_count: int

    def as_dict(self) -> dict:
        return {
            "import_id": self.import_id,
            "lot_no": self.lot_no,
            "version": self.version,
            "status": self.status,
            "row_count": self.row_count,
            "null_defect_count": self.null_defect_count,
            "distinct_name_count": self.distinct_name_count,
            "new_code_count": self.new_code_count,
        }


def _fail_import(conn: sqlite3.Connection, import_id: int, error: str) -> None:
    """Mark a staging import failed and drop its private rows.

    Codes are never attached before commit, so a failed import cannot leak a
    name into the global code table.  The status check keeps this a no-op for
    imports that already committed.
    """
    with write_txn(conn):
        row = conn.execute(
            "SELECT status FROM import_record WHERE import_id = ?", (import_id,)
        ).fetchone()
        if row is None or row["status"] != "staging":
            return
        conn.execute("DELETE FROM detail WHERE import_id = ?", (import_id,))
        conn.execute("DELETE FROM import_name WHERE import_id = ?", (import_id,))
        conn.execute(
            "UPDATE import_record SET status = 'failed', error = ?, finished_at = ?"
            " WHERE import_id = ?",
            (error[:2000], utcnow(), import_id),
        )


def begin_staging(conn: sqlite3.Connection, lot_no: str) -> tuple[int, int, int | None]:
    """Reserve a new import version for the lot.

    Only one import may be staging per lot at a time, which keeps version
    numbers meaningful and makes a concurrent 换报 fail fast instead of
    interleaving two replacements.
    """
    with write_txn(conn):
        active = conn.execute(
            "SELECT import_id FROM import_record WHERE lot_no = ? AND status = 'staging'",
            (lot_no,),
        ).fetchone()
        if active is not None:
            raise LotConflict(
                f"lot {lot_no!r} already has import {active['import_id']} in progress",
                import_id=active["import_id"],
            )
        row = conn.execute(
            "SELECT COALESCE(MAX(version), 0) AS v FROM import_record WHERE lot_no = ?",
            (lot_no,),
        ).fetchone()
        version = int(row["v"]) + 1
        current = conn.execute(
            "SELECT current_import_id FROM lot WHERE lot_no = ?", (lot_no,)
        ).fetchone()
        expected = current["current_import_id"] if current else None
        import_id = int(
            conn.execute(
                "INSERT INTO import_record(lot_no, version, status, created_at)"
                " VALUES (?, ?, 'staging', ?)",
                (lot_no, version, utcnow()),
            ).lastrowid
        )
    return import_id, version, expected


def commit_import(
    conn: sqlite3.Connection,
    *,
    import_id: int,
    lot_no: str,
    version: int,
    expected_import_id: int | None,
    counts: StageCounts,
) -> ImportResult:
    """Atomically attach codes, swap the lot's visible detail and finish.

    Everything happens under one BEGIN IMMEDIATE transaction, so a reader sees
    either the previous import entirely or the new one entirely — never new
    detail with missing codes.
    """
    try:
        with write_txn(conn):
            record = conn.execute(
                "SELECT status FROM import_record WHERE import_id = ?", (import_id,)
            ).fetchone()
            if record is None or record["status"] != "staging":
                raise LotConflict(
                    f"import {import_id} is not staging (status="
                    f"{record['status'] if record else 'missing'})"
                )

            actual = conn.execute(
                "SELECT current_import_id FROM lot WHERE lot_no = ?", (lot_no,)
            ).fetchone()
            actual_current = actual["current_import_id"] if actual else None
            if actual_current != expected_import_id:
                raise LotConflict(
                    f"lot {lot_no!r} moved from import {expected_import_id} to "
                    f"{actual_current} while this import was staging"
                )

            new_codes = 0
            names = conn.execute(
                "SELECT local_id, name FROM import_name WHERE import_id = ?"
                " ORDER BY local_id",
                (import_id,),
            ).fetchall()
            for name_row in names:
                existing = conn.execute(
                    "SELECT code FROM defect_code WHERE name = ?",
                    (name_row["name"],),
                ).fetchone()
                if existing is None:
                    next_code = conn.execute(
                        "SELECT COALESCE(MAX(code), 0) + 1 AS c FROM defect_code"
                    ).fetchone()["c"]
                    conn.execute(
                        "INSERT INTO defect_code(code, name, first_import_id, created_at)"
                        " VALUES (?, ?, ?, ?)",
                        (next_code, name_row["name"], import_id, utcnow()),
                    )
                    code = int(next_code)
                    new_codes += 1
                else:
                    code = int(existing["code"])
                conn.execute(
                    "UPDATE import_name SET code = ? WHERE import_id = ? AND local_id = ?",
                    (code, import_id, name_row["local_id"]),
                )

            if expected_import_id is not None:
                conn.execute(
                    "UPDATE import_record SET status = 'superseded', finished_at = ?"
                    " WHERE import_id = ? AND status = 'committed'",
                    (utcnow(), expected_import_id),
                )
            conn.execute(
                "UPDATE import_record SET status = 'committed', new_code_count = ?,"
                " row_count = ?, null_defect_count = ?, distinct_name_count = ?,"
                " finished_at = ? WHERE import_id = ?",
                (
                    new_codes,
                    counts.row_count,
                    counts.null_defect_count,
                    counts.distinct_name_count,
                    utcnow(),
                    import_id,
                ),
            )
            conn.execute(
                "INSERT INTO lot(lot_no, current_import_id, updated_at) VALUES (?, ?, ?)"
                " ON CONFLICT(lot_no) DO UPDATE SET"
                " current_import_id = excluded.current_import_id,"
                " updated_at = excluded.updated_at",
                (lot_no, import_id, utcnow()),
            )
    except LotConflict:
        _fail_import(conn, import_id, "conflict: lot changed or import no longer staging")
        raise
    except Exception as exc:
        _fail_import(conn, import_id, f"commit failed: {exc}")
        raise

    return ImportResult(
        import_id=import_id,
        lot_no=lot_no,
        version=version,
        status="committed",
        row_count=counts.row_count,
        null_defect_count=counts.null_defect_count,
        distinct_name_count=counts.distinct_name_count,
        new_code_count=new_codes,
    )


def submit_import(
    settings: Settings,
    lot_no: str,
    stream_path: Path,
    *,
    client_expected_import_id: int | None = None,
) -> ImportResult:
    conn = connect(
        settings.db_path,
        busy_timeout_ms=settings.busy_timeout_ms,
    )
    try:
        import_id, version, expected = begin_staging(conn, lot_no)
        if (
            client_expected_import_id is not None
            and expected != client_expected_import_id
        ):
            # The caller wanted to replace a specific published import; the lot
            # has moved on since they looked.  Fail before touching data.
            _fail_import(
                conn,
                import_id,
                f"expected current import {client_expected_import_id}, found {expected}",
            )
            raise LotConflict(
                f"lot {lot_no!r} current import is {expected},"
                f" not the expected {client_expected_import_id}"
            )
        try:
            counts = stage_stream(
                conn,
                import_id,
                stream_path,
                chunk_rows=settings.stage_chunk_rows,
                throttle_ms=settings.stage_throttle_ms,
            )
        except ImportProblem as exc:
            _fail_import(conn, import_id, f"invalid stream: {exc}")
            raise
        except Exception as exc:
            # Storage faults propagate unchanged so the API can answer 503
            # rather than blaming the uploaded payload.
            _fail_import(conn, import_id, f"staging failed: {exc}")
            raise
        return commit_import(
            conn,
            import_id=import_id,
            lot_no=lot_no,
            version=version,
            expected_import_id=expected,
            counts=counts,
        )
    finally:
        conn.close()


def recover_stale_imports(settings: Settings) -> int:
    """Fail imports left in `staging` by a previous process.

    Safe with exactly one application process (see docker-compose.yml).
    """
    conn = connect(settings.db_path, busy_timeout_ms=settings.busy_timeout_ms)
    try:
        with write_txn(conn):
            rows = conn.execute(
                "SELECT import_id FROM import_record WHERE status = 'staging'"
            ).fetchall()
            for row in rows:
                conn.execute("DELETE FROM detail WHERE import_id = ?", (row["import_id"],))
                conn.execute(
                    "DELETE FROM import_name WHERE import_id = ?", (row["import_id"],)
                )
                conn.execute(
                    "UPDATE import_record SET status = 'failed',"
                    " error = 'recovered: process restarted during staging',"
                    " finished_at = ? WHERE import_id = ?",
                    (utcnow(), row["import_id"]),
                )
        return len(rows)
    finally:
        conn.close()
