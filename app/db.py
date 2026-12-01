"""SQLite schema and connection helpers.

Two invariants shape the schema:

* ``defect_code`` is append-only.  Triggers reject UPDATE/DELETE so an issued
  code can never be repointed at a different name.
* ``import_record``/``detail``/``import_name`` are multi-version per lot.  Readers
  resolve "the current import" through ``lot.current_import_id``; staging rows of
  an import that is not current are simply invisible.
"""
from __future__ import annotations

import sqlite3
from datetime import datetime, timezone
from pathlib import Path

SCHEMA = """
CREATE TABLE IF NOT EXISTS defect_code (
    code            INTEGER PRIMARY KEY,
    name            TEXT NOT NULL UNIQUE,
    first_import_id INTEGER NOT NULL,
    created_at      TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS lot (
    lot_no            TEXT PRIMARY KEY,
    current_import_id INTEGER,
    updated_at        TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS import_record (
    import_id          INTEGER PRIMARY KEY AUTOINCREMENT,
    lot_no             TEXT NOT NULL,
    version            INTEGER NOT NULL,
    status             TEXT NOT NULL
                       CHECK (status IN ('staging', 'committed', 'failed', 'superseded')),
    row_count          INTEGER NOT NULL DEFAULT 0,
    null_defect_count  INTEGER NOT NULL DEFAULT 0,
    distinct_name_count INTEGER NOT NULL DEFAULT 0,
    new_code_count     INTEGER NOT NULL DEFAULT 0,
    error              TEXT,
    created_at         TEXT NOT NULL,
    finished_at        TEXT,
    UNIQUE (lot_no, version)
);
CREATE INDEX IF NOT EXISTS idx_import_lot ON import_record(lot_no, version);

-- Per-import local id -> defect name.  `code` starts NULL; codes that already
-- exist in the global table are pre-bound in short transactions after staging,
-- and the remaining brand-new codes are attached in the single commit
-- transaction.  A failed import never inserts a row into defect_code, so it
-- cannot contribute a name to the global table.
CREATE TABLE IF NOT EXISTS import_name (
    import_id INTEGER NOT NULL,
    local_id  INTEGER NOT NULL,
    name      TEXT NOT NULL,
    code      INTEGER,
    PRIMARY KEY (import_id, local_id),
    UNIQUE (import_id, name)
);
CREATE INDEX IF NOT EXISTS idx_import_name_code ON import_name(import_id, code);

CREATE TABLE IF NOT EXISTS detail (
    import_id     INTEGER NOT NULL,
    row_no        INTEGER NOT NULL,   -- row ordinal within the whole stream
    segment_no    INTEGER NOT NULL,   -- record-batch ordinal within the stream
    segment_row   INTEGER NOT NULL,   -- row ordinal within that record batch
    part_no       TEXT,               -- 工件号, NULL preserved
    line_no       TEXT,               -- 产线, optional column, NULL preserved
    local_name_id INTEGER,            -- NULL => defect name was NULL
    PRIMARY KEY (import_id, row_no)
);
CREATE INDEX IF NOT EXISTS idx_detail_name ON detail(import_id, local_name_id);

CREATE TRIGGER IF NOT EXISTS trg_defect_code_no_update
BEFORE UPDATE ON defect_code
BEGIN
    SELECT RAISE(ABORT, 'defect_code is append-only: issued codes are immutable');
END;

CREATE TRIGGER IF NOT EXISTS trg_defect_code_no_delete
BEFORE DELETE ON defect_code
BEGIN
    SELECT RAISE(ABORT, 'defect_code is append-only: issued codes are immutable');
END;
"""


def utcnow() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds")


def connect(
    db_path: Path | str,
    *,
    busy_timeout_ms: int = 30_000,
    ensure_wal: bool = False,
) -> sqlite3.Connection:
    path = Path(db_path)
    path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(
        str(path),
        timeout=busy_timeout_ms / 1000.0,
        isolation_level=None,  # explicit transactions only
    )
    conn.row_factory = sqlite3.Row
    conn.execute(f"PRAGMA busy_timeout={int(busy_timeout_ms)}")
    conn.execute("PRAGMA synchronous=NORMAL")
    if ensure_wal:
        # WAL is persistent in the database file; set once at startup so
        # per-request connections do not need a writer lock to enable it.
        conn.execute("PRAGMA journal_mode=WAL")
    return conn


def init_db(conn: sqlite3.Connection) -> None:
    conn.executescript(SCHEMA)


class txn:  # noqa: N801 - used as a context manager, lower-case reads better
    """Explicit transaction context manager.

    ``immediate=True`` issues BEGIN IMMEDIATE so the write lock is taken up
    front (short, predictable writer transactions; readers are never blocked
    under WAL).
    """

    def __init__(self, conn: sqlite3.Connection, *, immediate: bool = False) -> None:
        self.conn = conn
        self.begin_sql = "BEGIN IMMEDIATE" if immediate else "BEGIN"

    def __enter__(self) -> sqlite3.Connection:
        self.conn.execute(self.begin_sql)
        return self.conn

    def __exit__(self, exc_type, exc, tb) -> bool:
        if self.conn.in_transaction:
            self.conn.execute("COMMIT" if exc_type is None else "ROLLBACK")
        return False


def read_txn(conn: sqlite3.Connection) -> txn:
    return txn(conn)


def write_txn(conn: sqlite3.Connection) -> txn:
    return txn(conn, immediate=True)
