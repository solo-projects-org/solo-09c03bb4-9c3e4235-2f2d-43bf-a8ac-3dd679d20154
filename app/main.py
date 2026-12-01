"""FastAPI application for the casting defect warehouse."""
from __future__ import annotations

import os
import sqlite3
import tempfile
from contextlib import asynccontextmanager
from pathlib import Path

from fastapi import FastAPI, HTTPException, Query, Request
from fastapi.responses import JSONResponse, PlainTextResponse
from starlette.concurrency import run_in_threadpool

from .arrow_ingest import ImportProblem
from .config import Settings, load_settings
from .db import connect, init_db, read_txn
from .service import (
    LotConflict,
    recover_stale_imports,
    submit_import,
)

ARROW_CONTENT_TYPES = {
    "application/vnd.apache.arrow.stream",
    "application/octet-stream",
    "application/arrow",
    "application/x-arrow",
}

settings: Settings = load_settings()


@asynccontextmanager
async def lifespan(app: FastAPI):
    settings.tmp_dir.mkdir(parents=True, exist_ok=True)
    conn = connect(settings.db_path, busy_timeout_ms=settings.busy_timeout_ms, ensure_wal=True)
    try:
        init_db(conn)
    finally:
        conn.close()
    if settings.recover_stale_staging:
        recover_stale_imports(settings)
    yield


app = FastAPI(title="Casting Defect Warehouse", version="1.0.0", lifespan=lifespan)


@app.exception_handler(LotConflict)
async def _lot_conflict_handler(request: Request, exc: LotConflict):
    return JSONResponse(
        status_code=409,
        content={"detail": str(exc), "import_id": exc.import_id},
    )


@app.get("/health", response_class=PlainTextResponse)
def health() -> str:
    conn = connect(settings.db_path, busy_timeout_ms=settings.busy_timeout_ms)
    try:
        conn.execute("SELECT 1").fetchone()
    finally:
        conn.close()
    return "ok"


def _connect():
    return connect(settings.db_path, busy_timeout_ms=settings.busy_timeout_ms)


async def _spool_stream(request: Request) -> Path:
    """Write the request body to a private temp file, enforcing the size cap.

    File writes happen in a worker thread so a large upload never stalls the
    event loop that is also serving reads for other lots.
    """
    if not (request.headers.get("content-type") or "").split(";")[0].strip() in ARROW_CONTENT_TYPES:
        raise HTTPException(
            status_code=415,
            detail=(
                "expected an Arrow IPC stream body with content-type "
                "application/vnd.apache.arrow.stream"
            ),
        )
    settings.tmp_dir.mkdir(parents=True, exist_ok=True)
    fd, tmp_name = tempfile.mkstemp(prefix="import-", suffix=".arrow", dir=settings.tmp_dir)
    total = 0

    def write(fh, chunk: bytes) -> None:
        fh.write(chunk)

    try:
        fh = os.fdopen(fd, "wb")
        try:
            async for chunk in request.stream():
                total += len(chunk)
                if total > settings.max_stream_bytes:
                    raise HTTPException(
                        status_code=413,
                        detail=f"stream exceeds limit of {settings.max_stream_bytes} bytes",
                    )
                await run_in_threadpool(write, fh, chunk)
        finally:
            await run_in_threadpool(fh.close)
    except BaseException:
        Path(tmp_name).unlink(missing_ok=True)
        raise
    if total == 0:
        Path(tmp_name).unlink(missing_ok=True)
        raise HTTPException(status_code=400, detail="empty request body")
    return Path(tmp_name)


@app.post("/lots/{lot_no}/imports")
async def import_lot(
    lot_no: str,
    request: Request,
    expected_import_id: int | None = Query(
        default=None,
        description=(
            "Optional optimistic-concurrency guard for 换报: the import currently "
            "published for this lot must have this import_id, otherwise 409."
        ),
    ),
):
    """Ingest one Arrow IPC stream for a lot (批号).

    The stream must carry a 工件号 column (part_no / 工件号) and a dictionary-
    encoded 缺陷名 column (defect_name / 缺陷名 / 缺陷类别).  If the stream
    fails validation or the commit fails, the previously published detail and
    the code table stay exactly as they were.
    """
    if not lot_no.strip():
        raise HTTPException(status_code=400, detail="lot_no must not be blank")
    if expected_import_id is not None and expected_import_id < 1:
        raise HTTPException(status_code=400, detail="expected_import_id must be positive")

    tmp_path = await _spool_stream(request)
    try:
        try:
            result = await run_in_threadpool(
                submit_import,
                settings,
                lot_no,
                tmp_path,
                client_expected_import_id=expected_import_id,
            )
        except ImportProblem as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc
        except LotConflict:
            raise
        except (OSError, sqlite3.Error) as exc:
            raise HTTPException(status_code=503, detail=f"storage unavailable: {exc}") from exc
        except Exception as exc:  # unexpected: surface, never a silent success
            raise HTTPException(status_code=500, detail=f"import failed: {exc}") from exc
    finally:
        tmp_path.unlink(missing_ok=True)
    return result.as_dict()


@app.get("/lots/{lot_no}")
def lot_summary(lot_no: str):
    conn = _connect()
    try:
        with read_txn(conn):
            lot = conn.execute(
                "SELECT lot_no, current_import_id AS import_id, updated_at"
                " FROM lot WHERE lot_no = ?",
                (lot_no,),
            ).fetchone()
            if lot is None:
                raise HTTPException(status_code=404, detail=f"lot {lot_no!r} not found")
            rec = conn.execute(
                "SELECT import_id, version, status, row_count, null_defect_count,"
                " distinct_name_count, new_code_count, created_at, finished_at"
                " FROM import_record WHERE import_id = ?",
                (lot["import_id"],),
            ).fetchone()
            return {**dict(lot), **dict(rec)}
    finally:
        conn.close()


@app.get("/lots/{lot_no}/imports")
def lot_imports(lot_no: str, limit: int = Query(50, ge=1, le=500)):
    conn = _connect()
    try:
        with read_txn(conn):
            rows = conn.execute(
                "SELECT import_id, version, status, row_count, null_defect_count,"
                " distinct_name_count, new_code_count, error, created_at, finished_at"
                " FROM import_record WHERE lot_no = ?"
                " ORDER BY version DESC LIMIT ?",
                (lot_no, limit),
            ).fetchall()
            return {"lot_no": lot_no, "imports": [dict(r) for r in rows]}
    finally:
        conn.close()


@app.get("/lots/{lot_no}/detail")
def lot_detail(
    lot_no: str,
    code: int | None = Query(default=None, description="Filter by integer defect code"),
    limit: int = Query(1_000, ge=1, le=50_000),
    offset: int = Query(0, ge=0),
):
    """Integer-code detail of the lot's currently published import.

    Rows whose defect name was NULL stay in the result with defect_code NULL.
    """
    conn = _connect()
    try:
        with read_txn(conn):
            lot = conn.execute(
                "SELECT current_import_id FROM lot WHERE lot_no = ?", (lot_no,)
            ).fetchone()
            if lot is None:
                raise HTTPException(status_code=404, detail=f"lot {lot_no!r} not found")
            import_id = lot["current_import_id"]
            where = "d.import_id = ?"
            params: list = [import_id]
            if code is not None:
                where += " AND n.code = ?"
                params.append(code)
            params += [limit, offset]
            rows = conn.execute(
                "SELECT d.row_no, d.segment_no, d.segment_row, d.part_no, d.line_no,"
                " n.code AS defect_code, n.name AS defect_name"
                " FROM detail d LEFT JOIN import_name n"
                "   ON n.import_id = d.import_id AND n.local_id = d.local_name_id"
                f" WHERE {where} ORDER BY d.row_no LIMIT ? OFFSET ?",
                params,
            ).fetchall()
            total = conn.execute(
                "SELECT COUNT(*) FROM detail d LEFT JOIN import_name n"
                "   ON n.import_id = d.import_id AND n.local_id = d.local_name_id"
                f" WHERE {where}",
                params[:-2],
            ).fetchone()[0]
            return {
                "lot_no": lot_no,
                "import_id": import_id,
                "total": total,
                "limit": limit,
                "offset": offset,
                "rows": [dict(r) for r in rows],
            }
    finally:
        conn.close()


@app.get("/lots/{lot_no}/pull")
def pull_lot(
    lot_no: str,
    limit: int = Query(50_000, ge=1, le=50_000),
    offset: int = Query(0, ge=0),
):
    """一次取回当前版本的整数码明细与配套码表（同一读快照）。

    Unlike calling /detail and /codes separately, both come from one read
    transaction, so the table always matches the detail it is returned with.
    """
    conn = _connect()
    try:
        with read_txn(conn):
            lot = conn.execute(
                "SELECT current_import_id FROM lot WHERE lot_no = ?", (lot_no,)
            ).fetchone()
            if lot is None:
                raise HTTPException(status_code=404, detail=f"lot {lot_no!r} not found")
            import_id = lot["current_import_id"]
            codes = conn.execute(
                "SELECT code, name FROM import_name"
                " WHERE import_id = ? AND code IS NOT NULL ORDER BY code",
                (import_id,),
            ).fetchall()
            rows = conn.execute(
                "SELECT d.row_no, d.segment_no, d.segment_row, d.part_no, d.line_no,"
                " n.code AS defect_code"
                " FROM detail d LEFT JOIN import_name n"
                "   ON n.import_id = d.import_id AND n.local_id = d.local_name_id"
                " WHERE d.import_id = ? ORDER BY d.row_no LIMIT ? OFFSET ?",
                (import_id, limit, offset),
            ).fetchall()
            total = conn.execute(
                "SELECT COUNT(*) FROM detail WHERE import_id = ?", (import_id,)
            ).fetchone()[0]
            return {
                "lot_no": lot_no,
                "import_id": import_id,
                "total": total,
                "limit": limit,
                "offset": offset,
                "codes": [dict(r) for r in codes],
                "rows": [dict(r) for r in rows],
            }
    finally:
        conn.close()


@app.get("/lots/{lot_no}/summary")
def lot_summary_by_defect(lot_no: str):
    """缺陷类别汇总: counts per defect code, broken down by 产线.

    Rows with a NULL defect name are reported under ``null_defect_name`` so
    that nothing is silently dropped.
    """
    conn = _connect()
    try:
        with read_txn(conn):
            lot = conn.execute(
                "SELECT current_import_id FROM lot WHERE lot_no = ?", (lot_no,)
            ).fetchone()
            if lot is None:
                raise HTTPException(status_code=404, detail=f"lot {lot_no!r} not found")
            import_id = lot["current_import_id"]

            lines = conn.execute(
                "SELECT COALESCE(d.line_no, '') AS line_no, d.local_name_id,"
                " COUNT(*) AS part_count"
                " FROM detail d WHERE d.import_id = ?"
                " GROUP BY COALESCE(d.line_no, ''), d.local_name_id"
                " ORDER BY line_no, local_name_id",
                (import_id,),
            ).fetchall()
            codes = conn.execute(
                "SELECT local_id, code, name FROM import_name WHERE import_id = ?",
                (import_id,),
            ).fetchall()
            by_local = {r["local_id"]: r for r in codes}

            def group_key(local_id):
                if local_id is None:
                    return (None, None)
                row = by_local.get(local_id)
                return (row["code"], row["name"]) if row else (None, None)

            per_category: dict[tuple, dict] = {}
            per_line: dict[str, dict] = {}
            null_count = 0
            for row in lines:
                line_no = row["line_no"] or None
                code, name = group_key(row["local_name_id"])
                count = row["part_count"]
                if code is None:
                    null_count += count
                key = (code, name)
                entry = per_category.setdefault(
                    key, {"defect_code": code, "defect_name": name, "total": 0, "by_line": {}}
                )
                entry["total"] += count
                entry["by_line"][line_no or "(未标注产线)"] = count
                line_entry = per_line.setdefault(
                    line_no or "(未标注产线)", {"line_no": line_no, "total": 0, "by_defect": {}}
                )
                line_entry["total"] += count
                # JSON object keys are strings; NULL gets an explicit label so
                # it is visible rather than silently merged into a real defect.
                line_entry["by_defect"][name if name is not None else "(未填写缺陷名)"] = count

            categories = sorted(
                per_category.values(),
                key=lambda e: (e["defect_code"] is None, e["defect_code"] or 0),
            )
            return {
                "lot_no": lot_no,
                "import_id": import_id,
                "total": sum(e["total"] for e in categories),
                "null_defect_name_count": null_count,
                "by_defect": categories,
                "by_line": [per_line[k] for k in sorted(per_line)],
            }
    finally:
        conn.close()


@app.get("/lots/{lot_no}/codes")
def lot_codes(lot_no: str):
    """Code table as used by the lot's currently published import."""
    conn = _connect()
    try:
        with read_txn(conn):
            lot = conn.execute(
                "SELECT current_import_id FROM lot WHERE lot_no = ?", (lot_no,)
            ).fetchone()
            if lot is None:
                raise HTTPException(status_code=404, detail=f"lot {lot_no!r} not found")
            import_id = lot["current_import_id"]
            rows = conn.execute(
                "SELECT code, name FROM import_name"
                " WHERE import_id = ? AND code IS NOT NULL ORDER BY code",
                (import_id,),
            ).fetchall()
            return {
                "lot_no": lot_no,
                "import_id": import_id,
                "codes": [dict(r) for r in rows],
            }
    finally:
        conn.close()


@app.get("/codes")
def all_codes(
    q: str | None = Query(default=None, description="Substring match on defect name"),
    limit: int = Query(1_000, ge=1, le=50_000),
    offset: int = Query(0, ge=0),
):
    """The global, append-only defect code table."""
    conn = _connect()
    try:
        with read_txn(conn):
            if q:
                where = "WHERE name LIKE ? ESCAPE '\\'"
                escaped = q.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")
                params: list = [f"%{escaped}%"]
            else:
                where = ""
                params = []
            rows = conn.execute(
                f"SELECT code, name, first_import_id, created_at FROM defect_code {where}"
                " ORDER BY code LIMIT ? OFFSET ?",
                params + [limit, offset],
            ).fetchall()
            total = conn.execute(
                f"SELECT COUNT(*) FROM defect_code {where}", params
            ).fetchone()[0]
            return {"total": total, "limit": limit, "offset": offset,
                    "codes": [dict(r) for r in rows]}
    finally:
        conn.close()


@app.get("/imports/{import_id}")
def import_status(import_id: int):
    conn = _connect()
    try:
        with read_txn(conn):
            rec = conn.execute(
                "SELECT import_id, lot_no, version, status, row_count, null_defect_count,"
                " distinct_name_count, new_code_count, error, created_at, finished_at"
                " FROM import_record WHERE import_id = ?",
                (import_id,),
            ).fetchone()
            if rec is None:
                raise HTTPException(status_code=404, detail="import not found")
            return dict(rec)
    finally:
        conn.close()
