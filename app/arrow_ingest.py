"""Parsing and staging of Arrow IPC streams.

The important detail: an Arrow IPC *stream* carries a dictionary per record
batch (or dictionary deltas referencing the previous batch).  The same integer
index therefore means different defect names in different batches, e.g. index 0
can be "气孔" in batch 0 and "缩松" in batch 1.  We never concatenate batches;
each record batch is resolved through its own dictionary before a name is
stored.
"""
from __future__ import annotations

import sqlite3
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Iterable, Sequence

import pyarrow as pa
import pyarrow.ipc as ipc

from .db import write_txn

PART_NO_ALIASES = ("part_no", "partno", "part", "工件号", "零件号")
DEFECT_ALIASES = (
    "defect_name",
    "defectname",
    "defect",
    "缺陷名",
    "缺陷名称",
    "缺陷类别",
    "缺陷",
)
LINE_ALIASES = ("line_no", "lineno", "line", "产线", "生产线")


class ImportProblem(ValueError):
    """A problem with the submitted stream; the import must not commit."""


@dataclass(frozen=True)
class StageCounts:
    row_count: int
    null_defect_count: int
    distinct_name_count: int


def _normalise(name: str) -> str:
    return name.strip().casefold().replace(" ", "")


def _find_column(schema: pa.Schema, aliases: Sequence[str]) -> int | None:
    wanted = {_normalise(a) for a in aliases}
    for i, name in enumerate(schema.names):
        if _normalise(name) in wanted:
            return i
    return None


@dataclass(frozen=True)
class Columns:
    part_no: int
    defect_name: int
    line_no: int | None


def resolve_columns(schema: pa.Schema) -> Columns:
    part_no = _find_column(schema, PART_NO_ALIASES)
    defect = _find_column(schema, DEFECT_ALIASES)
    line = _find_column(schema, LINE_ALIASES)
    missing = []
    if part_no is None:
        missing.append(f"工件号 (one of {', '.join(PART_NO_ALIASES)})")
    if defect is None:
        missing.append(f"缺陷名 (one of {', '.join(DEFECT_ALIASES)})")
    if missing:
        raise ImportProblem(
            "missing required column(s): " + "; ".join(missing)
            + f"; stream has columns: {list(schema.names)}"
        )
    return Columns(part_no=part_no, defect_name=defect, line_no=line)


def _text_values(column: pa.Array, label: str, *, allow_int: bool = False) -> list[str | None]:
    type_ = column.type
    if pa.types.is_dictionary(type_):
        value_type = type_.value_type
        if not (pa.types.is_string(value_type) or pa.types.is_large_string(value_type)):
            raise ImportProblem(
                f"column '{label}' is dictionary<{value_type}>; defect/part values must be strings"
            )
    elif not (pa.types.is_string(type_) or pa.types.is_large_string(type_)):
        raise ImportProblem(
            f"column '{label}' has type {type_}; expected string or dictionary<string>"
        )

    try:
        values = column.to_pylist()
    except Exception as exc:  # corrupted indices, invalid dictionary, ...
        raise ImportProblem(f"cannot decode column '{label}': {exc}") from exc

    out: list[str | None] = []
    for value in values:
        if value is None:
            out.append(None)
        elif isinstance(value, str):
            out.append(value)
        elif allow_int and isinstance(value, int) and not isinstance(value, bool):
            out.append(str(value))
        else:
            raise ImportProblem(
                f"column '{label}' contains unsupported value {value!r} "
                f"({type(value).__name__})"
            )
    return out


ARROW_FILE_MAGIC = b"ARROW1"


def _reject_file_format(path: Path) -> None:
    """Fail clearly when someone uploads an IPC *file* instead of a stream.

    pyarrow's own error for this case is a bogus "Expected to read N metadata
    bytes", which reads like corruption; the magic number is unambiguous.
    """
    with open(path, "rb") as fh:
        head = fh.read(len(ARROW_FILE_MAGIC))
    if head == ARROW_FILE_MAGIC:
        raise ImportProblem(
            "input is an Arrow IPC *file* (starts with ARROW1); this endpoint"
            " expects an IPC *stream* (pyarrow.ipc.new_stream)"
        )


def _read_batches(reader: ipc.RecordBatchStreamReader):
    """Yield record batches, turning any decode/IO failure into ImportProblem.

    pyarrow surfaces a truncated stream as ``OSError`` ("Expected to be able to
    read N bytes..."), the same exception class a storage fault would use, so
    this boundary must stay separate from database writes.
    """
    while True:
        try:
            batch = reader.read_next_batch()
        except StopIteration:
            return
        except (pa.ArrowException, OSError, ValueError, IndexError) as exc:
            raise ImportProblem(f"invalid Arrow IPC stream: {exc}") from exc
        if not isinstance(batch, pa.RecordBatch):
            raise ImportProblem(
                f"stream contains a {type(batch).__name__}; record batches required"
            )
        yield batch


def stage_stream(
    conn: sqlite3.Connection,
    import_id: int,
    path: Path,
    *,
    chunk_rows: int = 2_000,
    throttle_ms: float = 0.0,
) -> StageCounts:
    """Read the IPC stream and stage rows in short write transactions.

    Nothing written here is visible to readers: they resolve the active import
    through ``lot.current_import_id``, which still points at the previous
    version.  Short per-chunk transactions release the SQLite writer lock
    between chunks so other lots can commit while a large stream is staged.

    Raises ``ImportProblem`` only for problems with the submitted data.  I/O
    and database errors propagate unchanged.
    """
    name_to_local: dict[str, int] = {}
    next_local = 1
    pending_new_names: list[str] = []
    detail_rows: list[tuple] = []
    row_count = 0
    null_defect_count = 0
    segment_no = -1

    stream = open(path, "rb")

    def flush() -> None:
        nonlocal pending_new_names, detail_rows
        if not pending_new_names and not detail_rows:
            return
        with write_txn(conn):
            if pending_new_names:
                conn.executemany(
                    "INSERT INTO import_name(import_id, local_id, name) VALUES (?, ?, ?)",
                    [
                        (import_id, name_to_local[name], name)
                        for name in pending_new_names
                    ],
                )
            if detail_rows:
                conn.executemany(
                    "INSERT INTO detail(import_id, row_no, segment_no, segment_row,"
                    " part_no, line_no, local_name_id) VALUES (?, ?, ?, ?, ?, ?, ?)",
                    detail_rows,
                )
            conn.execute(
                "UPDATE import_record SET row_count = ?, null_defect_count = ?,"
                " distinct_name_count = ? WHERE import_id = ?",
                (row_count, null_defect_count, len(name_to_local), import_id),
            )
        pending_new_names = []
        detail_rows = []
        if throttle_ms > 0:
            time.sleep(throttle_ms / 1000.0)

    try:
        _reject_file_format(path)
        try:
            reader = ipc.open_stream(stream)
            schema = reader.schema
            columns = resolve_columns(schema)
        except ImportProblem:
            raise
        except (pa.ArrowException, OSError, ValueError) as exc:
            raise ImportProblem(f"invalid Arrow IPC stream: {exc}") from exc

        for batch in _read_batches(reader):
            segment_no += 1
            if batch.num_rows == 0:
                continue

            part_values = _text_values(
                batch.column(columns.part_no), "part_no", allow_int=True
            )
            defect_values = _text_values(batch.column(columns.defect_name), "defect_name")
            line_values: Iterable[str | None] = (
                _text_values(batch.column(columns.line_no), "line_no", allow_int=True)
                if columns.line_no is not None
                else [None] * batch.num_rows
            )

            for offset, (part_no, defect_name, line_no) in enumerate(
                zip(part_values, defect_values, line_values, strict=True)
            ):
                if defect_name is None:
                    local_id = None
                    null_defect_count += 1
                else:
                    local_id = name_to_local.get(defect_name)
                    if local_id is None:
                        local_id = next_local
                        next_local += 1
                        name_to_local[defect_name] = local_id
                        pending_new_names.append(defect_name)
                detail_rows.append(
                    (
                        import_id,
                        row_count,
                        segment_no,
                        offset,
                        part_no,
                        line_no,
                        local_id,
                    )
                )
                row_count += 1

            # flush() sits outside _read_batches so a database error is never
            # rewritten as "invalid stream".
            if len(detail_rows) >= chunk_rows:
                flush()

        flush()
    finally:
        stream.close()

    if segment_no < 0:
        raise ImportProblem(
            "stream contains no record batches; refusing to publish an empty lot"
            " (an empty stream would replace the lot's existing detail)"
        )

    return StageCounts(
        row_count=row_count,
        null_defect_count=null_defect_count,
        distinct_name_count=len(name_to_local),
    )
