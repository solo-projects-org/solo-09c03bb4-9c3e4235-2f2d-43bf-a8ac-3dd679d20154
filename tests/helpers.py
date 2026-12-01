"""Shared test helpers: building IPC streams and a configured app/client."""
from __future__ import annotations

import os
import sys
from pathlib import Path

import pyarrow as pa
import pyarrow.ipc as ipc


def make_batch(
    parts: list[str | None],
    names: list[str | None],
    *,
    lines: list[str | None] | None = None,
    dictionary: list[str | None] | None = None,
    indices: list[int | None] | None = None,
    names_column: str = "defect_name",
    parts_column: str = "part_no",
    lines_column: str = "line_no",
) -> pa.RecordBatch:
    """Build one segment.

    Pass ``dictionary``/``indices`` to control the dictionary explicitly; this
    is how a segment is given a different index->name mapping from its
    neighbours.
    """
    def string_array(values: list[str | None]) -> pa.Array:
        return pa.array(values, type=pa.string())

    columns = [string_array(parts)]
    schema_names = [parts_column]

    if lines is not None:
        columns.append(string_array(lines))
        schema_names.append(lines_column)

    if dictionary is None:
        columns.append(string_array(names))
    else:
        assert indices is not None, "dictionary requires indices"
        assert len(indices) == len(parts), "one index per row"
        columns.append(
            pa.DictionaryArray.from_arrays(
                pa.array(indices, type=pa.int32()), string_array(dictionary)
            )
        )
    schema_names.append(names_column)

    return pa.record_batch(columns, names=schema_names)


def make_stream(batches: list[pa.RecordBatch]) -> bytes:
    sink = pa.BufferOutputStream()
    with ipc.new_stream(sink, batches[0].schema) as writer:
        for batch in batches:
            writer.write_batch(batch)
    return sink.getvalue().to_pybytes()


def write_stream(path: Path, batches: list[pa.RecordBatch]) -> Path:
    path.write_bytes(make_stream(batches))
    return path


def configure_env(tmp_path: Path, **extra: str) -> None:
    os.environ["CASTING_DB_PATH"] = str(tmp_path / "casting.db")
    os.environ["CASTING_TMP_DIR"] = str(tmp_path / "tmp")
    os.environ["CASTING_RECOVER_STALE_STAGING"] = "0"
    os.environ.update(extra)


def make_app(tmp_path: Path, **extra: str):
    """Import the app fresh so module-level settings pick up the env."""
    configure_env(tmp_path, **extra)
    for module in [m for m in sys.modules if m == "app" or m.startswith("app.")]:
        del sys.modules[module]
    from fastapi.testclient import TestClient

    from app.main import app

    return app, TestClient(app)
