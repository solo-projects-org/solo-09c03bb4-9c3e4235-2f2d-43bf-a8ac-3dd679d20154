"""Runtime configuration, read from the environment."""
from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path


def _env_int(name: str, default: int) -> int:
    raw = os.environ.get(name)
    return default if raw is None or raw == "" else int(raw)


def _env_float(name: str, default: float) -> float:
    raw = os.environ.get(name)
    return default if raw is None or raw == "" else float(raw)


@dataclass(frozen=True)
class Settings:
    db_path: Path
    tmp_dir: Path
    # Hard cap on an uploaded stream; enforced while spooling to disk.
    max_stream_bytes: int = 512 * 1024 * 1024
    # Rows per short staging write transaction. Small enough that the SQLite
    # writer lock is released frequently while a large lot is being staged.
    stage_chunk_rows: int = 2_000
    # Optional artificial pause between staged chunks; used by the concurrency
    # tests to hold an import in staging without slowing normal operation.
    stage_throttle_ms: float = 0.0
    # Names resolved per pre-binding page (read transaction) and per pre-binding
    # write transaction.  Pre-binding only attaches codes that already exist in
    # the global table, so its short write transactions never block other lots
    # for long; names still missing a code are left for the final commit.
    prebind_lookup_rows: int = 500
    prebind_chunk_rows: int = 2_000
    # Optional artificial pause between pre-binding write transactions; used by
    # the concurrency tests to widen the window in which other lots publish.
    prebind_throttle_ms: float = 0.0
    # SQLite busy timeout for every connection.
    busy_timeout_ms: int = 30_000
    # Mark leftover `staging` imports from a previous process as failed.
    # Requires a single application process (see docker-compose.yml).
    recover_stale_staging: bool = True


def load_settings() -> Settings:
    return Settings(
        db_path=Path(os.environ.get("CASTING_DB_PATH", "/data/casting.db")),
        tmp_dir=Path(os.environ.get("CASTING_TMP_DIR", "/tmp/casting-imports")),
        max_stream_bytes=_env_int("CASTING_MAX_STREAM_BYTES", 512 * 1024 * 1024),
        stage_chunk_rows=_env_int("CASTING_STAGE_CHUNK_ROWS", 2_000),
        stage_throttle_ms=_env_float("CASTING_STAGE_THROTTLE_MS", 0.0),
        prebind_lookup_rows=_env_int("CASTING_PREBIND_LOOKUP_ROWS", 500),
        prebind_chunk_rows=_env_int("CASTING_PREBIND_CHUNK_ROWS", 2_000),
        prebind_throttle_ms=_env_float("CASTING_PREBIND_THROTTLE_MS", 0.0),
        busy_timeout_ms=_env_int("CASTING_BUSY_TIMEOUT_MS", 30_000),
        recover_stale_staging=os.environ.get("CASTING_RECOVER_STALE_STAGING", "1")
        not in ("0", "false", "False"),
    )
