"""Concurrency self-tests against a real uvicorn server.

These exercise the parts that a single-process TestClient cannot: the SQLite
writer lock, a large import held in staging while other lots publish, and the
failure of a replacement (换报) mid-flight.

Run with:  python -m pytest tests/test_concurrency.py -q
"""
from __future__ import annotations

import os
import socket
import subprocess
import sys
import time
from pathlib import Path

import httpx
import pytest

from tests.helpers import make_batch, make_stream

ARROW = "application/vnd.apache.arrow.stream"
ROOT = Path(__file__).resolve().parent.parent


def _free_port() -> int:
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def _wait_ready(url: str, timeout: float = 30.0) -> None:
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            if httpx.get(f"{url}/health", timeout=1.0).status_code == 200:
                return
        except httpx.HTTPError:
            pass
        time.sleep(0.1)
    raise RuntimeError("server did not become ready")


@pytest.fixture()
def server(tmp_path):
    port = _free_port()
    env = dict(os.environ)
    env.update(
        {
            "CASTING_DB_PATH": str(tmp_path / "casting.db"),
            "CASTING_TMP_DIR": str(tmp_path / "tmp"),
            "CASTING_RECOVER_STALE_STAGING": "1",
            # Small chunks + a pause per chunk: a large import stays in staging
            # long enough for the test to race against it.
            "CASTING_STAGE_CHUNK_ROWS": "500",
            "CASTING_STAGE_THROTTLE_MS": "25",
            "PYTHONPATH": str(ROOT),
        }
    )
    proc = subprocess.Popen(
        [
            sys.executable,
            "-m",
            "uvicorn",
            "app.main:app",
            "--host",
            "127.0.0.1",
            "--port",
            str(port),
            "--log-level",
            "warning",
        ],
        cwd=ROOT,
        env=env,
    )
    base = f"http://127.0.0.1:{port}"
    try:
        _wait_ready(base)
        yield base, tmp_path / "casting.db"
    finally:
        proc.terminate()
        try:
            proc.wait(timeout=10)
        except subprocess.TimeoutExpired:
            proc.kill()


def _post(base: str, lot: str, stream: bytes, **params):
    return httpx.post(
        f"{base}/lots/{lot}/imports",
        params=params,
        content=stream,
        headers={"content-type": ARROW},
        timeout=120.0,
    )


def _codes(base: str, lot: str) -> dict[str, int]:
    return {r["name"]: r["code"] for r in httpx.get(f"{base}/lots/{lot}/codes").json()["codes"]}


def _detail(base: str, lot: str) -> list[tuple]:
    rows: list[dict] = []
    offset = 0
    while True:
        payload = httpx.get(
            f"{base}/lots/{lot}/detail", params={"limit": 50_000, "offset": offset}
        ).json()
        rows.extend(payload["rows"])
        offset += len(payload["rows"])
        if offset >= payload["total"] or not payload["rows"]:
            break
    rows.sort(key=lambda r: r["row_no"])
    return [(r["part_no"], r["defect_code"]) for r in rows]


def _big_stream(rows: int, names: list[str], start_row: int = 0, per_segment: int = 2_500) -> bytes:
    """Several segments, each with its own rotated dictionary."""
    batches = []
    produced = 0
    segment = 0
    while produced < rows:
        count = min(per_segment, rows - produced)
        # rotate the dictionary so index 0 means a different name per segment
        rotated = names[segment % len(names):] + names[: segment % len(names)]
        indices = [(start_row + i) % len(rotated) for i in range(count)]
        batches.append(
            make_batch(
                [f"PART-{start_row + produced + i}" for i in range(count)],
                [None] * count,
                dictionary=rotated,
                indices=indices,
            )
        )
        produced += count
        segment += 1
    return make_stream(batches)


def test_other_lots_publish_while_a_large_import_is_staged(server):
    base, _ = server
    names = ["气孔", "砂眼", "缩松", "夹渣", "冷隔", "裂纹"]
    big = _big_stream(20_000, names)  # ~40 chunks, throttled => stays staging

    results: dict[str, object] = {}

    def do_big() -> None:
        results["big"] = _post(base, "LOT-BIG", big)

    def do_small(lot: str) -> None:
        small = make_stream(
            [make_batch([f"{lot}-1", f"{lot}-2"], [None, None],
                        dictionary=["气孔", "偏析"], indices=[0, 1])]
        )
        # publish repeatedly while the big import is still staging
        latencies: list[float] = []
        for _ in range(5):
            started = time.perf_counter()
            resp = _post(base, lot, small)
            latencies.append(time.perf_counter() - started)
            results[f"{lot}-status"] = resp.status_code
            results[f"{lot}-latency"] = latencies
            time.sleep(0.05)

    import threading

    big_thread = threading.Thread(target=do_big)
    other_threads = [threading.Thread(target=do_small, args=(f"LOT-S{i}",)) for i in range(3)]
    big_thread.start()
    time.sleep(0.4)  # let the big import enter staging
    for thread in other_threads:
        thread.start()
    for thread in other_threads:
        thread.join()
    big_thread.join(timeout=180)

    assert not big_thread.is_alive()
    assert results["big"].status_code == 200, results["big"].text
    for i in range(3):
        assert results[f"LOT-S{i}-status"] == 200
        assert max(results[f"LOT-S{i}-latency"]) < 5.0, "small lot publish was starved"

    big_body = results["big"].json()
    assert big_body["row_count"] == 20_000
    codes = _codes(base, "LOT-BIG")
    assert set(codes) == set(names)

    # every part resolves to the code of the name its segment assigned.
    # Index within a segment is the segment-local row number.
    detail = _detail(base, "LOT-BIG")
    assert len(detail) == 20_000
    for row_no, (_, code) in enumerate(detail):
        segment = row_no // 2_500
        local_row = row_no % 2_500
        rotated = names[segment % len(names):] + names[: segment % len(names)]
        expected_name = rotated[local_row % len(rotated)]
        assert code == codes[expected_name], f"row {row_no} mismapped"


def test_large_import_does_not_block_reads(server):
    base, _ = server
    names = ["气孔", "砂眼", "缩松", "夹渣"]
    seed = make_stream(
        [make_batch(["P-1", "P-2"], [None, None], dictionary=["气孔", "砂眼"], indices=[0, 1])]
    )
    assert _post(base, "LOT-R", seed).status_code == 200
    before = _detail(base, "LOT-R")

    import threading

    big = _big_stream(60_000, names)
    thread = threading.Thread(target=lambda: _post(base, "LOT-R", big))
    thread.start()

    # wait until the replacement is actually staging
    deadline = time.time() + 30
    while time.time() < deadline:
        records = httpx.get(f"{base}/lots/LOT-R/imports").json()["imports"]
        if any(r["status"] == "staging" for r in records):
            break
        time.sleep(0.02)
    else:
        raise AssertionError("replacement never entered staging")

    # while the lot is being replaced, the old detail must still be served
    seen = []
    for _ in range(5):
        resp = httpx.get(f"{base}/lots/LOT-R/detail", params={"limit": 50_000}, timeout=10.0)
        assert resp.status_code == 200
        seen.append(resp.json())
        time.sleep(0.02)
    thread.join(timeout=300)
    assert not thread.is_alive()
    for payload in seen:
        assert payload["import_id"] == 1
        rows = sorted(payload["rows"], key=lambda r: r["row_no"])
        assert [(r["part_no"], r["defect_code"]) for r in rows] == before

    after = _detail(base, "LOT-R")
    assert len(after) == 60_000
    assert after != before


def test_replacement_failure_mid_stream_keeps_old_detail(server):
    base, _ = server
    v1 = make_stream(
        [make_batch(["P-1", "P-2"], [None, None], dictionary=["气孔", "砂眼"], indices=[0, 1])]
    )
    first = _post(base, "LOT-X", v1)
    assert first.status_code == 200
    before_detail = _detail(base, "LOT-X")
    before_codes = _codes(base, "LOT-X")

    # valid prefix, then a truncated tail: the server will have staged rows
    # before the failure, which is exactly the case that must roll back.
    good_tail = _big_stream(6_000, ["气孔", "全新缺陷", "缩松"])
    corrupt = good_tail[:-120]  # cuts the final message body
    resp = _post(base, "LOT-X", corrupt)
    assert resp.status_code == 400, resp.text

    assert _detail(base, "LOT-X") == before_detail
    assert _codes(base, "LOT-X") == before_codes
    assert "全新缺陷" not in _codes(base, "LOT-X")
    global_names = {c["name"] for c in httpx.get(f"{base}/codes").json()["codes"]}
    assert "全新缺陷" not in global_names

    log = httpx.get(f"{base}/lots/LOT-X/imports").json()["imports"]
    statuses = {r["version"]: r["status"] for r in log}
    assert statuses[1] == "committed"
    assert statuses[2] == "failed"

    # the lot is usable again afterwards
    retry = _post(base, "LOT-X", v1)
    assert retry.status_code == 200
    assert _detail(base, "LOT-X") == before_detail


def test_concurrent_new_names_get_one_code_each(server):
    """Many lots introducing the same brand-new names at once must not mint
    duplicate codes for the same name."""
    base, _ = server
    names = ["气孔", "砂眼", "缩松", "夹渣", "冷隔", "裂纹", "偏析", "白点"]
    streams = {
        lot: _big_stream(3_000, names[len(names) - (i % 3) :] + names)
        for i, lot in enumerate(f"LOT-C{i}" for i in range(6))
    }
    import threading

    failures: list[str] = []

    def submit(lot: str, stream: bytes) -> None:
        resp = _post(base, lot, stream)
        if resp.status_code != 200:
            failures.append(f"{lot}: {resp.status_code} {resp.text[:200]}")

    threads = [threading.Thread(target=submit, args=(lot, stream)) for lot, stream in streams.items()]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(timeout=180)

    assert not failures, failures
    global_codes = {c["name"]: c["code"] for c in httpx.get(f"{base}/codes").json()["codes"]}
    # one code per name, and every lot agrees with the global mapping
    assert len(global_codes) == len(set(global_codes.values()))
    for lot in streams:
        assert _codes(base, lot) == {n: global_codes[n] for n in _codes(base, lot)}


def test_two_concurrent_replacements_of_same_lot_one_wins(server):
    base, _ = server
    seed = make_stream([make_batch(["P-0"], [None], dictionary=["气孔"], indices=[0])])
    first = _post(base, "LOT-Y", seed)
    assert first.status_code == 200
    base_import = first.json()["import_id"]

    stream = _big_stream(8_000, ["气孔", "砂眼", "缩松", "夹渣"])
    import threading

    outcomes: list[tuple[int, str]] = []

    def submit() -> None:
        # both callers believe they are replacing the same published import
        resp = _post(base, "LOT-Y", stream, expected_import_id=base_import)
        outcomes.append((resp.status_code, resp.text))

    threads = [threading.Thread(target=submit) for _ in range(2)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(timeout=180)

    statuses = sorted(status for status, _ in outcomes)
    # exactly one replacement may take effect; the other is told it is stale
    assert statuses == [200, 409], outcomes
    detail = _detail(base, "LOT-Y")
    assert len(detail) == 8_000
    log = httpx.get(f"{base}/lots/LOT-Y/imports").json()["imports"]
    assert sum(1 for r in log if r["status"] == "committed") == 1
    assert sum(1 for r in log if r["status"] == "staging") == 0
    # the published lot is one complete stream, not a blend of two
    current = httpx.get(f"{base}/lots/LOT-Y").json()
    assert current["row_count"] == 8_000
    assert current["status"] == "committed"
