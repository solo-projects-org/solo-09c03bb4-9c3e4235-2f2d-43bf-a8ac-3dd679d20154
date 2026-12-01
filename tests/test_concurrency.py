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
            # Same idea for the pre-binding phase: tiny write batches with a
            # pause keep the old-code lookup off the final write lock long
            # enough for other lots to publish in the middle of it.
            "CASTING_PREBIND_LOOKUP_ROWS": "100",
            "CASTING_PREBIND_CHUNK_ROWS": "25",
            "CASTING_PREBIND_THROTTLE_MS": "40",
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


def _global_codes(base: str) -> dict[str, dict]:
    return {r["name"]: r for r in httpx.get(f"{base}/codes", params={"limit": 50_000}).json()["codes"]}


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


def _many_names(prefix: str, count: int) -> list[str]:
    return [f"{prefix}-{i:04d}" for i in range(count)]


def test_other_lots_publish_while_old_codes_are_prebound(server):
    """Pre-binding a big re-report must not hold the SQLite write lock:
    other lots keep publishing while old defect names are looked up."""
    import sqlite3
    import threading

    base, db_path = server
    old_names = _many_names("旧缺陷", 400)
    new_names = _many_names("新缺陷", 40)
    all_names = old_names + new_names

    # publish every "old" name first so the big re-report can only reuse codes
    seed = make_stream(
        [
            make_batch(
                [f"SEED-{i}" for i in range(len(old_names))],
                [None] * len(old_names),
                dictionary=old_names,
                indices=list(range(len(old_names))),
            )
        ]
    )
    assert _post(base, "LOT-SEED", seed).status_code == 200

    big = _big_stream(12_000, all_names)
    result_box: dict[str, object] = {}

    def do_big() -> None:
        result_box["resp"] = _post(base, "LOT-BIG", big)

    big_thread = threading.Thread(target=do_big)
    big_thread.start()

    # Watch the staging import's bound-name count directly: pre-binding is the
    # phase where import_name.code flips from NULL to an existing code.
    deadline = time.time() + 60
    big_import_id = None
    prebind_seen = False
    reader = sqlite3.connect(str(db_path))
    try:
        while time.time() < deadline:
            row = reader.execute(
                "SELECT import_id FROM import_record WHERE lot_no = 'LOT-BIG'"
                " ORDER BY import_id DESC LIMIT 1"
            ).fetchone()
            if row is None:
                time.sleep(0.01)
                continue
            big_import_id = row[0]
            bound = reader.execute(
                "SELECT COUNT(*) FROM import_name"
                " WHERE import_id = ? AND code IS NOT NULL",
                (big_import_id,),
            ).fetchone()[0]
            if 0 < bound < len(old_names):
                prebind_seen = True
                break
            time.sleep(0.01)
        assert prebind_seen, "never observed the pre-binding phase in progress"

        # publish other lots *while* pre-binding is still running
        latencies: list[float] = []
        statuses: list[int] = []
        for i in range(3):
            lot = f"LOT-PB{i}"
            small = make_stream(
                [
                    make_batch(
                        [f"{lot}-1", f"{lot}-2"],
                        [None, None],
                        dictionary=["气孔", "偏析"],
                        indices=[0, 1],
                    )
                ]
            )
            started = time.perf_counter()
            resp = _post(base, lot, small)
            latencies.append(time.perf_counter() - started)
            statuses.append(resp.status_code)
    finally:
        reader.close()

    big_thread.join(timeout=180)
    assert not big_thread.is_alive()

    assert statuses == [200, 200, 200]
    assert max(latencies) < 5.0, "other lots were starved during pre-binding"

    big_resp = result_box["resp"]
    assert big_resp.status_code == 200, big_resp.text
    body = big_resp.json()
    # all 400 old names reused; only the 40 brand-new names are issued here
    assert body["new_code_count"] == len(new_names)

    global_codes = _global_codes(base)
    assert len(global_codes) == len(all_names) + 2  # + 气孔/偏析 from small lots
    for name in old_names:
        assert global_codes[name]["first_import_id"] != big_import_id
    for name in new_names:
        assert global_codes[name]["first_import_id"] == big_import_id
    # the big lot's own code table resolves every name to the global code
    assert _codes(base, "LOT-BIG") == {
        name: global_codes[name]["code"] for name in all_names
    }


def test_two_lots_in_parallel_share_new_names_without_duplicate_codes(server):
    """Two lots introducing the same brand-new names at once: one code per
    name, the loser reuses the winner's code, first_import_id/new_code_count
    stay truthful on both sides."""
    import threading

    base, _ = server
    old_names = ["气孔", "砂眼"]
    shared_new = ["并发缺陷A", "并发缺陷B", "并发缺陷C", "并发缺陷D"]
    seed = make_stream(
        [
            make_batch(
                ["S-1", "S-2"],
                [None, None],
                dictionary=old_names,
                indices=[0, 1],
            )
        ]
    )
    assert _post(base, "LOT-SEED", seed).status_code == 200

    names = old_names + shared_new
    # different start_row so each stream's per-segment dictionaries rotate
    # differently even though the name universe is identical
    streams = {
        "LOT-K1": _big_stream(3_000, names, start_row=0),
        "LOT-K2": _big_stream(3_000, names, start_row=999),
    }
    responses: dict[str, httpx.Response] = {}

    def submit(lot: str, stream: bytes) -> None:
        responses[lot] = _post(base, lot, stream)

    threads = [
        threading.Thread(target=submit, args=(lot, stream))
        for lot, stream in streams.items()
    ]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(timeout=180)

    assert all(resp.status_code == 200 for resp in responses.values()), responses
    bodies = {lot: resp.json() for lot, resp in responses.items()}
    global_codes = _global_codes(base)

    # exactly one global code per name, no duplicates, contiguous from 1
    assert set(global_codes) == set(names)
    assert sorted(row["code"] for row in global_codes.values()) == list(
        range(1, len(names) + 1)
    )

    # every shared new name is owned by exactly one of the two imports, and
    # the two new_code_count values add up to the number of shared new names
    owners = {
        name: global_codes[name]["first_import_id"] for name in shared_new
    }
    import_ids = {body["import_id"] for body in bodies.values()}
    assert set(owners.values()) <= import_ids
    assert (
        bodies["LOT-K1"]["new_code_count"] + bodies["LOT-K2"]["new_code_count"]
        == len(shared_new)
    )
    for lot, body in bodies.items():
        owned_here = sum(1 for name in shared_new if owners[name] == body["import_id"])
        assert body["new_code_count"] == owned_here

    # both lots resolve the shared names to the same codes
    lot_codes = {lot: _codes(base, lot) for lot in streams}
    for name in names:
        assert lot_codes["LOT-K1"][name] == global_codes[name]["code"]
        assert lot_codes["LOT-K2"][name] == global_codes[name]["code"]
    assert len(_detail(base, "LOT-K1")) == 3_000
    assert len(_detail(base, "LOT-K2")) == 3_000

