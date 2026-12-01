"""End-to-end API demonstration for the optimized import pipeline.

Run the service first:

    docker compose up --build -d
    python scripts/demo_api.py                       # talks to localhost:8000
    CASTING_BASE_URL=http://127.0.0.1:8000 python scripts/demo_api.py

The script needs pyarrow (requirements-dev.txt) to build the Arrow IPC
streams; the service itself only needs requirements.txt.

Two scenarios are demonstrated against the live HTTP API:

1. 大量旧码复用: a seed import publishes hundreds of defect codes; a big
   re-report then reuses nearly all of them.  Pre-binding resolves those
   names in short transactions *before* the final write-lock window, and
   while it runs other lots still publish successfully.  The response shows
   ``new_code_count`` only charging the lot for codes it actually mints.

2. 两批并行引入同名缺陷: two different lots post streams containing the same
   brand-new names at the same time.  One code per name is issued; the other
   lot reuses it, ``first_import_id`` stays with the first issuer and the two
   ``new_code_count`` values add up exactly to the number of new names.
"""
from __future__ import annotations

import os
import sys
import threading
import time
from pathlib import Path

import httpx
import pyarrow as pa
import pyarrow.ipc as ipc

ARROW = "application/vnd.apache.arrow.stream"
BASE_URL = os.environ.get("CASTING_BASE_URL", "http://localhost:8000")


def make_batch(parts, dictionary, indices, lines=None):
    columns = [pa.array(parts, type=pa.string())]
    names = ["part_no"]
    if lines is not None:
        columns.append(pa.array(lines, type=pa.string()))
        names.append("line_no")
    columns.append(
        pa.DictionaryArray.from_arrays(
            pa.array(indices, type=pa.int32()),
            pa.array(dictionary, type=pa.string()),
        )
    )
    names.append("defect_name")
    return pa.record_batch(columns, names=names)


def make_stream(batches):
    sink = pa.BufferOutputStream()
    with ipc.new_stream(sink, batches[0].schema) as writer:
        for batch in batches:
            writer.write_batch(batch)
    return sink.getvalue().to_pybytes()


def big_stream(rows, names, start_row=0, per_segment=2_500):
    """Several segments, each with a rotated per-segment dictionary."""
    batches = []
    produced = 0
    segment = 0
    while produced < rows:
        count = min(per_segment, rows - produced)
        rotated = names[segment % len(names):] + names[: segment % len(names)]
        indices = [(start_row + i) % len(rotated) for i in range(count)]
        batches.append(
            make_batch(
                [f"PART-{start_row + produced + i}" for i in range(count)],
                dictionary=rotated,
                indices=indices,
            )
        )
        produced += count
        segment += 1
    return make_stream(batches)


def post_import(client: httpx.Client, lot: str, stream: bytes, **params):
    return client.post(
        f"/lots/{lot}/imports",
        params=params,
        content=stream,
        headers={"content-type": ARROW},
        timeout=300.0,
    )


def global_codes(client: httpx.Client) -> dict[str, dict]:
    rows = []
    offset = 0
    while True:
        payload = client.get("/codes", params={"limit": 10_000, "offset": offset}).json()
        rows.extend(payload["codes"])
        offset += len(payload["codes"])
        if offset >= payload["total"] or not payload["codes"]:
            break
    return {row["name"]: row for row in rows}


def lot_codes(client: httpx.Client, lot: str) -> dict[str, int]:
    return {
        row["name"]: row["code"]
        for row in client.get(f"/lots/{lot}/codes").json()["codes"]
    }


def banner(title: str) -> None:
    print(f"\n{'=' * 72}\n{title}\n{'=' * 72}")


def wait_healthy(client: httpx.Client) -> None:
    deadline = time.time() + 30
    while time.time() < deadline:
        try:
            if client.get("/health").status_code == 200:
                return
        except httpx.HTTPError:
            pass
        time.sleep(0.5)
    raise SystemExit(f"service at {BASE_URL} never became healthy")


def demo_old_code_reuse(client: httpx.Client) -> None:
    banner("场景 1：大批次换报，大量旧缺陷名复用，期间其他批次照常发布")
    old_names = [f"旧缺陷-{i:03d}" for i in range(200)]
    new_names = [f"全新缺陷-{i:03d}" for i in range(20)]
    all_names = old_names + new_names

    seed_stream = make_stream(
        [
            make_batch(
                [f"SEED-{i}" for i in range(len(old_names))],
                dictionary=old_names,
                indices=list(range(len(old_names))),
            )
        ]
    )
    seed = post_import(client, "DEMO-SEED", seed_stream)
    seed.raise_for_status()
    print(f"[种子批次 DEMO-SEED] 首发 {len(old_names)} 个旧码 -> {seed.json()}")

    big = big_stream(10_000, all_names)
    box: dict[str, httpx.Response] = {}

    def submit_big() -> None:
        box["resp"] = post_import(client, "DEMO-BIG", big)

    thread = threading.Thread(target=submit_big)
    thread.start()

    # While the big re-report stages/pre-binds, publish other lots.  These
    # requests must complete promptly instead of queueing on a write lock.
    print("[并行] 大批换报进行中，其他 3 个批次同时发布 ...")
    latencies: list[float] = []
    for i in range(3):
        lot = f"DEMO-OTHER-{i}"
        small = make_stream(
            [
                make_batch(
                    [f"{lot}-1", f"{lot}-2"],
                    dictionary=["气孔", "偏析"],
                    indices=[0, 1],
                )
            ]
        )
        started = time.perf_counter()
        resp = post_import(client, lot, small)
        elapsed_ms = (time.perf_counter() - started) * 1000
        latencies.append(elapsed_ms)
        print(
            f"  {lot}: HTTP {resp.status_code}  耗时 {elapsed_ms:7.1f} ms"
            f"  new_code_count={resp.json().get('new_code_count')}"
        )
        assert resp.status_code == 200, resp.text

    thread.join(timeout=300)
    big_resp = box["resp"]
    big_resp.raise_for_status()
    body = big_resp.json()
    print(f"[大批换报 DEMO-BIG] {body}")
    print(f"  其他批次发布耗时: min={min(latencies):.1f}ms  max={max(latencies):.1f}ms")

    codes = global_codes(client)
    assert body["new_code_count"] == len(new_names), body
    assert all(codes[name]["first_import_id"] != body["import_id"] for name in old_names)
    assert all(codes[name]["first_import_id"] == body["import_id"] for name in new_names)
    assert lot_codes(client, "DEMO-BIG") == {
        name: codes[name]["code"] for name in all_names
    }
    print(
        f"  核对通过: 200 个旧名全部复用(不计入 new_code_count)，"
        f"20 个新名追加到码表尾部，本批 new_code_count={body['new_code_count']}"
    )
    tail = sorted(codes.values(), key=lambda r: r["code"])[-len(new_names):]
    print(f"  码表末尾连续新码: {tail[0]['code']} .. {tail[-1]['code']}")


def demo_parallel_same_names(client: httpx.Client) -> None:
    banner("场景 2：两批并行引入同名新缺陷，只发一套码并按首发顺序追加")
    stamp = time.strftime("%H%M%S")
    # unique names so the scenario is independent of what earlier demos issued
    shared_new = [f"并发缺陷{tag}-{stamp}" for tag in ("甲", "乙", "丙", "丁")]
    names = shared_new
    already = {name for name in shared_new if name in global_codes(client)}
    assert not already, f"demo names leaked from an earlier run: {already}"

    responses: dict[str, httpx.Response] = {}

    def submit(lot: str, start_row: int) -> None:
        responses[lot] = post_import(
            client, lot, big_stream(3_000, names, start_row=start_row)
        )

    threads = [
        threading.Thread(target=submit, args=("DEMO-P1", 0)),
        threading.Thread(target=submit, args=("DEMO-P2", 999)),
    ]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(timeout=300)

    bodies = {lot: resp.json() for lot, resp in responses.items()}
    for lot, resp in responses.items():
        print(f"[{lot}] HTTP {resp.status_code} -> {bodies[lot]}")
        assert resp.status_code == 200, resp.text

    codes = global_codes(client)
    assert set(shared_new).issubset(codes)
    owners = {name: codes[name]["first_import_id"] for name in shared_new}
    total_new = sum(body["new_code_count"] for body in bodies.values())
    assert total_new == len(shared_new), bodies
    p1_codes = lot_codes(client, "DEMO-P1")
    p2_codes = lot_codes(client, "DEMO-P2")
    assert all(p1_codes[name] == codes[name]["code"] for name in names)
    assert all(p2_codes[name] == codes[name]["code"] for name in names)

    print("  同名新缺陷的归码结果:")
    for name in shared_new:
        owner = next(
            lot for lot, body in bodies.items() if body["import_id"] == owners[name]
        )
        print(f"    {name}: code={codes[name]['code']} 首发={owner}(import {owners[name]})")
    print(
        f"  核对通过: 同名只发一个码，两批 new_code_count 之和="
        f"{total_new}（=新名数 {len(shared_new)}），输家复用赢家的码"
    )
    issued = sorted(
        (codes[name]["code"] for name in shared_new)
    )
    print(f"  新码在码表末尾连续追加: {issued[0]} .. {issued[-1]}")


def main() -> int:
    print(f"目标服务: {BASE_URL}")
    with httpx.Client(base_url=BASE_URL) as client:
        wait_healthy(client)
        demo_old_code_reuse(client)
        demo_parallel_same_names(client)
    banner("全部演示完成，所有核对断言通过")
    return 0


if __name__ == "__main__":
    sys.exit(main())
