"""Build a demo Arrow IPC stream for the smoke test.

    python scripts/make_demo_stream.py demo.arrow

The stream has three record batches whose dictionaries deliberately disagree:
index 0 is 气孔 in batch 0, 缩松 in batch 1 and 气孔 again in batch 2 — the
exact situation the service must not get wrong.
"""
from __future__ import annotations

import sys
from pathlib import Path

import pyarrow as pa
import pyarrow.ipc as ipc


def batch(parts, lines, dictionary, indices):
    return pa.record_batch(
        [
            pa.array(parts, type=pa.string()),
            pa.array(lines, type=pa.string()),
            pa.DictionaryArray.from_arrays(
                pa.array(indices, type=pa.int32()),
                pa.array(dictionary, type=pa.string()),
            ),
        ],
        names=["part_no", "line_no", "defect_name"],
    )


def main() -> int:
    out = Path(sys.argv[1] if len(sys.argv) > 1 else "demo.arrow")
    batches = [
        batch(
            ["P-1001", "P-1002", "P-1003"],
            ["L1", "L1", "L2"],
            ["气孔", "砂眼"],
            [0, 1, 0],
        ),
        batch(
            ["P-1004", "P-1005"],
            ["L2", "L3"],
            ["缩松"],
            [0, 0],
        ),
        batch(
            ["P-1006", "P-1007"],
            ["L3", "L3"],
            ["气孔", "夹渣"],
            [1, 0],
        ),
    ]
    sink = pa.BufferOutputStream()
    with ipc.new_stream(sink, batches[0].schema) as writer:
        for b in batches:
            writer.write_batch(b)
    out.write_bytes(sink.getvalue().to_pybytes())
    print(f"wrote {out} ({out.stat().st_size} bytes, {sum(b.num_rows for b in batches)} rows)")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
