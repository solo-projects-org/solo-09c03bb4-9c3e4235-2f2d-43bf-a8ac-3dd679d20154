"""Functional tests for the ingestion API."""
from __future__ import annotations

import os
import sqlite3

import pyarrow as pa
import pytest

from tests.helpers import make_app, make_batch, make_stream

ARROW = "application/vnd.apache.arrow.stream"


@pytest.fixture()
def client(tmp_path):
    app, test_client = make_app(tmp_path)
    with test_client:
        yield test_client


def post(client, lot: str, stream: bytes, **params):
    return client.post(
        f"/lots/{lot}/imports",
        params=params,
        content=stream,
        headers={"content-type": ARROW},
    )


def codes_of(client, lot: str) -> dict[str, int]:
    payload = client.get(f"/lots/{lot}/codes").json()
    return {row["name"]: row["code"] for row in payload["codes"]}


def detail_of(client, lot: str) -> list[tuple]:
    payload = client.get(f"/lots/{lot}/detail").json()
    rows = payload["rows"]
    rows.sort(key=lambda r: r["row_no"])
    return [(r["part_no"], r["defect_code"]) for r in rows]


def test_per_segment_dictionary_is_resolved_within_its_segment(client):
    """The same index means different defects in different segments."""
    stream = make_stream(
        [
            make_batch(
                ["P-1", "P-2"],
                [None, None],
                dictionary=["气孔", "砂眼"],
                indices=[0, 1],
            ),
            make_batch(
                ["P-3"],
                [None],
                dictionary=["缩松"],
                indices=[0],
            ),
            make_batch(
                ["P-4", "P-5"],
                [None, None],
                dictionary=["气孔", "夹渣"],
                indices=[0, 1],
            ),
        ]
    )
    resp = post(client, "LOT-A", stream)
    assert resp.status_code == 200, resp.text
    body = resp.json()
    assert body["row_count"] == 5
    assert body["new_code_count"] == 4

    codes = codes_of(client, "LOT-A")
    assert codes == {"气孔": 1, "砂眼": 2, "缩松": 3, "夹渣": 4}
    assert detail_of(client, "LOT-A") == [
        ("P-1", 1),
        ("P-2", 2),
        ("P-3", 3),
        ("P-4", 1),
        ("P-5", 4),
    ]


def test_same_name_in_different_segments_gets_one_code(client):
    stream = make_stream(
        [
            make_batch(["P-1"], [None], dictionary=["气孔"], indices=[0]),
            make_batch(
                ["P-2", "P-3"], [None, None], dictionary=["砂眼", "气孔"], indices=[0, 1]
            ),
        ]
    )
    assert post(client, "LOT-B", stream).status_code == 200
    codes = codes_of(client, "LOT-B")
    assert len(codes) == 2
    assert codes["气孔"] != codes["砂眼"]
    # the repeated 气孔 keeps the same code across segments
    assert detail_of(client, "LOT-B") == [
        ("P-1", codes["气孔"]),
        ("P-2", codes["砂眼"]),
        ("P-3", codes["气孔"]),
    ]


def test_null_defect_stays_null(client):
    stream = make_stream(
        [
            make_batch(
                ["P-1", "P-2", "P-3"],
                [None, None, None],
                dictionary=["气孔"],
                indices=[0, None, 0],
            )
        ]
    )
    resp = post(client, "LOT-C", stream)
    assert resp.status_code == 200, resp.text
    assert resp.json()["null_defect_count"] == 1
    rows = detail_of(client, "LOT-C")
    assert rows == [("P-1", 1), ("P-2", None), ("P-3", 1)]
    # the null row must not create a code entry
    assert codes_of(client, "LOT-C") == {"气孔": 1}


def test_plain_string_defect_column_is_accepted(client):
    stream = make_stream(
        [make_batch(["P-1", "P-2"], ["气孔", None], lines=["L1", "L2"])]
    )
    resp = post(client, "LOT-D", stream)
    assert resp.status_code == 200, resp.text
    rows = client.get("/lots/LOT-D/detail").json()["rows"]
    assert [(r["part_no"], r["line_no"], r["defect_code"]) for r in rows] == [
        ("P-1", "L1", 1),
        ("P-2", "L2", None),
    ]


def test_codes_are_global_and_stable_across_lots(client):
    first = make_stream([make_batch(["P-1"], [None], dictionary=["气孔", "砂眼"], indices=[1])])
    second = make_stream(
        [make_batch(["Q-1", "Q-2"], [None, None], dictionary=["缩松", "砂眼"], indices=[0, 1])]
    )
    assert post(client, "LOT-E", first).status_code == 200
    assert post(client, "LOT-F", second).status_code == 200

    e = codes_of(client, "LOT-E")
    f = codes_of(client, "LOT-F")
    assert e["砂眼"] == f["砂眼"]  # an issued code keeps its meaning
    assert e["砂眼"] == 1
    assert f["缩松"] == 2


def test_reimport_replaces_detail_and_appends_new_codes(client):
    v1 = make_stream(
        [
            make_batch(["P-1", "P-2"], [None, None], dictionary=["气孔", "砂眼"], indices=[0, 1])
        ]
    )
    assert post(client, "LOT-G", v1).status_code == 200
    first_codes = codes_of(client, "LOT-G")

    v2 = make_stream(
        [
            make_batch(
                ["P-1", "P-2"], [None, None], dictionary=["气孔", "冷隔"], indices=[0, 1]
            )
        ]
    )
    resp = post(client, "LOT-G", v2)
    assert resp.status_code == 200, resp.text
    assert resp.json()["new_code_count"] == 1

    second_codes = codes_of(client, "LOT-G")
    assert second_codes["气孔"] == first_codes["气孔"]  # old code preserved
    assert "砂眼" not in second_codes  # not used by the new import
    assert "冷隔" in second_codes  # new name appended
    assert detail_of(client, "LOT-G") == [
        ("P-1", first_codes["气孔"]),
        ("P-2", second_codes["冷隔"]),
    ]
    # the name 砂眼 remains in the global append-only table
    global_codes = {c["name"]: c["code"] for c in client.get("/codes").json()["codes"]}
    assert global_codes["砂眼"] == first_codes["砂眼"]


@pytest.mark.parametrize(
    "stream",
    [
        # missing defect column
        make_stream([make_batch(["P-1"], ["note"], names_column="note")]),
        # defect column of an unsupported (non-string) type
        make_stream(
            [
                pa.record_batch(
                    [pa.array(["P-1"]), pa.array([7], type=pa.int64())],
                    names=["part_no", "defect_name"],
                )
            ]
        ),
    ],
)
def test_invalid_streams_are_rejected_without_side_effects(client, stream):
    assert post(client, "LOT-H", stream).status_code in (400, 415)
    assert client.get("/lots/LOT-H").status_code == 404
    assert client.get("/codes").json()["total"] == 0


def test_missing_part_column_is_rejected(client):
    batch = pa.record_batch([pa.array(["气孔"])], names=["defect_name"])
    resp = post(client, "LOT-I", make_stream([batch]))
    assert resp.status_code == 400
    assert "part_no" in resp.json()["detail"] or "工件号" in resp.json()["detail"]


def test_truncated_stream_fails_cleanly(client):
    good = make_stream(
        [make_batch(["P-1", "P-2"], [None, None], dictionary=["气孔", "砂眼"], indices=[0, 1])]
    )
    resp = post(client, "LOT-J", good[: len(good) // 2])
    assert resp.status_code == 400
    assert client.get("/lots/LOT-J").status_code == 404


def test_failed_replacement_keeps_previous_detail_and_codes(client):
    good = make_stream(
        [make_batch(["P-1", "P-2"], [None, None], dictionary=["气孔", "砂眼"], indices=[0, 1])]
    )
    assert post(client, "LOT-K", good).status_code == 200
    before_detail = detail_of(client, "LOT-K")
    before_codes = codes_of(client, "LOT-K")

    # truncate a *valid* v2 so it fails only on parsing, after the server has
    # already accepted a different-looking payload
    v2 = make_stream(
        [
            make_batch(["P-3", "P-4"], [None, None], dictionary=["气孔", "全新缺陷"], indices=[0, 1]),
        ]
    )
    bad = v2[: len(v2) // 2]
    assert post(client, "LOT-K", bad).status_code == 400

    assert detail_of(client, "LOT-K") == before_detail
    assert codes_of(client, "LOT-K") == before_codes
    assert codes_of(client, "LOT-K").get("全新缺陷") is None
    # the failed name never reached the global code table
    global_names = {c["name"] for c in client.get("/codes").json()["codes"]}
    assert "全新缺陷" not in global_names

    log = client.get("/lots/LOT-K/imports").json()["imports"]
    assert [r["status"] for r in log] == ["failed", "committed"]


def test_stale_expected_import_is_rejected(client):
    v1 = make_stream([make_batch(["P-1"], [None], dictionary=["气孔"], indices=[0])])
    v2 = make_stream([make_batch(["P-2"], [None], dictionary=["气孔"], indices=[0])])
    first = post(client, "LOT-L", v1).json()
    assert post(client, "LOT-L", v2).status_code == 200

    stale = post(client, "LOT-L", v1, expected_import_id=first["import_id"])
    assert stale.status_code == 409
    # current published import is still the second one
    assert client.get("/lots/LOT-L").json()["import_id"] == first["import_id"] + 1

    fresh = post(client, "LOT-L", v1, expected_import_id=first["import_id"] + 1)
    assert fresh.status_code == 200


def test_content_type_is_enforced(client):
    stream = make_stream([make_batch(["P-1"], ["气孔"])])
    resp = client.post("/lots/LOT-M/imports", content=stream,
                       headers={"content-type": "application/json"})
    assert resp.status_code == 415


def test_issued_codes_are_immutable(client):
    stream = make_stream([make_batch(["P-1"], [None], dictionary=["气孔"], indices=[0])])
    assert post(client, "LOT-N", stream).status_code == 200
    db_path = os.environ["CASTING_DB_PATH"]
    conn = sqlite3.connect(db_path)
    try:
        with pytest.raises(sqlite3.IntegrityError):
            conn.execute("UPDATE defect_code SET name = '改名' WHERE code = 1")
        with pytest.raises(sqlite3.IntegrityError):
            conn.execute("DELETE FROM defect_code WHERE code = 1")
    finally:
        conn.close()


def test_dictionary_delta_segments_are_resolved(client):
    """emit_dictionary_deltas=True: later segments extend the dictionary.

    Indices in segment 1 must still resolve against the combined dictionary,
    not against a fresh one starting at 0.
    """
    import pyarrow.ipc as ipc

    schema = pa.schema(
        [("part_no", pa.string()),
         ("defect_name", pa.dictionary(pa.int32(), pa.string()))]
    )
    first = pa.record_batch(
        [
            pa.array(["P-1", "P-2"]),
            pa.DictionaryArray.from_arrays(
                pa.array([0, 1], type=pa.int32()), pa.array(["气孔", "砂眼"])
            ),
        ],
        schema=schema,
    )
    second = pa.record_batch(
        [
            pa.array(["P-3", "P-4"]),
            pa.DictionaryArray.from_arrays(
                pa.array([2, 1], type=pa.int32()), pa.array(["气孔", "砂眼", "缩松"])
            ),
        ],
        schema=schema,
    )
    sink = pa.BufferOutputStream()
    options = ipc.IpcWriteOptions(emit_dictionary_deltas=True)
    with ipc.new_stream(sink, schema, options=options) as writer:
        writer.write_batch(first)
        writer.write_batch(second)

    resp = post(client, "LOT-PD", sink.getvalue().to_pybytes())
    assert resp.status_code == 200, resp.text
    codes = codes_of(client, "LOT-PD")
    assert codes == {"气孔": 1, "砂眼": 2, "缩松": 3}
    assert detail_of(client, "LOT-PD") == [("P-1", 1), ("P-2", 2), ("P-3", 3), ("P-4", 2)]


def test_ipc_file_format_is_rejected_with_a_clear_message(client):
    import pyarrow.ipc as ipc

    schema = pa.schema([("part_no", pa.string()), ("defect_name", pa.string())])
    sink = pa.BufferOutputStream()
    with ipc.new_file(sink, schema) as writer:
        writer.write_batch(
            pa.record_batch([pa.array(["P-1"]), pa.array(["气孔"])], schema=schema)
        )
    resp = post(client, "LOT-P", sink.getvalue().to_pybytes())
    assert resp.status_code == 400
    assert "stream" in resp.json()["detail"]
    assert client.get("/lots/LOT-P").status_code == 404


def test_stream_without_batches_does_not_wipe_published_detail(client):
    import pyarrow.ipc as ipc

    schema = pa.schema([("part_no", pa.string()), ("defect_name", pa.string())])
    stream = make_stream(
        [pa.record_batch([pa.array(["P-1"]), pa.array(["气孔"])], schema=schema)]
    )
    assert post(client, "LOT-Q", stream).status_code == 200
    before = detail_of(client, "LOT-Q")

    sink = pa.BufferOutputStream()
    with ipc.new_stream(sink, schema):
        pass
    resp = post(client, "LOT-Q", sink.getvalue().to_pybytes())
    assert resp.status_code == 400
    assert "no record batches" in resp.json()["detail"]
    assert detail_of(client, "LOT-Q") == before


def test_pull_returns_detail_and_codes_from_one_snapshot(client):
    stream = make_stream(
        [
            make_batch(["P-1", "P-2"], [None, None], dictionary=["气孔", "砂眼"], indices=[0, 1]),
            make_batch(["P-3"], [None], dictionary=["缩松"], indices=[0]),
        ]
    )
    assert post(client, "LOT-PULL", stream).status_code == 200
    payload = client.get("/lots/LOT-PULL/pull").json()
    assert payload["import_id"] == 1
    assert payload["total"] == 3
    assert payload["codes"] == [
        {"code": 1, "name": "气孔"},
        {"code": 2, "name": "砂眼"},
        {"code": 3, "name": "缩松"},
    ]
    assert [(r["part_no"], r["defect_code"]) for r in payload["rows"]] == [
        ("P-1", 1),
        ("P-2", 2),
        ("P-3", 3),
    ]


def test_detail_filter_by_code(client):
    stream = make_stream(
        [make_batch(["P-1", "P-2", "P-3"], [None, None, None],
                    dictionary=["气孔", "砂眼"], indices=[0, 1, 0])]
    )
    assert post(client, "LOT-O", stream).status_code == 200
    payload = client.get("/lots/LOT-O/detail", params={"code": 1}).json()
    assert payload["total"] == 2
    assert [r["part_no"] for r in payload["rows"]] == ["P-1", "P-3"]
