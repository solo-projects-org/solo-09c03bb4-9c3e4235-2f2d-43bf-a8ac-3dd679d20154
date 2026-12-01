"""Tests for the per-line defect summary."""
from __future__ import annotations

import pytest

from tests.helpers import make_app, make_batch, make_stream

ARROW = "application/vnd.apache.arrow.stream"


@pytest.fixture()
def client(tmp_path):
    app, test_client = make_app(tmp_path)
    with test_client:
        yield test_client


def post(client, lot: str, stream: bytes):
    return client.post(
        f"/lots/{lot}/imports",
        content=stream,
        headers={"content-type": ARROW},
    )


def test_summary_groups_by_defect_and_line(client):
    stream = make_stream(
        [
            make_batch(
                ["P-1", "P-2", "P-3", "P-4"],
                [None] * 4,
                lines=["L1", "L1", "L2", "L2"],
                dictionary=["气孔", "砂眼"],
                indices=[0, 1, 0, 0],
            )
        ]
    )
    assert post(client, "LOT-S", stream).status_code == 200
    payload = client.get("/lots/LOT-S/summary").json()
    assert payload["total"] == 4
    assert payload["null_defect_name_count"] == 0

    by_defect = {e["defect_name"]: e for e in payload["by_defect"]}
    assert by_defect["气孔"]["total"] == 3
    assert by_defect["气孔"]["by_line"] == {"L1": 1, "L2": 2}
    assert by_defect["砂眼"]["total"] == 1
    assert by_defect["砂眼"]["by_line"] == {"L1": 1}

    by_line = {e["line_no"]: e for e in payload["by_line"]}
    assert by_line["L1"]["total"] == 2
    assert by_line["L2"]["by_defect"] == {"气孔": 2}


def test_summary_counts_nulls_separately(client):
    stream = make_stream(
        [
            make_batch(
                ["P-1", "P-2", "P-3"],
                [None] * 3,
                lines=["L1", "L1", "L2"],
                dictionary=["气孔"],
                indices=[0, None, None],
            )
        ]
    )
    assert post(client, "LOT-T", stream).status_code == 200
    payload = client.get("/lots/LOT-T/summary").json()
    assert payload["total"] == 3
    assert payload["null_defect_name_count"] == 2
    null_entry = next(e for e in payload["by_defect"] if e["defect_code"] is None)
    assert null_entry["defect_name"] is None
    assert null_entry["total"] == 2
    assert payload["by_line"][0]["by_defect"]["(未填写缺陷名)"] == 1
