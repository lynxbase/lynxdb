"""Read actual query HTTP streams with independent Arrow and Parquet readers."""
import json
import sys
import tempfile
import urllib.request

import duckdb
import polars as pl
import pyarrow as pa


def request(fmt, path="/stream", **opts):
    query = dict(q="source=main", format=fmt, restrict={"hide": ["secret"]})
    data = json.dumps(query | opts).encode()
    return urllib.request.urlopen(urllib.request.Request(
        sys.argv[1] + path, data, headers={"Content-Type": "application/json"}
    ), timeout=20)


for options in ({}, {"arrow_compression": "zstd"}):
    with request("arrow", **options) as response:
        table = pa.ipc.open_stream(response).read_all().sort_by("id")
    table.validate(full=True)
    assert table.num_rows == 2 and "secret" not in table.column_names
    assert table.schema.field("_time").type == pa.timestamp("ns", "UTC")
    assert table["_time"].cast(pa.int64())[1].as_py() == 1767323045123456789
    assert table["id"].to_pylist() == [2, 9007199254740993]
    assert table["msg"].to_pylist() == ["two", 'héllo, "🌎"']
    assert table["ok"].to_pylist() == [False, True]
    assert table["late"].to_pylist() == ["here", None]
    assert table["v"].to_pylist() == [None, 1.125]
    assert table.schema.field("mixed").metadata[b"lynxdb:type"] == b"variant_json"
    assert table["mixed"].to_pylist() == ['"str"', '7']
    assert duckdb.from_arrow(table).aggregate("count(*)").fetchall() == [(2,)]
    with request("arrow", **options) as response:
        frame = pl.read_ipc_stream(response).sort("id")
    assert frame["msg"].to_list() == table["msg"].to_pylist()
    assert frame["late"].to_list() == ["here", None]

with request("parquet") as response, tempfile.NamedTemporaryFile() as f:
    f.write(response.read())
    f.flush()
    result = duckdb.read_parquet(f.name).order("id")
    assert "secret" not in result.columns
    assert result.project("id, late, mixed, ok, v").fetchall() == [
        (2, "here", "str", False, None), (9007199254740993, None, "7", True, 1.125)
    ]

# Materialized pages can share the backing buffers of rows outside the page.
with request("arrow", path="", q="source=main | sort id | fields msg, id, ok",
             offset=1, limit=1) as response:
    page = pa.ipc.open_stream(response).read_all()
    page.validate(full=True)
    assert page.column_names == ["msg", "id", "ok"]
    assert page["msg"].to_pylist() == ['héllo, "🌎"']
    assert page["ok"].to_pylist() == [True]

with request("arrow", q="source=main | where id < 0 | fields id, msg") as response:
    empty = pa.ipc.open_stream(response).read_all()
    assert empty.column_names == ["id", "msg"] and empty.num_rows == 0

with request("arrow", q="source=main | fields mixed, id") as response:
    closed = pa.ipc.open_stream(response).read_all().sort_by("id")
    assert closed["mixed"].to_pylist() == ['"str"', '7']
