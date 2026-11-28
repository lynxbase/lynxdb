#!/usr/bin/env bash
# Writes the Parquet files that the tests read, one per writer, from the same
# three rows. Needs duckdb, clickhouse-local and uv on PATH; run it from any
# directory.
set -euo pipefail
cd "$(dirname "$0")"

duckdb -c "
COPY (
  SELECT * FROM (VALUES
    (0, -8::TINYINT, -16::SMALLINT, -64::BIGINT, 8::UTINYINT, 16::USMALLINT, 32::UINTEGER, 64::UBIGINT,
     1.5::FLOAT, 2.25::DOUBLE, true, 'hello', 'a'::ENUM('a', 'b'), DATE '2024-02-29',
     TIMESTAMP '2024-05-01 12:34:56.789', TIMESTAMP_NS '2024-05-01 12:34:56.123456789',
     TIMESTAMP_MS '2024-05-01 12:34:56.5', TIMESTAMP_S '2024-05-01 12:34:56',
     TIME '12:34:56.5', '5b8efff7-9803-8103-d269-b633813fc60c'::UUID,
     12345.67::DECIMAL(9,2), 123456789012345678::DECIMAL(18,0), 1234567890.1234567890::DECIMAL(38,10),
     '\x5B\x8E\xFF\xF7'::BLOB, [1, 2, 3], ['a', NULL, 'c'], {'a': 1, 'b': {'c': 'deep'}},
     MAP {'host.name': 'web-1', 'k': 'v'}, [{'x': 1, 'y': 'one'}, {'x': 2, 'y': NULL}],
     'flat', {'name': 'nested'}),
    (1, NULL, NULL, NULL, NULL, NULL, NULL, NULL,
     NULL, NULL, NULL, NULL, NULL, NULL,
     TIMESTAMP '1969-12-31 23:59:59', NULL, NULL, NULL,
     NULL, NULL,
     NULL, NULL, NULL,
     NULL, [], NULL, NULL,
     MAP {}, NULL,
     NULL, NULL),
    (2, 127::TINYINT, 32767::SMALLINT, 9223372036854775807::BIGINT, 255::UTINYINT, 65535::USMALLINT,
     4294967295::UINTEGER, 18446744073709551615::UBIGINT,
     -0.5::FLOAT, -1e300::DOUBLE, false, 'ünï ✓', 'b'::ENUM('a', 'b'), DATE '1969-12-31',
     TIMESTAMP '2000-01-01 00:00:00', TIMESTAMP_NS '2000-01-01 00:00:00.000000001',
     TIMESTAMP_MS '2000-01-01 00:00:00.001', TIMESTAMP_S '1970-01-01 00:00:00',
     TIME '00:00:00', '00000000-0000-0000-0000-000000000001'::UUID,
     -0.01::DECIMAL(9,2), -1::DECIMAL(18,0), -0.0000000001::DECIMAL(38,10),
     ''::BLOB, NULL, ['z'], {'a': NULL, 'b': {'c': NULL}},
     MAP {'host': 'h', 'k': NULL}, [],
     NULL, {'name': 'alone'})
  ) t(id, i8, i16, i64, u8, u16, u32, u64, f32, f64, b, s, e, d, ts, ts_ns, ts_ms, ts_s, t, u,
      dec2, dec0, dec38, bin, li, ls, st, m, lst, \"host.name\", host)
) TO 'duckdb.parquet' (FORMAT parquet, COMPRESSION zstd, ROW_GROUP_SIZE 2)"

clickhouse-local -q "
SELECT * FROM values(
  'id Int32, i8 Nullable(Int8), i16 Nullable(Int16), i64 Nullable(Int64), u8 Nullable(UInt8), u16 Nullable(UInt16),
   u32 Nullable(UInt32), u64 Nullable(UInt64), f32 Nullable(Float32), f64 Nullable(Float64), b Nullable(Bool),
   s Nullable(String), d Nullable(Date32), ts DateTime64(3, \'UTC\'), ts_ns Nullable(DateTime64(9, \'UTC\')),
   u Nullable(UUID), dec2 Nullable(Decimal(9,2)), dec0 Nullable(Decimal(18,0)), dec38 Nullable(Decimal(38,10)),
   li Array(Int32), ls Array(Nullable(String)), st Tuple(a Nullable(Int32), b Tuple(c Nullable(String))),
   m Map(String, Nullable(String)), lst Array(Tuple(x Int32, y Nullable(String))), \`host.name\` Nullable(String),
   host Tuple(name Nullable(String))',
  (0, -8, -16, -64, 8, 16, 32, 64, 1.5, 2.25, true, 'hello', '2024-02-29', '2024-05-01 12:34:56.789',
   '2024-05-01 12:34:56.123456789', '5b8efff7-9803-8103-d269-b633813fc60c', 12345.67, 123456789012345678,
   toDecimal128('1234567890.1234567890', 10), [1, 2, 3], ['a', NULL, 'c'], (1, tuple('deep')), map('host.name', 'web-1', 'k', 'v'),
   [(1, 'one'), (2, NULL)], 'flat', tuple('nested')),
  (1, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, '1969-12-31 23:59:59',
   NULL, NULL, NULL, NULL, NULL, [], [], (NULL, tuple(NULL)), map(), [], NULL, tuple(NULL)),
  (2, 127, 32767, 9223372036854775807, 255, 65535, 4294967295, 18446744073709551615, -0.5, -1e300, false,
   'ünï ✓', '1969-12-31', '2000-01-01 00:00:00', '2000-01-01 00:00:00.000000001',
   '00000000-0000-0000-0000-000000000001', -0.01, -1, toDecimal128('-0.0000000001', 10), [], ['z'], (NULL, tuple(NULL)),
   map('host', 'h', 'k', NULL), [], NULL, tuple('alone')))
INTO OUTFILE 'clickhouse.parquet' TRUNCATE FORMAT Parquet
SETTINGS output_format_parquet_row_group_size = 2, output_format_parquet_compression_method = 'lz4'"

uv run --quiet --no-project --with pyarrow==26.0.1 --with polars==2.2.0 python - <<'PY'
import datetime as dt, decimal, uuid
import pyarrow as pa, pyarrow.parquet as pq, polars as pl

rows = [
    dict(id=0, i8=-8, i16=-16, i64=-64, u8=8, u16=16, u32=32, u64=64, f32=1.5, f64=2.25, b=True, s="hello",
         e="a", d=dt.date(2024, 2, 29), ts=dt.datetime(2024, 5, 1, 12, 34, 56, 789000),
         t=dt.time(12, 34, 56, 500000), dec2=decimal.Decimal("12345.67"), dec0=decimal.Decimal(123456789012345678),
         dec38=decimal.Decimal("1234567890.1234567890"), bin=b"\x5b\x8e\xff\xf7", li=[1, 2, 3], ls=["a", None, "c"],
         st={"a": 1, "b": {"c": "deep"}}, m=[("host.name", "web-1"), ("k", "v")],
         lst=[{"x": 1, "y": "one"}, {"x": 2, "y": None}], **{"host.name": "flat"}, host={"name": "nested"}),
    dict(id=1, ts=dt.datetime(1969, 12, 31, 23, 59, 59), li=[], m=[]),
    dict(id=2, i8=127, i16=32767, i64=9223372036854775807, u8=255, u16=65535, u32=4294967295,
         u64=18446744073709551615, f32=-0.5, f64=-1e300, b=False, s="ünï ✓", e="b", d=dt.date(1969, 12, 31),
         ts=dt.datetime(2000, 1, 1), t=dt.time(0, 0), dec2=decimal.Decimal("-0.01"), dec0=decimal.Decimal(-1),
         dec38=decimal.Decimal("-0.0000000001"), bin=b"", ls=["z"], st={"a": None, "b": {"c": None}},
         m=[("host", "h"), ("k", None)], lst=[], host={"name": "alone"}),
]
schema = pa.schema([
    ("id", pa.int32()), ("i8", pa.int8()), ("i16", pa.int16()), ("i64", pa.int64()), ("u8", pa.uint8()),
    ("u16", pa.uint16()), ("u32", pa.uint32()), ("u64", pa.uint64()), ("f32", pa.float32()), ("f64", pa.float64()),
    ("b", pa.bool_()), ("s", pa.string()), ("e", pa.dictionary(pa.int8(), pa.string())), ("d", pa.date32()),
    ("ts", pa.timestamp("ms", tz="UTC")), ("t", pa.time64("us")), ("dec2", pa.decimal128(9, 2)),
    ("dec0", pa.decimal128(18, 0)), ("dec38", pa.decimal128(38, 10)), ("bin", pa.binary()),
    ("li", pa.list_(pa.int64())), ("ls", pa.list_(pa.string())),
    ("st", pa.struct([("a", pa.int64()), ("b", pa.struct([("c", pa.string())]))])),
    ("m", pa.map_(pa.string(), pa.string())), ("lst", pa.list_(pa.struct([("x", pa.int64()), ("y", pa.string())]))),
    ("host.name", pa.string()), ("host", pa.struct([("name", pa.string())])),
])
table = pa.Table.from_pylist(rows, schema=schema)
pq.write_table(table, "pyarrow.parquet", row_group_size=2, compression="snappy")
pq.write_table(table, "pyarrow-v1-gzip.parquet", row_group_size=2, compression="gzip", data_page_version="1.0",
               use_dictionary=False)
pq.write_table(table, "pyarrow-brotli.parquet", compression="brotli", column_encoding={
    "i64": "DELTA_BINARY_PACKED", "s": "DELTA_LENGTH_BYTE_ARRAY", "f64": "BYTE_STREAM_SPLIT"}, use_dictionary=False)

frame = pl.from_arrow(table.drop(["m", "e"]))
frame.write_parquet("polars.parquet", compression="lz4", row_group_size=2)
PY
ls -la *.parquet
