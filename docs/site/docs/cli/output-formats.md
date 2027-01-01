---
sidebar_position: 12
title: Output Formats
description: The --format values of the LynxDB CLI, what auto chooses, Parquet files from query, and the flags that shape human tables.
---

# Output Formats

The global `--format` (`-F`) flag picks how commands print rows. It applies to `query` and the inspection commands; `lynxdb ingest` uses its own `--format` for the input format.

```bash
lynxdb query 'source=main level=ERROR | stats count() as errors by host' --format csv
```

## Formats

| Format | Output |
|--------|--------|
| `auto` | The default. On a terminal: a table, or a bare value for a one-row, one-column result. Otherwise: `json` |
| `json` | One JSON object per row, one row per line |
| `ndjson` | Same as `json` |
| `table` | Table with box-drawing borders and a row count |
| `markdown` | Markdown table |
| `csv` | RFC 4180 CSV with a header row |
| `tsv` | Tab-separated values with a header row |
| `raw` | The `_raw` text of each row; rows without `_raw` print as tab-separated `field=value` pairs |
| `parquet` | One Parquet file; `lynxdb query` only, see [Parquet](#parquet) |

Format names are matched regardless of case. Any other name fails the command before it runs:

```bash
lynxdb status --format yaml
```

```
  ✖ ERROR: unknown output format "yaml"; use auto, json, ndjson, table, markdown, csv, tsv, raw, parquet
```

## Examples

The query for every example:

```bash
lynxdb query 'source=main level=ERROR | stats count() as errors by host | sort - errors | head 3' --format <format>
```

`json`:

```json
{"errors":67,"host":"api-02"}
{"errors":58,"host":"web-02"}
{"errors":57,"host":"web-03"}
```

`table`:

```
┌────────┬────────┐
│ host   │ errors │
├────────┼────────┤
│ api-02 │     67 │
│ web-02 │     58 │
│ web-03 │     57 │
└────────┴────────┘
(3 rows)
```

`markdown`:

```
| host   | errors |
|--------|--------|
| api-02 |     67 |
| web-02 |     58 |
| web-03 |     57 |
(3 rows)
```

`csv`:

```
host,errors
api-02,67
web-02,58
web-03,57
```

`raw` prints the original lines, ready for another tool or for a local query:

```bash
lynxdb query 'source=main status>=500 | head 2' --format raw
```

```
2025-01-15T08:00:45.63Z host=api-02 level=ERROR method=DELETE path=/api/v1/orders status=500 user=bob response_time=42 bytes=10811 msg="DELETE /api/v1/orders completed"
2025-01-15T08:01:10.09Z host=web-01 level=ERROR method=POST path=/api/v1/users status=503 user=alice response_time=344 bytes=45705 msg="POST /api/v1/users completed"
```

The table, CSV and Parquet formats order columns the same way, not in the order of the query's `fields` or `stats` clause: the fields `_time`, `_raw`, `index`, `source`, `sourcetype` and `host` first, then the other fields alphabetically. JSON objects list their keys alphabetically.

## Parquet

`lynxdb query` writes its result rows as one Parquet file compressed with zstd, in server mode and with `--file`. An `-o` file whose name ends in `.parquet` selects the format unless `--format` names another one, so these commands write the same file:

```bash
lynxdb query 'source=main level=ERROR' --since 1h -o errors.parquet
lynxdb query 'source=main level=ERROR' --since 1h --format parquet > errors.parquet
```

Parquet is binary: `--format parquet` without `-o` fails with exit code 2 when stdout is a terminal, and asks for `-o results.parquet`. The other commands refuse `--format parquet` with exit code 2. The server's `/api/v1/query` does not answer in Parquet; the CLI converts the rows it receives.

Each field is an optional column. Its type comes from the values the field has in all rows:

| Values of the field | Column type |
|---------------------|-------------|
| Integers | `INT64` |
| Floats, or integers and floats | `DOUBLE` |
| Booleans | `BOOLEAN` |
| Strings | `STRING` |
| Times, and `_time` when every value is RFC 3339 text | `TIMESTAMP` in nanoseconds, adjusted to UTC |
| Arrays whose elements share one of the types above | `LIST` of that type |
| Values of different types, objects, any other array | `STRING` |

A field missing from a row, or null, is a null, and so is a null element of a list. In the string column of the last row, strings are written as they are, numbers and booleans as their text, times in RFC 3339, and objects and arrays as JSON. The CLI names these fields on stderr, unless `--quiet` is set. For a field `code` that is `404` in some rows and `"E42"` in others, the column holds the text `404` and `E42`, and stderr shows:

```
  ⚠  fields written as strings: code
```

The server sends `_time` as RFC 3339 text, so in server mode `_time` is a timestamp; other fields that hold such text stay strings. The CLI reads the numbers of a server response as written, so an integer keeps all its digits. A float that the server writes without a fraction, such as `2`, counts as an integer.

## Human table flags

These global flags shape `table`, `markdown` and terminal `auto` output:

| Flag | Description |
|------|-------------|
| `--max-rows <n>` | Show at most `n` rows |
| `--max-width <n>` | Fit tables into `n` columns (`0` = terminal width) |
| `--null-value <text>` | Print this for null or empty values |
| `--compact` | Less padding |
| `--theme <name>` | `auto`, `dark`, `light` or `plain` |
| `--no-color` | No color; `NO_COLOR` with any value does the same |

## Data on stdout, everything else on stderr

Rows go to stdout. Statistics, hints, warnings and errors go to stderr, so a redirect or a pipe receives only data:

```bash
lynxdb query 'source=main | stats count() by host' --format csv > hosts.csv
lynxdb query 'source=main level=ERROR | fields host, path' --since 1h | jq -r .path | sort | uniq -c
```

When stdout is not a terminal, a query also writes its statistics to stderr as one JSON line, `{"stats":{...}}`, with the total and execution times in milliseconds (`total_ms`, `exec_ms`) and the rows returned (`result_rows`). `--no-stats` drops it and `--quiet` drops everything except data.

### Errors as JSON

With `--format json` or `ndjson`, a command that fails writes its error to stderr as one JSON line without color codes. The other formats, `auto` included, print text.

```bash
lynxdb query --format json 'source=main | where status >' 2> err.json
echo $?   # 4
cat err.json
```

```json
{"error":{"code":"SYNTAX_ERROR","message":"syntax error at line 1, column 29: expected an expression","position":{"line":1,"column":29},"expected":["expression"]}}
```

The members are those of the [API's `error` object](../api/query.md#errors): `code`, `message` and, when there are any, `position`, `expected` and `suggestion`. An error of the server keeps its code. The CLI adds these:

| Code | Meaning |
|---|---|
| `CONNECTION` | The server cannot be reached |
| `USAGE` | A failure with exit code 2, such as a refused time flag |
| `INTERRUPTED` | Ctrl+C or, for queries, `SIGTERM` |
| `HTTP_<status>` | A reply without an error code, for example from a proxy |
| `ERROR` | Any other failure |

[Exit codes](./overview.md#exit-codes) are the same in every format, and `--quiet` drops the error. Warnings stay text, on lines of their own. On `ingest`, where `--format` names the input format, errors stay text.

## Commands other than query

`status`, `indexes`, `jobs`, `fields`, `auth list` and `config list-profiles` print a styled view on a terminal and JSON otherwise. In `json` and `ndjson`, `status` prints one object, and the lists print one object per item, keyed by lowercase snake_case names such as `first_event`; `csv`, `tsv`, `markdown` and `table` print the same data as rows under the table headers. They do not write `parquet`.

## See also

- [query](./query.md#output)
- [CLI overview](./overview.md#global-flags)
