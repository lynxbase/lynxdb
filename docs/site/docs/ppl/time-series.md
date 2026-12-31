---
title: PPL time ranges and time series
sidebar_label: Time series
description: Time ranges, timechart, bin, span and time functions in PPL.
---

# Time series

Every event has a timestamp in the `_time` column (`@timestamp` is an
alias). LynxDB assigns it at ingest: from the first of the fields
`storage.time_fields` names (`_time`, `timestamp`, `@timestamp`, `time`,
`ts` by default) that a JSON event holds, from a timestamp at the start of a
line of text, and otherwise from the time the event arrives.

## Restricting the time range

```ppl
source=main earliest=-1h
source=main earliest=-1d@d latest=@d
source=main earliest='2025-01-15 08:00:00' latest='2025-01-15 09:00:00'
source=main | where _time >= '2025-01-15 08:05:00'
source=main | where earliest('-15m', _time)
```

A range in the source command, or a comparison of `_time` with a constant
or query-constant expression using `now()` or `curdate()` (such as
`now() - INTERVAL 1 HOUR` or `date_sub(now(), INTERVAL 1 DAY)`) in a
`where` directly after it, narrows the scan, which then reads only the
time partitions and blocks the range meets. The REST parameters `from`/`to`
and the CLI flags `--since`, `--from`, `--to` add a range of their own, and
the query reads the intersection. Relative times (`-1h`, `@d`) resolve against the query's
start time in UTC; snaps round down (`@d` is midnight, `@w1` is Monday,
`@mon` the first of the month).

## Buckets: span and bin

`stats ... by span(field, width)` groups by time buckets in one step:

```ppl
source=main | stats count() by span(_time, 5m), status
source=main | stats count() by span(_time, 1m) as minute, level | sort minute
```

`bin` rewrites a column to its bucket and lets any later command group by
it:

```ppl
source=main | bin _time span=5m | stats count() by _time
source=main | bin _time span=1h as hour | stats count() by hour
source=main | bin response_time span=100 | stats count() by response_time
```

A time bucket is its start timestamp. A numeric bucket from `bin` is a
range label such as `100-200`. Calendar units (`mon`, `q`, `y`) align to
calendar boundaries; the others align to multiples of the width since the
Unix epoch.

LynxDB supports `span=` with numeric and time units. `bins`, `minspan`,
`aligntime`, `start`, `end` and logarithmic spans fail with
`UNSUPPORTED_FEATURE`.

## timechart

```ppl
source=main | timechart span=1m count() by level
source=main | timechart span=5m avg(response_time) by host
source=main | timechart span=1m limit=3 count() by host
source=main | timechart span=1h per_minute(bytes) by host
```

`timechart` aggregates one function per time bucket and, with `by`, per
series value. Its output has one row per populated bucket and series:
`_time`, the series column (when present) and the aggregate, sorted by time.

Empty buckets are omitted, including those at the edges of an explicit
query time range. With `by`, a series without events in a bucket has no row
for that bucket. A missing row is not a zero count. `stats ... by span(...)`
also returns only populated groups. If a dashboard requires a continuous
time axis, fill the missing timestamps when rendering the chart, choosing
zero or null according to the metric's meaning.

For example, run this query over three local events with a five-minute span:

```bash
cat <<'EOF' | lynxdb query --file - --input-format ndjson -F ndjson --no-stats \
  --from 2026-12-30T09:55:00Z --to 2026-12-30T10:25:00Z \
  'timechart span=5m count() by service'
{"_time":"2026-12-30T10:00:00Z","service":"api"}
{"_time":"2026-12-30T10:04:59Z","service":"worker"}
{"_time":"2026-12-30T10:15:00Z","service":"api"}
EOF
```

```json
{"_time":"2026-12-30T10:00:00Z","count()":1,"service":"api"}
{"_time":"2026-12-30T10:00:00Z","count()":1,"service":"worker"}
{"_time":"2026-12-30T10:15:00Z","count()":1,"service":"api"}
```

The 10:05 and 10:10 buckets are absent, as is the worker series at 10:15.
The requested start and end do not add empty rows.

| Option | Default | Meaning |
| --- | --- | --- |
| `span` | `1m` | bucket width; must have a time unit |
| `limit` | 10 | series kept (`N` or `topN`), ranked by the aggregate's sum over all buckets; `0` keeps all |
| `useother` | true | merge the other series into `OTHER` |
| `usenull` | true | keep rows whose series value is NULL, as `NULL` |
| `nullstr` | `NULL` | label of the NULL series |
| `timefield` | `_time` | the time column to bucket |

`per_second`, `per_minute`, `per_hour` and `per_day` are valid only in
`timechart`; see the [aggregation guide](./aggregation-guide.md#rates-in-timechart).
`bins` and `minspan` fail with `UNSUPPORTED_FEATURE`.

## chart

```ppl
source=main | chart count() over host by level
source=main | chart limit=5 useother=false avg(response_time) by path
source=main | chart count() over response_time span=200 by level
```

`chart` aggregates over one or two split fields; `span=` buckets a numeric
or time split. It accepts `limit` (`N`, `topN`), `useother`, `otherstr`,
`usenull` and `nullstr`; `bins`, `minspan`, `start` and `end` fail with
`UNSUPPORTED_FEATURE`.

## Moving windows

```ppl
source=main | trendline sma(5, response_time) as sma5
source=main | trendline sort _time wma(5, response_time) as wma5
source=main | streamstats window=10 avg(response_time) as moving
source=main | streamstats window=5 global=false avg(response_time) as moving by host
```

`trendline` emits NULL until a window is full. LynxDB drops the rows where
any averaged field is NULL before it computes the averages, and every
average reads the command's input:
`trendline sma(2, x) as x sma(3, x) as y` averages the input values of `x`
into `y`. `streamstats window=N` covers the current row and the N - 1
before it.

## Time functions

```ppl
eval hour = hour(_time), day = date_format(_time, '%Y-%m-%d'), dow = dayname(_time)
eval age_s = timestampdiff(SECOND, _time, now())
eval next_day = date_add(_time, INTERVAL 1 DAY), shifted = _time - INTERVAL 30 MINUTE
where _time > now() - INTERVAL 1 DAY
```

All times are UTC. `now()` is the query's reference time, the same for
every row. See the [function guide](./function-guide.md#date-and-time).

## Not supported

`timewrap` (period-over-period wrapping) fails with `UNSUPPORTED_COMMAND`:
compute the shifted period with `eval` and `join` it instead.
