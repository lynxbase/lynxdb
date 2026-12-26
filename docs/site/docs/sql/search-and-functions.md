---
title: SQL full-text search and functions
sidebar_label: Search and functions
description: Full-text search operators (MATCH, MATCH_PHRASE, @@@, @@) and scalar, aggregate, and window functions in LynxDB SQL.
---

# Search and functions

## Full-text search in SQL

Full-text predicates compile directly to `ir.Search` nodes so LynxDB can prune
parts, blocks, and `.lxidx` lake sidecars using token and n-gram filters before
scanning row data.

### `MATCH` and `MATCH_PHRASE`

`MATCH(column, 'terms' [, options])` tokenizes the query string and matches
terms in `column` (`AND` by default):

```sql
-- All terms must match (default operator => 'AND')
SELECT _time, service, message
FROM main
WHERE MATCH(message, 'connection refused')
LIMIT 20;

-- Match any term with edit distance 1
SELECT _time, service, message
FROM main
WHERE MATCH(message, 'timeout deadlok', operator => 'OR', fuzziness => 1);

-- Exact phrase or proximity match (slop = max intervening tokens)
SELECT _time, message
FROM main
WHERE MATCH_PHRASE(message, 'failed to connect', 2);
```

`MATCH` named options:

| Option | Values | Default |
| --- | --- | --- |
| `operator` | `'AND'`, `'OR'` | `'AND'` |
| `fuzziness` (aliases: `distance`, `edits`) | `0` to `2` | `0` |

`MATCH_PHRASE` accepts a non-negative integer `slop` either positionally
(`MATCH_PHRASE(col, 'a b', 2)`) or as `slop => 2`.

### ParadeDB-style `@@@` operator

```sql
-- Multi-term AND match
SELECT * FROM main WHERE message @@@ 'connection timeout';

-- Exact phrase and phrase proximity (~slop)
SELECT * FROM main WHERE message @@@ '"failed order"~2';

-- Token regex and fuzzy term functions
SELECT * FROM main WHERE message @@@ paradedb.regex('message', 'err_[0-9]+');
SELECT * FROM main WHERE message @@@ paradedb.fuzzy_term('message', 'timeout', distance => 1);
```

### SereneDB-style `@@` operator

| Expression | Meaning |
| --- | --- |
| `col @@ 'terms'` | Token match (quoted phrases and `~slop` supported) |
| `col @@ ts_all(['a', 'b'] [, min_match])` | Match all terms (or at least `min_match`) |
| `col @@ ts_any(['a', 'b'] [, min_match])` | Match any term (or at least `min_match`) |
| `col @@ ts_phrase('a', 'b')` | Exact phrase match |
| `col @@ (ts_phrase('failed') ## 2 ## 'order')` | Proximity phrase match with slop `2` |
| `col @@ ts_regexp('pat')` | Token regex match |
| `col @@ ts_starts_with('pre')` | Token prefix match |
| `col @@ ts_levenshtein('term', 1)` | Fuzzy token match (1 or 2 edits) |
| `col @@ ts_like('err_%')` | Token glob match converted from SQL `LIKE` pattern |

### Relevance scoring

`BM25(field, 'query'[, k1[, b]])` sums the contributions of matching
query terms. The default saturation parameter `k1` is 1.2 and must be
positive. Length normalization `b` defaults to 0.75 and ranges from 0 to 1.
Missing fields and rows matching no terms score zero.

```sql
SELECT id, BM25(body, 'connection timeout') AS relevance
FROM logs
ORDER BY relevance DESC
LIMIT 10;
```

This query can return zero-score rows when fewer than ten rows match.
Add `WHERE BM25(body, 'connection timeout') > 0` to require at least one
term, or use `MATCH` to require both terms by default.

```sql
SELECT id, SCORE() AS relevance
FROM logs
WHERE MATCH(body, 'connection timeout')
ORDER BY relevance DESC
LIMIT 10;
```

`SCORE()` uses the full-text predicates in the same query's `WHERE`
clause. The SereneDB spelling `BM25(logs.tableoid)` and the ParadeDB
spellings `pdb.score(id)` and `paradedb.score(id)` use the same search.

For a term present in `df` of the `N` documents containing a text field,
the inverse document frequency is `ln(1 + (N - df + 0.5) / (df + 0.5))`.
Each occurrence increases the term's contribution, with diminishing returns.
The calculation uses the field's mean token count across the snapshot
before applying filters. Field lengths use a one-byte norm that rounds
longer lengths down. The same scoring model powers
[PPL ranking](../ppl/search-and-types.md#ranking-search-results).

## Aggregate functions

All aggregates support `FILTER (WHERE <condition>)`.

| Function | Aliases | Notes |
| --- | --- | --- |
| `count(*)` / `count(expr)` / `count(DISTINCT expr)` | | `count(*)`, `count()`, and `count(1)` count all rows; `count(expr)` counts non-null values |
| `countIf(cond)` | `count_if(cond)` | Shorthand for `count(*) FILTER (WHERE cond)` |
| `sum(x)` / `sumIf(x, cond)` | | Sum of numeric values |
| `avg(x)` / `avgIf(x, cond)` | `mean(x)` | Arithmetic mean |
| `min(x)` / `minIf(x, cond)`, `max(x)` / `maxIf(x, cond)` | | Minimum and maximum |
| `var_samp(x)` / `varSampIf`, `var_pop(x)` / `varPopIf` | `variance(x)` | Sample and population variance |
| `stddev_samp(x)` / `stddevSampIf`, `stddev_pop(x)` / `stddevPopIf` | `stddev(x)`, `std(x)`, `stddevIf` | Sample and population standard deviation |
| `distinct_count(x)` / `uniqExactIf` / `dcIf` | `dc(x)`, `uniqExact(x)` | Exact distinct count |
| `approx_count_distinct(x)` / `uniqIf` | `distinct_count_approx(x)`, `estdc(x)`, `uniq(x)`, `uniqHLL12(x)`, `uniqCombined(x)` | Approximate distinct count |
| `percentile(x, pct)` | `percentile_approx(x, pct)` | `pct` in `[0, 100]` |
| `p50(x)`, `p75(x)`, `p90(x)`, `p95(x)`, `p99(x)`, `p995(x)`, `p999(x)`, `p99_99(x)` | `p99_5`, `p99_9`, `p50If`..`p999If` | Splunk-style percentile shorthands |
| `median(x)` / `medianIf(x, cond)` | | Shorthand for 50th percentile |
| `quantile(x, q)` / `quantile(q)(x)` / `quantileIf(q)(x, cond)` | `quantileExact`, `quantileTDigest`, `approx_quantile` (+ `*If` variants) | `q` in `[0, 1]`; accepts regular and ClickHouse parametric syntax |
| `quantiles(q1, q2, ...)(x)` | | ClickHouse parametric multi-quantile returning an array |
| `percentile_cont(q) WITHIN GROUP (ORDER BY x)` | `percentile_disc(q) WITHIN GROUP (ORDER BY x)` | Standard SQL ordered-set quantile (`q` in `[0, 1]`) |
| `arg_min(val, order_expr)` / `arg_max(val, order_expr)` | `argMin`, `argMax` | Value of `val` at the minimum or maximum of any ordering column or expression |
| `earliest(val [, _time])` / `latest(val [, _time])` | | Value of `val` at the earliest or latest event timestamp |
| `first(x)` / `firstIf`, `last(x)` / `lastIf` | `any(x)`, `any_value(x)`, `anyIf` | First or last non-null value |
| `array_agg(x)` / `array_agg(DISTINCT x)` | `list(x)` / `list(DISTINCT x)` | Collect values (or distinct sorted values) into an array (up to 100) |
| `values(x)` | | Collect distinct values into a sorted array (up to 100) |
| `string_agg(x [, sep])` / `string_agg(DISTINCT x, sep)` | `group_concat` | Concatenate non-null (or distinct) values with `sep` (default `','`, up to 100 values) |
| `take(x [, n])` | | Take up to `n` values (default `10`) |

## Window functions

Window-only functions require an `OVER` clause and do not accept `FILTER`:

- Ranking and distribution: `row_number()`, `rank()`, `dense_rank()`,
  `percent_rank()`, `cume_dist()`, `ntile(n)`
- Value navigation: `lag(x [, offset [, default]])`, `lead(x [, offset [, default]])`,
  `first_value(x)`, `last_value(x)`, `nth_value(x, n)`
- Trendlines / moving averages: `moving_avg(x)` (`sma(x)`),
  `weighted_moving_avg(x)` (`wma(x)`) — supports `PARTITION BY`, `ORDER BY`,
  and `ROWS` / `RANGE` frames
- Plus any aggregate function above with `OVER (...)`.

## Lambda expressions and higher-order array functions

Higher-order array functions evaluate arrow lambda expressions inline over array
columns, JSON arrays, and `split(...)` or `regexp_extract_all(...)` outputs
without exploding rows via `UNNEST`.

### Lambda syntax

Lambda expressions appear inside higher-order array function arguments:

- Single parameter: `x -> expr` or `(x) -> expr`
- Two parameters: `(x, i) -> expr` (0-based index in `array_transform`) or
  `(acc, x) -> expr` (accumulator and element in `array_reduce`)
- Nested lambdas: `array_transform(matrix, row -> array_filter(row, x -> x > 0))`
- Object element access: both dotted member paths (`e.name`, `e.meta.tier`) and
  JSON operators (`e->'status'`, `e->>'name'`) work on object elements
- Outer column capture: lambda bodies can reference columns from the enclosing
  row (for example `array_filter(durations, d -> d > sla_ms)`), while inner
  lambda parameter names shadow outer columns and outer lambda parameters

Aggregate functions and window functions are not permitted inside a lambda body,
and standalone lambdas outside higher-order array functions are rejected.

### Argument order and function catalog

LynxDB accepts both DuckDB / SQL `(array, lambda)` functions and ClickHouse
camelCase `(lambda, array)` functions (case-insensitive):

| Operation | SQL / DuckDB `(array, lambda)` | Aliases | ClickHouse `(lambda, array)` | Return type & semantics |
| --- | --- | --- | --- | --- |
| Filter elements | `array_filter(arr, x -> pred)` | `list_filter` | `arrayFilter(x -> pred, arr)` | `Array<T>` keeping elements where `pred` is `TRUE` (`FALSE` and `NULL` excluded) |
| Transform / map | `array_transform(arr, x -> expr)` or `array_transform(arr, (x, i) -> expr)` | `array_map`, `list_transform`, `list_apply`, `transform` | `arrayMap(x -> expr, arr)` or `arrayMap((x, i) -> expr, arr)` | `Array<R>` of equal length (`i` is 0-based `Int`) |
| Any match | `array_exists(arr, x -> pred)` | `list_any`, `any_match` | `arrayExists(x -> pred, arr)` | `Bool` using Kleene 3-valued logic (`FALSE` on `[]`; short-circuits on first `TRUE`) |
| All match | `array_all(arr, x -> pred)` | `forall`, `list_all`, `all_match` | `arrayAll(x -> pred, arr)` | `Bool` using Kleene 3-valued logic (`TRUE` on `[]`; short-circuits on first `FALSE`) |
| No match | `array_none(arr, x -> pred)` | `none_match` | | `Bool` (`NOT array_exists(...)`; `TRUE` on `[]`) |
| Left fold | `array_reduce(arr, init, (acc, x) -> combine [, acc -> finish])` | `list_reduce`, `reduce` | | Fold `arr` left-to-right from `init`, optionally applying `finish` (`init` / `finish(init)` on `[]`) |
| Conditional count | `array_count(arr, x -> pred)` | | `arrayCount(x -> pred, arr)` | `Int` count of elements where `pred` is `TRUE` (`0` on `[]`) |
| First matching element | `array_first(arr, x -> pred)` | | `arrayFirst(x -> pred, arr)` | First element where `pred` is `TRUE`, or `NULL` |
| First matching index | `array_first_index(arr, x -> pred)` | | `arrayFirstIndex(x -> pred, arr)` | 1-based `Int` index of first `TRUE` element, or `0` when none match |
| Sort by key | `array_sort_by(arr, x -> key [, desc])` | `array_sort(arr, x -> key)` | `arraySort(x -> key, arr)`, `arrayReverseSort(x -> key, arr)` | `Array<T>` stably sorted by `key` (`desc` is a `Bool` constant, default `FALSE`), with `NULL` keys last |

1-argument `array_sort(arr)` / `arraySort(arr)` sorts elements ascending, and
1-argument `arrayReverseSort(arr)` sorts elements descending with `NULL`
elements last. All higher-order array functions return `NULL` when `arr` is
`NULL` or not an array. Bare `exists(...)` and `filter(...)` are reserved in SQL
for `EXISTS (SELECT ...)` and aggregate `FILTER (WHERE ...)`.

```sql
-- Filter, project, count, and rank nested span objects inline
SELECT
  trace_id,
  array_count(spans, s -> (s->>'status')::INT >= 500) AS failed_spans,
  array_first(events, e -> e.name = 'exception')->>'message' AS first_error,
  array_sort_by(spans, s -> (s->>'duration_ms')::FLOAT, true)[0]->>'name' AS slowest_span,
  array_reduce(spans, 0.0, (acc, s) -> acc + coalesce((s->>'duration_ms')::FLOAT, 0.0)) AS total_span_ms
FROM main
WHERE array_exists(events, e -> e.name = 'exception')
LIMIT 20;
```

## Scalar functions

Query the live server catalog at any time with:

```sql
SELECT name, category, description
FROM system.functions
ORDER BY category, name;
```

### String, regex, Grok, and URL

- Case, trimming, and padding: `lower` (`lcase`), `upper` (`ucase`), `trim` (`btrim`),
  `ltrim`, `rtrim`, `reverse`, `lpad(s, len [, pad])`, `rpad(s, len [, pad])`,
  `repeat(s, n)`
- Slicing and length: `length` (`char_length`, `character_length`, `len`),
  `octet_length` (`byte_length`), `left`, `right`, `substring` (`substr`),
  `split_part(s, sep, idx)`, `ascii`, `strcmp`
- Joining and search: `concat`, `concat_ws`, `locate` (`position`),
  `strpos` (`instr`), `contains`, `starts_with` (`startsWith`),
  `ends_with` (`endsWith`), `like`, `ilike`, `replace` (literal substring
  replace), `wildcard_replace(s, pat, repl)`
- Regex: `regexp_match` (`regexp_matches`, `regexp_like`), `regexp_replace`,
  `regexp_replace_first`, `regexp_extract(s, pat [, idx_or_name])` (supports
  integer group index or named capture group `(?P<name>...)` / `(?<name>...)`),
  `regexp_extract_all` (`extractAll`), `regexp_extract_groups(s, pat)` (returns
  object of named groups)
- Grok & log clustering: `grok(s, pat [, field])` (`grok_extract`),
  `grok_parse(s, pat)`, `grok_match(s, pat)`, `log_pattern(s [, regex])`
- URL parsing: `url_protocol` (`protocol`), `url_host` (`domain`),
  `url_path` (`path`), `url_query` (`queryString`), `url_param`
  (`extractURLParameter`)

### Date and time

- Current time: `now` (`current_timestamp`, `localtimestamp`, `utc_timestamp`),
  `sysdate`, `curdate` (`current_date`, `utc_date`), `curtime` (`current_time`,
  `utc_time`)
- Time & numeric bucketing: `date_trunc(unit, ts)`, `time_bucket('5m', ts)` /
  `time_bucket(ts, '5m')` / `time_bucket(ts, 5, 'm')`, `bin(x, span_or_width)`
  (`bucket`), `num_bucket(x, width)`, `width_bucket(x, min, max, count)`,
  `toStartOfSecond`, `toStartOfMinute`, `toStartOfFiveMinutes`,
  `toStartOfTenMinutes`, `toStartOfFifteenMinutes`, `toStartOfHour`,
  `toStartOfDay`, `toStartOfWeek`, `toStartOfMonth`, `toStartOfQuarter`,
  `toStartOfYear`, `toStartOfInterval(ts, INTERVAL ...)`
- Extraction & arithmetic: `extract(field FROM ts)`, `date_part(unit, ts)`,
  `date_add(ts, INTERVAL ...)` / `date_add(unit, n, ts)` /
  `date_add(ts, n, unit)`, `date_sub(...)`, `timestampadd`, `timestampdiff`,
  `date_diff(unit, start, end)`, `datediff`, `timediff`, `addtime`, `subtime`,
  `convert_tz`
- Parts and formatting: `year`, `quarter`, `month`, `week`, `yearweek`, `day`
  (`dayofmonth`), `dayofweek`, `weekday`, `dayofyear`, `hour`, `minute`,
  `minute_of_day`, `second`, `microsecond`, `dayname`, `monthname`, `last_day`,
  `date`, `time`, `timestamp`, `datetime`, `date_format`, `time_format`,
  `strftime`, `str_to_date`, `get_format`, `from_unixtime` (`to_timestamp`),
  `unix_timestamp` (`epoch`, `toUnixTimestamp`), `epoch_ms`, `to_days`,
  `from_days`, `to_seconds`, `time_to_sec`, `sec_to_time`, `makedate`,
  `maketime`, `period_add`, `period_diff`

### Math

`abs`, `ceil` (`ceiling`), `floor`, `round`, `rint`, `sqrt`, `cbrt`, `pow`
(`power`), `exp`, `expm1`, `ln`, `log`, `log2`, `log10`, `mod` (`modulus`),
`sign` (`signum`), `sin`, `cos`, `tan`, `asin`, `acos`, `atan`, `atan2`, `cot`,
`sinh`, `cosh`, `degrees`, `radians`, `pi`, `e`, `rand` (`random`), `conv`,
`crc32`, `greatest`, `least`, `clamp(x, lo, hi)`.

### JSON, arrays, IP, conditions, and misc

- **JSON**: `json`, `json_valid`, `json_object`, `json_array`,
  `json_array_length`, `json_extract`, `json_extract_string` (`json_value`),
  `json_extract_int`, `json_extract_float`, `json_extract_bool`,
  `json_exists` (`JSONHas`), `json_type`, `json_delete`, `json_set`,
  `json_append`, `json_extend`, `json_keys`, `parse_json`
- **Arrays / multi-value**: `array`, `array_length` (`cardinality`, `mvcount`),
  `array_contains` (`has`), `array_position` (`indexOf`), `array_sort`
  (`arraySort`), `arrayReverseSort`, `array_sort_by`,
  `array_slice(a, start [, len])`, `split` (`string_to_array`, `string_split`),
  `splitByChar(sep, s)`, `splitByString(sep, s)`, `mvjoin` (`array_to_string`,
  `array_join`), `mvappend`, `mvdedup` (`array_distinct`), `mvfind`, `mvindex`,
  `mvzip`, plus higher-order functions `array_filter` (`list_filter`,
  `arrayFilter`), `array_transform` (`array_map`, `list_transform`,
  `list_apply`, `transform`, `arrayMap`), `array_exists` (`list_any`,
  `any_match`, `arrayExists`), `array_all` (`forall`, `list_all`, `all_match`,
  `arrayAll`), `array_none` (`none_match`), `array_reduce` (`list_reduce`,
  `reduce`), `array_count` (`arrayCount`), `array_first` (`arrayFirst`), and
  `array_first_index` (`arrayFirstIndex`)
- **IP / network**: `cidrmatch(ip, cidr)` (`isIPAddressInRange`),
  `is_ipv4` (`isIPv4String`), `is_ipv6` (`isIPv6String`), `is_private_ip`,
  `ipv4_to_int` (`IPv4StringToNum`), `int_to_ipv4` (`IPv4NumToString`)
- **Conditions & null checks**: `coalesce` (`ifnull`, `nvl`), `nullif`, `if`,
  `multiIf(c1, v1, ..., default)`, `zeroIfNull`, `nullIfZero`,
  `is_null` (`isnull`), `not_null` (`isnotnull`), `is_empty` (`empty`),
  `notEmpty`, `is_blank`
- **Conversion, formatting, hashing & metadata**: `tostring`, `tonumber`,
  `convert_auto`, `convert_num`, `rmcomma`, `rmunit`, `memk`,
  `dur2sec` (`parse_duration`), `mstime`, `ctime`, `mktime`,
  `format_bytes` (`formatReadableSize`), `format_duration`
  (`formatReadableTimeDelta`), `md5`, `sha1`, `sha2`, `typeof` (`pg_typeof`),
  `version()`
