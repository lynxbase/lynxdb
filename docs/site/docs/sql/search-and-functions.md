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

:::note Relevance scoring (`BM25`, `SCORE`, `pdb.score`)
`BM25(...)`, `SCORE()`, and `pdb.score(...)` / `paradedb.score(...)` currently
compile and execute as a `0.0` placeholder value so SearchBench-style queries
parse and validate cleanly. Full BM25 relevance scoring in the storage engine is
not yet implemented.
:::

## Aggregate functions

All aggregates support `FILTER (WHERE <condition>)`.

| Function | Aliases | Notes |
| --- | --- | --- |
| `count(*)` / `count(expr)` / `count(DISTINCT expr)` | | `count(*)`, `count()`, and `count(1)` count all rows; `count(expr)` counts non-null values |
| `sum(x)` | | Sum of numeric values |
| `avg(x)` | `mean(x)` | Arithmetic mean |
| `min(x)`, `max(x)` | | Minimum and maximum |
| `var_samp(x)`, `var_pop(x)` | `variance(x)` | Sample and population variance |
| `stddev_samp(x)`, `stddev_pop(x)` | `stddev(x)`, `std(x)` | Sample and population standard deviation |
| `distinct_count(x)` | `dc(x)`, `uniqExact(x)` | Exact distinct count |
| `approx_count_distinct(x)` | `distinct_count_approx(x)`, `uniq(x)`, `uniqHLL12(x)`, `uniqCombined(x)` | Approximate distinct count |
| `percentile(x, pct)` | `percentile_approx(x, pct)` | `pct` in `[0, 100]` |
| `median(x)` | | Shorthand for 50th percentile |
| `quantile(x, q)` / `quantile(q)(x)` | `quantileExact`, `quantileTDigest`, `approx_quantile` | `q` in `[0, 1]`; accepts both regular and ClickHouse parametric syntax |
| `quantiles(q1, q2, ...)(x)` | | ClickHouse parametric multi-quantile returning an array |
| `percentile_cont(q) WITHIN GROUP (ORDER BY x)` | `percentile_disc(q) WITHIN GROUP (ORDER BY x)` | Standard SQL ordered-set quantile (`q` in `[0, 1]`) |
| `arg_min(val, order_col)` / `earliest(val [, ts])` | | Value at minimum ordering key (defaults to `_time` for 1-arg `earliest`) |
| `arg_max(val, order_col)` / `latest(val [, ts])` | | Value at maximum ordering key (defaults to `_time` for 1-arg `latest`) |
| `first(x)`, `last(x)` | `any(x)`, `any_value(x)` | First or last non-null value |
| `array_agg(x)` | `list(x)` | Collect all values into an array |
| `values(x)` | | Collect distinct values into an array |
| `take(x [, n])` | | Take up to `n` values (default `10`) |

## Window functions

Window-only functions require an `OVER` clause and do not accept `FILTER`:

- Ranking: `row_number()`, `rank()`, `dense_rank()`, `ntile(n)`
- Value navigation: `lag(x [, offset [, default]])`, `lead(x [, offset [, default]])`,
  `first_value(x)`, `last_value(x)`
- Plus any aggregate function above with `OVER (...)`.

## Scalar functions

Query the live server catalog at any time with:

```sql
SELECT name, category, description
FROM system.functions
ORDER BY category, name;
```

### String and regex

- Case and trimming: `lower` (`lcase`), `upper` (`ucase`), `trim` (`btrim`),
  `ltrim`, `rtrim`, `reverse`
- Slicing and length: `length` (`char_length`, `character_length`, `len`),
  `octet_length` (`byte_length`), `left`, `right`, `substring` (`substr`),
  `ascii`, `strcmp`
- Joining and search: `concat`, `concat_ws`, `locate` (`position`),
  `strpos` (`instr`), `contains`, `like`, `ilike`, `replace` (literal
  substring replace)
- Regex: `regexp_match` (`regexp_matches`), `regexp_replace`,
  `regexp_replace_first`, `regexp_extract`

### Date and time

- Current time: `now` (`current_timestamp`, `localtimestamp`, `utc_timestamp`),
  `sysdate`, `curdate` (`current_date`, `utc_date`), `curtime` (`current_time`,
  `utc_time`)
- Bucketing and extraction: `date_trunc(unit, ts)`, `time_bucket('5m', ts)` or
  `time_bucket(ts, 5, 'm')`, `extract(field FROM ts)`, `date_part(unit, ts)`
- Date arithmetic: `date_add(ts, INTERVAL ...)` / `date_add(unit, n, ts)` /
  `date_add(ts, n, unit)`, `date_sub(...)`, `timestampadd`, `timestampdiff`,
  `datediff`, `timediff`, `addtime`, `subtime`, `convert_tz`
- Parts and formatting: `year`, `quarter`, `month`, `week`, `yearweek`, `day`
  (`dayofmonth`), `dayofweek`, `weekday`, `dayofyear`, `hour`, `minute`,
  `minute_of_day`, `second`, `microsecond`, `dayname`, `monthname`, `last_day`,
  `date`, `time`, `timestamp`, `datetime`, `date_format`, `time_format`,
  `strftime`, `str_to_date`, `from_unixtime` (`to_timestamp`), `unix_timestamp`,
  `to_days`, `from_days`, `to_seconds`, `time_to_sec`, `sec_to_time`,
  `makedate`, `maketime`, `period_add`, `period_diff`

### Math

`abs`, `ceil` (`ceiling`), `floor`, `round`, `rint`, `sqrt`, `cbrt`, `pow`
(`power`), `exp`, `expm1`, `ln`, `log`, `log2`, `log10`, `mod` (`modulus`),
`sign` (`signum`), `sin`, `cos`, `tan`, `asin`, `acos`, `atan`, `atan2`, `cot`,
`sinh`, `cosh`, `degrees`, `radians`, `pi`, `e`, `rand` (`random`), `conv`,
`crc32`, `greatest`, `least`.

### JSON, arrays, IP, conditions, and misc

- **JSON**: `json`, `json_valid`, `json_object`, `json_array`,
  `json_array_length`, `json_extract`, `json_extract_string` (`json_value`),
  `json_delete`, `json_set`, `json_append`, `json_extend`, `json_keys`,
  `parse_json`
- **Arrays / multi-value**: `array`, `array_length` (`cardinality`), `split`
  (`string_to_array`), `mvjoin` (`array_to_string`), `mvappend`, `mvdedup`,
  `mvfind`, `mvindex`, `mvzip`
- **IP / network**: `cidrmatch(ip, cidr)`
- **Conditions & null checks**: `coalesce` (`ifnull`, `nvl`), `nullif`, `if`,
  `is_null` (`isnull`), `not_null` (`isnotnull`), `is_empty`, `is_blank`
- **Conversion, hashing & metadata**: `tostring`, `tonumber`, `md5`, `sha1`,
  `sha2`, `typeof` (`pg_typeof`), `version()`
