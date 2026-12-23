---
title: PPL query performance
sidebar_label: Performance
description: Which parts of a PPL query let LynxDB read less data, and how to write fast queries.
---

# Performance considerations

A query's cost is mostly the data its scans read and the rows that the row
operators handle. The columnar executor runs the part of the plan from the
scan upwards that it can take, block by block over the columns it needs,
and leaves out blocks that cannot hold a matching row; the row operators
run the rest. [Pipeline execution](./pipeline-execution.md) lists what the
columnar executor takes.

## What lets a scan read less

| Query part | Effect |
| --- | --- |
| `earliest=`/`latest=`, `_time` compared with a constant or query-constant `now()`/`curdate()` expression (including `date_sub`/`date_add` and intervals) in a `where` directly after the source, request `from`/`to` | time partitions and blocks outside the range are not read |
| free-text words, quoted phrases, prefixes and wildcards (`error`, `"connection refused"`, `conn*`, `*exhaust*`) | blocks whose token or 4-gram filters rule the words, 4-byte prefixes or 4-byte literal runs out are not read; a digit word also checks the block's numeric filter and intervals |
| `search` field terms (`level=error`, `Body="failed order"`, `Body=*exhaust*`) | blocks whose token, prefix or 4-gram filters and word lists for that field rule the pattern out are not read; on low-cardinality counted columns (up to 256 values per part), field terms and wildcards (`ServiceName=checkout`, `ServiceName=check*`) also skip non-matching parts and narrow `sort_key` block ranges |
| a `where` exact string equality (`where host = 'web-01'`) | blocks whose token filter for that field rules the string out, or outside the key range on a `sort_key` prefix, are not read |
| `where` substring, wildcard and regex filters (`where msg contains 'timeout'`, `where like(msg, '%timeout%')`, `where regexp_match(msg, 'time(out\|d out)')`) | blocks whose 4-gram (or high-entropy character) filter for that field rules out every required run of at least four canonical folded bytes are not read; substrings shorter than four folded bytes read every block |
| the columns the plan uses | only those columns are decoded |
| `head N` on an event search | the scan keeps the newest N matches and skips blocks whose time bounds place every row before the current cutoff |
| `sort ... \| head N` | a top-N keeps only N rows instead of sorting all of them |

For example, `source=web level=ERROR | head 20` returns the 20 newest errors.
Blocks whose time ranges overlap the twentieth error can still contain a newer
match or one with the same timestamp. The scan checks them before returning
the result. With an API page of 20, it also looks for a twenty-first match to
set `has_more`. See [REST pagination](../api/query.md#limits-and-pagination).

A query such as `source=web | stats count() as n by path | sort - n | head 10`
counts every matching event before ranking the paths. Its final limit reduces
the number of groups retained for the sort.

When the columnar executor opens a block, it first settles the filter from
the block's column directory where it can: constant columns, the bounds of
integer columns and absent columns. A comparison such as `status >= 500` can
so reject a block without decoding a column. Conditions the directory cannot
settle, such as `IN` lists, `LIKE`, regular expressions and computed values,
are evaluated on every row of the blocks that remain.

## What runs on the row operators

The row operators run every operator the columnar executor does not take,
over the rows of the part below it: `eventstats`, `streamstats`,
`trendline`, `join`, `lookup`, `append`, `appendpipe`, `appendcol`,
`union`, `multisearch`, `expand`, `mvexpand`, `flatten`, `patterns`,
`transpose`, `addtotals`, `addcoltotals`, `reverse`, a second `stats`, and
anything that follows one of them. In a query that uses one of these
commands after its `stats`, the columnar executor still runs the scan and
the `stats`, and the row operators handle only the groups; when the command
comes before the `stats`, the row operators handle every scanned event.

## Writing fast queries

- **Bound the time.** Put `earliest=` in the query or pass `from`/`to`
  (`--since` in the CLI). Events are kept in time partitions, so a bounded
  query reads only the partitions it meets.
- **Search for rare words or substrings of at least four bytes.**
  `source=main "timeout"`, `where msg contains 'timeout'` and
  `where like(msg, '%timeout%')` let the scan leave out blocks without the
  word or its 4-grams; whole-word searches can also use a block's word lists
  without decoding its text, whereas substrings shorter than four canonical
  folded bytes (`where like(msg, '%err%')`) read every block in the range.
- **Filter with tokens, 4-byte substrings or exact equalities.** `level=error`,
  `Body="failed order"`, `Body=*exhaust*` and `where host = 'web-01'` let the
  scan skip blocks; wildcards without a four-byte literal run (`Body=c?che`) on
  high-cardinality text and `lower(host) = 'web-01'` are evaluated on every
  row, while `host=web-*` also skips non-matching parts and sort-key ranges
  when `host` has few distinct values per part.
- **Filter first.** Write `where` directly after the source, before `eval`,
  `stats` and joins.
- **Aggregate before the row operators.** Put `stats` before commands such
  as `eventstats`, `join` or `transpose`, so that they handle groups rather
  than events.
- **Keep join right sides small.** The right side of `join` and `lookup` and
  every subquery result are held in memory; filter them inside the
  subsearch.
- **Expect estimates where they apply.** The
  [aggregation guide](./aggregation-guide.md) states when distinct counts
  and percentiles are estimated.

## Measuring

- `lynxdb query --explain '<query>'` shows the optimized plan and the scan
  annotations without running it.
- `lynxdb explain '<query>'` asks the server and adds the search terms,
  fields read and source scope of the plan.
- `lynxdb explain --analyze '<query>'` also runs the query and reports its
  time and row count; REST responses report the time as `meta.took_ms`.

Server-side settings that affect queries are described in
[Query configuration](../configuration/query.md).
