---
title: IR optimizer
sidebar_label: IR optimizer
description: The rewrite rules pkg/ir/opt applies to IR plans.
---

# IR optimizer

`pkg/ir/opt` rewrites a validated IR plan into a cheaper plan with the same
result. `opt.Optimize` applies its rules bottom-up over the whole plan,
repeats until no rule fires (at most 8 passes), then records required
columns on every scan. It returns the rules that fired with their counts;
`explain` lists them, and `GET /api/v1/query/explain` reports them as
`optimizer_rules`.

Every rule preserves the result. Rules that hand predicates to a scan keep
the predicates in the filter above it, so an executor may use any subset of
the scan's annotations, or none.

## Rules

| Rule | Rewrite |
| --- | --- |
| `fold-constants` | replaces a deterministic call or operator over literals with its value |
| `merge-filters` | `Filter(a)` over `Filter(b)` becomes `Filter(b AND a)` |
| `remove-true-filter` | drops `Filter(TRUE)` |
| `prune-scan` | copies the indexable conjuncts of a filter directly above a scan into `Scan.Prune` |
| `time-range-to-scan` | narrows `Scan.Time` by comparisons of `_time` with constant timestamps in a filter directly above the scan |
| `sort-limit-to-topn` | `Limit` over `Sort` becomes `TopN` |
| `limit-into-scan` | sets `Scan.Limit` to `count + offset` when only `Compute`, `Project` and `RenameColumns` separate a `Limit` from the scan |
| column pruning | records on each scan the columns the operators above it read (`Scan.Columns`), when they are known |

### fold-constants

Folding evaluates the expression as the executor computes it through
`Options.Fold` (`query.Fold`); without it, folding is skipped. Volatile and query-constant
functions (`rand`, `now`) are not folded, nor are field references,
searches, subqueries and aggregate calls. `'2025-01-15 08:00:00'` compared
with `_time` folds to a timestamp literal, which then lets
`time-range-to-scan` fire.

### prune-scan

A conjunct is indexable when it is one of:

- a free-text search other than regex and substring searches
  (`SEARCH_WORD`, `SEARCH_PHRASE`, `SEARCH_PHRASE_PREFIX`, `SEARCH_PREFIX`,
  `SEARCH_GLOB`, `SEARCH_TOKEN_REGEX`, `SEARCH_FUZZY` on `_raw`);
- a column equal to a string literal (`host = "web-01"`);
- a disjunction of free-text words (`SEARCH_WORD(_raw, "a") OR
  SEARCH_WORD(_raw, "b")`).

`GET /api/v1/query/explain` reports these predicates as the plan's search
terms. When the columnar executor runs the filter above the scan, it
derives what to skip from the whole filter; when it does not, the scan
that hands events to the row operators applies the pruning predicates
first.

```
source=main error host="web-01" status>=500
```

```
Filter((SEARCH_WORD(_raw, "error") AND (host = "web-01")) AND (status >= 500))
└─ Scan(main) prune=SEARCH_WORD(_raw, "error") prune=host = "web-01"
```

### time-range-to-scan

`>` and `>=` raise the earliest bound, `<` and `<=` lower the latest bound
(`<=` becomes an exclusive bound one nanosecond later). Only absolute bounds
narrow an existing range; relative bounds from `earliest=` stay as written.

```
source=main | where _time >= '2025-01-15 08:00:00' AND _time < '2025-01-15 09:00:00'
```

```
Filter((_time >= timestamp("2025-01-15T08:00:00Z")) AND (_time < timestamp("2025-01-15T09:00:00Z")))
└─ Scan(main) time=[2025-01-15T08:00:00Z, 2025-01-15T09:00:00Z)
```

### sort-limit-to-topn and limit-into-scan

```
source=main | sort - n | head 5          ->  TopN(5, n DESC NULLS LAST)
source=main | fields host | head 10      ->  Scan(main) limit=10 columns=[_time, host]
```

A `Limit` above a filter, an aggregation or any other operator that drops,
merges or reorders rows does not reach the scan.

### Column pruning

The pass walks down from the root with the set of columns each operator
needs. `Project` without `*` patterns (`fields a, b`) and `Aggregate`
(`stats`, `top`, `timechart`, ...) start a set; `Filter`, `Compute`, `Sort`,
`TopN`, `Dedup`, `RenameColumns` and `Extract` add the columns they read and
remove the ones they produce; `Limit`, `Reverse` and `fields -` pass the set
through. `_time` is always kept. Any other operator (`Window`, `Unnest`,
`FlattenObject`, `Patterns`, `Join`, `Union`, ...) needs all columns of its
input, so a scan below it reads every column, as does a plan whose output
is not narrowed by `fields` or `stats`.

## Settling text fields

`opt.SettleText` is not a rule of `Optimize`: the engine applies it to the
optimized plan when a query runs, because it needs the `text_fields` of the
indexes that the query reads, and a compiled plan is cached by its text
alone. It replaces every `IfText` by one of its two readings:

- In a filter directly above a scan, `Then` when every index of the scan
  names the field among its text fields and `Else` when none does. The scan
  then takes the pruning predicates of the settled filter, as `prune-scan`
  would have given them.
- When the indexes of the scan disagree, the scan becomes a `Union` of one
  `Filter` over one `Scan` for each group of indexes that read every field
  of the filter alike.
- Anywhere else, `Else`: rows that are not the events of an index have no
  text field.

The operators above such a union move into its branches where each group
can run them for itself, so that the columnar executor takes each branch
whole: `Filter`, `Compute`, `Project`, `RenameColumns`, `Extract` and
`FillNull` as they are; `Limit` and `TopN` with a bound of `count + offset`
in each branch and the operator itself kept above the union; an `Aggregate`
whose functions are `count`, `sum`, `min` and `max` in each branch, with an
aggregate above the union that sums the counts and the sums and takes the
smallest and the largest. Any other operator reads the union.

```
search source=otel_* Body=payment | sort - _time | head 10
```

```
TopN(10, _time DESC NULLS LAST)
└─ Union(2 inputs)
   ├─ TopN(10, _time DESC NULLS LAST)
   │  └─ Filter(SEARCH_WORD(Body, "payment"))
   │     └─ Scan(otel_logs)
   └─ TopN(10, _time DESC NULLS LAST)
      └─ Filter(Body = "payment")
         └─ Scan(otel_plain) prune=Body = "payment"
```

## What the optimizer does not do

There is no predicate pushdown through other operators (a `where` after
`eval` stays above it), no join reordering and no cost model. Commands are
executed in the order written, apart from the rewrites above.

## Adding a rule

Add a function `func(ir.Node, *Options) (ir.Node, bool)` to `pkg/ir/opt`
and an entry in the `rules` table of `opt.go`. A rule sees one node at a
time and returns a replacement and whether it changed anything. It must
keep the plan valid (`ir.Validate` runs after optimization) and preserve
results for every input, including rows with NULL and absent columns.
