---
title: PPL search semantics
sidebar_label: Search semantics
description: How PPL search expressions match events and use LynxDB's indexes.
---

# Search semantics

## The search command

`search source=<index> [<search expression>]` reads events from an index
(or several, comma-separated, or an `*` pattern such as `logs-*`) and keeps
those matching the search expression. `source=<index>` alone at the start of
a query is the same command; `index=` is a synonym of `source=`. The source
clause may appear anywhere among the terms.

The grammar follows OpenSearch PPL: `NOT` binds tightest, then `OR`, then
`AND`; adjacent terms are joined by an implicit `AND`; parentheses group.
`error OR warn timeout` reads as `(error OR warn) AND timeout`.

| Search term | LynxDB semantics | Narrows the scan |
| --- | --- | --- |
| `error` | a field of the event holds the token `error`, any case | token filters |
| `api/v1/users`, `web-01` | a term with punctuation is the phrase of its tokens | token filters |
| `conn*` | a token starts with `conn` | 4-byte prefix filters and word lists |
| `*exhaust*` | a token matches a wildcard with a 4-byte literal run | 4-gram filters |
| `us?r`, `*err*` | a token matches a wildcard without a 4-byte literal run | no |
| `"connection refused"` | a field holds the tokens `connection` and `refused` one after the other, any case | token filters |
| `level=error`, `Body=payment` | the field holds the token, any case | the field's token filter and word lists |
| `Body="failed to place order"`, `host=web-01` | the field holds the tokens one after another, any case | the field's token filter and word lists |
| `Body=charg*`, `Body=*tion` | a token of the field matches a wildcard with a 4-byte prefix or literal run, any case | the field's prefix or 4-gram filter, word lists (prefixes), counted columns and sort keys |
| `Body=c?che` | a token of the field matches a wildcard without a 4-byte literal run, any case | counted columns and sort keys |
| `host=web-*` | a wildcard with punctuation matches the whole field value, any case | the field's token and 4-gram filters, counted columns and sort keys |
| `Body=*` | the field holds a value | column directory |
| `status=500`, `ok=true` | the field holds the token, or equals the number or boolean | column directory / token filter |
| `Body!=payment` | no token of `Body` is `payment`, or `Body` is absent | skips text in blocks whose token filter rules the word out |
| `status>=500` | numeric comparison; a string that holds a number compares as the number | column directory |
| `level IN (WARN, ERROR)` | any listed value | the field's token filter |
| `error OR warn` | either word | no |
| `NOT error` | no field of the event holds the token | no |
| `earliest=-1h latest=now` | the event time is in the range | time partitions and blocks; enforced exactly |

Tokens are maximal runs of letters and digits, compared in lower case.

### LynxDB behavior

- OpenSearch searches free text in every field (`index.query.default_field`
  defaults to `*`). LynxDB searches the tokens of the string values of every
  field of the event, also those inside arrays and objects, and its numbers
  for a term of digits. An event that arrived as a line of text has its text
  in `_raw`, which free text searches with the fields extracted from it.
- Free text leaves out the index's [time fields](../configuration/storage.md#event-time),
  as OpenSearch leaves out date fields: with `time_fields: ["Timestamp"]`,
  `search 2025` finds no event through `Timestamp`, whether it holds text or
  a number. A term on the field, such as `Timestamp="2025-09-23T00:00:16Z"`,
  and `where` read its values as for any other field.
- A wildcard in a free-text term matches within one token: `conn*` matches
  `connection`, `*fused` matches `refused`, `us?r` matches `user`.
- A phrase matches by its tokens, as OpenSearch matches a phrase on an
  analyzed field: the tokens stand next to one another in one value, and
  what separates them there does not count. `"expected 200 got 500"`
  matches `expected 200, got 500` and `Expected: 200 (got 500)`. To match
  text character for character, punctuation included, use `like`,
  `regexp_match` or the `regex` command.
- In `search`, `field=value`, `field!=value` and `field IN (...)` match the
  tokens of the named field case-insensitively on query, with no per-index
  configuration. Range comparisons (`<`, `<=`, `>`, `>=`) and `where`
  expressions compare the whole column value. See [Field terms](#field-terms).
- A search term is two-valued: `NOT term` and `field!=value` match events
  without the field.
- A cross-cluster prefix (`cluster:index`) is read as part of the index name.

## Field terms

In `search`, `=`, `!=` and `IN` match the tokens of any field
case-insensitively with no per-index configuration:

- A single word (`Body=payment`, `level=error`) matches events where the
  field holds that token in any letter case.
- Multiple words or punctuation without wildcards
  (`Body="failed to place order"`, `host=web-01`, `msg=refused/action`)
  match when the field holds those tokens in order, one right after the
  other.
- A wildcard within one token (`Body=charg*`, `Body=c?che`, `Body=*tion`)
  matches any token of the field matching the pattern, case-insensitively.
- A wildcard that contains punctuation (`host=web-*`, `host=WEB-*`,
  `path=/usr/*`, `SpanName=*/*`) matches the whole field value
  case-insensitively.
- `field=*` matches events where the field is present (`isnotnull(field)`).
- A numeric or boolean literal (`status=500`, `ok=true`) matches either the
  token in a string value or the typed number or boolean; negative numbers
  (`delta=-5`) compare numerically without matching positive tokens.

Range comparisons (`<`, `<=`, `>`, `>=`) in `search` and all comparisons in
`where` compare whole values rather than tokens. Use `where host = 'web-01'`
when you need an exact, case-sensitive whole-value match instead of token
phrase matching (`host=web-01` also matches `"WEB-01"` and `"web-01.prod"`).

On the first 10,000,000 rows of the TextBench OTel logs corpus, loaded from
Parquet into an index with `sort_key` `["ServiceName"]` and `time_fields`
`["Timestamp"]` and compacted (6 parts, 613 blocks), on an Apple M4 Pro laptop
with 12 cores and 24 GB of memory (server `took_ms`, best of five hot runs
after one first run; blocks opened from the first run):

| Query, followed by `\| stats count()` | Events | Blocks opened | Time |
| --- | ---: | ---: | ---: |
| `search source=otel_logs Body=payment` | 17,504 | 15 | 0.05 ms |
| `search source=otel_logs Body="failed to place order"` | 359,777 | 223 | 6.5 ms |
| `search source=otel_logs Body=charg*` | 639,274 | 613 | 6.5 ms |
| `search source=otel_logs Body=*tion` | 1,181,664 | 613 | 15.1 ms |
| `search source=otel_logs Body!=payment` | 9,982,496 | 613 | 0.2 ms |
| `search source=otel_logs ServiceName=checkout` | 240,567 | 15 | 0.05 ms |
| `search source=otel_logs ServiceName=check*` | 240,567 | 15 | 0.05 ms |

`ServiceName=checkout` and `ServiceName=check*` open 15 of 613 blocks because
on a column with few distinct strings in a part (up to 256), the part footer's
value counts rule out parts without a match and narrow `sort_key` block ranges
before blocks are opened.

Differences from OpenSearch:

- A punctuated value without wildcards (`host=web-01`) is a phrase of its
  tokens rather than an `OR` across tokens.
- Quotes make `*` and `?` literal (`Body="charg*"` searches for the token
  `charg`).
- `field!=value` is two-valued and keeps events where the field is missing.
- An empty string or punctuation without tokens (`Body=""`, `Body="!!"`)
  has no tokens and matches nothing.

## Time modifiers

`earliest=` and `latest=` accept `now`, absolute times (`yyyy-MM-dd HH:mm:ss`,
`MM/dd/yyyy:HH:mm:ss`, quoted), Unix seconds, and relative chains such as
`-7d`, `+1d@d`, `-1mon@mon` and `@w1`. Relative values resolve against the
query's start time, in UTC. The bounds narrow the scan's time range and are
enforced exactly. The REST `from`/`to` parameters and the CLI `--since`,
`--from` and `--to` flags add a second range; a query reads the
intersection.

## The where command

`where` evaluates a boolean expression with three-valued logic (see
[Expressions](./expressions.md)), comparing whole values rather than tokens.
A `where` directly after the source is merged with the search terms into one
filter, so `where host = 'web-01'` still uses the field's token filter and
column directory to skip blocks. Substring, wildcard and regular-expression
predicates (`col contains 'text'`, `contains(col, 'text')`,
`like(col, '%text%')`, `ilike(col, '%text%')`, and `regexp_match(col, ...)`
with a mandatory literal run or up to 16 literal alternatives of at least four
canonical folded bytes) likewise probe the field's 4-gram or character filter
before opening blocks.

## Searching one field

The relevance functions search the tokens of columns, case-insensitively,
with the same tokens as the search command. A query that never reads
`_score` uses these functions only as filters.

| Function | LynxDB semantics |
| --- | --- |
| `match(f, 'a b')` | the column contains the token `a` or the token `b`; with `operator='AND'`, both |
| `match(f, 'a b c d', minimum_should_match=2)` | the column contains at least two of the four tokens |
| `match(f, 'conection', fuzziness=1)` | a token of the column is within one edit of `conection` |
| `match_phrase(f, 'a b')` | the column holds the token `a` with the token `b` right after it, whatever separates them |
| `match_phrase(f, 'a b', slop=2)` | the tokens are within two moves of that order |
| `match_phrase_prefix(f, 'cry')` | a token of the column starts with `cry` |
| `match_phrase_prefix(f, 'a b')` | the column holds the token `a` with a token that starts with `b` right after it |
| `match_bool_prefix(f, 'a b cr')` | the column contains the token `a`, the token `b` or a token that starts with `cr`; with `operator='AND'`, all three |

`match` joins several tokens with OR by default, as OpenSearch does.
`boost` multiplies the score of the match. `zero_terms_query` (`none` or `all`)
decides the result when the text has no tokens; the default `none` matches
nothing.

`minimum_should_match` requires a number of the tokens of `match` and
`match_bool_prefix`, in the forms OpenSearch gives it: a count (`2`), a
count to leave out (`-1`), a share (`75%`, rounded down), a share to leave
out (`-25%`), and conditions such as `3<90%`, which requires every token of
a text of up to three and 90% of a longer one. A result above the number of
tokens requires them all, and one below 1 requires one. With
`operator='AND'` every token is required and the option changes nothing.

`fuzziness` lets a token differ from a word of `match`, `match_bool_prefix`
and `multi_match` by a number of edits: `0`, `1`, `2`, or `AUTO`, which
allows none for a word of one or two characters, one for a word of three
to five and two for a longer one; `AUTO:low,high` sets other lengths. An
edit puts in, takes out or replaces one character, or exchanges two
characters next to each other; `fuzzy_transpositions=false` counts such an
exchange as two edits. `prefix_length=N` requires the first N characters as
they are written. The last word of `match_bool_prefix`, a prefix, takes no
edits. LynxDB matches every token within the distance, where OpenSearch
stops at the 50 most frequent ones (`max_expansions`).

`match_phrase` and `match_phrase_prefix` take `slop`, the number of
position moves that the tokens may be away from the order of the phrase,
counted as OpenSearch counts it. With `slop=2`, `failed order` matches
`failed to place order`, where `order` comes two positions late, and
`order failed`, since two neighbours in the other order cost 2. Each token
of the phrase takes a token of its own in the text, so a phrase that holds
`a` twice needs it twice in the text, whatever the slop. The default is 0.

```ppl
source=otel_logs | where match_phrase(Body, 'post to email service expected 200 got 500') | stats count()
source=otel_logs | where match_phrase(Body, 'failed order', slop=2) | stats count()
source=otel_logs | where match(Body, 'error failed charge cache', minimum_should_match=2) | stats count()
source=otel_logs | where match(Body, 'conection', fuzziness='AUTO') | stats count() by ServiceName
search source=otel_logs "failed to place order" | stats count() by ServiceName
```

A function of one field gives NULL where the field holds no text, so
`where not match(f, 'a')` keeps the events whose `f` holds text without
the token, and not those without `f`.

## Ranking search results

Use `_score` to sort, project or filter the results of a text search.
For example, find the ten events with the highest scores for either
`timeout` or `connection` in the message field.

```ppl
source=otel_logs
| where match(Body, 'timeout connection')
| sort - _score
| head 10
| fields Body, _score
```

The [BM25 score](../sql/search-and-functions.md#relevance-scoring) uses
term frequencies in the event and field statistics across the snapshot.
A positive `boost` multiplies a clause's contribution. For example,
`query_string(['Body'], '+error retry^2')` requires `error` and adds
twice the contribution of `retry` when present. Prohibited terms add
nothing. A reference to `_score` requires a text search in the pipeline.

## Searching several fields

`multi_match`, `query_string` and `simple_query_string` take a list of
fields and a text: `query_string(['Body', 'LogAttributes.details'],
'charg* AND card')`. Without the list, or with `['*']`, they search every
field of the event, as a free-text term of the search command does. A boost
after a field name (`'Body^2'`) multiplies that field's contribution. A pattern of field
names other than `*` (`'Log*'`) fails with `UNSUPPORTED_FEATURE`.

They give TRUE or FALSE, never NULL: an event matches the query or does
not, so `where not query_string(['f'], 'a')` also keeps the events without
`f`.

### multi_match

`multi_match(['f1', 'f2'], 'a b')` is `match` over several fields. `type`
says how:

| `type` | Matches when |
| --- | --- |
| `best_fields` (default), `most_fields` | one field matches as `match(f, 'a b')` does, with the `operator`, `minimum_should_match` and `fuzziness` given |
| `cross_fields` | each token is in one of the fields, the tokens joined by `operator` or `minimum_should_match`; with `operator='AND'`, `a` in `f1` and `b` in `f2` match |
| `phrase` | one field matches `match_phrase(f, 'a b')`, with `slop` |
| `phrase_prefix` | one field matches `match_phrase_prefix(f, 'a b')`, with `slop` |
| `bool_prefix` | one field matches `match_bool_prefix(f, 'a b')` |

`fuzziness` goes with `best_fields`, `most_fields` and `bool_prefix`, and
fails with the other types, as in OpenSearch.

### query_string

`query_string` reads the query syntax of OpenSearch and Lucene:

| Query | Matches |
| --- | --- |
| `error` | a field holds the token `error` |
| `failed order` | either token; both with `default_operator='AND'` |
| `"failed order"`, `"failed order"~2` | the phrase, as `match_phrase` matches it, here with a slop of 2; `phrase_slop` sets the slop of the phrases without one |
| `charg*`, `c?che`, `*tion`, `*nnec*` | a token that the pattern matches from its start to its end: `*` is any run of characters, `?` is one |
| `/c.che/`, `/conn(ect\|ection)s?/` | a token that the regular expression matches from its start to its end |
| `conection~1`, `conection~` | a token within one edit of the word; without a number, within the `fuzziness` option, `AUTO` by default |
| `level:error`, `ServiceName:(cart OR checkout)` | the named field holds the token, whatever fields the function lists |
| `status:500`, `ok:true` | the field holds the token, or the number or boolean as its value |
| `status:[400 TO 499]`, `dur:{0.5 TO *}`, `status:>=500` | the value of the field is in the range: `[` `]` include a bound, `{` `}` exclude it, `*` leaves it open |
| `_exists_:TraceId`, `TraceId:*` | the field holds a value |
| `a AND b`, `a OR b`, `NOT a`, `+a`, `-a`, `( )` | both, either, not; `+` requires a clause and `-` forbids it; `&&`, `\|\|` and `!` are the same operators |
| `a^2` | double the score contribution of `a` |

The operators have no precedence, as in OpenSearch. `AND` makes the
clauses on both its sides required, `OR` leaves them optional, and
optional clauses do not count once a clause is required: `a AND b OR c`
matches `a AND b`, and `a OR b AND c` matches `b AND c`. Use parentheses
when a query mixes operators: `(a AND b) OR c`.

A term that splits into several tokens, such as `web-01`, is its tokens
joined by the default operator, as in `match`: `host:web-01` matches every
host with the token `web`. Quote it, `host:"web-01"`, for the tokens in
their order.

With several fields, terms that only white space separates are searched
in each field on its own: `query_string(['a', 'b'], 'x y',
default_operator='AND')` matches when one of the fields holds both tokens.
An operator between them, `x AND y`, or `type='cross_fields'`, lets each
token be in any of the fields. `type` also takes `phrase`,
`phrase_prefix` and `bool_prefix`, which read every run of unquoted terms
as `multi_match` does.

`minimum_should_match` counts the optional clauses of the query itself,
not those inside parentheses: `'this that thud'` with
`minimum_should_match=2` requires two of the three tokens. With several
fields and no operator the three terms are one clause, as in OpenSearch,
and the option changes nothing unless `type='cross_fields'`.

A number in a range compares as a number, and a string that holds a
number compares as that number. Any other bound compares as text, and on
a field of event times as a time (`_time:[2025-09-23 TO 2025-09-24}`). A
range needs a field: either one named in the query or the fields of the
list.

Wildcards, regular expressions and words with a tilde match one token,
in any letter case. A word with a tilde is compared as it is written, so
`time-out~1` is one edit away from the token `timeout`; where no edit is
allowed it is searched as its words. A regular expression uses the syntax of Lucene, which
OpenSearch documents: `.`, `?`, `+`, `*`, `{2,5}`, `|`, `( )`, `[a-c]`,
`[^a-c]`, `"text"`, `@` for any string, `\d`, `\w` and `\s`. It has no
anchors: `^` and `$` are text. The complement `~`, the intersection `&`
and the interval `<1-100>` fail with a message that names them.

These characters are operators and need a backslash before them where
they are text: `+ - ! ( ) { } [ ] ^ " ~ * ? : \ /`. A path is the common
case: `url:\/api\/v1`. `escape=true` reads the whole query as text with
`AND`, `OR` and `NOT` between its terms. Inside a PPL string, write `\\`
for a backslash before a quote or another backslash.

```ppl
source=otel_logs | where query_string(['Body'], 'c?che OR *tion') | stats count()
source=otel_logs | where query_string(['Body'], '"failed order"~2 AND NOT cache') | stats count()
source=otel_logs | where query_string(['Body'], 'charg* AND SeverityNumber:[9 TO 12] AND ServiceName:(payment OR checkout)') | head 20
source=otel_logs | where query_string('conection~1 refused') | stats count() by ServiceName
```

A query that does not follow the syntax fails with `SEMANTIC_ERROR` and
the character it stops at.

### simple_query_string

`simple_query_string` reads a smaller syntax that has no errors: what is
not an operator is text.

| Query | Matches |
| --- | --- |
| `a b` | either token; both with `default_operator='AND'` |
| `a + b`, `a \| b` | both; either |
| `-a` | not `a`; under the default operator of OR, `a -b` matches `a` or anything without `b` |
| `"a b"`, `"a b"~2` | the phrase; with a slop of 2 |
| `cha*` | a token that starts with `cha`; a star elsewhere is text |
| `conection~1` | a token within one edit; a tilde without a number allows two |
| `( )` | grouping |
| `*` alone | every event |

Operators of one kind join their clauses, and another operator takes
what stands before it as one clause: `a b | c` under
`default_operator='AND'` is `(a AND b) OR c`. `flags` names the operators
to read, joined by `|`: `ALL`, `NONE`, `AND`, `OR`, `NOT`, `PREFIX`,
`PHRASE`, `PRECEDENCE`, `ESCAPE`, `WHITESPACE`, `FUZZY`, `NEAR` (`SLOP`).
The characters of an operator that is left out are text.
`minimum_should_match` counts the optional clauses of the query itself.

```ppl
source=otel_logs | where simple_query_string(['Body', 'LogAttributes.details'], 'charg* +card') | head 20
```

### Options

| Option | Functions | Effect |
| --- | --- | --- |
| `operator`, `default_operator` | all but the phrase functions | `OR` (default) or `AND` between tokens and between clauses |
| `minimum_should_match` | `match`, `match_bool_prefix`, `multi_match`, `query_string`, `simple_query_string` | how many optional tokens or clauses are required |
| `slop`, `phrase_slop` | `match_phrase`, `match_phrase_prefix`, `multi_match`; `query_string` | moves allowed in a phrase |
| `fuzziness` | `match`, `match_bool_prefix`, `multi_match`, `query_string` | edits allowed in a word; in `query_string`, in the words that end in `~` |
| `prefix_length`, `fuzzy_prefix_length` | with `fuzziness`; `query_string`, `simple_query_string` | leading characters that take no edit |
| `fuzzy_transpositions` | with `fuzziness`; `query_string`, `simple_query_string` | `false` counts an exchange of two neighbours as two edits |
| `zero_terms_query` | `match`, the phrase functions, `multi_match` | `all` matches every event for a text without tokens |
| `type` | `multi_match`, `query_string` | how several fields are searched |
| `allow_leading_wildcard` | `query_string` | `false` refuses a pattern that starts with `*` or `?` |
| `escape` | `query_string` | `true` reads the operators of the query as text |
| `flags` | `simple_query_string` | the operators to read |

`boost` sets a positive multiplier, default 1. For `multi_match` and
`query_string`, `tie_breaker` sets how much of the scores from the other
fields to add to the best field score. A value of 0 keeps only the best
field, and 1 (the default) sums all fields.

`lenient`, `auto_generate_synonyms_phrase_query`,
`enable_position_increments`, `max_determinized_states`,
`analyze_wildcard`, `rewrite` and `fuzzy_rewrite` are accepted where
OpenSearch takes them and have no effect. A `rewrite` of `top_terms_N`, which keeps
some of the matching words, fails. `analyzer`, `quote_analyzer`,
`quote_field_suffix`, `max_expansions`, `fuzzy_max_expansions`,
`cutoff_frequency` and `time_zone` fail with `UNSUPPORTED_FEATURE`, as
does an option on a function that OpenSearch does not give it.

A search of named fields lets the scan leave out the blocks whose token or
4-gram filters rule its words, four-byte prefixes or four-byte literal runs
out. A wildcard or prefix without a four-byte run (on a column without a word
index), a regular expression without a four-byte mandatory literal run or
bounded literal alternatives, and a word with edits name no filterable token or
4-gram, and read every block in the time range.

## How search terms narrow a scan

Compilation turns each search into an IR predicate that stays in the plan,
so results never depend on which blocks a scan leaves out. When the
columnar executor runs the filter, it reads the blocks of the scan's time
range and, before it opens one, leaves it out when:

- the block lies outside the time range of `earliest`/`latest`, of a
  comparison of `_time` with a constant, or of the request's `from`/`to`;
- the token or 4-gram filters of the block show that no string field can hold
  every token, four-byte prefix or four-byte literal run of a free-text word,
  phrase, prefix (`conn*`) or wildcard (`*exhaust*`);
- for a free-text digit word of up to 18 digits (`7925976`, `0042`), both the
  string token filters and the block's numeric filter and fallback intervals
  rule it out;
- the token, prefix, 4-gram or character filter of a field shows that the field
  cannot hold what a search term (`Body=payment`, `Body=charg*`,
  `Body=*exhaust*`, `Body="failed to place order"`), a `where` string equality
  (`where host = 'web-01'`), a substring or pattern test (`contains`, `like`,
  `ilike`, `regexp_match`), or a `match` / `match_phrase` /
  `match_phrase_prefix` asks for;
- the token or 4-gram filters show that the fields hold fewer of the
  alternatives than a search requires: none of the branches of an `OR`, `IN` or
  bounded regex alternation (up to 16 branches with four-byte runs), or fewer
  than the number of `minimum_should_match`;
- on a low-cardinality column whose values a part counts in its footer (up to
  256 distinct values per part), any field pattern (`ServiceName=check*`,
  `host=web-*`, `where ServiceName contains 'check'`) rules out parts with no
  matching value and narrows `sort_key` block ranges before blocks are opened.

An opened block can still be rejected from its column directory or a column's
word index, for example by the bounds of an integer field compared with a
number or by a prefix that matches no listed or unlisted word. Every other
condition is evaluated per row. Substrings and wildcards shorter than four
canonical folded bytes (on a column without a word index), regular expressions
without a four-byte mandatory literal run or bounded literal alternatives, and
words with edits have no tokens or 4-grams a filter can rule out.

The optimizer also copies the predicates it calls indexable into the scan
(`prune=` in a plan): free-text and field word or phrase searches
(`SEARCH_WORD`, `SEARCH_PHRASE`), `where` string equalities, and `OR`
combinations of indexable terms. `lynxdb explain` reports them as the plan's
search terms, and when the columnar executor does not take the filter above
a scan, the scan applies them before the row operators evaluate the whole
filter. See [Performance](./performance.md).

Types and conversions are described in [Data types](./data-types.md).
