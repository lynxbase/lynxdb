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
| `conn*` | a token starts with `conn` | no |
| `us?r`, `*err*` | a token matches the wildcard pattern | no |
| `"connection refused"` | a field holds the tokens `connection` and `refused` one after the other, any case | token filters |
| `level=ERROR`, `host="web-01"` | the field equals the string, case-sensitive | the field's token filter |
| `Body=payment`, `Body="failed to place order"` on a [text field](#text-fields) | the field holds the token, or the tokens one after another, any case | the field's token filter and lists of words |
| `status=500` | the field equals 500 (a numeric string matches too) | no |
| `host=web-*` | the whole field value matches the wildcard, case-sensitive | no |
| `status!=500` | the field is absent or not 500 | no |
| `status>=500` | numeric comparison; a string that holds a number compares as the number | no |
| `level IN (WARN, ERROR)` | any listed value | no |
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
- OpenSearch analyzes the fields mapped as `text`, so a field comparison on
  one matches its tokens. LynxDB does the same on the
  [text fields](#text-fields) that an index names, and compares the whole
  value of every other field, as OpenSearch does for keyword fields.
- A search term is two-valued: `NOT term` and `field!=value` match events
  without the field.
- A cross-cluster prefix (`cluster:index`) is read as part of the index name.

## Text fields

An index names the fields whose tokens a field comparison of the search
command matches. Set them when you create the index:

```bash
curl -s -X PUT localhost:3100/api/v1/indexes/otel_logs \
  -H 'Content-Type: application/json' \
  -d '{"sort_key": ["ServiceName"], "time_fields": ["Timestamp"], "text_fields": ["Body"]}'
lynxdb query 'search source=otel_logs Body=failed ServiceName=checkout | stats count()'
```

`storage.text_fields` names them for the indexes created without the
setting, the ones that ingest creates among them, and
`GET /api/v1/indexes/{index}` shows them. An index keeps its text fields
from then on, like its [other settings](../configuration/storage.md#indexes).

On a text field, `=`, `!=` and `IN` read a value as a free-text term reads
it, in that field alone:

| Search term | Matches |
| --- | --- |
| `Body=payment` | `Body` holds the token `payment`, in any case |
| `Body="failed to place order"` | the tokens one after another, whatever separates them, as [`match_phrase`](#searching-one-field) matches them |
| `Body=web-01`, `Body=10.0.0.1` | a value with punctuation is the phrase of its tokens, quoted or not |
| `Body=charg*`, `Body=c?che`, `Body=*tion` | a token matches the pattern from its start to its end |
| `Body=*` | the field holds a value |
| `Body=500`, `Body=true` | the token `500` or `true`; a number or a boolean that is the value of the field is not text |
| `Body!=payment`, `NOT Body=payment` | no token of `Body` is `payment`; events without `Body` match too |
| `Body IN (cart, "check out")` | one of the values, each read as above |

The rest of the query language reads a text field as any other field:

- `<`, `<=`, `>` and `>=` compare the whole value.
- `where` compares the whole value: `where Body = 'payment'` keeps the
  events whose `Body` is exactly `payment`.
- A comparison on the rows of a subsearch (`search source=[ ... ] Body=x`)
  compares the whole value; the subsearch itself reads its index as that
  index says.

A search of several indexes reads the field in each as that index says. When
they differ, the indexes that agree are scanned together, and the commands
that follow run for each group where they can: `where`, `eval`, `fields`,
`rename`, `parse`, `fillnull`, `head`, `sort ... | head`, and `stats` with
`count`, `sum`, `min` and `max`. Any other command reads the events of all
the groups through the row operators, which is slower.

`explain` shows both readings of a comparison in the logical plan, as
`IF_TEXT(field, tokens, whole value)`, and in the optimized plan the one
that the indexes of the query give it.

A comparison on a text field reads what the matching relevance function
reads. On the first 10,000,000 rows of the TextBench OTel logs corpus,
loaded from Parquet into the index above (613 blocks) and compacted, on an
Apple M4 Pro laptop with 12 cores, the best of five runs after a first one:

| Query, followed by `\| stats count()` | Events | Blocks opened | Time |
| --- | ---: | ---: | ---: |
| `search source=otel_logs Body=payment` | 17,504 | 15 | 0.3 ms |
| `search source=otel_logs Body="failed to place order"` | 359,777 | 223 | 6 ms |
| `search source=otel_logs Body=charg*` | 639,274 | 613 | 8 ms |
| `search source=otel_logs Body=*tion` | 1,181,664 | 613 | 16 ms |
| `search source=otel_logs Body!=payment` | 9,982,496 | 613 | 0.5 ms |

A word and a phrase leave out the blocks whose token filter rules them out.
The negation of a word opens every block and passes the rows of those that
the filter rules the word out of without reading their text. A pattern and
its negation read the text of every block.

### LynxDB behavior on text fields

- OpenSearch joins the tokens of an unquoted value with OR, so its
  `Body=web-01` matches every event with the token `web` or `01`. LynxDB
  reads the phrase, as it does for a free-text term with punctuation.
- Quotes make `*` and `?` characters of the value, which hold no token:
  `Body="charg*"` searches the token `charg`. OpenSearch asks for a
  backslash before them.
- `Body!=payment` matches events without `Body`, as every `!=` of the
  search command does. OpenSearch leaves them out.
- A value without a letter or a digit, such as `Body=""`, has no token and
  matches nothing. Compare it with `where`.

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
[Expressions](./expressions.md)). A `where` directly after the source is
merged with the search terms into one filter, so `where host = 'web-01'`
and `source=main host="web-01"` read the same blocks.

## Searching one field

The relevance functions search the tokens of columns, case-insensitively,
with the same tokens as the search command. LynxDB computes no relevance
scores, so they are plain filters. They search any field; a comparison of
the search command searches the tokens of the [text fields](#text-fields)
of its index.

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
`boost` is accepted and ignored. `zero_terms_query` (`none` or `all`)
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

```
source=otel_logs | where match_phrase(Body, 'post to email service expected 200 got 500') | stats count()
source=otel_logs | where match_phrase(Body, 'failed order', slop=2) | stats count()
source=otel_logs | where match(Body, 'error failed charge cache', minimum_should_match=2) | stats count()
source=otel_logs | where match(Body, 'conection', fuzziness='AUTO') | stats count() by ServiceName
search source=otel_logs "failed to place order" | stats count() by ServiceName
```

A function of one field gives NULL where the field holds no text, so
`where not match(f, 'a')` keeps the events whose `f` holds text without
the token, and not those without `f`.

## Searching several fields

`multi_match`, `query_string` and `simple_query_string` take a list of
fields and a text: `query_string(['Body', 'LogAttributes.details'],
'charg* AND card')`. Without the list, or with `['*']`, they search every
field of the event, as a free-text term of the search command does. A boost
after a field name (`'Body^2'`) is accepted and ignored. A pattern of field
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
| `a^2` | a boost, accepted and ignored |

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

```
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

```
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

`boost`, `tie_breaker`, `lenient`, `auto_generate_synonyms_phrase_query`,
`enable_position_increments`, `max_determinized_states`,
`analyze_wildcard`, `rewrite` and `fuzzy_rewrite` are accepted where
OpenSearch takes them and change nothing: they order results or shape a
query for an index of scores. A `rewrite` of `top_terms_N`, which keeps
some of the matching words, fails. `analyzer`, `quote_analyzer`,
`quote_field_suffix`, `max_expansions`, `fuzzy_max_expansions`,
`cutoff_frequency` and `time_zone` fail with `UNSUPPORTED_FEATURE`, as
does an option on a function that OpenSearch does not give it.

A search of named fields lets the scan leave out the blocks whose token
filters rule its words out. A wildcard, a regular expression and a word
with edits name no whole word, and read every block in the time range.

## How search terms narrow a scan

Compilation turns each search into an IR predicate that stays in the plan,
so results never depend on which blocks a scan leaves out. When the
columnar executor runs the filter, it reads the blocks of the scan's time
range and, before it opens one, leaves it out when:

- the block lies outside the time range of `earliest`/`latest`, of a
  comparison of `_time` with a constant, or of the request's `from`/`to`;
- the token filters of the block show that no string field can hold every
  token of a free-text word or phrase;
- the token filter of a field shows that the field cannot hold the string a
  search term, a `where` equality or a `match` asks for;
- the token filters show that the fields hold fewer of the words than a
  search requires: none of the alternatives of an `OR`, or fewer than the
  number of `minimum_should_match`.

An opened block can still be rejected from its column directory, for
example by the bounds of an integer field compared with a number. Every
other condition is evaluated per row. A word of digits, a prefix of one
word (`conn*`), a wildcard pattern, a regular expression and a word with
edits have no tokens a filter can rule out.

The optimizer also copies the predicates it calls indexable into the scan
(`prune=` in a plan): free-text searches other than regular expressions and
substrings, a field equal to a string, and an `OR` of free-text words.
`lynxdb explain` reports them as the plan's search terms, and when the
columnar executor does not take the filter above a scan, the scan applies
them before the row operators evaluate the whole filter. See
[Performance](./performance.md).

Types and conversions are described in [Data types](./data-types.md).
