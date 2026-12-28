---
sidebar_position: 3
title: Indexing and Pruning
description: How time bounds, sort keys, token filters, column statistics and exact counts reduce the work of a query.
---

# Indexing and Pruning

A LynxDB index such as `web` is a named store. Inside it, each immutable part carries the metadata used to narrow a scan. A search reads candidate column blocks and verifies matches against the values in those blocks, or takes the rows of a word from the lists that a block keeps of its frequent words. There is no global term-to-row posting list to update when events arrive or when runs merge.

## From a scan to matching rows

The columnar executor extracts safe shortcuts from the filter where it can. For example, if a row must satisfy two predicates joined by `AND`, either predicate can prove that a block contributes nothing. The executor keeps the actual filter so that the shortcuts and the query return the same result.

```mermaid
flowchart TD
    S["Snapshot of the selected indexes"] --> P["Part metadata<br/>time bounds, paths, counted values"]
    P --> K["Block metadata<br/>sort-key range and time bounds"]
    K --> B["Known-empty blocks and token filters"]
    B --> D["Open the block directory<br/>presence, constants, numeric bounds"]
    D --> F["Decode the needed filter columns<br/>and select matching rows"]
    F --> O["Read remaining projected or aggregate columns"]
    P -->|"Eligible grouped count"| C["Add exact footer counts"]
    D -->|"Eligible time grouping"| T["Add stored bucket counts"]
```

This is the general block scan. Some plans use a specialized ordered scan, and a metadata check can settle a predicate without reading its values.

| Structure | Scope | What it can decide |
| --- | --- | --- |
| Event-time minimum and maximum | Part and block | Whether any row can fall within the requested time interval |
| Path dictionary | Part | Whether a required stored path exists |
| First key of each block and sort key definition | Part footer | Which blocks can overlap a leading key prefix or a set of key ranges |
| Exact counts for eligible string paths | Part footer | Whether an exact value exists and how many rows have it |
| Token fingerprint filters | Block, with entries for individual columns or a shared group of columns | Whether the tokens required by a search may occur |
| Counts by time bucket | Part footer, per block | How many rows to add to an eligible grouping by time |
| Column directory and dictionary | Block | Whether the predicate is settled by metadata, and which encoded values or rows pass |
| Cached misses | In memory, per part and condition | Which immutable blocks a previous scan proved empty for that condition |

Queries with a time range first compare it with the part's stored event-time bounds, then with its blocks' bounds. A boundary block can contain rows outside the interval, so the executor still checks row timestamps as needed. Time partitions govern file ownership, merges and retention. The scanner can use its actual time bounds even when the rows inside a part are ordered by another field.

## Sort key pruning

The store records its sort key in each part. For a key of `[service, route]`, rows with the same `service` are adjacent within each run. Within that service, the rows are ordered by `route`, with event time breaking ties. Other runs can cover the same keys.

The engine can use string equality on consecutive leading key fields and a list of string values on the next key field. It binary-searches the first keys of the blocks, keeping a preceding block when it can straddle a range boundary. A list produces several key ranges whose overlapping block spans are joined. Parts with incompatible keys still participate through the general scan.

| Predicate | Usable prefix for `[service, route]` |
| --- | --- |
| `service = "checkout"` | `service` |
| `service = "checkout" AND route = "/pay"` | `service, route` |
| `service = "checkout" AND route IN ("/pay", "/refund")` | Two key ranges within `checkout` |
| `route = "/pay"` | None. The same route can appear under multiple services. |

For some grouped queries the executor can also work in key order. A string equality fixes a leading prefix, and grouping on the following key fields lets the executor combine matching ranges from sorted runs. It checks the plan and the stored key metadata before choosing this path. A group covering a continuous run of one key can take its earliest and latest timestamps from the ends of that run. For eligible distinct counts over several runs, a block inside one group can contribute only its dictionary entries. When the plan or block layout requires it, the executor reads the values and can aggregate with hash tables. See [Sort key configuration](../configuration/storage.md#sort-key).

## Token filters

The writer hashes lowercased tokens from strings. A token is a consecutive run of letters or digits, so `upstream_timeout=504` contributes `upstream`, `timeout` and `504`. Text nested in variant values also contributes tokens. The writer can tokenize distinct dictionary values once when the column uses a dictionary.

Lowercasing follows the text search: every letter takes its simple lowercase form, except `İ` (U+0130) and the Kelvin sign (U+212A), whose lowercase forms are the ASCII `i` and `k`. A search for an ASCII word does not match them, so they stay as they are in a token that is ASCII apart from them, and `İzmir` is not the token `izmir`. In a token with another letter or digit outside ASCII they are lowercased, as a search with such a letter lowercases the text it reads. The filters of a part hold the tokens of this rule, so the rule is part of the part format: a change to it changes the format version, and parts written under another rule are refused.

The index's time fields contribute no tokens, as free-text search does not look at them. A nanosecond timestamp holds a token of its own in nearly every row, which would otherwise fill the filters. The part footer lists these paths, and a probe of one by its path answers "possibly present", so a term or a `where` on the field reads its values.

Each block can hold separate filters for large encoded string or variant columns and a shared filter for the remaining columns. The dedicated filter threshold is 16 KiB of encoded column data. A column that the block stores as codes of a part dictionary counts by the size of its strings: a false answer for it costs dictionary reads, not the block's codes.

A filter divides its distinct token hashes into equal-size cells. The high bits select a cell. Within it, the writer stores reduced hash values in sorted order using an encoding based on Elias and Fano. The probe looks for the reduced value in that one cell. A cell packed beyond its capacity answers “possibly present” for every probe. Each cell stores fingerprints alone, so no probe returns row numbers.

The writer arranges the filters for consecutive blocks in stripes. A token maps to the same stripe across the group, keeping probes for that token near one another in the file. Pages carry their own checksums.

```mermaid
flowchart LR
    Q["Required token"] --> H["Lowercased token hash"]
    H --> Page["Probe the filter for this block or column"]
    Page -->|"Definitely absent"| Skip["Skip the candidate"]
    Page -->|"Possibly present"| Read["Read candidate values and verify the predicate"]
```

A positive probe may come from two tokens with the same fingerprint. It can also reflect tokens in different rows or, for a shared filter, different columns. For example, a block with `upstream unavailable` in one row and `request timeout` in another can pass a probe for both tokens in `"upstream timeout"`. The phrase test still requires the two tokens next to each other in one value.

The compiler only probes tokens every match must contain. From version 34 onward, string and shared token filters also record a domain-separated 4-byte prefix hash for every token of at least four folded bytes. Prefix searches (`dead*`, `Body=charg*`), `match_phrase_prefix`, and globs whose leading literal token is at least four folded bytes probe those prefix hashes, skipping blocks and unrelated columns before reading text. Shorter prefixes (under four bytes) cannot use the prefix filter and still scan blocks unless answered by a column's word index.

From version 36 onward, unless the index was created with [`ngram_filter: false`](../configuration/storage.md#n-gram-filter), each block also carries striped 4-gram filters for its large string or variant columns and a shared 4-gram filter for smaller columns, placed after the word and numeric filters in each stripe so word and prefix probes read no n-gram pages. Strings are folded with canonical Unicode case-folding that unifies `unicode.ToLower` and `unicode.SimpleFold` (including `İ`/`i`, `K`/`k`, `ſ`/`s` and `µ`/`μ`), and every sliding 4-byte window is hashed into an Elias-Fano cell filter with a false-positive target of 1/128 (7 remainder bits). To bound disk usage on high-entropy identifier columns such as random UUIDs or hex digests, a dedicated column that exceeds 32,768 distinct 4-grams in a block stores a 32-byte (256-bit) 1-byte canonical character-hash filter for that block instead. Substring predicates (`like` and `ilike` with `%text%`, `contains`, free-text and field wildcards such as `*exhaust*` or `Body=*tion`, and `regexp_match` patterns with a mandatory literal run or up to 16 literal alternatives of at least four canonical folded bytes) probe these filters to skip blocks and, in free-text searches, skip columns within opened blocks. Skipped blocks and columns appear under `skipped_by_token`, `columns_skipped_by_token` and `words_by_filter` in `meta.stats`. Substrings shorter than four canonical folded bytes, parts written in versions 30 to 35, and parts written with `ngram_filter: false` are not ruled out by n-gram filters and scan blocks as before; older parts acquire n-gram filters when merged.

For free-text digit words of up to 18 digits (`7925976`, `0042`), which match both string tokens and numeric fields (an integer `+-n` or a finite float whose truncated absolute value equals `float64(n)`), version 34 parts add per-block numeric pruning alongside string token filters. Sparse integer and float columns hash up to 32,768 distinct absolute or truncated values per block into a dedicated numeric filter; timestamps, dense columns (at least 256 distinct values covering at least half of `[lo, hi]`), and overflow columns fall back to at most four merged `[lo, hi]` intervals in the part footer. A block is skipped when both its string filters rule out the digit token and its numeric filter and fallback intervals rule out the number. Columns configured as time fields without words stay out of numeric pruning as well. Older parts (versions 30 to 33) lack prefix hashes and numeric pruning data, so probes for those predicates read them as before. A common token may occur in nearly every block, although dedicated filters can still help the executor avoid searching unrelated columns.

## Lists of frequent words

A string or variant column with a filter of its own also lists, in each block, the rows of the words that many of them hold; [Parts](./storage.md#parts) describes the format. A search for a whole word, as a word search and `match` give it, reads the list of a word that the opened block lists and the column's text for any other word. A single-token prefix search (`Body=charg*`, `match_phrase_prefix(Body, 'charg')`, or a free-text prefix) or single-token glob, case-insensitive substring, fuzzy, or token-regex search (`Body=c?che`, `Body=*tion`, `Body=*nnec*`, `match(Body, 'connection', fuzziness=1)`, `Body=~'c.che'`) can also settle directly from the sorted word directory when the index is complete or its 120-byte unlisted-word summary rules out every omitted word: zero matching words skip the block, one matching word answers a count from the directory alone, and up to 64 matching words (or more when matched list bytes are less than one quarter of the column's encoded text bytes) union their lists directly into row bitmaps (falling back to text otherwise, or when an ASCII pattern containing `i`/`k` meets non-ASCII words where `İ`/`K` folding differs). The filter holds listed words too, so a block is admitted as before and admitting it reads no list.

- A word that every row of the block holds passes the whole block.
- A count of the rows of one listed word, alone or beside conditions that every row of the block passes, takes the number from the directory of the lists and reads no list.
- `AND`, `OR` and `NOT` of words combine the lists of the words that the block lists. An `AND` takes the lists first: when they leave no row the block is left before any text is read, and the other words are searched only in the rows they leave. A field `NOT` keeps the rows that hold a string at the field.
- A column stored as a dictionary lists entries, and its rows follow from the codes alone, without reading the entries.
- A search of every field reads, for each column that lists the word, its list, and searches the text of the other columns.
- A phrase, a prefix or another text match tests only the values that hold every token of it that the block lists, and decodes only the pages of text that hold those values. So does a word that the block does not list, once the other conditions of an `AND` leave few rows.

How many words a block lists depends on its text. Log messages repeat their words, and a block of OpenTelemetry logs listed every word held by at least 3 of its rows in the median block. Free text spreads over many words: in blocks of Hacker News comments the lists held only the words of at least about 1,100 rows, so a search for a word of middling frequency there reads the text, as it does without lists. Those lists were already 12% above the entropy bound of the sets they hold, so no encoding of them would reach such words within the same bytes. Events with many small string fields keep much of their text in columns too small for lists: in GitHub event payloads about 600 such columns per block hold 43% of the bytes, and a search of every field reads their text.

Rows in memory, runs that a flush wrote and no merge has taken in yet, columns stored as codes of a part dictionary and smaller columns search the text. A flushed run is merged before long, or written again once its partition closes and goes quiet, and the merge, which encodes its blocks again, builds their lists once. In `meta.stats`, `words_by_list`, `words_by_filter` and `words_by_text` count, for each word of the filter in each opened block, whether its lists, its token filter or a search of its text settled it, and `counted_by_directory` counts the blocks counted from a directory. `text_pages_read` and `text_pages_skipped` count the pages of text that a test of some values decoded and those it left unread.

The lists cost load time, as every merge that encodes a block builds them again. On an AWS `m6i.8xlarge`, loading and compacting 1 billion OpenTelemetry log events into an index with lists took 12.4% longer, 12.1% more server CPU and 4.0% more disk than into one created with [`word_index: false`](../configuration/storage.md#word-index), and 1 billion Bluesky events took 18.9% longer, 24.9% more server CPU and 3.8% more disk (one load of each). The Bluesky index orders its rows by a key that ends in the account, so its merges interleave the rows of every run and encode nearly every block again, building its lists 1.62 times for each block it keeps. Without the lists, the 65 SearchBench queries on the OpenTelemetry index took 2.07 times as long hot and 1.35 times as long cold (geometric means). A search for a word then reads the text of every block that its token filters and its time bound leave: on the 1 billion Bluesky events, the newest 100 events that hold a common word took 0.92 s cold and 45 ms hot without lists against 0.20 s and 31 ms with them, and a count of the events that hold it 2.19 s and 1.00 s against 0.27 s and 46 ms (means of two runs, cold after the page cache was dropped). An index created with `word_index: false` builds no lists and answers every word from its token filters and its text, as flushed runs do; its text stays paged. Turn the lists off for an index that is filtered by fields and aggregated rather than searched for words.

## Column metadata and exact counts

After opening a block directory, the executor can use presence counts, constant values and integer bounds. A predicate such as `status >= 500` can rule out a block whose integer maximum is 499, provided no other compatible type can satisfy it. A constant can settle a predicate for all present rows. Sparse presence still determines which rows actually hold the field.

When the block must be read, a dictionary-backed predicate can evaluate each distinct value once and apply the result to its row codes. Some equality paths look up a dictionary code or match packed strings directly in their encoded chunk. Once the executor identifies matching rows, it can defer reading projection-only columns until it needs them.

An index created with [`part_dictionary`](../configuration/storage.md#part-dictionary) can store a string column as codes of a part dictionary. For such a column, a predicate on its strings is evaluated once per distinct value of the part, by whichever scan goroutine first meets the code, and the rows of every block reuse the answer. Before it reads any string, the executor checks a pattern against the layout of the dictionary: the bytes that each position of its packed strings can hold. A word that this layout cannot spell reads none of the packed strings, and only the few strings of other lengths are tested.

Hash aggregations use the same codes. Rows are grouped, counted or marked for a distinct count by code while the scan is in a part, and each group or distinct value is turned into its string once when the scan has left the part. Plans that need the strings per row, such as a distinct count grouped by the same column or a minimum of its strings, read them as before.

Some dictionaries store exact counts by value. A part can also keep exact counts in its footer for a path whose stored values are all strings, when the writer can count every value and the distinct values fit within the format's limits of 256 values and 64 KiB of string bytes per path. Missing rows are tracked separately from the counted values.

The general scan can reject a whole part if a counted path lacks the string required by an equality. If that value occurs often enough, the scan can bypass its token-filter probe for that part and still evaluate the equality. For an eligible `stats count() by level` with no filter beyond time, the executor can add exact footer counts from parts fully inside the requested interval. Parts that straddle the time range or lack usable counts take the normal scan path.

The part also keeps a bounded in-memory map of blocks already found empty for a specific scan condition. This can avoid repeating work on immutable files. It holds no query rows and disappears when the part is closed.

## Counts by time bucket

When the records fit, a part footer stores each block's row counts in UTC minute, hour and day buckets aligned to the Unix epoch. An hourly report can use those counts:

```ppl
source=web | stats count() as n by span(_time, 1h) as hour | sort hour
```

The executor needs a stored bucket width that divides the query's grouping interval. For example, a five-minute grouping can sum minute records. Additional grouping columns must have one value throughout the block or be absent throughout. Other predicates must pass the whole block for it to use the stored counts. When the request time range cuts a stored bucket, the executor can read row times at that boundary and still sum the buckets contained in the range. Ineligible blocks use ordinary row selection over the decoded columns.

A request time range uses the same records without a grouping by time. The scan skips a block when no bucket that the range meets holds a row. A count of rows, alone or grouped by columns that hold one value throughout the block, sums the buckets of the block's narrowest record inside the range, when the block's column metadata settles every other predicate:

```ppl
source=web earliest='2026-03-01 12:00:00' latest='2026-03-01 12:05:00' | stats count() as n by service
```

A block has minute records while its rows span about a day or less, so blocks of an index that keeps many days in one partition and orders them by a sort key carry hour and day records only.

## How a query uses the structures

Suppose `web` has a sort key of `[service, route]` and stores integer HTTP status codes. Send the query with a time range covering the incident.

```ppl
source=web "upstream timeout"
| where service = "checkout" AND status >= 500
| fields _time, service, status, message
```

The executor can skip parts and blocks outside the interval and narrow compatible parts to the `checkout` key range. A token-filter probe can rule out blocks missing either required word. In candidate blocks, metadata can settle the numeric predicate. The executor checks the surviving text values and then reads any projected columns that the filter did not already need. For this columnar scan, the unqualified phrase can match a stored string or a string inside a variant. The projection of `message` controls the output. The IR printed by `explain` displays an unqualified search as `SEARCH_PHRASE(_raw, ...)`. The columnar translator treats an unspecified field as a search across eligible values.

## Inspecting a scan

When the standard query endpoint returns a completed columnar result, look at `meta.stats`. The scan reports how many blocks it opened and how many it skipped by time, key, tokens, cached misses and column statistics. `skipped_by_stats` describes rejected blocks whose directories were already open, so it is separate from the checks before opening a block. Free-text searches also report the number of columns searched or skipped by filters.

Three counters report when an aggregation used metadata. `counted_by_index` records blocks aggregated with the part index, `counted_by_entries` counts blocks that also read dictionary entries, and `counted_by_time` counts blocks handled by the time-bucket path. For part dictionaries, `aggregated_by_code` counts blocks aggregated by their codes, `columns_filtered_by_code` counts block columns that a predicate filtered by code, and `columns_ruled_out_by_dictionary` counts those left unread because the dictionary's layout ruled the pattern out. The response can include an ordered aggregation flag or a reason for switching to hash aggregation. The counters describe executor work. An opened block may already be in the operating system's page cache.

## Code entry points

- General block scan and prefix bounds. [pkg/colstore/scan.go](https://github.com/lynxbase/lynxdb/blob/main/pkg/colstore/scan.go), [pkg/colstore/part/key.go](https://github.com/lynxbase/lynxdb/blob/main/pkg/colstore/part/key.go)
- Tokenization and fingerprint cells. [pkg/colstore/tokenfilter](https://github.com/lynxbase/lynxdb/tree/main/pkg/colstore/tokenfilter), [pkg/colstore/part/writer.go](https://github.com/lynxbase/lynxdb/blob/main/pkg/colstore/part/writer.go)
- Translation of search predicates. [pkg/colstore/exec/irplan/irplan.go](https://github.com/lynxbase/lynxdb/blob/main/pkg/colstore/exec/irplan/irplan.go)
- Block predicates and exact counts. [pkg/colstore/exec/filter.go](https://github.com/lynxbase/lynxdb/blob/main/pkg/colstore/exec/filter.go), [pkg/colstore/exec/agg_parts.go](https://github.com/lynxbase/lynxdb/blob/main/pkg/colstore/exec/agg_parts.go)
- Stored time buckets and their use in aggregation. [pkg/colstore/part/timecounts.go](https://github.com/lynxbase/lynxdb/blob/main/pkg/colstore/part/timecounts.go), [pkg/colstore/exec/agg_time.go](https://github.com/lynxbase/lynxdb/blob/main/pkg/colstore/exec/agg_time.go)
