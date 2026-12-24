#!/bin/sh
# Single-server AWS eu-north-1 EC2 benchmark driver for three-tier lake query
# execution (Tier 0 / Tier 1 / Tier 2) comparing LynxDB (.lxidx sidecar vs
# --no-sidecar), DuckDB, ClickHouse, and Trino sequentially on one host.
#
# Usage:
#   LAKE_URI=s3://lynxdb-nsop-runs/otel-1b/ \
#   INDEX_PREFIX=s3://lynxdb-nsop-runs/otel-1b-lxidx/ \
#   NEEDLE_TRACE_ID=<uuid> \
#   tools/dev/bench-lake-s3.sh
set -eu

LAKE_URI="${LAKE_URI:-s3://lynxdb-nsop-runs/otel-1b/}"
INDEX_PREFIX="${INDEX_PREFIX:-s3://lynxdb-nsop-runs/otel-1b-lxidx/}"
AWS_REGION="${AWS_REGION:-eu-north-1}"
CACHE_DIR="${CACHE_DIR:-/mnt/nvme/lynxdb-lake-cache}"
ITERATIONS="${ITERATIONS:-10}"
NEEDLE_TRACE_ID="${NEEDLE_TRACE_ID:-550e8400-e29b-41d4-a716-446655440000}"
OUT_DIR="${OUT_DIR:-artifacts/bench-lake-s3}"
LYNXDB_BIN="${LYNXDB_BIN:-./lynxdb}"

mkdir -p "$OUT_DIR"

drop_caches() {
    if [ -n "$CACHE_DIR" ] && [ -d "$CACHE_DIR" ]; then
        rm -rf "${CACHE_DIR:?}/"*
    fi
    if [ "$(uname -s)" = "Linux" ] && [ -w /proc/sys/vm/drop_caches ]; then
        sync
        printf '3\n' > /proc/sys/vm/drop_caches
    fi
}

run_lynxdb_query() {
    label="$1"
    mode="$2"
    ppl="$3"
    cache_arg="$4"
    out_file="$OUT_DIR/lynxdb-${label}-${mode}.txt"
    : > "$out_file"

    i=1
    while [ "$i" -le "$ITERATIONS" ]; do
        if [ "$mode" = "cold" ] || [ "$mode" = "nosidecar-cold" ]; then
            drop_caches
        fi
        extra_flags=""
        if [ "$mode" = "nosidecar-cold" ] || [ "$mode" = "nosidecar-warm" ]; then
            extra_flags="--no-sidecar"
        fi
        start_ns=$(date +%s%N)
        # shellcheck disable=SC2086
        "$LYNXDB_BIN" query \
            --lake "$LAKE_URI" \
            --index-prefix "$INDEX_PREFIX" \
            --region "$AWS_REGION" \
            --cache-dir "$cache_arg" \
            --analyze \
            --format json \
            $extra_flags \
            "$ppl" >/dev/null 2>>"$OUT_DIR/lynxdb-${label}-${mode}.stderr"
        end_ns=$(date +%s%N)
        elapsed_ns=$((end_ns - start_ns))
        printf 'BenchmarkLake_%s 1 %s ns/op\n' "$label" "$elapsed_ns" >> "$out_file"
        i=$((i + 1))
    done
}

run_duckdb_query() {
    if ! command -v duckdb >/dev/null 2>&1; then
        return 0
    fi
    label="$1"
    sql="$2"
    out_file="$OUT_DIR/duckdb-${label}.txt"
    : > "$out_file"

    i=1
    while [ "$i" -le "$ITERATIONS" ]; do
        drop_caches
        start_ns=$(date +%s%N)
        duckdb -c "INSTALL httpfs; LOAD httpfs; SET s3_region='${AWS_REGION}'; ${sql}" >/dev/null
        end_ns=$(date +%s%N)
        elapsed_ns=$((end_ns - start_ns))
        printf 'BenchmarkLake_%s 1 %s ns/op\n' "$label" "$elapsed_ns" >> "$out_file"
        i=$((i + 1))
    done
}

run_clickhouse_query() {
    if ! command -v clickhouse-local >/dev/null 2>&1; then
        return 0
    fi
    label="$1"
    sql="$2"
    out_file="$OUT_DIR/clickhouse-${label}.txt"
    : > "$out_file"

    i=1
    while [ "$i" -le "$ITERATIONS" ]; do
        drop_caches
        start_ns=$(date +%s%N)
        clickhouse-local --query "$sql" >/dev/null
        end_ns=$(date +%s%N)
        elapsed_ns=$((end_ns - start_ns))
        printf 'BenchmarkLake_%s 1 %s ns/op\n' "$label" "$elapsed_ns" >> "$out_file"
        i=$((i + 1))
    done
}

run_suite() {
    label="$1"
    ppl="$2"
    duck_sql="$3"
    ch_sql="$4"

    printf '=== %s ===\n' "$label"
    run_lynxdb_query "$label" "nosidecar-cold" "$ppl" "$CACHE_DIR"
    run_lynxdb_query "$label" "cold" "$ppl" "$CACHE_DIR"
    run_lynxdb_query "$label" "warm" "$ppl" "$CACHE_DIR"
    run_duckdb_query "$label" "$duck_sql"
    run_clickhouse_query "$label" "$ch_sql"

    if command -v benchstat >/dev/null 2>&1; then
        benchstat "$OUT_DIR/lynxdb-${label}-nosidecar-cold.txt" "$OUT_DIR/lynxdb-${label}-cold.txt" \
            | tee "$OUT_DIR/benchstat-${label}.txt"
    fi
}

PARQUET_GLOB="${LAKE_URI%/}/*.parquet"

run_suite "Q_Meta_1" \
    "stats count() by severity_text" \
    "SELECT severity_text, count(*) FROM read_parquet('${PARQUET_GLOB}') GROUP BY 1;" \
    "SELECT severity_text, count() FROM s3('${PARQUET_GLOB}', 'Parquet') GROUP BY 1"

run_suite "Q_Meta_2" \
    "stats count() by span(_time, 1h)" \
    "SELECT time_bucket(INTERVAL '1 hour', _time), count(*) FROM read_parquet('${PARQUET_GLOB}') GROUP BY 1;" \
    "SELECT toStartOfHour(_time), count() FROM s3('${PARQUET_GLOB}', 'Parquet') GROUP BY 1"

run_suite "Q_Meta_3" \
    "where match(body, 'timeout') | stats count()" \
    "SELECT count(*) FROM read_parquet('${PARQUET_GLOB}') WHERE regexp_matches(body, '(?i)\\btimeout\\b');" \
    "SELECT count() FROM s3('${PARQUET_GLOB}', 'Parquet') WHERE hasTokenCaseInsensitive(body, 'timeout')"

run_suite "Q_Needle_1" \
    "where trace_id = '${NEEDLE_TRACE_ID}' | fields _time, service_name, body" \
    "SELECT _time, service_name, body FROM read_parquet('${PARQUET_GLOB}') WHERE trace_id = '${NEEDLE_TRACE_ID}';" \
    "SELECT _time, service_name, body FROM s3('${PARQUET_GLOB}', 'Parquet') WHERE trace_id = '${NEEDLE_TRACE_ID}'"

run_suite "Q_Needle_2" \
    "where match(body, 'deadlock') and service_name = 'checkout' | fields _time, host, body | head 100" \
    "SELECT _time, host, body FROM read_parquet('${PARQUET_GLOB}') WHERE service_name = 'checkout' AND regexp_matches(body, '(?i)\\bdeadlock\\b') LIMIT 100;" \
    "SELECT _time, host, body FROM s3('${PARQUET_GLOB}', 'Parquet') WHERE service_name = 'checkout' AND hasTokenCaseInsensitive(body, 'deadlock') LIMIT 100"

run_suite "Q_Substr_1" \
    "where regexp_match(body, 'timeout after [0-9]+ms waiting') | stats count() by service_name" \
    "SELECT service_name, count(*) FROM read_parquet('${PARQUET_GLOB}') WHERE regexp_matches(body, 'timeout after [0-9]+ms waiting') GROUP BY 1;" \
    "SELECT service_name, count() FROM s3('${PARQUET_GLOB}', 'Parquet') WHERE match(body, 'timeout after [0-9]+ms waiting') GROUP BY 1"

printf 'Benchmark outputs written to %s\n' "$OUT_DIR"
