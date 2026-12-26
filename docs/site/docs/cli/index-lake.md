---
sidebar_position: 5
title: lynxdb index-lake
sidebar_label: index-lake
description: Build .lxidx or Apache Iceberg Puffin (.puffin) sidecars over S3 Parquet prefixes into a local NVMe directory or S3 shadow prefix.
---

# `lynxdb index-lake`

`lynxdb index-lake` scans an immutable ![Apache Parquet](pathname:///img/logos/parquet-color.svg) Apache Parquet or ![Apache Iceberg](pathname:///img/logos/iceberg-color.svg) Apache Iceberg prefix on ![AWS](pathname:///img/logos/aws-mono.svg) S3 and builds `.lxidx` (`LXIX v1`) or Puffin (`PFA1`, `.puffin`) sidecars without modifying the source bucket.

By default, `index-lake` runs embedded inside the CLI process (no running server required). Pass `--remote` (or `--server`) to dispatch an asynchronous job to a LynxDB server via [`POST /api/v1/lake/index`](../api/lake.md#one-shot-indexing-post-apiv1lakeindex).

```bash
lynxdb index-lake <s3-prefix-or-iceberg-uri> (--index-prefix <s3://...> | --index-dir <path>) [flags]
```

## Examples

```bash
# Write sidecars and LXSM v1 manifest to a local NVMe directory (embedded)
lynxdb index-lake s3://my-lake/otel/ --index-dir /var/lib/lynxdb/lake-indexes/otel

# Write sidecars to an S3 shadow prefix with 16 workers and a 2 GiB memory budget
lynxdb index-lake s3://my-lake/otel/ \
  --index-prefix s3://my-indexes/otel/ \
  --workers 16 \
  --max-memory 2gb

# Emit Apache Iceberg Puffin (PFA1) sidecar containers
lynxdb index-lake s3://my-lake/iceberg/data/ \
  --index-prefix s3://my-indexes/iceberg/ \
  --puffin

# Dispatch to a running server and wait for completion
lynxdb index-lake s3://my-lake/otel/ \
  --index-dir otel \
  --remote --wait

# Query S3 Parquet directly using locally stored NVMe sidecars (zero-copy mmap)
lynxdb query --lake s3://my-lake/otel/ \
  --index-dir /var/lib/lynxdb/lake-indexes/otel \
  'stats count() by service_name'
```

## Flags

`--index-prefix` and `--index-dir` are mutually exclusive; specify exactly one. `--index-dir` takes a filesystem path (never a `file://` URI).

| Flag | Default | Description |
|------|---------|-------------|
| `--index-prefix` | empty | Destination shadow S3 prefix (`s3://bucket/prefix/`) for `.lxidx` sidecars and `CURRENT` manifest. |
| `--index-dir` | empty | Local filesystem directory for `.lxidx` sidecars and `CURRENT` manifest (opened via `mmap` by local query readers). |
| `--workers` | `16` | Maximum concurrent Parquet file indexing workers. |
| `--max-memory` | `2gb` | Aggregate memory budget across indexing workers (for example `512mb`, `2gb`). |
| `--max-overhead` | `0.055` | Maximum sidecar byte ratio relative to source Parquet size (`(0, 1]`). |
| `--vblock-rows` | `16384` | Target rows per virtual block (`4096`..`65536`). |
| `--puffin` | `false` | Wrap `LXIX v1` sidecars in Apache Iceberg Puffin (`PFA1`) containers. |
| `--dry-run` | `false` | Scan the source prefix and check the manifest without building or writing sidecars. |
| `--remote` | `false` | Submit an asynchronous job to `--server` instead of indexing in-process. |
| `--wait` | `false` | Wait for a `--remote` indexing job to complete and print its summary. |
| `--endpoint` | empty | Custom S3 endpoint URL for the source bucket (MinIO, R2, GCS). |
| `--region` | empty | AWS region for the source bucket. |
| `--index-endpoint` | `--endpoint` | Custom S3 endpoint URL for `--index-prefix`. |
| `--index-region` | `--region` | AWS region for `--index-prefix`. |
| `--force-path-style` | `false` | Use path-style S3 URLs. |
| `--anonymous` | `false` | Send unsigned S3 requests. |
| `--binary-as-string` | `false` | Index unannotated Parquet binary columns as UTF-8 text. |
| `--time-field` | storage defaults | Parquet column names to treat as the event timestamp (repeatable). |

## Output Summary

With `--format json`, `lynxdb index-lake` prints machine-readable counters:

```json
{
  "files_scanned": 120,
  "files_indexed": 118,
  "files_skipped_existing": 2,
  "files_raced_412": 0,
  "files_failed": 0,
  "source_bytes": 16106127360,
  "sidecar_bytes": 671088640,
  "overhead_ratio": 0.04166,
  "throughput_mb_s": 412.8,
  "peak_rss_bytes": 536870912,
  "s3_gets": 356,
  "s3_puts": 120
}
```

## Related

- [Event-Driven Lake Indexing Guide](../guides/lake-event-driven.md)
- [Lake Indexer Architecture](../architecture/lake-indexer.md)
- [Lake Indexer REST & SQL API](../api/lake.md)
- [`lynxdb query`](./query.md)
