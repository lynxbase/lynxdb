---
title: OpenTelemetry Collector to LynxDB
description: Send OpenTelemetry Collector logs to LynxDB using OTLP HTTP or OTLP gRPC.
---

# OpenTelemetry Collector to LynxDB

## If you already run the Collector

Both OTLP receivers are off by default. Start the server with an OTLP/HTTP
listen address (or set `ingest.otlp.http_listen`):

```bash
lynxdb server --otlp-http-listen 0.0.0.0:4318
```

Then point the OTLP/HTTP exporter at LynxDB:

```diff
 exporters:
   otlphttp/lynxdb:
-    endpoint: "http://collector-backend:4318"
+    endpoint: "http://lynxdb:4318"
```

For OTLP/gRPC, start the server with an address for it and use the `otlp`
exporter:

```bash
lynxdb server --otlp-grpc-listen 0.0.0.0:4317
```

```yaml
exporters:
  otlp/lynxdb:
    endpoint: "lynxdb:4317"
    tls:
      insecure: true
```

## Full annotated config

```yaml
# OpenTelemetry Collector logs pipeline for LynxDB.
receivers:
  filelog:
    include: [/var/log/app/*.log]

exporters:
  otlphttp/lynxdb:
    endpoint: "http://lynxdb:4318"
    compression: gzip

service:
  pipelines:
    logs:
      receivers: [filelog]
      exporters: [otlphttp/lynxdb]
```

## With authentication on

Both receivers need a key with the `ingest` scope, sent as a header by the
exporter:

```yaml
exporters:
  otlphttp/lynxdb:
    endpoint: "http://lynxdb:4318"
    headers:
      Authorization: "Bearer ${env:LYNXDB_INGEST_KEY}"
  otlp/lynxdb:
    endpoint: "lynxdb:4317"
    tls:
      insecure: true
    headers:
      authorization: "Bearer ${env:LYNXDB_INGEST_KEY}"
```

## How records are stored

OTLP log records are written to the `main` index with `sourcetype` `otlp`.
The record body becomes `_raw`. `_time` is the record's time, or its
observed time when it has none, or the time it arrived when it has neither. The
`service.name` resource attribute becomes `source` (falling back to
`host.name`, then `otlp`), and `host.name` also fills `host`. Other fields:

| Field | From |
|-------|------|
| `resource.<name>` | Each resource attribute, such as `resource.service.name` |
| `<name>` | Each log record attribute, under its own name |
| `level` | The severity text in lowercase, or `trace` ... `fatal` from the severity number |
| `trace_id`, `span_id` | The record's trace context, hex encoded |
| `scope.name`, `scope.version` | The instrumentation scope |

Attribute names keep their dots, so they are queried as written:

```bash
lynxdb query 'source=main level=error | where source = "checkout" | stats count() by resource.host.name'
```

```json
{"count()":1,"resource.host.name":"node-7"}
```

## Troubleshooting

Use `http://` for OTLP/HTTP unless LynxDB sits behind a TLS-terminating
proxy. For gRPC, set `tls.insecure: true` when connecting directly to the
plaintext listener. Large gRPC batches are limited by
`--otlp-grpc-max-recv-bytes` (default 64 MB), and individual spans are capped
by `--otlp-max-span-bytes` (default 16 MB).

## Supported behavior

Supported: OTLP/HTTP (`POST /v1/logs`, `POST /v1/traces`) with JSON or protobuf,
OTLP/gRPC (`LogsService.Export`, `TraceService.Export`) with protobuf, gzip
compression, and partial-success export responses.

Not supported: OTLP metrics. The OTLP/HTTP listener answers `404` to
`/v1/metrics`, and the gRPC listener answers `Unimplemented`, so an exporter
that sends metrics reports them as not sent.
