---
title: Splunk HEC to LynxDB
description: Send Splunk HTTP Event Collector events to LynxDB.
---

# Splunk HEC to LynxDB

## If you already post to Splunk HEC

Change the HEC URL to LynxDB and keep the `Authorization: Splunk <token>`
header.

```diff
-https://splunk.example.com:8088/services/collector/event
+http://lynxdb:3100/services/collector/event
```

With authentication off, LynxDB accepts every request, with or without a
token. With it on, the token is a LynxDB API key with the `ingest` scope;
create one with `lynxdb auth create --name hec --scope ingest`. Two requests need no token:
`GET /services/collector/health` and `OPTIONS` on the event routes, the
connection check of Docker's Splunk logging driver.

## Full annotated request

```bash
# Splunk HEC event for LynxDB.
curl -sS "http://lynxdb:3100/services/collector/event" \
  -H "Authorization: Splunk changeme" \
  -H "Content-Type: application/json" \
  --data-binary '{"event":"hello from splunk hec","source":"manual","sourcetype":"text"}'
```

```json
{"code":0,"text":"Success"}
```

Query it:

```bash
lynxdb query 'source=main | where source = "manual" | fields _time, sourcetype, _raw'
```

```json
{"_raw":"hello from splunk hec","_time":"2026-11-17T15:46:47.15592Z","sourcetype":"text"}
```

## Batches

One request may carry many events. The event routes (`/services/collector`,
`/services/collector/event` and `/services/collector/event/1.0`) read the body
as HEC objects one after another: separated by nothing, spaces or newlines,
and each one either on a single line or spread over several, as in Splunk's
batched example. The objects inside an event are not events of their own.

Check `skipped_lines` in the response even when the request returns `200`.
It counts rejected lines and objects. For example, sending
`{"event":"a"}null{"event":"b"}` stores both events and reports one skip.
See [Splunk HEC compatibility](../../api/compatibility.md#splunk-hec) for recovery after malformed input.
`ingest.max_line_bytes` limits one object, however many lines it spans.

## Field mapping

| HEC field | LynxDB field |
|---|---|
| `event` | `_raw` |
| `time` | `_time` |
| `host` | `host` |
| `source` | `source` |
| `sourcetype` | `sourcetype` |
| `fields` | fields of the same names |
| `index` | `source` when `source` is empty, otherwise the `source_tag` field |

Events are written to the LynxDB `main` index whatever their HEC `index`.
The ingest pipeline then extracts `key=value` pairs and JSON keys from the
event text as for any other event; see
[Field Extraction](../field-extraction.md).

## Acknowledgements

Senders that use indexer acknowledgement pass a channel in the
`X-Splunk-Request-Channel` header. The event response then carries an
`ackId`, and `POST /services/collector/ack` with `{"acks":[...]}` reports
which IDs are committed.

## Troubleshooting

`/services/collector/health` answers the HEC health check:

```bash
curl -sS http://lynxdb:3100/services/collector/health
```

An event is searchable once its request has been answered. An event whose ID `/services/collector/ack`
reports as committed is written to disk. HEC routes can be turned off with
`ingest.splunk_hec.enabled: false`.

## Supported behavior

Supported: `/services/collector/event`, `/services/collector`,
`/services/collector/raw`, `/services/collector/ack`,
`/services/collector/health`, gzip and zstd request bodies, and the
`Authorization: Splunk <token>` header.
