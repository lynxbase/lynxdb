package colstore

import (
	"bytes"
	"sync/atomic"
)

// IngestTotals counts accepted rows, input bytes and refused rows. Bytes
// measures input to the store, including rows rejected by the decoder.
type IngestTotals struct {
	Events, Bytes, Refused int64
}

// UnprocessedLines counts only the suffix an append left unread on error.
// It uses the same blank-line rule as the NDJSON decoder.
func UnprocessedLines(lines []byte) int64 {
	var n int64
	for line := range bytes.Lines(lines) {
		if len(bytes.TrimSpace(line)) != 0 {
			n++
		}
	}
	return n
}

// IngestTotals includes the unread suffix in the refusal count.
func (a Appended) IngestTotals(size int) IngestTotals {
	return IngestTotals{Events: a.Rows, Bytes: int64(size), Refused: a.Expired + a.Rejected + a.Unprocessed}
}

type ingestCounters struct {
	events, bytes, refused atomic.Int64
}

// RecordIngest attributes one batch to this store. The counters share the
// store lifetime so a recreated index does not inherit the previous totals.
func (s *Store) RecordIngest(t IngestTotals) {
	if t.Events != 0 {
		s.ingest.events.Add(t.Events)
	}
	if t.Bytes != 0 {
		s.ingest.bytes.Add(t.Bytes)
	}
	if t.Refused != 0 {
		s.ingest.refused.Add(t.Refused)
	}
}

// Ingested reports the totals since the store opened.
func (s *Store) Ingested() IngestTotals {
	return IngestTotals{Events: s.ingest.events.Load(), Bytes: s.ingest.bytes.Load(), Refused: s.ingest.refused.Load()}
}
