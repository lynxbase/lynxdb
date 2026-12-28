package colstore

import (
	"bytes"
	"log/slog"
	"sync/atomic"
	"time"
)

const spillLogInterval = 30 * time.Second

// IngestTotals counts accepted rows, input bytes, refused rows, expired rows,
// and fields spilled to _rest. Bytes measures input to the store, including
// rows rejected by the decoder.
type IngestTotals struct {
	Events, Bytes, Refused, Expired, RestSpilled int64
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
	return IngestTotals{
		Events:  a.Rows,
		Bytes:   int64(size),
		Refused: a.Expired + a.Rejected + a.Unprocessed,
		Expired: a.Expired,
	}
}

type ingestCounters struct {
	events, bytes, refused, restSpilled atomic.Int64
	lastSpillLog, pendingSpillLog       atomic.Int64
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
	if t.RestSpilled != 0 {
		s.recordRestSpill(t.RestSpilled)
	}
}

// recordRestSpill updates the store's _rest spill counter and emits a
// rate-limited structured warning naming the index, column ceiling, and count.
func (s *Store) recordRestSpill(spilled int64) {
	if spilled <= 0 {
		return
	}
	s.ingest.restSpilled.Add(spilled)
	s.ingest.pendingSpillLog.Add(spilled)
	now := time.Now().UnixNano()
	prev := s.ingest.lastSpillLog.Load()
	if prev == 0 || now-prev >= int64(spillLogInterval) {
		if s.ingest.lastSpillLog.CompareAndSwap(prev, now) {
			if logged := s.ingest.pendingSpillLog.Swap(0); logged > 0 {
				s.logger().Warn("ingest spilled fields into _rest overflow",
					slog.String("index", s.opts.StoreID),
					slog.Int("max_columns", s.MaxColumns()),
					slog.Int64("spilled_fields", logged),
				)
			}
		}
	}
}

// Ingested reports the totals since the store opened.
func (s *Store) Ingested() IngestTotals {
	return IngestTotals{
		Events:      s.ingest.events.Load(),
		Bytes:       s.ingest.bytes.Load(),
		Refused:     s.ingest.refused.Load(),
		RestSpilled: s.ingest.restSpilled.Load(),
	}
}
