package colstore

import (
	"strings"
	"time"
)

// PartLifecycleEvent records one storage write, compaction, tier move,
// retention drop, or bulk load outcome for system.part_log.
type PartLifecycleEvent struct {
	Time            time.Time
	EventType       string // "flush", "merge", "cold_recompact", "tier_move", "retention_drop", "load"
	Table           string
	Partition       string
	PartID          string
	MergedFrom      string
	Rows            int64
	BytesOnDisk     int64
	DurationMs      int64
	PeakMemoryBytes int64
	Error           string
}

// PartEventObserver is an optional extension of WriteObserver implemented by
// callers that record per-part lifecycle events (such as system.part_log).
type PartEventObserver interface {
	ObservePartEvent(ev PartLifecycleEvent)
}

func (s *Store) emitPartHandles(eventType string, added []*Handle, inputs []*Handle, elapsed time.Duration, peakMem int64, opErr error) {
	if s == nil || s.opts.WriteObserver == nil || s.opts.StoreID == "" || strings.HasPrefix(s.opts.StoreID, "system.") {
		return
	}
	po, ok := s.opts.WriteObserver.(PartEventObserver)
	if !ok {
		return
	}
	now := time.Now().UTC()
	var mergedFrom string
	if len(inputs) > 0 {
		var b strings.Builder
		for i, h := range inputs {
			if i > 0 {
				b.WriteByte(',')
			}
			b.WriteString(strings.TrimSuffix(h.PartFileName(), ".part"))
		}
		mergedFrom = b.String()
	}
	var errMsg string
	if opErr != nil {
		errMsg = opErr.Error()
	}
	durMs := elapsed.Milliseconds()
	if len(added) == 0 {
		if opErr != nil {
			po.ObservePartEvent(PartLifecycleEvent{
				Time:            now,
				EventType:       eventType,
				Table:           s.opts.StoreID,
				MergedFrom:      mergedFrom,
				DurationMs:      durMs,
				PeakMemoryBytes: peakMem,
				Error:           errMsg,
			})
		}

		return
	}
	for _, h := range added {
		po.ObservePartEvent(PartLifecycleEvent{
			Time:            now,
			EventType:       eventType,
			Table:           s.opts.StoreID,
			Partition:       s.FormatPartitionName(h.Partition),
			PartID:          strings.TrimSuffix(h.PartFileName(), ".part"),
			MergedFrom:      mergedFrom,
			Rows:            int64(h.MetaRows()),
			BytesOnDisk:     int64(h.MetaSize()),
			DurationMs:      durMs,
			PeakMemoryBytes: peakMem,
			Error:           errMsg,
		})
	}
}

func (s *Store) emitPartitionEvent(eventType string, st PartitionStats, elapsed time.Duration, opErr error) {
	if s == nil || s.opts.WriteObserver == nil || s.opts.StoreID == "" || strings.HasPrefix(s.opts.StoreID, "system.") {
		return
	}
	po, ok := s.opts.WriteObserver.(PartEventObserver)
	if !ok {
		return
	}
	var errMsg string
	if opErr != nil {
		errMsg = opErr.Error()
	}
	partStr := "default"
	if !st.Start.IsZero() {
		partStr = st.Start.UTC().Format(time.RFC3339)
	}
	po.ObservePartEvent(PartLifecycleEvent{
		Time:        time.Now().UTC(),
		EventType:   eventType,
		Table:       s.opts.StoreID,
		Partition:   partStr,
		Rows:        int64(st.Events),
		BytesOnDisk: st.Bytes,
		DurationMs:  elapsed.Milliseconds(),
		Error:       errMsg,
	})
}
