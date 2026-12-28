package colstore

import (
	"bytes"
	"fmt"
	"path/filepath"
	"testing"
	"time"
)

func TestStoreMetricsSnapshotParityAndZeroAllocs(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "metrics")
	s, err := OpenStore(dir, StoreOptions{
		FlushBytes:    1 << 20,
		BufferBytes:   4 << 20,
		FlushInterval: -1,
		MergeFanIn:    -1,
		Partition:     time.Hour,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	base := time.Date(2026, 6, 1, 0, 0, 0, 0, time.UTC).UnixNano()

	// 1. Buffered (unflushed) state.
	var batch1 bytes.Buffer
	for i := range 50 {
		fmt.Fprintf(&batch1, `{"_time":%d,"id":%d,"msg":"buffered-%d"}`+"\n", base+int64(i), i, i)
	}
	if _, err := s.AppendRows(batch1.Bytes(), base, Intake{}); err != nil {
		t.Fatal(err)
	}

	m := s.MetricsSnapshot()
	snap, ev := s.StatsSnapshot()
	snap.Release()
	if m.Rows != ev.Rows || m.BufferedBytes != ev.Bytes || m.Parts != 0 || m.Bytes != 0 {
		t.Fatalf("buffered mismatch: metrics=%+v statsSnapshot=(rows=%d bytes=%d)", m, ev.Rows, ev.Bytes)
	}

	// 2. Commit across 40 separate parts plus new buffered rows on top.
	if err := s.Sync(); err != nil {
		t.Fatal(err)
	}
	for p := range 39 {
		ts := base + int64((p%4)*int(time.Hour)) + int64(p+1)*1000
		line := fmt.Sprintf(`{"_time":%d,"id":%d,"msg":"part-%d"}`+"\n", ts, p, p)
		if _, err := s.AppendRows([]byte(line), ts, Intake{}); err != nil {
			t.Fatal(err)
		}
		if err := s.Sync(); err != nil {
			t.Fatal(err)
		}
	}
	extra := fmt.Sprintf(`{"_time":%d,"id":999,"msg":"tail"}`+"\n", base+int64(5*time.Hour))
	if _, err := s.AppendRows([]byte(extra), base+int64(5*time.Hour), Intake{}); err != nil {
		t.Fatal(err)
	}

	m = s.MetricsSnapshot()
	snap, ev = s.StatsSnapshot()
	var wantRows uint64 = ev.Rows
	var wantBytes int64
	for _, h := range snap.Parts() {
		wantRows += h.MetaRows()
		wantBytes += int64(h.MetaSize())
	}
	wantParts := len(snap.Parts())
	snap.Release()

	if m.Rows != wantRows || m.Bytes != wantBytes || m.LocalHotBytes != wantBytes || m.Parts != wantParts || m.BufferedBytes != ev.Bytes {
		t.Fatalf("mixed committed+buffered mismatch: got=%+v want=(rows=%d bytes=%d parts=%d buf=%d)",
			m, wantRows, wantBytes, wantParts, ev.Bytes)
	}

	// 3. Retention drop updates Removed and Summary atomically.
	if err := s.Sync(); err != nil {
		t.Fatal(err)
	}
	cutoff := time.Unix(0, base).UTC().Add(2 * time.Hour)
	dropped, err := s.DropStoredBefore(cutoff)
	if err != nil {
		t.Fatal(err)
	}
	if len(dropped) == 0 {
		t.Fatal("expected retention drop to remove partitions")
	}
	m = s.MetricsSnapshot()
	if m.Removed.Partitions != uint64(len(dropped)) || m.Removed.Events == 0 || m.Removed.Bytes == 0 {
		t.Fatalf("unexpected Removed totals after DropStoredBefore: %+v (dropped=%d)", m.Removed, len(dropped))
	}
	if got := s.Table().Summary(); got.Parts != m.Parts || got.Bytes != m.Bytes || got.Rows != m.Rows {
		t.Fatalf("Table.Summary mismatch: summary=%+v metrics=%+v", got, m)
	}

	// 4. Verify MetricsSnapshot performs 0 heap allocations.
	allocs := testing.AllocsPerRun(100, func() {
		_ = s.MetricsSnapshot()
	})
	if allocs != 0 {
		t.Fatalf("MetricsSnapshot allocated %.1f allocs/op, want 0", allocs)
	}
}
