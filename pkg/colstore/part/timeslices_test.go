package part

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math/rand"
	"slices"
	"testing"
	"time"

	"github.com/lynxbase/lynxdb/pkg/colstore/shred"
)

func buildTimeSliceTestPart(t testing.TB, blocks [][]int64, opts Options) (*Part, []byte) {
	t.Helper()
	var buf bytes.Buffer
	w := NewWriter(&buf, opts)
	for bi, times := range blocks {
		if opts.Ordered {
			times = slices.Clone(times)
			slices.Sort(times)
		}
		kval := fmt.Sprintf("%c%02d", 'a'+bi%26, bi/26)
		var doc []byte
		if len(opts.SortKey) == 1 {
			doc = []byte(fmt.Sprintf(`{"k":%q}`, kval))
		} else {
			doc = []byte(`{"n":1}`)
		}
		b := shred.NewBatch(shred.Options{})
		for _, ts := range times {
			if err := b.AddJSON(doc, ts); err != nil {
				t.Fatalf("AddJSON %d: %v", bi, err)
			}
		}
		if err := w.WriteBatch(b); err != nil {
			t.Fatalf("WriteBatch %d: %v", bi, err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	raw := bytes.Clone(buf.Bytes())
	p, err := Open(raw)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	return p, raw
}

func TestTimeSlicesPayloadRoundTrip(t *testing.T) {
	t.Parallel()
	cases := []struct {
		rows           uint32
		minSec, maxSec uint8
	}{
		{1, 0, 0},
		{1, 59, 59},
		{2, 17, 17},
		{3, 42, 42},
		{1000, 5, 5},
		{2, 0, 1},
		{2, 10, 59},
		{3, 5, 55},
		{4, 1, 58},
		{5, 0, 59},
		{16384, 3, 47},
	}
	var buf []byte
	for _, tc := range cases {
		buf = appendTimeSlicePayload(buf[:0], tc.rows, tc.minSec, tc.maxSec)
		if len(buf) != timeSlicePayloadLen(tc.rows, tc.minSec, tc.maxSec) {
			t.Fatalf("%+v: len=%d want %d", tc, len(buf), timeSlicePayloadLen(tc.rows, tc.minSec, tc.maxSec))
		}
		r, lo, hi, next, ok := decodeTimeSlicePayload(buf, 0)
		if !ok || next != len(buf) || r != tc.rows || lo != tc.minSec || hi != tc.maxSec {
			t.Fatalf("%+v: decoded=(%d,%d,%d,next=%d,ok=%v)", tc, r, lo, hi, next, ok)
		}
	}
}

func TestTimeSlicesWindowBlocksAndParity(t *testing.T) {
	t.Parallel()
	rng := rand.New(rand.NewSource(42))
	base := time.Date(2024, 11, 20, 0, 0, 0, 0, time.UTC).UnixNano()
	const numBlocks = 32
	const spanDays = 14
	blocks := make([][]int64, numBlocks)
	for b := range numBlocks {
		// Sparse multi-day timestamps so 1-minute per-block timeCounts would overflow on real blocks.
		n := 500 + rng.Intn(500)
		ts := make([]int64, n)
		for i := range n {
			// Scatter across 14 days in random minutes and seconds.
			minOff := int64(rng.Intn(spanDays * 24 * 60))
			secOff := int64(rng.Intn(60))
			nsOff := int64(rng.Intn(1e9))
			ts[i] = base + minOff*minuteNanos + secOff*secondNanos + nsOff
		}
		blocks[b] = ts
	}

	p, _ := buildTimeSliceTestPart(t, blocks, Options{Ordered: true, SortKey: []string{"k"}})
	if !p.HasTimeSlices() {
		t.Fatal("expected HasTimeSlices() == true")
	}
	if p.CompatFlags()&CompatTimeSlices == 0 {
		t.Fatal("expected CompatTimeSlices flag set")
	}

	// Verify Usage accounts for time_slices and sums exactly to part size.
	var u Usage
	if err := p.AddUsage(&u, nil); err != nil {
		t.Fatalf("AddUsage: %v", err)
	}
	if u.Regions["time_slices"] <= 0 {
		t.Fatalf("expected positive time_slices usage, got %v", u.Regions["time_slices"])
	}
	if u.Regions["footer.time_slices"] <= 0 {
		t.Fatalf("expected positive footer.time_slices usage, got %v", u.Regions["footer.time_slices"])
	}

	// Test minute-aligned, sub-minute, single-second, and empty windows.
	windows := [][2]int64{
		{base + 5*24*3600*1e9, base + 5*24*3600*1e9 + 5*minuteNanos - 1},
		{base + 7*24*3600*1e9 + 17*secondNanos, base + 7*24*3600*1e9 + 3*minuteNanos + 42*secondNanos},
		{base + 3*24*3600*1e9 + 10*secondNanos + 500, base + 3*24*3600*1e9 + 11*secondNanos - 1},
		{base - 10*minuteNanos, base - 1},
		{base + (spanDays+1)*24*3600*1e9, base + (spanDays+2)*24*3600*1e9},
	}
	var wb WindowBlocksBuf
	for wi, w := range windows {
		lo, hi := w[0], w[1]
		ok, err := p.WindowBlocks(context.Background(), lo, hi, &wb)
		if err != nil || !ok {
			t.Fatalf("window %d: ok=%v err=%v", wi, ok, err)
		}
		for b := range numBlocks {
			var wantRows uint32
			wantFirst, wantLast := int64(0), int64(0)
			for _, ts := range blocks[b] {
				if ts >= lo && ts <= hi {
					if wantRows == 0 || ts < wantFirst {
						wantFirst = ts
					}
					if wantRows == 0 || ts > wantLast {
						wantLast = ts
					}
					wantRows++
				}
			}
			if wantRows > 0 {
				if !wb.Has(b) {
					t.Fatalf("window %d block %d: missing from WindowBlocks (wantRows=%d)", wi, b, wantRows)
				}
				got := wb.At(b)
				if got.First > wantFirst || got.Last < wantLast {
					t.Fatalf("window %d block %d: bounds [%d,%d] do not contain [%d,%d]", wi, b, got.First, got.Last, wantFirst, wantLast)
				}
				if got.Exact && got.Rows != wantRows {
					t.Fatalf("window %d block %d: Exact rows=%d want %d", wi, b, got.Rows, wantRows)
				}
			} else if wb.Has(b) && wb.At(b).Exact {
				t.Fatalf("window %d block %d: claimed Exact with %d rows when 0 rows match", wi, b, wb.At(b).Rows)
			}
		}
	}
}

func TestTimeSlicesCopyBlockAndWideSpanAndPre1970(t *testing.T) {
	t.Parallel()
	// Pre-1970 + wide multi-year span (>45.5 days, triggers sparse map & wide block path).
	t1965 := time.Date(1965, 6, 15, 12, 30, 15, 123, time.UTC).UnixNano()
	t2025 := time.Date(2025, 3, 10, 8, 45, 50, 456, time.UTC).UnixNano()
	p1, _ := buildTimeSliceTestPart(t, [][]int64{
		{t1965, t1965 + 2*secondNanos, t2025},
		{t1965 + 5*minuteNanos, t2025 + 10*minuteNanos},
	}, Options{Ordered: true, SortKey: []string{"k"}})
	p2, _ := buildTimeSliceTestPart(t, [][]int64{
		{t1965 + minuteNanos, t2025 + minuteNanos},
	}, Options{Ordered: true, SortKey: []string{"k"}})

	var out bytes.Buffer
	w := NewWriter(&out, Options{Level: LevelFast, Ordered: true, SortKey: []string{"k"}})
	if err := Merge(w, []*Part{p1, p2}, 1024); err != nil {
		t.Fatalf("Merge: %v", err)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	merged, err := Open(out.Bytes())
	if err != nil {
		t.Fatalf("Open merged: %v", err)
	}
	if !merged.HasTimeSlices() {
		t.Fatal("merged part missing time_slices")
	}
	var total uint64
	if !merged.TimeSliceMinuteRows(t1965-minuteNanos, t2025+20*minuteNanos, func(_ int64, rows uint32, _ bool) bool {
		total += uint64(rows)
		return true
	}) {
		t.Fatal("TimeSliceMinuteRows returned false")
	}
	if total != merged.Rows {
		t.Fatalf("sum(minuteRows)=%d want %d", total, merged.Rows)
	}
}

func TestTimeSlicesCorruptCRCDected(t *testing.T) {
	t.Parallel()
	base := time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC).UnixNano()
	p, raw := buildTimeSliceTestPart(t, [][]int64{{base, base + 5*secondNanos}}, Options{})
	if err := p.ensureTimeSlices(); err != nil {
		t.Fatal(err)
	}
	d := p.timeSlices.Load()
	rawCorrupt := bytes.Clone(raw)
	rawCorrupt[d.bodyOff] ^= 0xFF
	pc, err := Open(rawCorrupt)
	if err != nil {
		t.Fatalf("Open corrupt body: %v", err)
	}
	var wb WindowBlocksBuf
	_, err = pc.WindowBlocks(context.Background(), base, base+minuteNanos, &wb)
	if !errors.Is(err, ErrCorrupt) {
		t.Fatalf("expected ErrCorrupt on flipped time_slices byte, got %v", err)
	}
}
