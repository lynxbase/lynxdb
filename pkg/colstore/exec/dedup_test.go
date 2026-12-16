package exec_test

import (
	"bytes"
	"context"
	"fmt"
	"math/rand"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lynxbase/lynxdb/pkg/colstore"
	"github.com/lynxbase/lynxdb/pkg/colstore/exec"
	"github.com/lynxbase/lynxdb/pkg/colstore/part"
	"github.com/lynxbase/lynxdb/pkg/colstore/shred"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

// snapshotRefRows reads every row of snap in its physical snapshot order so
// reference evaluation breaks equal-_time ties identically to the table,
// including on sort-key-ordered parts.
func snapshotRefRows(t *testing.T, snap *colstore.Snapshot) []refRow {
	t.Helper()
	res, err := exec.Run(context.Background(), snap, &exec.Project{Input: &exec.Scan{}, Rest: true}, exec.Options{Workers: 1})
	if err != nil {
		t.Fatal(err)
	}
	rows := make([]refRow, res.Rows)
	var scratch []exec.Value
	for i := range rows {
		r := make(refRow, len(res.Columns))
		scratch = res.Row(i, scratch[:0])
		for c, v := range scratch {
			if v.Kind == exec.KindAny {
				continue
			}
			if len(v.Bytes) > 0 {
				v.Bytes = bytes.Clone(v.Bytes)
			}
			r[res.Columns[c].Name] = v
		}
		rows[i] = r
	}

	return rows
}

func TestDedupWithHeadMatchesReferenceAndStopsEarly(t *testing.T) {
	t.Parallel()
	rng := rand.New(rand.NewSource(253))
	docs := make([][]byte, 4800)
	for i := range docs {
		// Groups of 12 rows share a timestamp so ties cross rows, blocks, and parts.
		ts := 1_700_000_000_000_000 + int64(i/12)*1_000_000
		svc := fmt.Sprintf("svc-%02d", rng.Intn(40))
		trace := fmt.Sprintf("tr-%03d", rng.Intn(220))
		switch i % 17 {
		case 0:
			trace = ""
		case 1:
			docs[i] = fmt.Appendf(nil, `{"ts":%d,"service":%q,"trace":null,"num":1,"msg":"null-trace-%d"}`, ts, svc, i)

			continue
		case 2:
			docs[i] = fmt.Appendf(nil, `{"ts":%d,"service":%q,"num":1.0,"msg":"missing-trace-%d"}`, ts, svc, i)

			continue
		case 3:
			docs[i] = fmt.Appendf(nil, `{"ts":%d,"service":null,"trace":%q,"num":"1","msg":"null-svc-%d"}`, ts, trace, i)

			continue
		}
		var num string
		switch i % 4 {
		case 0:
			num = "1"
		case 1:
			num = "1.0"
		case 2:
			num = `"1"`
		default:
			num = fmt.Sprintf("%d", i%9)
		}
		docs[i] = fmt.Appendf(nil, `{"ts":%d,"service":%q,"trace":%q,"num":%s,"msg":"event-%d"}`, ts, svc, trace, num, i)
	}

	// Build a second layout with deliberately overlapping time ranges across parts.
	overlapDocs := make([][]byte, len(docs))
	for i := range docs {
		// Interleave early and late timestamps across all three parts.
		src := (i*997 + 13) % len(docs)
		overlapDocs[i] = docs[src]
	}

	cases := []struct {
		name  string
		query string
		early bool
	}{
		{
			name:  "desc single key",
			query: `source=logs | sort - _time | dedup 1 trace | head 15 | fields _time, service, trace, msg`,
			early: true,
		},
		{
			name:  "asc single key",
			query: `source=logs | sort _time | dedup 1 trace | head 15 | fields _time, service, trace, msg`,
			early: true,
		},
		{
			name:  "desc count gt 1",
			query: `source=logs | sort - _time | dedup 3 service | head 20 | fields _time, service, trace, msg`,
			early: true,
		},
		{
			name:  "asc count gt 1",
			query: `source=logs | sort _time | dedup 2 service | head 18 | fields _time, service, trace, msg`,
			early: true,
		},
		{
			name:  "count larger than limit",
			query: `source=logs | sort - _time | dedup 50 service | head 7 | fields _time, service, msg`,
			early: true,
		},
		{
			name:  "multiple keys drop null",
			query: `source=logs | sort - _time | dedup 1 service, trace | head 25 | fields _time, service, trace, msg`,
			early: true,
		},
		{
			name:  "multiple keys keepempty",
			query: `source=logs | sort - _time | dedup 2 service, trace keepempty=true | head 30 | fields _time, service, trace, msg`,
			early: true,
		},
		{
			name:  "mixed int float string key",
			query: `source=logs | sort - _time | dedup 2 num | head 25 | fields _time, num, msg`,
		},
		{
			name:  "limit larger than distinct keys",
			query: `source=logs | sort - _time | dedup 1 service | head 500 | fields _time, service, msg`,
		},
		{
			name:  "whole events hidden time",
			query: `source=logs | sort - _time | dedup 1 trace | head 10 | fields - _time, ts`,
			early: true,
		},
		{
			name:  "computed projection above dedup",
			query: `source=logs | sort - _time | dedup 1 service | eval tag = upper(service) | head 8 | fields tag, msg`,
			early: true,
		},
		{
			name:  "empty filter match",
			query: `source=logs | where service = 'no-such-service' | sort - _time | dedup 1 trace | head 10 | fields _time, trace, msg`,
		},
	}

	for _, ds := range []struct {
		name string
		docs [][]byte
		l    layout
	}{
		{"time-ordered-single-part", docs, layout{name: "single", blockRows: 64, parts: 1}},
		{"time-ordered-parts", docs, layout{name: "parts", blockRows: 96, parts: 3, shared: true}},
		{"overlapping-parts", overlapDocs, layout{name: "overlap", blockRows: 96, parts: 3, shared: true}},
		{"sortkey-ordered", overlapDocs, layout{name: "ordered", blockRows: 96, parts: 2, sortKey: []string{"service", "trace"}, shared: true}},
	} {
		tbl := buildTable(t, ds.docs, "ts", ds.l)
		snap := tbl.Snapshot()
		rows := referenceRows(t, ds.docs, "ts")
		if ds.l.sortKey != nil {
			rows = snapshotRefRows(t, snap)
		}
		totalBlocks := 0
		for _, h := range snap.Parts() {
			totalBlocks += h.NumBlocks()
		}
		for _, tc := range cases {
			plan, err := pplPlan(tc.query, time.Time{})
			if err != nil {
				t.Fatalf("%s: %v", tc.query, err)
			}
			for _, workers := range []int{1, 8} {
				t.Run(fmt.Sprintf("%s/%s/w%d", ds.name, tc.name, workers), func(t *testing.T) {
					res := check(t, snap, rows, plan, true, workers)
					if ds.name == "time-ordered-single-part" && tc.early {
						if res.Stats.SkippedByTime < int64(totalBlocks)/2 {
							t.Errorf("skipped %d of %d blocks by time, want most skipped", res.Stats.SkippedByTime, totalBlocks)
						}
						if res.Stats.Blocks > 4 {
							t.Errorf("opened %d blocks of single time-ordered part, want <= 4", res.Stats.Blocks)
						}
					}
				})
			}
		}
		snap.Release()
	}

	// Empty table input.
	emptyTbl := colstore.NewTable()
	defer emptyTbl.Close()
	emptySnap := emptyTbl.Snapshot()
	defer emptySnap.Release()
	plan, err := pplPlan(`source=logs | sort - _time | dedup 1 trace | head 10 | fields _time, trace, msg`, time.Time{})
	if err != nil {
		t.Fatal(err)
	}
	check(t, emptySnap, nil, plan, true, 4)
}

func TestDedupWithHeadDoesNotTruncateViaRecentIndex(t *testing.T) {
	t.Parallel()
	full, indexed := colstore.NewTable(), colstore.NewTable()
	defer full.Close()
	defer indexed.Close()

	// Sections 0 and 1 are newer parts with RecentSuffix (LXRF) where every
	// row repeats key "hot-key". Section 2 is an older part holding other keys.
	for section := range 3 {
		var data bytes.Buffer
		pw := part.NewWriter(&data, part.Options{Ordered: true, SortKey: []string{"k"}, NoTokenFilter: true})
		b := shred.NewBatch(shred.Options{})
		rnd := rand.New(rand.NewSource(int64(section + 253)))
		noise := make([]byte, 2400)
		for block := range 6 {
			b.Reset()
			for row := range 512 {
				ts := int64(1_700_000_000_000_000) + int64(2-section)*10_000_000 + int64((row/6)%3)*1000
				if row%6 != 0 {
					ts = int64(1_700_000_000_000_000) + int64(2-section)*10_000_000 - 1_000_000
					_, _ = rnd.Read(noise)
					b.Col("old", vec.KindString).AppendBytes(row, noise)
				}
				key := "hot-key"
				if section == 2 {
					key = fmt.Sprintf("older-%02d", block)
				}
				b.Col("k", vec.KindString).AppendBytes(row, []byte(key))
				b.Col("id", vec.KindInt).AppendInt(row, int64(section*10000+block*512+row))
				b.Times = append(b.Times, ts)
			}
			b.Rows = len(b.Times)
			b.SortBy([]string{"k"})
			if err := pw.WriteBatch(b); err != nil {
				t.Fatal(err)
			}
		}
		if err := pw.Close(); err != nil {
			t.Fatal(err)
		}
		p, err := part.Open(data.Bytes())
		if err != nil {
			t.Fatal(err)
		}
		if err := full.Apply([]*colstore.Handle{colstore.NewHandle(p, nil)}, nil); err != nil {
			t.Fatal(err)
		}
		viewPart := p
		if section < 2 {
			off, tail, err := p.RecentSuffix()
			if err != nil || len(tail) == 0 {
				t.Fatalf("recent suffix: %v", err)
			}
			viewPart, err = part.Open(append(bytes.Clone(data.Bytes()[:off]), tail...))
			if err != nil {
				t.Fatal(err)
			}
		}
		if err := indexed.Apply([]*colstore.Handle{colstore.NewHandle(viewPart, nil)}, nil); err != nil {
			t.Fatal(err)
		}
	}

	snapFull, snapIdx := full.Snapshot(), indexed.Snapshot()
	defer snapFull.Release()
	defer snapIdx.Release()

	// KeepNull=true keeps Scan.Filter == nil, matching the exact shape that
	// snap.Recent checks in exec.Run.
	plan, err := pplPlan(`source=logs | sort - _time | dedup 1 k keepempty=true | head 5 | fields _time, k, id`, time.Time{})
	if err != nil {
		t.Fatal(err)
	}
	want, err := exec.Run(context.Background(), snapFull, plan, exec.Options{Workers: 1})
	if err != nil {
		t.Fatal(err)
	}
	got, err := exec.Run(context.Background(), snapIdx, plan, exec.Options{Workers: 4})
	if err != nil {
		t.Fatal(err)
	}
	if want.Rows != 5 || rendered(got) != rendered(want) {
		t.Fatalf("got %d rows, want 5 matching non-indexed snapshot:\ngot:\n%s\nwant:\n%s", got.Rows, rendered(got), rendered(want))
	}
}

func TestDedupDefersNonKeyProjectionReadAhead(t *testing.T) {
	t.Parallel()
	rng := rand.New(rand.NewSource(77))
	const alpha = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789"
	buf := make([]byte, 256)
	docs := make([][]byte, 4096)
	for i := range docs {
		ts := 1_700_000_000_000_000 + int64(i)*1000
		for j := range buf {
			buf[j] = alpha[rng.Intn(len(alpha))]
		}
		// Random incompressible body keeps every 256-row block chunk well above minReadAhead (8 KiB).
		// Older blocks hold level=INFO with random trace values so a filtered error query also checks
		// that non-matching blocks do not advise trace or body.
		level, sev, trace := "INFO", 9, fmt.Sprintf("trace-%s", buf[:32])
		if i >= 3072 {
			level, sev, trace = "ERROR", 17, ""
		}
		docs[i] = fmt.Appendf(nil, `{"ts":%d,"service":"svc-%02d","level":%q,"sev":%d,"trace":%q,"body":"%s"}`,
			ts, i%4, level, sev, trace, buf)
	}

	t.Run("all-tie constant key skips body read-ahead on non-winning blocks", func(t *testing.T) {
		tbl := buildTable(t, docs, "ts", layout{name: "single", blockRows: 256, parts: 1})
		snap := tbl.Snapshot()
		defer snap.Release()
		p := snap.Parts()[0].Part
		bodyID, ok := p.PathID("body")
		if !ok {
			t.Fatal("missing body path")
		}

		// Verify every block's body chunk exceeds minReadAhead (8 KiB).
		var blk part.Block
		for bi := 0; bi < p.NumBlocks()-1; bi++ {
			if err := p.OpenBlock(bi, &blk); err != nil {
				t.Fatal(err)
			}
			ref, has := blk.Column(bodyID, vec.KindString)
			if !has || ref.Size() < 8<<10 {
				t.Fatalf("block %d body size = %d, want >= 8 KiB", bi, ref.Size())
			}
		}

		var aheadReqs atomic.Int64
		var aheadBytes atomic.Int64
		p.SetReadAhead(func(_, n int) {
			aheadReqs.Add(1)
			aheadBytes.Add(int64(n))
		})
		p.ForgetReadAhead()
		aheadReqs.Store(0)
		aheadBytes.Store(0)

		plan, err := pplPlan(`source=logs | where sev >= 17 | sort - _time | dedup 1 trace | head 1 | fields _time, level, service, body`, time.Time{})
		if err != nil {
			t.Fatal(err)
		}
		res, err := exec.Run(context.Background(), snap, plan, exec.Options{Workers: 2, Forgetful: true})
		if err != nil {
			t.Fatal(err)
		}
		if res.Rows != 1 {
			t.Fatalf("got %d rows, want 1", res.Rows)
		}
		// Total body across 16 blocks is > 2 MiB; late materialization must never advise those chunks during scan.
		if got := aheadBytes.Load(); got > 128<<10 {
			t.Fatalf("advised %d bytes (%d requests) while scanning 16 blocks for 1 constant-key winner, want <= 128 KiB", got, aheadReqs.Load())
		}
	})

	t.Run("ordered FirstRow skips interior key blocks and body read-ahead", func(t *testing.T) {
		tbl := buildTable(t, docs, "ts", layout{name: "ordered", blockRows: 128, parts: 1, sortKey: []string{"service", "level"}})
		snap := tbl.Snapshot()
		defer snap.Release()
		rows := snapshotRefRows(t, snap)
		p := snap.Parts()[0].Part

		var aheadBytes atomic.Int64
		p.SetReadAhead(func(_, n int) { aheadBytes.Add(int64(n)) })
		p.ForgetReadAhead()
		aheadBytes.Store(0)

		plan, err := pplPlan(`source=logs | dedup 1 service | sort - _time | fields _time, service, level, body`, time.Time{})
		if err != nil {
			t.Fatal(err)
		}
		res := check(t, snap, rows, plan, true, 4)
		if res.Rows != 4 {
			t.Fatalf("got %d rows, want 4", res.Rows)
		}
		if res.Stats.SkippedByKey < int64(p.NumBlocks()-8) {
			t.Errorf("skipped %d of %d blocks by key, want at least %d", res.Stats.SkippedByKey, p.NumBlocks(), p.NumBlocks()-8)
		}
		p.ForgetReadAhead()
		aheadBytes.Store(0)
		if _, err := exec.Run(context.Background(), snap, plan, exec.Options{Workers: 4, Forgetful: true}); err != nil {
			t.Fatal(err)
		}
		if got := aheadBytes.Load(); got > 128<<10 {
			t.Errorf("advised %d bytes during FirstRow scan, want <= 128 KiB", got)
		}
	})
}

func TestSortKeyBoundarySkipOnTimeOrderedDedup(t *testing.T) {
	t.Parallel()
	docs := make([][]byte, 2048)
	base := int64(1_700_000_000_000_000)
	for i := range docs {
		// Include boundary ties in _time so tie-breaking across block boundaries is exercised.
		ts := base + int64(i/8)*1_000_000
		svc := fmt.Sprintf("svc-%02d", i%4)
		if i%500 == 0 {
			docs[i] = fmt.Appendf(nil, `{"ts":%d,"msg":"missing-svc-%d"}`, ts, i)

			continue
		}
		docs[i] = fmt.Appendf(nil, `{"ts":%d,"service":%q,"msg":"m-%d"}`, ts, svc, i)
	}
	tbl := buildTable(t, docs, "ts", layout{name: "ordered", blockRows: 64, parts: 2, sortKey: []string{"service"}})
	snap := tbl.Snapshot()
	defer snap.Release()
	rows := snapshotRefRows(t, snap)

	lo := time.Unix(0, (base+20*1_000_000)*1000).UTC().Format(time.RFC3339Nano)
	for _, q := range []string{
		`source=logs | sort _time | dedup 1 service | head 10 | fields _time, service, msg`,
		`source=logs | sort - _time | dedup 1 service | head 10 | fields _time, service, msg`,
		fmt.Sprintf(`source=logs | where _time >= '%s' | sort - _time | dedup 1 service | head 10 | fields _time, service, msg`, lo),
		fmt.Sprintf(`source=logs | where _time >= '%s' | dedup 1 service | sort - _time, service | fields _time, service, msg`, lo),
	} {
		plan, err := pplPlan(q, time.Time{})
		if err != nil {
			t.Fatalf("%s: %v", q, err)
		}
		res := check(t, snap, rows, plan, true, 4)
		if res.Stats.SkippedByKey == 0 {
			t.Errorf("%s: expected SkippedByKey > 0 on ordered parts, got 0", q)
		}
	}
}

// TestDedupProbeConstTimeAndSparsePaths exercises the first-block probe
// (both settling and non-settling), sparse DecodeRows survivors, constant-time
// blocks, and single-key absent/const fast paths against refRun.
func TestDedupProbeConstTimeAndSparsePaths(t *testing.T) {
	t.Parallel()
	const total = 4096
	docs := make([][]byte, total)
	base := int64(1_700_000_000_000_000)
	for i := range docs {
		var ts int64
		switch {
		case i < 1024:
			// Block 0: all identical timestamps (encConst _time).
			ts = base + 100_000_000
		case i < 2048:
			// Block 1: overlapping timestamps where only ~40 rows beat Block 2's cutoff.
			ts = base + 200_000_000 + int64(i%40)*1000
			if i%30 != 0 {
				ts = base + 50_000_000 + int64(i)*10
			}
		default:
			// Blocks 2-3: newest 300 rows repeat only 3 keys in low_k (probe unsettles),
			// while high_k has 500 distinct keys (probe settles immediately).
			ts = base + 200_000_000 + int64(i-2048)*1000
		}
		lowK := fmt.Sprintf("low-%02d", (i/20)%15)
		if i >= total-350 {
			lowK = fmt.Sprintf("low-%02d", i%3)
		}
		highK := fmt.Sprintf("hi-%04d", i%500)
		// absent_k is present only in block 0, completely absent in blocks 1-3.
		absentPart := ""
		if i < 512 && i%5 == 0 {
			absentPart = fmt.Sprintf(`"absent_k":"a-%d",`, i%4)
		}
		docs[i] = fmt.Appendf(nil, `{"ts":%d,"low_k":%q,"high_k":%q,%s"seq":%d}`, ts, lowK, highK, absentPart, i)
	}

	tbl := buildTable(t, docs, "ts", layout{name: "large-blocks", blockRows: 1024, parts: 2, shared: true})
	snap := tbl.Snapshot()
	defer snap.Release()
	rows := referenceRows(t, docs, "ts")

	queries := []string{
		// Probe settles immediately on high_k.
		`source=logs | sort - _time | dedup 1 high_k | head 15 | fields _time, high_k, seq`,
		// Probe does not settle on low_k (newest 350 rows hold only 3 keys, L=10).
		`source=logs | sort - _time | dedup 1 low_k | head 10 | fields _time, low_k, seq`,
		`source=logs | sort - _time | dedup 3 low_k | head 12 | fields _time, low_k, seq`,
		// Constant-time block (oldest block 0) under ASC.
		`source=logs | sort _time | dedup 1 high_k | head 20 | fields _time, high_k, seq`,
		`source=logs | sort _time | dedup 3 low_k | head 18 | fields _time, low_k, seq`,
		// Single-key absent fast path with and without keepempty.
		`source=logs | sort - _time | dedup 1 absent_k | head 10 | fields _time, absent_k, seq`,
		`source=logs | sort - _time | dedup 1 absent_k keepempty=true | head 20 | fields _time, absent_k, seq`,
	}
	for _, q := range queries {
		plan, err := pplPlan(q, time.Time{})
		if err != nil {
			t.Fatalf("%s: %v", q, err)
		}
		for _, workers := range []int{1, 4} {
			check(t, snap, rows, plan, true, workers)
		}
	}
}
