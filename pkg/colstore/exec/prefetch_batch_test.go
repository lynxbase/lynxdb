package exec_test

import (
	"bytes"
	"context"
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/colstore"
	"github.com/lynxbase/lynxdb/pkg/colstore/exec"
	"github.com/lynxbase/lynxdb/pkg/colstore/part"
	"github.com/lynxbase/lynxdb/pkg/colstore/shred"
	"github.com/lynxbase/lynxdb/pkg/colstore/tokenfilter"
	"github.com/lynxbase/lynxdb/pkg/mem"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

func buildPagedFilterBodyPart(t *testing.T) ([]byte, *part.Part) {
	t.Helper()
	rng := rand.New(rand.NewPCG(42, 99))
	const rows = 8192
	common := strings.Fields("alpha beta gamma delta epsilon zeta eta theta iota kappa common shared token")
	vocab := make([]string, 3000)
	for i := range vocab {
		vocab[i] = fmt.Sprintf("rare%04d", i)
	}
	batch := shred.NewBatch(shred.Options{TimeField: "ts"})
	for r := range rows {
		var sb strings.Builder
		for k := range 12 {
			if k > 0 {
				sb.WriteByte(' ')
			}
			sb.WriteString(common[rng.IntN(len(common))])
		}
		for range 3 {
			sb.WriteByte(' ')
			sb.WriteString(vocab[rng.IntN(len(vocab))])
		}
		if r == 150 || r == 155 {
			sb.WriteString(" rareneedle")
		}
		doc := fmt.Appendf(nil, `{"ts":%d,"scope":"s%d","body":%q}`, 1_700_000_000_000_000+int64(r)*1000, r%4, sb.String())
		if err := batch.AddJSON(doc, 0); err != nil {
			t.Fatal(err)
		}
	}
	var buf bytes.Buffer
	pw := part.NewWriter(&buf, part.Options{})
	if err := pw.WriteBatch(batch); err != nil {
		t.Fatal(err)
	}
	if err := pw.Close(); err != nil {
		t.Fatal(err)
	}
	raw := bytes.Clone(buf.Bytes())
	p, err := part.Open(raw)
	if err != nil {
		t.Fatal(err)
	}

	return raw, p
}

func TestAheadUseListsOnPageFilterSkipsBodyPages(t *testing.T) {
	t.Parallel()
	raw, p := buildPagedFilterBodyPart(t)
	bodyID, ok := p.PathID("body")
	if !ok {
		t.Fatal("missing body path")
	}
	var b part.Block
	if err := p.OpenBlock(0, &b); err != nil {
		t.Fatal(err)
	}
	ref, ok := b.Column(bodyID, vec.KindString)
	if !ok {
		t.Fatal("missing body string column")
	}
	if !ref.Paged() || !ref.HasPageFilter() {
		t.Fatalf("expected paged column with page filter, got indexed=%v paged=%v pf=%v",
			ref.Indexed(), ref.Paged(), ref.HasPageFilter())
	}

	// Local mmap read-ahead: Ahead(UseLists) + ScanFilteredPages must advise far
	// less than the full column chunk and advise zero duplicate bytes on re-scan.
	var localBytes, localCalls atomic.Int64
	p.SetReadAhead(func(_, n int) {
		localBytes.Add(int64(n))
		localCalls.Add(1)
	})
	p.ForgetReadAhead()
	b.Ahead([]part.Want{{ID: bodyID, Use: part.UseLists}})
	afterFrontBytes := localBytes.Load()
	if afterFrontBytes == 0 || afterFrontBytes >= int64(ref.DataSize())/2 {
		t.Fatalf("Ahead(UseLists) advised %d bytes, want >0 and < %d", afterFrontBytes, ref.DataSize()/2)
	}

	hashes := tokenfilter.AppendHashes(nil, []byte("rareneedle"))
	hits := 0
	read, pages, _, err := b.ScanFilteredPages(ref, hashes, func(_ int, offsets []uint32, data []byte) {
		for i := 0; i+1 < len(offsets); i++ {
			if bytes.Contains(data[offsets[i]:offsets[i+1]], []byte("rareneedle")) {
				hits++
			}
		}
	})
	if err != nil {
		t.Fatalf("ScanFilteredPages: %v", err)
	}
	if hits != 2 || pages < 2 || read >= pages {
		t.Fatalf("unexpected filtered scan: hits=%d read=%d pages=%d", hits, read, pages)
	}
	totalAdvised := localBytes.Load()
	if totalAdvised >= int64(ref.DataSize())*3/4 {
		t.Fatalf("total advised bytes %d too close to full chunk %d", totalAdvised, ref.DataSize())
	}
	callsBeforeRescan := localCalls.Load()
	if _, _, _, err := b.ScanFilteredPages(ref, hashes, func(int, []uint32, []byte) {}); err != nil {
		t.Fatal(err)
	}
	if localCalls.Load() != callsBeforeRescan {
		t.Fatalf("re-scanning already-advised pages issued extra readAhead calls: %d -> %d",
			callsBeforeRescan, localCalls.Load())
	}

	// Remote PartSource: Ahead(UseLists) + ScanFilteredPages must pin only the
	// front probe + matching page (2 GETs after dir open, < 3/4 of chunk bytes).
	src := &mockExecRemoteSource{
		data: raw,
		policy: part.IOPolicy{
			CoalesceGap:     32 << 10,
			MinReadSize:     4 << 10,
			MaxReadSize:     4 << 20,
			SkipHeaderCheck: true,
		},
	}
	rp, err := part.OpenSource(context.Background(), src, p.TailHint())
	if err != nil {
		t.Fatal(err)
	}
	src.reset()
	var rb part.Block
	if err := rp.OpenBlock(0, &rb); err != nil {
		t.Fatal(err)
	}
	rref, ok := rb.Column(bodyID, vec.KindString)
	if !ok {
		t.Fatal("remote missing body column")
	}
	rb.Ahead([]part.Want{{ID: bodyID, Use: part.UseLists}})
	rHits := 0
	rRead, rPages, _, err := rb.ScanFilteredPages(rref, hashes, func(_ int, offsets []uint32, data []byte) {
		for i := 0; i+1 < len(offsets); i++ {
			if bytes.Contains(data[offsets[i]:offsets[i+1]], []byte("rareneedle")) {
				rHits++
			}
		}
	})
	rb.Release()
	_ = rp.Close()
	if err != nil || rHits != 2 || rRead != read || rPages != pages {
		t.Fatalf("remote ScanFilteredPages: hits=%d read=%d/%d err=%v", rHits, rRead, rPages, err)
	}
	gets, fetched, pins := src.stats()
	if pins != 0 {
		t.Fatalf("leaked remote pins = %d", pins)
	}
	if fetched >= int64(rref.DataSize())*3/4 {
		t.Fatalf("remote fetched %d bytes (%d gets), expected selective page fetch < %d",
			fetched, gets, rref.DataSize()*3/4)
	}
}

func TestPrefetchBatchCoalescesWordListsAndSkipsEmptyBlocks(t *testing.T) {
	t.Parallel()
	rng := rand.New(rand.NewPCG(77, 123))
	vocab := make([]string, 700)
	for i := range vocab {
		vocab[i] = fmt.Sprintf("w%03d_%06x", i, rng.Uint32()&0xffffff)
	}

	const (
		numBlocks = 20
		blockRows = 4096
	)
	var buf bytes.Buffer
	pw := part.NewWriter(&buf, part.Options{
		SortKey: []string{"service"},
		Ordered: true,
	})
	batch := shred.NewBatch(shred.Options{TimeField: "ts"})
	rowID := 0
	for blk := range numBlocks {
		svc := "active"
		hasMatch := true
		if blk >= 12 {
			svc = "quiet"
			hasMatch = false
		}
		for r := range blockRows {
			w1 := vocab[(r*5+blk*11)%len(vocab)]
			w2 := vocab[(r*13+blk*7)%len(vocab)]
			w3 := vocab[(r*29+blk*3)%len(vocab)]
			body := fmt.Sprintf("ok %s %s %s", w1, w2, w3)
			if hasMatch && r%17 == 0 {
				body = fmt.Sprintf("error failed %s %s %s", w1, w2, w3)
			}
			// Keep scope large enough (>8 KiB) so read-ahead tracks it per block.
			scope := fmt.Sprintf("scope-service-%s-component-%03d", svc, (r*31+blk)%128)
			doc := fmt.Appendf(nil, `{"ts":%d,"service":%q,"body":%q,"scope":%q}`,
				1_700_000_000_000_000+int64(rowID)*1000, svc, body, scope)
			if err := batch.AddJSON(doc, 0); err != nil {
				t.Fatal(err)
			}
			rowID++
		}
		if err := pw.WriteBatch(batch); err != nil {
			t.Fatal(err)
		}
		batch.Reset()
	}
	if err := pw.Close(); err != nil {
		t.Fatal(err)
	}
	p, err := part.Open(buf.Bytes())
	if err != nil {
		t.Fatal(err)
	}
	tbl := colstore.NewTable()
	t.Cleanup(tbl.Close)
	if err := tbl.Apply([]*colstore.Handle{colstore.NewHandle(p, nil)}, nil); err != nil {
		t.Fatal(err)
	}
	snap := tbl.Snapshot()
	t.Cleanup(snap.Release)

	scopeID, _ := p.PathID("scope")
	var quietScopeRanges [][2]int
	var sb part.Block
	for blk := 12; blk < numBlocks; blk++ {
		if err := p.OpenBlock(blk, &sb); err != nil {
			t.Fatal(err)
		}
		ref, ok := sb.Column(scopeID, vec.KindString)
		if ok && ref.DataSize() > 0 {
			// Record each quiet block's scope byte span by advising into a local slice.
			var tmp [][2]int
			p.SetReadAhead(func(off, n int) { tmp = append(tmp, [2]int{off, off + n}) })
			p.ForgetReadAhead()
			sb.Ahead([]part.Want{{ID: scopeID, Use: part.UseValues}})
			quietScopeRanges = append(quietScopeRanges, tmp...)
		}
	}

	filter := exec.Or(
		exec.Match(exec.Col("body", exec.KindAny), tokenfilter.Word("error").IgnoreCase()),
		exec.Match(exec.Col("body", exec.KindAny), tokenfilter.Word("failed").IgnoreCase()),
	)
	plan := &exec.Aggregate{
		Input: &exec.Scan{Filter: filter},
		Keys:  []exec.Named{{Name: "scope", Expr: exec.Col("scope", exec.KindAny)}},
		Aggs:  []exec.Agg{{Name: "cnt", Func: exec.Count}},
	}

	p.SetReadAhead(nil)
	wantRes, err := exec.Run(context.Background(), snap, plan, exec.Options{Workers: 1, Forgetful: true})
	if err != nil {
		t.Fatal(err)
	}
	wantRows := namedRows(wantRes)
	slices.Sort(wantRows)

	for _, workers := range []int{1, 2, 4} {
		var spans [][2]int
		var calls atomic.Int64
		p.SetReadAhead(func(off, n int) {
			calls.Add(1)
			if workers == 1 {
				spans = append(spans, [2]int{off, off + n})
			}
		})
		p.ForgetReadAhead()
		gotRes, err := exec.Run(context.Background(), snap, plan, exec.Options{Workers: workers, Forgetful: true})
		if err != nil {
			t.Fatalf("workers=%d Run: %v", workers, err)
		}
		gotRows := namedRows(gotRes)
		slices.Sort(gotRows)
		if !slices.Equal(gotRows, wantRows) {
			t.Fatalf("workers=%d rows mismatch: got %d want %d", workers, len(gotRows), len(wantRows))
		}
		if workers == 1 {
			for _, qr := range quietScopeRanges {
				for _, adv := range spans {
					if adv[0] <= qr[0] && qr[1] <= adv[1] {
						t.Fatalf("quiet 0-match block scope range %v was advised in %v", qr, adv)
					}
				}
			}
			// Hot repeat without ForgetReadAhead must advise zero additional ranges.
			beforeHot := calls.Load()
			hotRes, err := exec.Run(context.Background(), snap, plan, exec.Options{Workers: 1, Forgetful: true})
			if err != nil {
				t.Fatal(err)
			}
			hotRows := namedRows(hotRes)
			slices.Sort(hotRows)
			if !slices.Equal(hotRows, wantRows) {
				t.Fatal("hot repeat rows mismatch")
			}
			if calls.Load() != beforeHot {
				t.Fatalf("hot repeat issued extra readAhead calls: %d -> %d", beforeHot, calls.Load())
			}
		}
	}
}

func TestPrefetchBatchCoalescesIntraBlockGapAndUnlistedIndexedWords(t *testing.T) {
	t.Parallel()
	rng := rand.New(rand.NewPCG(91, 203))
	vocab := make([]string, 900)
	for i := range vocab {
		vocab[i] = fmt.Sprintf("tok%03d_%06x", i, rng.Uint32()&0xffffff)
	}

	const (
		numBlocks = 6
		blockRows = 4096
	)
	var buf bytes.Buffer
	pw := part.NewWriter(&buf, part.Options{})
	batch := shred.NewBatch(shred.Options{TimeField: "ts"})
	rowID := 0
	for blk := range numBlocks {
		hasUnlisted := blk%2 == 0
		for r := range blockRows {
			sev := fmt.Sprintf("SEV_%02d", (r+blk)%16)
			w1 := vocab[(r*7+blk*13)%len(vocab)]
			w2 := vocab[(r*19+blk*5)%len(vocab)]
			body := fmt.Sprintf("normal %s %s", w1, w2)
			if hasUnlisted && (r == 17 || r == 513) {
				body = fmt.Sprintf("unlistedneedle %s %s", w1, w2)
			}
			// Intermediate unused attribute (~48 KiB compressed/packed across 4096 rows)
			// sitting between Body and ScopeName (>32 KiB, <=64 KiB).
			attr := fmt.Sprintf("attr-%08x-%08x", rng.Uint32(), rng.Uint32())
			scope := fmt.Sprintf("scope-mod-%03d", (r*23+blk)%64)
			doc := fmt.Appendf(nil, `{"ts":%d,"SeverityText":%q,"Body":%q,"ResourceAttr":%q,"ScopeName":%q}`,
				1_700_000_000_000_000+int64(rowID)*1000, sev, body, attr, scope)
			if err := batch.AddJSON(doc, 0); err != nil {
				t.Fatal(err)
			}
			rowID++
		}
		if err := pw.WriteBatch(batch); err != nil {
			t.Fatal(err)
		}
		batch.Reset()
	}
	if err := pw.Close(); err != nil {
		t.Fatal(err)
	}
	p, err := part.Open(buf.Bytes())
	if err != nil {
		t.Fatal(err)
	}
	tbl := colstore.NewTable()
	t.Cleanup(tbl.Close)
	if err := tbl.Apply([]*colstore.Handle{colstore.NewHandle(p, nil)}, nil); err != nil {
		t.Fatal(err)
	}
	snap := tbl.Snapshot()
	t.Cleanup(snap.Release)

	filter := exec.Or(
		exec.Match(exec.Col("Body", exec.KindAny), tokenfilter.Word("absentlisted").IgnoreCase()),
		exec.Match(exec.Col("Body", exec.KindAny), tokenfilter.Word("unlistedneedle").IgnoreCase()),
	)
	plan := &exec.Aggregate{
		Input: &exec.Scan{Filter: filter},
		Keys: []exec.Named{
			{Name: "SeverityText", Expr: exec.Col("SeverityText", exec.KindAny)},
			{Name: "ScopeName", Expr: exec.Col("ScopeName", exec.KindAny)},
		},
		Aggs: []exec.Agg{{Name: "cnt", Func: exec.Count}},
	}

	p.SetReadAhead(nil)
	wantRes, err := exec.Run(context.Background(), snap, plan, exec.Options{Workers: 1, Forgetful: true})
	if err != nil {
		t.Fatal(err)
	}
	wantRows := namedRows(wantRes)
	slices.Sort(wantRows)

	var spans [][2]int
	p.SetReadAhead(func(off, n int) {
		spans = append(spans, [2]int{off, off + n})
	})
	p.ForgetReadAhead()
	gotRes, err := exec.Run(context.Background(), snap, plan, exec.Options{Workers: 1, Forgetful: true})
	if err != nil {
		t.Fatal(err)
	}
	gotRows := namedRows(gotRes)
	slices.Sort(gotRows)
	if !slices.Equal(gotRows, wantRows) {
		t.Fatalf("rows mismatch: got %v want %v", gotRows, wantRows)
	}

	sevID, _ := p.PathID("SeverityText")
	scopeID, _ := p.PathID("ScopeName")
	var b part.Block
	for blk := range numBlocks {
		if err := p.OpenBlock(blk, &b); err != nil {
			t.Fatal(err)
		}
		var sevSpan, scopeSpan [][2]int
		p.SetReadAhead(func(off, n int) { sevSpan = append(sevSpan, [2]int{off, off + n}) })
		p.ForgetReadAhead()
		b.Ahead([]part.Want{{ID: sevID, Use: part.UseValues}})
		p.SetReadAhead(func(off, n int) { scopeSpan = append(scopeSpan, [2]int{off, off + n}) })
		p.ForgetReadAhead()
		b.Ahead([]part.Want{{ID: scopeID, Use: part.UseValues}})
		if len(sevSpan) != 1 || len(scopeSpan) != 1 {
			continue
		}
		if blk%2 == 0 {
			// Matching unlisted-word block: SeverityText and ScopeName must be
			// covered by a single coalesced intra-block readAhead span.
			merged := false
			for _, adv := range spans {
				if adv[0] <= sevSpan[0][0] && scopeSpan[0][1] <= adv[1] {
					merged = true

					break
				}
			}
			if !merged {
				t.Fatalf("matching block %d SeverityText %v and ScopeName %v were not coalesced in %v",
					blk, sevSpan[0], scopeSpan[0], spans)
			}
		} else {
			// Skipped odd block: ScopeName must not be bridged across from neighbors.
			for _, adv := range spans {
				if adv[0] <= scopeSpan[0][0] && scopeSpan[0][1] <= adv[1] {
					t.Fatalf("skipped block %d ScopeName %v was advised in %v", blk, scopeSpan[0], adv)
				}
			}
		}
	}
}

func TestIntersectDistinctWithLocalReadAheadAndHalving(t *testing.T) {
	t.Parallel()
	const (
		numBlocks = 20
		blockRows = 1024
	)
	var buf bytes.Buffer
	pw := part.NewWriter(&buf, part.Options{
		SortKey: []string{"ServiceName"},
		Ordered: true,
	})
	batch := shred.NewBatch(shred.Options{TimeField: "ts"})
	wantAll := make(map[string]struct{})
	wantPhrase := make(map[string]struct{})
	paymentTraces := make(map[string]struct{})
	allSideTraces := make(map[string]struct{})
	phraseSideTraces := make(map[string]struct{})

	rowID := 0
	for blk := range numBlocks {
		svc := "frontend"
		if blk >= 12 {
			svc = "payment"
		}
		for r := range blockRows {
			traceID := ""
			if blk != 2 && blk != 14 {
				tid := (blk%6)*900 + r%900
				traceID = fmt.Sprintf("%016x%016x", uint64(tid+1), uint64(tid*7+3))
			}
			body := fmt.Sprintf("info request handled step=%d", r)
			switch {
			case r%19 == 0:
				body = "error failed to place order in checkout"
				if traceID != "" {
					allSideTraces[traceID] = struct{}{}
					phraseSideTraces[traceID] = struct{}{}
				}
			case r%11 == 0:
				body = "warn order validation failed retry"
				if traceID != "" {
					allSideTraces[traceID] = struct{}{}
				}
			}
			if svc == "payment" && traceID != "" {
				paymentTraces[traceID] = struct{}{}
			}
			doc := fmt.Appendf(nil, `{"ts":%d,"ServiceName":%q,"TraceId":%q,"Body":%q}`,
				1_700_000_000_000_000+int64(rowID)*1000, svc, traceID, body)
			if err := batch.AddJSON(doc, 0); err != nil {
				t.Fatal(err)
			}
			rowID++
		}
		if err := pw.WriteBatch(batch); err != nil {
			t.Fatal(err)
		}
		batch.Reset()
	}
	for k := range allSideTraces {
		if _, ok := paymentTraces[k]; ok {
			wantAll[k] = struct{}{}
		}
	}
	for k := range phraseSideTraces {
		if _, ok := paymentTraces[k]; ok {
			wantPhrase[k] = struct{}{}
		}
	}
	if err := pw.Close(); err != nil {
		t.Fatal(err)
	}
	p, err := part.Open(buf.Bytes())
	if err != nil {
		t.Fatal(err)
	}
	var raCalls atomic.Int64
	p.SetReadAhead(func(_, _ int) { raCalls.Add(1) })

	tbl := colstore.NewTable()
	t.Cleanup(tbl.Close)
	if err := tbl.Apply([]*colstore.Handle{colstore.NewHandle(p, nil)}, nil); err != nil {
		t.Fatal(err)
	}
	snap := tbl.Snapshot()
	t.Cleanup(snap.Release)

	planAll := &exec.Project{
		Input: &exec.Scan{
			Filter: exec.And(
				exec.Match(exec.Col("Body", exec.KindAny), tokenfilter.Word("failed").IgnoreCase()),
				exec.Match(exec.Col("Body", exec.KindAny), tokenfilter.Word("order").IgnoreCase()),
			),
		},
		Exprs: []exec.Named{{Name: "TraceId", Expr: exec.Col("TraceId", exec.KindAny)}},
	}
	planPhrase := &exec.Project{
		Input: &exec.Scan{
			Filter: exec.Match(exec.Col("Body", exec.KindAny), tokenfilter.Substring("failed to place order").IgnoreCase()),
		},
		Exprs: []exec.Named{{Name: "TraceId", Expr: exec.Col("TraceId", exec.KindAny)}},
	}
	planPayment := &exec.Project{
		Input: &exec.Scan{
			Filter: exec.Eq(exec.Col("ServiceName", exec.KindAny), exec.Str("payment")),
		},
		Exprs: []exec.Named{{Name: "TraceId", Expr: exec.Col("TraceId", exec.KindAny)}},
	}

	// 1. Both build-side and probe-side keyScanBatch with local read-ahead active.
	p.ForgetReadAhead()
	gotAll, err := exec.IntersectDistinct(
		context.Background(),
		snap, planAll,
		snap, planPayment,
		1_000, 100_000,
		exec.ValueSetOptions{Workers: 4, DropNulls: true, SkipEmpty: true},
	)
	if err != nil {
		t.Fatalf("IntersectDistinct (build filtered): %v", err)
	}
	if gotAll != int64(len(wantAll)) {
		t.Fatalf("IntersectDistinct (build filtered) = %d, want %d", gotAll, len(wantAll))
	}

	// 2. Probe-side postFilter split (tryCollectUnmatchedHexRows) + probeHex16 with local read-ahead active.
	p.ForgetReadAhead()
	gotPhrase, err := exec.IntersectDistinct(
		context.Background(),
		snap, planPhrase,
		snap, planPayment,
		100_000, 1_000,
		exec.ValueSetOptions{Workers: 4, DropNulls: true, SkipEmpty: true},
	)
	if err != nil {
		t.Fatalf("IntersectDistinct (phrase postFilter probe): %v", err)
	}
	if gotPhrase != int64(len(wantPhrase)) {
		t.Fatalf("IntersectDistinct (phrase postFilter probe) = %d, want %d", gotPhrase, len(wantPhrase))
	}
	if raCalls.Load() == 0 {
		t.Fatal("expected local read-ahead callback to fire")
	}

	// 3. Tight memory budget forcing dynamic in-place shard halving across multiple rounds.
	tightBudget := mem.NewBudget(768<<10, nil)
	p.ForgetReadAhead()
	gotTight, err := exec.IntersectDistinct(
		context.Background(),
		snap, planAll,
		snap, planPayment,
		100_000, 1_000,
		exec.ValueSetOptions{Workers: 4, Budget: tightBudget, DropNulls: true, SkipEmpty: true},
	)
	if err != nil {
		t.Fatalf("IntersectDistinct (tight budget): %v", err)
	}
	if gotTight != int64(len(wantAll)) {
		t.Fatalf("IntersectDistinct (tight budget) = %d, want %d", gotTight, len(wantAll))
	}
	if tightBudget.Used() != 0 {
		t.Fatalf("leaked budget bytes = %d", tightBudget.Used())
	}
}

func TestMatchSelectedPagedDictSkipsFullDecodeAndMixedEmptyBatch(t *testing.T) {
	var buf bytes.Buffer
	pw := part.NewWriter(&buf, part.Options{})
	batch := shred.NewBatch(shred.Options{TimeField: "Timestamp"})
	base := int64(1_700_000_000_000_000)

	// Build 4 blocks where block 0 has Const("") TraceId and blocks 1..3 have
	// high-repetition paged Dict+Indexed Body (~256 templates of ~160 bytes)
	// plus Dict TraceId, exercising both mixed constEmpty batchNeedsLocalPrefetch
	// and matchSelected's x.Entries() sparse TextOf fast path.
	rng := rand.New(rand.NewPCG(77, 88))
	templates := make([]string, 1024)
	for i := range templates {
		tail := fmt.Sprintf("%016x %016x %016x %016x%s",
			rng.Uint64(), rng.Uint64(), rng.Uint64(), rng.Uint64(),
			strings.Repeat(" payload_segment_data", 45+(i%19)))
		switch i {
		case 0:
			templates[i] = fmt.Sprintf("checkout failed to place order for item %03d %s", i, tail)
		case 1:
			templates[i] = fmt.Sprintf("checkout order validation failed unable to place lock %03d %s", i, tail)
		default:
			templates[i] = fmt.Sprintf("background service status message %03d %s", i, tail)
		}
	}

	wantMatched := make(map[string]struct{})
	for blk := range 4 {
		svc := "checkout"
		if blk == 3 {
			svc = "payment"
		}
		for r := range 4096 {
			var trace string
			if blk > 0 {
				trace = fmt.Sprintf("%016x%016x", uint64(1), uint64(r/4+1))
			}
			tmplIdx := (r + blk) & 1023
			if blk < 3 && r%64 == 0 {
				tmplIdx = 0
			} else if blk < 3 && r%64 == 1 {
				tmplIdx = 1
			}
			if blk > 0 && blk < 3 && tmplIdx == 0 {
				wantMatched[trace] = struct{}{}
			}
			doc := fmt.Appendf(nil,
				`{"Timestamp":%d,"ServiceName":%q,"TraceId":%q,"Body":%q}`,
				base+int64(blk*4096+r)*1000, svc, trace, templates[tmplIdx])
			if err := batch.AddJSON(doc, 0); err != nil {
				t.Fatal(err)
			}
		}
		if err := pw.WriteBatch(batch); err != nil {
			t.Fatal(err)
		}
		batch.Reset()
	}
	if err := pw.Close(); err != nil {
		t.Fatal(err)
	}
	p, err := part.Open(buf.Bytes())
	if err != nil {
		t.Fatal(err)
	}
	bodyID, ok := p.PathID("Body")
	if !ok {
		t.Fatal("missing Body path")
	}
	var blk1 part.Block
	if err := p.OpenBlock(1, &blk1); err != nil {
		t.Fatal(err)
	}
	if ref, ok := blk1.Column(bodyID, vec.KindString); !ok || !ref.Dict() || !ref.Paged() || !ref.Indexed() {
		t.Fatalf("expected Dict+Paged+Indexed Body on block 1, got ok=%v dict=%v paged=%v indexed=%v",
			ok, ref != nil && ref.Dict(), ref != nil && ref.Paged(), ref != nil && ref.Indexed())
	}
	blk1.Release()
	var raCalls atomic.Int64
	p.SetReadAhead(func(_, _ int) { raCalls.Add(1) })

	tbl := colstore.NewTable()
	t.Cleanup(tbl.Close)
	if err := tbl.Apply([]*colstore.Handle{colstore.NewHandle(p, nil)}, nil); err != nil {
		t.Fatal(err)
	}
	snap := tbl.Snapshot()
	t.Cleanup(snap.Release)

	vs, err := exec.CollectValueSet(
		context.Background(),
		snap,
		&exec.Project{
			Input: &exec.Scan{
				Filter: exec.Eq(exec.Col("ServiceName", exec.KindAny), exec.Str("payment")),
			},
			Exprs: []exec.Named{{Name: "TraceId", Expr: exec.Col("TraceId", exec.KindAny)}},
		},
		exec.ValueSetOptions{Workers: 2, DropNulls: true, SkipEmpty: true},
	)
	if err != nil {
		t.Fatalf("CollectValueSet: %v", err)
	}
	t.Cleanup(vs.Release)

	plan := &exec.Aggregate{
		Input: &exec.Scan{
			Filter: exec.And(
				exec.InSet(exec.Col("TraceId", vec.KindString), vs),
				exec.Match(exec.Col("Body", exec.KindAny), tokenfilter.Substring("failed to place order").IgnoreCase()),
			),
		},
		Aggs: []exec.Agg{{Name: "dc", Func: exec.CountDistinct, Arg: exec.Col("TraceId", exec.KindAny)}},
	}

	p.ForgetReadAhead()
	raCalls.Store(0)
	resFast, err := exec.Run(context.Background(), snap, plan, exec.Options{Workers: 1})
	if err != nil {
		t.Fatalf("exec.Run fast: %v", err)
	}
	resText, err := exec.Run(context.Background(), snap, plan, exec.Options{Workers: 1, ScanText: true})
	if err != nil {
		t.Fatalf("exec.Run ScanText: %v", err)
	}
	gotFast := resFast.Columns[0].Ints()[0]
	gotText := resText.Columns[0].Ints()[0]
	if gotFast != int64(len(wantMatched)) || gotText != gotFast {
		t.Fatalf("dc mismatch: fast=%d scanText=%d want=%d", gotFast, gotText, len(wantMatched))
	}
	if resFast.Stats.TextPagesSkipped == 0 {
		t.Fatalf("expected paged Dict matchSelected to skip non-matching text pages, got TextPagesRead=%d TextPagesSkipped=%d",
			resFast.Stats.TextPagesRead, resFast.Stats.TextPagesSkipped)
	}
	if raCalls.Load() == 0 {
		t.Fatal("expected batch local read-ahead to trigger despite block 0 having empty Const TraceId")
	}
}
