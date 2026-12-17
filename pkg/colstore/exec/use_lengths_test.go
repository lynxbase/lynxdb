package exec

import (
	"bytes"
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/colstore"
	"github.com/lynxbase/lynxdb/pkg/colstore/part"
	"github.com/lynxbase/lynxdb/pkg/colstore/shred"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

func TestQueryUseLengths(t *testing.T) {
	t.Parallel()
	q := &query{
		paths:    []string{"len_only", "val_and_len", "pres_only", "word_and_len", "post_len", "post_val"},
		values:   []bool{false, true, false, false, false, true},
		words:    []bool{false, false, false, true, false, false},
		lengths:  []bool{true, true, false, true, true, true},
		filtered: 4,
		agg:      &aggPlan{},
	}
	if use, early := q.use(0, false); use != part.UseLengths || early {
		t.Fatalf("use(len_only, false) = (%d, %v), want (UseLengths, false)", use, early)
	}
	if use, early := q.use(0, true); use != part.UseLengths || early {
		t.Fatalf("use(len_only, true) = (%d, %v), want (UseLengths, false)", use, early)
	}
	if use, early := q.use(1, false); use != part.UseValues || early {
		t.Fatalf("use(val_and_len) = (%d, %v), want (UseValues, false)", use, early)
	}
	if use, early := q.use(2, false); use != part.UsePresence || early {
		t.Fatalf("use(pres_only) = (%d, %v), want (UsePresence, false)", use, early)
	}
	if use, early := q.use(3, false); use != part.UseLists || !early {
		t.Fatalf("use(word_and_len, false) = (%d, %v), want (UseLists, true)", use, early)
	}
	if use, early := q.use(3, true); use != part.UseValues || early {
		t.Fatalf("use(word_and_len, true) = (%d, %v), want (UseValues, false)", use, early)
	}

	w := &worker{
		q: q,
		x: &execution{},
		scratch: &scratch{
			pathID: []uint32{10, 11, 12, 13, 14, 15},
			pathOK: []bool{true, true, true, true, true, true},
		},
	}
	wants := w.wantedAhead(nil)
	got := map[uint32]part.Use{}
	for _, want := range wants {
		got[want.ID] = want.Use
	}
	if got[10] != part.UseLengths || got[11] != part.UseValues || got[12] != part.UsePresence ||
		got[13] != part.UseLists || got[14] != part.UseLengths || got[15] != part.UseValues {
		t.Fatalf("wantedAhead uses=%v", got)
	}
}

func TestCompiledLengthPathsUseLengths(t *testing.T) {
	t.Parallel()
	batch := shred.NewBatch(shred.Options{})
	for i := 0; i < 2048; i++ {
		url := fmt.Sprintf("https://example-%03d.org/path/%06d/%s", i%100, i, strings.Repeat("a", 40+i%40))
		if i%10 == 0 {
			url = ""
		}
		doc := fmt.Sprintf(`{"ts":%d,"CounterID":%d,"URL":%q}`, i+1, i%20, url)
		if err := batch.AddJSON([]byte(doc), int64(i+1)); err != nil {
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

	assertUse := func(t *testing.T, plan Node, want map[string]part.Use) {
		t.Helper()
		q, err := compile(snap, plan)
		if err != nil {
			t.Fatalf("compile: %v", err)
		}
		w := newWorker(&execution{q: q})
		defer w.release()
		for i, name := range q.paths {
			w.pathID[i], w.pathOK[i] = p.PathID(name)
		}
		wants := w.wantedAhead(nil)
		got := map[string]part.Use{}
		for _, want := range wants {
			got[p.Paths()[want.ID]] = want.Use
		}
		for path, exp := range want {
			if got[path] != exp {
				t.Fatalf("path %q: got Use=%d, want %d (all=%v)", path, got[path], exp, got)
			}
		}
	}

	t.Run("Q28 where URL != '' and avg(octet_length(URL)) by CounterID", func(t *testing.T) {
		plan := &Aggregate{
			Input: &Scan{Filter: Ne(Col("URL", KindAny), Str(""))},
			Keys:  []Named{{Name: "CounterID", Expr: Col("CounterID", KindAny)}},
			Aggs: []Agg{
				{Name: "l", Func: Avg, Arg: ByteLength(Col("URL", KindAny))},
				{Name: "c", Func: Count},
			},
		}
		assertUse(t, plan, map[string]part.Use{
			"URL":       part.UseLengths,
			"CounterID": part.UseValues,
		})
	})

	t.Run("adding min(URL) upgrades URL to UseValues", func(t *testing.T) {
		plan := &Aggregate{
			Input: &Scan{Filter: Ne(Col("URL", KindAny), Str(""))},
			Keys:  []Named{{Name: "CounterID", Expr: Col("CounterID", KindAny)}},
			Aggs: []Agg{
				{Name: "l", Func: Avg, Arg: ByteLength(Col("URL", KindAny))},
				{Name: "m", Func: Min, Arg: Col("URL", KindAny)},
			},
		}
		assertUse(t, plan, map[string]part.Use{
			"URL":       part.UseValues,
			"CounterID": part.UseValues,
		})
	})

	t.Run("where URL = '' uses UseLengths", func(t *testing.T) {
		plan := &Aggregate{
			Input: &Scan{Filter: Eq(Col("URL", KindAny), Str(""))},
			Aggs:  []Agg{{Name: "c", Func: Count}},
		}
		assertUse(t, plan, map[string]part.Use{"URL": part.UseLengths})
	})

	t.Run("rune length(URL) uses UseValues", func(t *testing.T) {
		plan := &Aggregate{
			Input: &Scan{},
			Aggs:  []Agg{{Name: "l", Func: Avg, Arg: Length(Col("URL", KindAny))}},
		}
		assertUse(t, plan, map[string]part.Use{"URL": part.UseValues})
	})

	t.Run("regexp_replace on URL upgrades URL to UseValues", func(t *testing.T) {
		spec, err := NewReplaceSpec(`[\x00-\x7F]+`, "", false)
		if err != nil {
			t.Fatal(err)
		}
		plan := &Aggregate{
			Input: &Scan{Filter: Ne(Col("URL", KindAny), Str(""))},
			Keys:  []Named{{Name: "CounterID", Expr: Col("CounterID", KindAny)}},
			Aggs: []Agg{
				{Name: "l", Func: Avg, Arg: ByteLength(RegexpReplace(Col("URL", KindAny), spec))},
				{Name: "c", Func: Count},
			},
		}
		assertUse(t, plan, map[string]part.Use{
			"URL":       part.UseValues,
			"CounterID": part.UseValues,
		})
	})

	t.Run("regexp_extract on URL upgrades URL to UseValues", func(t *testing.T) {
		spec, err := NewRegexSpec(`^https?://([^/]+)/`)
		if err != nil {
			t.Fatal(err)
		}
		plan := &Aggregate{
			Input: &Scan{Filter: Ne(Col("URL", KindAny), Str(""))},
			Keys:  []Named{{Name: "k", Expr: ExtractIR(Col("URL", KindAny), spec, 1)}},
			Aggs:  []Agg{{Name: "c", Func: Count}},
		}
		assertUse(t, plan, map[string]part.Use{"URL": part.UseValues})
	})

	t.Run("octet_length on URL keeps UseLengths alongside regexp_replace on CounterID", func(t *testing.T) {
		spec, err := NewReplaceSpec(`[0-9]+`, "N", false)
		if err != nil {
			t.Fatal(err)
		}
		plan := &Aggregate{
			Input: &Scan{Filter: Ne(Col("URL", KindAny), Str(""))},
			Keys:  []Named{{Name: "k", Expr: RegexpReplace(Col("CounterID", KindAny), spec)}},
			Aggs: []Agg{
				{Name: "l", Func: Avg, Arg: ByteLength(Col("URL", KindAny))},
				{Name: "c", Func: Count},
			},
		}
		assertUse(t, plan, map[string]part.Use{
			"URL":       part.UseLengths,
			"CounterID": part.UseValues,
		})
	})

	t.Run("late-projected URL under sort head keeps UseLengths during scan", func(t *testing.T) {
		plan := &Sort{
			Input: &Project{
				Input: &Scan{Filter: Ne(Col("URL", KindAny), Str(""))},
				Exprs: []Named{
					{Name: "ts", Expr: Time()},
					{Name: "URL", Expr: Col("URL", KindAny)},
					{Name: "l", Expr: ByteLength(Col("URL", KindAny))},
				},
			},
			By:    []Order{{Column: "ts", Desc: true}},
			Limit: 10,
		}
		assertUse(t, plan, map[string]part.Use{
			"URL":         part.UseLengths,
			part.TimePath: part.UseValues,
		})
	})

	t.Run("end-to-end Q28 read-ahead skips compressed URL text pages", func(t *testing.T) {
		var blk part.Block
		if err := p.OpenBlock(0, &blk); err != nil {
			t.Fatal(err)
		}
		urlID, _ := p.PathID("URL")
		urlRef, _ := blk.Column(urlID, vec.KindString)
		if !urlRef.Paged() {
			t.Fatal("expected paged URL column")
		}

		q28 := &Aggregate{
			Input: &Scan{Filter: Ne(Col("URL", KindAny), Str(""))},
			Keys:  []Named{{Name: "CounterID", Expr: Col("CounterID", KindAny)}},
			Aggs: []Agg{
				{Name: "l", Func: Avg, Arg: ByteLength(Col("URL", KindAny))},
				{Name: "c", Func: Count},
			},
		}
		q28WithMin := &Aggregate{
			Input: &Scan{Filter: Ne(Col("URL", KindAny), Str(""))},
			Keys:  []Named{{Name: "CounterID", Expr: Col("CounterID", KindAny)}},
			Aggs: []Agg{
				{Name: "l", Func: Avg, Arg: ByteLength(Col("URL", KindAny))},
				{Name: "m", Func: Min, Arg: Col("URL", KindAny)},
				{Name: "c", Func: Count},
			},
		}

		measureAhead := func(plan Node) int64 {
			var total int64
			p.SetReadAhead(func(_, n int) { total += int64(n) })
			p.ForgetReadAhead()
			if _, err := Run(context.Background(), snap, plan, Options{Workers: 1}); err != nil {
				t.Fatalf("Run: %v", err)
			}
			p.SetReadAhead(nil)

			return total
		}
		lenAhead := measureAhead(q28)
		valAhead := measureAhead(q28WithMin)
		// Skipping URL text pages must cut read-ahead by at least half of URL's chunk size.
		if valAhead-lenAhead < int64(urlRef.DataSize()/2) {
			t.Fatalf("Q28 readAhead=%d B, with min(URL)=%d B, url chunk=%d B: expected text pages to be skipped",
				lenAhead, valAhead, urlRef.DataSize())
		}
	})
}
