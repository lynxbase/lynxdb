package exec_test

import (
	"context"
	"fmt"
	"math/rand"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lynxbase/lynxdb/pkg/colstore/exec"
	"github.com/lynxbase/lynxdb/pkg/colstore/part"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

// Whole rows are read with the fields of their block asked for together,
// in one request for each run of nearby chunks rather than one or two for
// each field.
func TestWholeRowsAskForTheirFieldsTogether(t *testing.T) {
	t.Parallel()
	r := rand.New(rand.NewSource(41))
	docs := make([][]byte, 8192)
	for i := range docs {
		docs[i] = diffDoc(r, i, len(docs))
	}
	snap := diffStore(t, docs, nil, "asasasc", false, 4096)
	var asked atomic.Int64
	for _, h := range snap.Parts() {
		h.Part.SetReadAhead(func(_, _ int) { asked.Add(1) })
		h.Part.ForgetReadAhead()
	}
	asked.Store(0)
	plan, err := pplPlan(`source=x | where kind = 'k1' | sort - _time | head 20`, time.Time{})
	if err != nil {
		t.Fatal(err)
	}
	res, err := exec.Run(context.Background(), snap, plan, exec.Options{Workers: 1, Forgetful: true})
	if err != nil {
		t.Fatal(err)
	}
	if res.Rows != 20 || res.Stats.Blocks != 1 {
		t.Fatalf("%d rows from %d blocks, want 20 rows of the newest block", res.Rows, res.Stats.Blocks)
	}
	// One request for the filter column, one for the deferred sort column,
	// and coalesced requests for the remaining fields in rest.
	if n := asked.Load(); 2*(n-1) >= int64(len(res.Columns)) {
		t.Errorf("%d requests for the rows of one block of %d fields", n, len(res.Columns))
	}
}

// A scan that takes the first rows as they come opens blocks in waves that
// grow with the blocks it opened, not with those that the tokens ruled out:
// when only the last blocks hold the word, it opens no more of them than
// the rows ask for.
func TestFirstRowsGrowWavesByOpenedBlocks(t *testing.T) {
	t.Parallel()
	docs := make([][]byte, 16384)
	for i := range docs {
		word := "plain"
		if i >= 8192 {
			word = "zebra"
		}
		docs[i] = fmt.Appendf(nil, `{"ts":%d,"msg":"%s line %d"}`, 1_700_000_000_000_000+int64(i)*1000, word, i)
	}
	snap := diffStore(t, docs, nil, "asasasc", false, 1024)
	plan, err := pplPlan(`source=x | where match(msg, 'zebra') | head 10 | fields msg`, time.Time{})
	if err != nil {
		t.Fatal(err)
	}
	res, err := exec.Run(context.Background(), snap, plan, exec.Options{Workers: 8, Forgetful: true})
	if err != nil {
		t.Fatal(err)
	}
	if res.Rows != 10 || res.Stats.Blocks > 2 {
		t.Errorf("%d rows from %d blocks opened, %d ruled out by tokens; want 10 rows from one or two", res.Rows, res.Stats.Blocks, res.Stats.SkippedByToken)
	}
}

// Row plans defer projected-column read-ahead until a block passes directory
// statistics and filter evaluation, never advise late-projected (opPlace)
// columns during block scanning, and still coalesce projected columns together
// once a block matches.
func TestRowPlansDeferReadAhead(t *testing.T) {
	t.Parallel()
	t.Run("coalesces projected columns on matching blocks without open filter", func(t *testing.T) {
		r := rand.New(rand.NewSource(43))
		docs := make([][]byte, 8192)
		for i := range docs {
			docs[i] = diffDoc(r, i, len(docs))
		}
		snap := diffStore(t, docs, nil, "asasasc", false, 4096)
		var asked atomic.Int64
		for _, h := range snap.Parts() {
			h.Part.SetReadAhead(func(_, _ int) { asked.Add(1) })
			h.Part.ForgetReadAhead()
		}
		first := snap.Parts()[0].Part
		var b part.Block
		if err := first.OpenBlock(0, &b); err != nil {
			t.Fatal(err)
		}
		var wants []part.Want
		for _, path := range []string{"kind", "msg", "user", "tmpl"} {
			id, ok := first.PathID(path)
			if !ok {
				t.Fatalf("no path %s", path)
			}
			wants = append(wants, part.Want{ID: id})
		}
		opened := asked.Load()
		b.Ahead(wants)
		least := asked.Load() - opened
		first.ForgetReadAhead()
		asked.Store(0)
		plan, err := pplPlan(`source=x | head 20 | fields kind, msg, user, tmpl`, time.Time{})
		if err != nil {
			t.Fatal(err)
		}
		res, err := exec.Run(context.Background(), snap, plan, exec.Options{Workers: 1, Forgetful: true})
		if err != nil {
			t.Fatal(err)
		}
		if res.Rows != 20 || res.Stats.Blocks != 1 {
			t.Fatalf("%d rows from %d blocks, want 20 rows of one block", res.Rows, res.Stats.Blocks)
		}
		if n := asked.Load(); n != least {
			t.Errorf("%d requests for the rows of one block, whose columns take %d", n, least)
		}
	})

	rng := rand.New(rand.NewSource(83))
	const alpha = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789"
	buf := make([]byte, 256)
	docs := make([][]byte, 4096)
	for i := range docs {
		ts := 1_700_000_000_000_000 + int64(i)*1000
		for j := range buf {
			buf[j] = alpha[rng.Intn(len(alpha))]
		}
		svc, tag, sev, coll := "frontend", "ok", 9+i%8, "post"
		if i%2 == 1 {
			svc, tag = "backend", "miss"
		}
		if i%4 == 0 {
			coll = "like"
		}
		docs[i] = fmt.Appendf(nil,
			`{"ts":%d,"svc":%q,"tag":%q,"sev":%d,"coll":%q,"did":"did:%06d","rkey":"rk-%06d","body":"%s","nested":{"a":"a-%d","b":%d}}`,
			ts, svc, tag, sev, coll, i%64, i, buf, i%16, i)
	}
	tbl := buildTable(t, docs, "ts", layout{name: "ordered", blockRows: 256, parts: 1, sortKey: []string{"svc"}})
	snap := tbl.Snapshot()
	defer snap.Release()
	p := snap.Parts()[0].Part

	bodyID, ok := p.PathID("body")
	if !ok {
		t.Fatal("missing body path")
	}
	var totalBodyBytes int64
	var blk part.Block
	for bi := 0; bi < p.NumBlocks(); bi++ {
		if err := p.OpenBlock(bi, &blk); err != nil {
			t.Fatal(err)
		}
		if ref, has := blk.Column(bodyID, vec.KindString); has {
			totalBodyBytes += int64(ref.Size())
		}
	}
	if totalBodyBytes < 512<<10 {
		t.Fatalf("total body bytes = %d, want >= 512 KiB", totalBodyBytes)
	}

	measure := func(t *testing.T, ppl string) (int64, *exec.Result) {
		t.Helper()
		var advised atomic.Int64
		p.SetReadAhead(func(_, n int) { advised.Add(int64(n)) })
		p.ForgetReadAhead()
		advised.Store(0)
		plan, err := pplPlan(ppl, time.Time{})
		if err != nil {
			t.Fatal(err)
		}
		res, err := exec.Run(context.Background(), snap, plan, exec.Options{Workers: 2, Forgetful: true})
		if err != nil {
			t.Fatal(err)
		}
		return advised.Load(), res
	}

	t.Run("stats-settled reject advises zero value bytes", func(t *testing.T) {
		bytes, res := measure(t, `source=x | where sev >= 21 AND svc = 'frontend' | head 100 | fields _time, svc, sev, body`)
		if res.Rows != 0 || res.Stats.SkippedByStats == 0 {
			t.Fatalf("got rows=%d skipped_by_stats=%d, want 0 rows and >0 stats skips", res.Rows, res.Stats.SkippedByStats)
		}
		if bytes != 0 {
			t.Errorf("advised %d bytes on stats-settled reject, want 0", bytes)
		}
	})

	t.Run("token-settled reject advises zero value bytes", func(t *testing.T) {
		bytes, res := measure(t, `source=x | where svc = 'no-such-service' | head 100 | fields _time, svc, sev, body`)
		if res.Rows != 0 {
			t.Fatalf("got %d rows, want 0", res.Rows)
		}
		if bytes != 0 {
			t.Errorf("advised %d bytes on token/key-settled reject, want 0", bytes)
		}
	})

	t.Run("evalBlock zero-match skips projected body read-ahead", func(t *testing.T) {
		bytes, res := measure(t, `source=x | where svc = 'frontend' AND tag = 'miss' | head 100 | fields _time, svc, tag, body`)
		if res.Rows != 0 {
			t.Fatalf("got %d rows, want 0", res.Rows)
		}
		if bytes >= totalBodyBytes/8 {
			t.Errorf("advised %d bytes when evalBlock matched 0 rows (total body %d)", bytes, totalBodyBytes)
		}
	})

	t.Run("sorted top-N skips opPlace body read-ahead during scan", func(t *testing.T) {
		bytes, res := measure(t, `source=x | where coll = 'post' | sort - rkey | head 10 | fields _time, did, rkey, body`)
		if res.Rows != 10 {
			t.Fatalf("got %d rows, want 10", res.Rows)
		}
		// Only the final 10 winners materialize body in finishRows; scan must never advise body across all 16 blocks.
		if bytes >= totalBodyBytes/2 {
			t.Errorf("advised %d bytes on sorted top-N with late body projection (total body %d)", bytes, totalBodyBytes)
		}
	})

	t.Run("stats-settled all coalesces filter and projected columns", func(t *testing.T) {
		var asked atomic.Int64
		p.SetReadAhead(func(_, _ int) { asked.Add(1) })
		p.ForgetReadAhead()
		if err := p.OpenBlock(0, &blk); err != nil {
			t.Fatal(err)
		}
		var wants []part.Want
		for _, name := range []string{part.TimePath, "svc", "sev", "body"} {
			id, ok := p.PathID(name)
			if !ok {
				t.Fatalf("missing %s", name)
			}
			wants = append(wants, part.Want{ID: id})
		}
		asked.Store(0)
		blk.Ahead(wants)
		least := asked.Load()
		p.ForgetReadAhead()
		asked.Store(0)

		plan, err := pplPlan(`source=x | where sev >= 1 | head 10 | fields _time, svc, sev, body`, time.Time{})
		if err != nil {
			t.Fatal(err)
		}
		res, err := exec.Run(context.Background(), snap, plan, exec.Options{Workers: 1, Forgetful: true})
		if err != nil {
			t.Fatal(err)
		}
		if res.Rows != 10 || res.Stats.Blocks != 1 {
			t.Fatalf("rows=%d blocks=%d, want 10 rows from 1 block", res.Rows, res.Stats.Blocks)
		}
		if n := asked.Load(); n != least {
			t.Errorf("%d requests for stats-settled-all block, want %d", n, least)
		}
	})
}

func TestRowReadAheadCorrectness(t *testing.T) {
	t.Parallel()
	rng := rand.New(rand.NewSource(97))
	docs := make([][]byte, 2048)
	for i := range docs {
		ts := 1_700_000_000_000_000 + int64(i)*1000
		svc := []string{"frontend", "backend", "auth", "billing"}[i%4]
		sev := 5 + (i % 16) // range [5, 20], except a few rows at 21
		if i%500 == 17 {
			sev = 21
		}
		tag := "ok"
		if i%3 == 0 {
			tag = "warn"
		}
		body := fmt.Sprintf("request %d service %s status ok", i, svc)
		if i%11 == 0 {
			body = fmt.Sprintf("error timeout on %s id %d", svc, i)
		}
		switch {
		case i%13 == 0:
			docs[i] = fmt.Appendf(nil,
				`{"ts":%d,"svc":%q,"sev":%d,"tag":%q,"rkey":"rk-%05d-%04d","trace":"tr-%03d","nested":"scalar-%d"}`,
				ts, svc, sev, tag, rng.Intn(10000), i, i%50, i)
		case i%7 == 0:
			docs[i] = fmt.Appendf(nil,
				`{"ts":%d,"svc":%q,"sev":%d,"tag":%q,"rkey":"rk-%05d-%04d","trace":"tr-%03d","body":%q}`,
				ts, svc, sev, tag, rng.Intn(10000), i, i%50, body)
		default:
			docs[i] = fmt.Appendf(nil,
				`{"ts":%d,"svc":%q,"sev":%d,"tag":%q,"rkey":"rk-%05d-%04d","trace":"tr-%03d","body":%q,"nested":{"a":"a-%d","b":%d}}`,
				ts, svc, sev, tag, rng.Intn(10000), i, i%50, body, i%20, i)
		}
	}

	layouts := []layout{
		{name: "unordered", blockRows: 128, parts: 2},
		{name: "ordered", blockRows: 128, parts: 2, sortKey: []string{"svc", "tag"}},
	}
	queries := []struct {
		name string
		ppl  string
		ord  bool
	}{
		{"head_fields", `source=x | where sev >= 15 | head 25 | fields _time, svc, sev, body`, false},
		{"head_rest", `source=x | where svc = 'frontend' | head 25`, false},
		{"sort_head_fields", `source=x | where svc = 'frontend' | sort - rkey | head 25 | fields _time, svc, rkey, body`, true},
		{"sort_head_rest", `source=x | where svc = 'frontend' | sort - _time | head 25`, true},
		{"sort_head_projected_and_sorted", `source=x | where sev >= 10 | sort - sev, - _time | head 25 | fields _time, svc, sev, body`, true},
		{"sort_head_word_filter_late_proj", `source=x | where match(body, 'error') | sort - _time | head 25 | fields _time, svc, body`, true},
		{"sort_head_presence_filter_late_proj", `source=x | where isnotnull(body) | sort - _time | head 25 | fields _time, svc, body`, true},
		{"dedup_head_fields", `source=x | where sev >= 10 | sort - _time | dedup 1 trace | head 15 | fields _time, svc, trace, body`, true},
		{"dedup_head_rest", `source=x | where sev >= 10 | sort - _time | dedup 1 trace | head 15`, true},
		{"nested_object_sort_head", `source=x | where svc = 'frontend' | sort - _time | head 25 | fields _time, nested`, true},
		{"nested_object_head", `source=x | where svc = 'frontend' | head 25 | fields _time, nested`, false},
		{"nested_object_presence_sort_head", `source=x | where isnotnull(nested) | sort - _time | head 25 | fields _time, nested`, true},
		{"eval_reads_projected_col", `source=x | where svc = 'frontend' | eval sev2 = sev + 10 | sort - _time | head 25 | fields _time, sev, sev2, body`, true},
		{"eval_match_reads_projected_col", `source=x | where svc = 'frontend' | eval is_err = match(body, 'error') | sort - _time | head 25 | fields _time, body, is_err`, true},
		{"eval_presence_reads_projected_col", `source=x | where svc = 'frontend' | eval has_body = isnotnull(body) | sort - _time | head 25 | fields _time, body, has_body`, true},
		{"stats_settled_none", `source=x | where sev >= 99 AND svc = 'frontend' | head 100 | fields _time, svc, sev, body`, false},
		{"stats_settled_sparse_hit", `source=x | where sev >= 21 AND svc = 'frontend' | sort - _time | head 100 | fields _time, svc, sev, body`, true},
		{"stats_settled_all", `source=x | where sev >= 1 | sort - _time | head 25 | fields _time, svc, sev, body`, true},
		{"token_settled_none", `source=x | where svc = 'nonexistent' | head 100 | fields _time, svc, sev, body`, false},
		{"evalblock_settled_none", `source=x | where svc = 'frontend' AND tag = 'never' | head 100 | fields _time, svc, tag, body`, false},
	}

	for _, l := range layouts {
		t.Run(l.name, func(t *testing.T) {
			tbl := buildTable(t, docs, "ts", l)
			snap := tbl.Snapshot()
			defer snap.Release()
			rows := snapshotRefRows(t, snap)
			for _, qc := range queries {
				t.Run(qc.name, func(t *testing.T) {
					plan, err := pplPlan(qc.ppl, time.Time{})
					if err != nil {
						t.Fatalf("pplPlan: %v", err)
					}
					for _, workers := range []int{1, 4} {
						if srt, ok := plan.(*exec.Sort); ok && srt.Limit > 0 && len(srt.By) == 0 {
							unlimited := *srt
							unlimited.Limit = 0
							wantRows, names := refRun(rows, &unlimited)
							pool := make(map[string]int, len(wantRows))
							for _, row := range wantRows {
								pool[renderRow(row)]++
							}
							wantN := min(srt.Limit, len(wantRows))
							for _, scanText := range []bool{true, false} {
								res, err := exec.Run(context.Background(), snap, plan, exec.Options{Workers: workers, ScanText: scanText})
								if err != nil {
									t.Fatalf("run (workers=%d scanText=%v): %v", workers, scanText, err)
								}
								if len(res.Columns) != len(names) {
									t.Fatalf("got %d columns, want %d", len(res.Columns), len(names))
								}
								for i, name := range names {
									if res.Columns[i].Name != name {
										t.Fatalf("column %d is %q, want %q", i, res.Columns[i].Name, name)
									}
								}
								got := resultRows(res)
								if len(got) != wantN {
									t.Fatalf("got %d rows, want %d", len(got), wantN)
								}
								seen := make(map[string]int, len(got))
								for _, row := range got {
									seen[row]++
									if seen[row] > pool[row] {
										t.Fatalf("unexpected row (workers=%d scanText=%v): %s", workers, scanText, row)
									}
								}
							}
							continue
						}
						check(t, snap, rows, plan, qc.ord, workers)
					}
				})
			}
		})
	}
}

// Whole rows on a wide block skip value read-ahead for sparse fields absent
// from the picked rows, advising only their presence bytes.
func TestWholeRowsSkipUnheldSparseValues(t *testing.T) {
	t.Parallel()
	const rows = 4096
	docs := make([][]byte, rows)
	r := rand.New(rand.NewSource(71))
	for i := range docs {
		if i < 10 {
			docs[i] = fmt.Appendf(nil, `{"ts":%d,"k":"hit","keep":"row-%d"}`, 1_700_000_000_000_000+int64(i)*1000, i)
			continue
		}
		if i%3 == 0 {
			// Large inline sparse field and large shared sparse fields, all absent in the "hit" rows.
			docs[i] = fmt.Appendf(nil,
				`{"ts":%d,"k":"miss","shared_a":"%016x%016x%016x%016x","shared_b":"%016x%016x%016x%016x"}`,
				1_700_000_000_000_000+int64(i)*1000,
				r.Uint64(), r.Uint64(), r.Uint64(), r.Uint64(),
				r.Uint64(), r.Uint64(), r.Uint64(), r.Uint64())
		} else if i%2 == 1 {
			docs[i] = fmt.Appendf(nil,
				`{"ts":%d,"k":"miss","inline_big":"%016x%016x%016x%016x"}`,
				1_700_000_000_000_000+int64(i)*1000,
				r.Uint64(), r.Uint64(), r.Uint64(), r.Uint64())
		} else {
			docs[i] = fmt.Appendf(nil, `{"ts":%d,"k":"miss"}`, 1_700_000_000_000_000+int64(i)*1000)
		}
	}
	snap := diffStore(t, docs, nil, "a", false, rows)
	var advisedBytes atomic.Int64
	for _, h := range snap.Parts() {
		h.Part.SetReadAhead(func(_, n int) { advisedBytes.Add(int64(n)) })
		h.Part.ForgetReadAhead()
	}
	advisedBytes.Store(0)

	// Measure total size of the three unheld sparse value chunks.
	var unheldBytes int64
	for _, h := range snap.Parts() {
		var b part.Block
		if err := h.Part.OpenBlock(0, &b); err != nil {
			t.Fatal(err)
		}
		for _, name := range []string{"shared_a", "shared_b", "inline_big"} {
			id, ok := h.Part.PathID(name)
			if !ok {
				t.Fatalf("missing %s", name)
			}
			for _, ref := range b.Path(id) {
				unheldBytes += int64(ref.Size())
			}
		}
	}
	if unheldBytes < 64<<10 {
		t.Fatalf("unheld sparse chunks are only %d bytes, want >= 64 KiB", unheldBytes)
	}

	plan, err := pplPlan(`source=x | where k = 'hit' | head 5`, time.Time{})
	if err != nil {
		t.Fatal(err)
	}
	res, err := exec.Run(context.Background(), snap, plan, exec.Options{Workers: 1, Forgetful: true})
	if err != nil {
		t.Fatal(err)
	}
	if res.Rows != 5 {
		t.Fatalf("got %d rows, want 5", res.Rows)
	}
	if got := advisedBytes.Load(); got >= unheldBytes/2 {
		t.Errorf("advised %d bytes for 5 rows whose unheld sparse chunks total %d bytes", got, unheldBytes)
	}
}
