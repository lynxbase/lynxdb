package exec_test

import (
	"bytes"
	"context"
	"fmt"
	"math/rand"
	"path/filepath"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/lynxbase/lynxdb/pkg/colstore"
	"github.com/lynxbase/lynxdb/pkg/colstore/exec"
	"github.com/lynxbase/lynxdb/pkg/colstore/part"
	"github.com/lynxbase/lynxdb/pkg/colstore/tokenfilter"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

// buildWordRowsPostStore writes rows synthetic Bluesky posts spread across a
// single day, keyed by did so every block spans the full day and holds > 256 KiB
// of commit.record.text (matching the newest-first search shape of #215).
func buildWordRowsPostStore(tb testing.TB, dir string, rows, blockRows int, noWordIndex, compact bool) *colstore.Store {
	tb.Helper()
	s, err := colstore.OpenStore(dir, colstore.StoreOptions{
		SortKey:       []string{"did"},
		TimeFields:    []string{"time_us"},
		BlockRows:     blockRows,
		Partition:     24 * time.Hour,
		FlushLevel:    part.LevelFastest,
		FlushInterval: -1,
		MergeFanIn:    -1,
		Part:          part.Options{NoWordIndex: noWordIndex},
	})
	if err != nil {
		tb.Fatal(err)
	}
	rng := rand.New(rand.NewSource(215))
	base := int64(1_700_000_000_000_000)
	step := int64(24*time.Hour/time.Microsecond) / int64(max(rows, 1))
	const chunk = 20_000
	var buf bytes.Buffer
	buf.Grow(chunk * 200)
	for baseRow := 0; baseRow < rows; baseRow += chunk {
		buf.Reset()
		end := min(baseRow+chunk, rows)
		for row := baseRow; row < end; row++ {
			did := rng.Intn(4096)
			fmt.Fprintf(&buf, `{"time_us":%d,"did":"did:plc:%06x","kind":"commit","commit":{"record":{"text":"post %d`,
				base+int64(row)*step, did, row)
			for range 12 + rng.Intn(8) {
				fmt.Fprintf(&buf, " w%d", rng.Intn(10000))
			}
			// ~1/37 of posts hold "love" (inside the [1/256, 1/16] sampling window).
			if row%37 == 5 {
				buf.WriteString(" love")
			}
			if row%43 == 7 {
				buf.WriteString(" morning")
			}
			buf.WriteString("\"}}}\n")
		}
		if _, err := s.Append(buf.Bytes()); err != nil {
			tb.Fatal(err)
		}
	}
	if err := s.Sync(); err != nil {
		tb.Fatal(err)
	}
	if compact {
		if err := s.Compact(); err != nil {
			tb.Fatal(err)
		}
	}

	return s
}

func TestNewestFirstWordSearchUsesWordRows(t *testing.T) {
	t.Parallel()
	const rows, blockRows = 240_000, 8192
	if raceDetector {
		t.Skip("multi-block 256 KiB text fixture runs outside -race")
	}

	modes := []struct {
		name           string
		noWordIndex    bool
		compact        bool
		wantCompatRows bool
		wantWordRows   bool
	}{
		{
			name:           "freshly_flushed",
			noWordIndex:    false,
			compact:        false,
			wantCompatRows: true,
			wantWordRows:   true,
		},
		{
			name:           "compacted_no_word_index",
			noWordIndex:    true,
			compact:        true,
			wantCompatRows: true,
			wantWordRows:   true,
		},
		{
			name:           "compacted_with_word_index",
			noWordIndex:    false,
			compact:        true,
			wantCompatRows: false,
			wantWordRows:   false,
		},
	}

	plan, err := pplPlan(`source=bluesky | where match(commit.record.text, 'love') | sort - _time | head 5`, time.Time{})
	if err != nil {
		t.Fatal(err)
	}

	for _, m := range modes {
		t.Run(m.name, func(t *testing.T) {
			t.Parallel()
			s := buildWordRowsPostStore(t, filepath.Join(t.TempDir(), m.name), rows, blockRows, m.noWordIndex, m.compact)
			defer s.Close()
			snap := s.Table().Snapshot()
			defer snap.Release()

			hasCompat := false
			var totalTextBytes int64
			for _, h := range snap.Parts() {
				if h.Part.CompatFlags()&part.CompatWordRows != 0 {
					hasCompat = true
				}
				var u part.Usage
				if err := h.Part.AddUsage(&u, nil); err != nil {
					t.Fatal(err)
				}
				if col := u.Columns[part.ColumnKey{Path: "commit.record.text", Kind: vec.KindString}]; col != nil {
					totalTextBytes += col.ChunkBytes
				}
			}
			if hasCompat != m.wantCompatRows {
				t.Fatalf("CompatWordRows present = %t, want %t", hasCompat, m.wantCompatRows)
			}

			// Reference answer scanning raw text.
			refRes, err := exec.Run(context.Background(), snap, plan, exec.Options{Workers: 1, ScanText: true})
			if err != nil {
				t.Fatal(err)
			}
			want := resultRows(refRes)
			if len(want) != 5 {
				t.Fatalf("expected 5 matching rows, got %d", len(want))
			}

			var mu sync.Mutex
			var readAheadBytes int64
			for _, h := range snap.Parts() {
				h.Part.SetReadAhead(func(_, n int) {
					mu.Lock()
					readAheadBytes += int64(n)
					mu.Unlock()
				})
				h.Part.ForgetReadAhead()
			}

			gotRes, err := exec.Run(context.Background(), snap, plan, exec.Options{Workers: 1, Forgetful: true})
			if err != nil {
				t.Fatal(err)
			}
			got := resultRows(gotRes)
			if !slices.Equal(got, want) {
				t.Fatalf("result mismatch:\ngot:  %v\nwant: %v", got, want)
			}
			if m.wantWordRows {
				var wordRowBlocks int64
				var blk part.Block
				for _, h := range snap.Parts() {
					id, ok := h.Part.PathID("commit.record.text")
					if !ok {
						continue
					}
					for bi := range h.Part.NumBlocks() {
						if err := h.Part.OpenBlock(bi, &blk); err != nil {
							t.Fatal(err)
						}
						if ref, ok := blk.Column(id, vec.KindString); ok && ref.HasWordRows() {
							wordRowBlocks++
						}
					}
				}
				if gotRes.Stats.Blocks < 10 || wordRowBlocks < 15 {
					t.Fatalf("expected >= 10 opened blocks and >= 15 word-row blocks, got blocks=%d wordRowBlocks=%d",
						gotRes.Stats.Blocks, wordRowBlocks)
				}
				settled := gotRes.Stats.Blocks - gotRes.Stats.WordsByText
				if settled*3 < wordRowBlocks {
					t.Fatalf("expected word rows to settle a substantial share of blocks without decoding text: blocks=%d wordRowBlocks=%d wordsByText=%d",
						gotRes.Stats.Blocks, wordRowBlocks, gotRes.Stats.WordsByText)
				}
				// Early read-ahead must ask only for word rows (and surviving pages),
				// well below the full text bytes of the store.
				if totalTextBytes > 0 && readAheadBytes*3 >= totalTextBytes*2 {
					t.Fatalf("read-ahead %d KiB is not well below full text %d KiB",
						readAheadBytes>>10, totalTextBytes>>10)
				}
				// Multi-worker agreement and AND query agreement.
				parRes, err := exec.Run(context.Background(), snap, plan, exec.Options{Workers: 4, Forgetful: true})
				if err != nil {
					t.Fatal(err)
				}
				if !slices.Equal(resultRows(parRes), want) {
					t.Fatalf("parallel result mismatch")
				}
				andPlan, err := pplPlan(`source=bluesky | where kind = 'commit' and match(commit.record.text, 'love') | sort - _time | head 5`, time.Time{})
				if err != nil {
					t.Fatal(err)
				}
				andRes, err := exec.Run(context.Background(), snap, andPlan, exec.Options{Workers: 1, Forgetful: true})
				if err != nil {
					t.Fatal(err)
				}
				if !slices.Equal(resultRows(andRes), want) {
					t.Fatalf("AND result mismatch")
				}
			}
			t.Logf("%s: blocks=%d wordsByText=%d wordsByList=%d pagesRead=%d pagesSkipped=%d readAhead=%d KiB (fullText=%d KiB)",
				m.name, gotRes.Stats.Blocks, gotRes.Stats.WordsByText, gotRes.Stats.WordsByList,
				gotRes.Stats.TextPagesRead, gotRes.Stats.TextPagesSkipped, readAheadBytes>>10, totalTextBytes>>10)
		})
	}
}

func BenchmarkNewestFirstWordRows(b *testing.B) {
	const rows, blockRows = 240_000, 8192
	plan, err := pplPlan(`source=bluesky | where match(commit.record.text, 'love') | sort - _time | head 10`, time.Time{})
	if err != nil {
		b.Fatal(err)
	}
	for _, tc := range []struct {
		name        string
		noWordIndex bool
		compact     bool
	}{
		{"flushed", false, false},
		{"no_word_index", true, true},
	} {
		b.Run(tc.name, func(b *testing.B) {
			s := buildWordRowsPostStore(b, filepath.Join(b.TempDir(), tc.name), rows, blockRows, tc.noWordIndex, tc.compact)
			defer s.Close()
			snap := s.Table().Snapshot()
			defer snap.Release()

			var mu sync.Mutex
			var totalAhead int64
			for _, h := range snap.Parts() {
				h.Part.SetReadAhead(func(_, n int) {
					mu.Lock()
					totalAhead += int64(n)
					mu.Unlock()
				})
			}

			for _, h := range snap.Parts() {
				h.Part.ForgetReadAhead()
			}
			totalAhead = 0
			cold, err := exec.Run(context.Background(), snap, plan, exec.Options{Workers: 1, Forgetful: true})
			if err != nil || cold.Rows != 10 {
				b.Fatalf("cold run: rows=%d err=%v", cold.Rows, err)
			}
			coldAhead := totalAhead

			var blocks, byText, pagesRead, pagesSkipped int64
			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				res, err := exec.Run(context.Background(), snap, plan, exec.Options{Workers: 1, Forgetful: true})
				if err != nil || res.Rows != 10 {
					b.Fatalf("run: rows=%d err=%v", res.Rows, err)
				}
				blocks += res.Stats.Blocks
				byText += res.Stats.WordsByText
				pagesRead += res.Stats.TextPagesRead
				pagesSkipped += res.Stats.TextPagesSkipped
			}
			b.StopTimer()
			b.ReportMetric(float64(blocks)/float64(b.N), "blocks/op")
			b.ReportMetric(float64(byText)/float64(b.N), "words-by-text/op")
			b.ReportMetric(float64(pagesRead)/float64(b.N), "pages-read/op")
			b.ReportMetric(float64(pagesSkipped)/float64(b.N), "pages-skipped/op")
			b.ReportMetric(float64(coldAhead)/1024, "cold-ahead-KiB")
		})
	}
}

func TestCountWordSearchUsesWordRowsAndAvoidsFullReadAhead(t *testing.T) {
	t.Parallel()
	const blocksCount, blockRows = 4, 16384
	s, err := colstore.OpenStore(filepath.Join(t.TempDir(), "tier0_count"), colstore.StoreOptions{
		SortKey:       []string{"ServiceName"},
		BlockRows:     blockRows,
		BufferBytes:   64 << 10,
		FlushInterval: -1,
		MergeFanIn:    -1,
		Part:          part.Options{NoWordIndex: true},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	vocab := []string{"alpha", "beta", "gamma", "delta", "epsilon", "zeta", "eta", "theta", "iota", "kappa",
		"lambda", "mu", "nu", "xi", "omicron", "pi", "rho", "sigma", "tau", "upsilon"}
	rng := rand.New(rand.NewSource(2028))
	ts := int64(1_700_000_000_000_000_000)

	err = s.Load(context.Background(), 0, 0, func(l *colstore.Loader) error {
		for bi := range blocksCount {
			b := l.Batch()
			nbytes := 0
			for i := range blockRows {
				svc := fmt.Sprintf("svc-%02d", bi)
				var doc string
				if i%31 == 0 {
					doc = fmt.Sprintf(`{"ts":%d,"ServiceName":%q}`, ts, svc)
				} else {
					extra := ""
					// ~0.174% (~29 rows/block), clustered in first page so remaining pages can be skipped.
					if i < 2000 && i%68 == 0 {
						extra = " payment"
					}
					if i >= 14000 && i%73 == 0 {
						extra += " timeout"
					}
					body := fmt.Sprintf("service request handler %s %s status completed%s req=%016x trace=%016x",
						vocab[i%len(vocab)], vocab[(i/7)%len(vocab)], extra, rng.Uint64(), rng.Uint64())
					doc = fmt.Sprintf(`{"ts":%d,"ServiceName":%q,"Body":%q}`, ts, svc, body)
				}
				if err := b.AddJSON([]byte(doc), ts); err != nil {
					return err
				}
				ts += 1_000_000
				nbytes += len(doc) + 1
			}
			b.Bytes = nbytes
			if err := l.Put(b); err != nil {
				return err
			}
		}

		return nil
	})
	if err != nil {
		t.Fatal(err)
	}

	snap, err := s.ReadSnapshot(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer snap.Release()

	var totalTextBytes int64
	for _, h := range snap.Parts() {
		p, lease, err := snap.PinPart(context.Background(), h)
		if err != nil {
			t.Fatal(err)
		}
		var u part.Usage
		if err := p.AddUsage(&u, nil); err != nil {
			lease.Release()
			t.Fatal(err)
		}
		if col := u.Columns[part.ColumnKey{Path: "Body", Kind: vec.KindString}]; col != nil {
			totalTextBytes += col.ChunkBytes
		}
		lease.Release()
	}

	mWord := func(w string) *exec.Expr { return exec.Match(anyOf("Body"), tokenfilter.Word(w).IgnoreCase()) }
	countOf := func(f *exec.Expr) exec.Node {
		return &exec.Aggregate{
			Input: &exec.Scan{Filter: f},
			Aggs:  []exec.Agg{{Name: "n", Func: exec.Count}},
		}
	}
	groupedCountOf := func(f *exec.Expr) exec.Node {
		return &exec.Aggregate{
			Input: &exec.Scan{Filter: f},
			Keys:  []exec.Named{{Name: "svc", Expr: anyOf("ServiceName")}},
			Aggs:  []exec.Agg{{Name: "n", Func: exec.Count}},
		}
	}

	cases := []struct {
		name           string
		plan           exec.Node
		checkColdAhead bool
	}{
		{"count_payment", countOf(mWord("payment")), true},
		{"count_not_payment", countOf(exec.Not(mWord("payment"))), false},
		{"count_payment_or_timeout", countOf(exec.Or(mWord("payment"), mWord("timeout"))), false},
		{"count_payment_and_timeout", countOf(exec.And(mWord("payment"), mWord("timeout"))), false},
		{"grouped_count_payment", groupedCountOf(mWord("payment")), true},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var mu sync.Mutex
			var readAheadBytes int64
			for _, h := range snap.Parts() {
				p, lease, err := snap.PinPart(context.Background(), h)
				if err != nil {
					t.Fatal(err)
				}
				p.SetReadAhead(func(_, n int) {
					mu.Lock()
					readAheadBytes += int64(n)
					mu.Unlock()
				})
				p.ForgetReadAhead()
				lease.Release()
			}

			st := agreeCompare(t, snap, tc.plan, false, tc.name)
			if tc.checkColdAhead {
				readAheadBytes = 0
				for _, h := range snap.Parts() {
					p, lease, err := snap.PinPart(context.Background(), h)
					if err != nil {
						t.Fatal(err)
					}
					p.ForgetReadAhead()
					lease.Release()
				}
				coldRes, err := exec.Run(context.Background(), snap, tc.plan, exec.Options{Workers: 1, Forgetful: true})
				if err != nil {
					t.Fatal(err)
				}
				st = coldRes.Stats
				if st.TextPagesSkipped == 0 {
					t.Errorf("%s: expected TextPagesSkipped > 0, got stats=%+v", tc.name, st)
				}
				if totalTextBytes > 0 && readAheadBytes*2 >= totalTextBytes {
					t.Errorf("%s: cold read-ahead %d KiB was not well below full text %d KiB",
						tc.name, readAheadBytes>>10, totalTextBytes>>10)
				}
				t.Logf("%s: pagesRead=%d pagesSkipped=%d readAhead=%d KiB (fullText=%d KiB)",
					tc.name, st.TextPagesRead, st.TextPagesSkipped, readAheadBytes>>10, totalTextBytes>>10)
			}
		})
	}
}
