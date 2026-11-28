package wordexp

import (
	"fmt"
	"os"
	"runtime"
	"strconv"
	"testing"
	"time"
)

func envInt(name string, def int) int {
	if v, err := strconv.Atoi(os.Getenv(name)); err == nil {
		return v
	}

	return def
}

func nativeOf(q Query) *Q {
	if q.Native != nil {
		return q.Native
	}

	return q.Today
}

func TestPipeline(t *testing.T) {
	s := testStore(t)
	o := IndexOpts{T: envInt("WORDEXP_T", 16), BigramT: envInt("WORDEXP_BIGRAM_T", 0), PageFilters: envInt("WORDEXP_PAGE_FILTERS", 0) == 1}
	pages := envInt("WORDEXP_PAGES", 0)
	start := time.Now()
	p := BuildPipe(s, o, pages, runtime.GOMAXPROCS(0))
	dir, lists := p.IndexBytes()
	t.Logf("T %d bigrams %d pages %d page filters %v: built in %v; index %d B (dir %d, lists %d) = %.2f%%; pages %d B; page filters %d B; build %.0f ns/row, pages %.0f ns/row",
		o.T, o.BigramT, pages, o.PageFilters, time.Since(start), dir+lists, dir, lists, 100*float64(dir+lists)/float64(s.PartBytes), p.PageBytes(), p.FilterBytes(),
		float64(p.BuildNanos)/float64(s.Rows), float64(p.PageNanos)/float64(s.Rows))
	for _, q := range Workload {
		for _, scan := range []int{ScanHash, ScanStarts} {
			pp, ok := p.Compile(nativeOf(q), scan)
			if !ok {
				continue
			}
			p.Stats = PipeStats{}
			start := time.Now()
			got := Run(s, AllBlocks(s), runtime.GOMAXPROCS(0), p.Counter(pp, true))
			st := &p.Stats
			t.Logf("%s %-16s scan %d count %8d ref %8d %v: blocks %d skipped %d exact %d checked %d values %d pages %d decoded %d",
				q.ID, q.Class, scan, got, q.Ref, time.Since(start), st.Blocks.Load(), st.Skipped.Load(), st.Exact.Load(),
				st.Checked.Load(), st.Values.Load(), st.Pages.Load(), st.Decoded.Load())
			if got != q.Ref {
				t.Errorf("%s scan %d: count %d, want %d", q.ID, scan, got, q.Ref)
			}
		}
	}
	_ = fmt.Sprint
}

func TestTemplatesCount(t *testing.T) {
	s := testStore(t)
	tm := BuildTemplates(s, RuleToken)
	codes, hist, dicts, n := tm.Sizes()
	t.Logf("%d templates; codes %d hist %d dicts+runs %d = %.2f%%", n, codes, hist, dicts, 100*float64(codes+hist+dicts)/float64(s.PartBytes))
	for _, q := range Workload {
		p := CompileTemplates(nativeOf(q), tm)
		maybe := p.MaybeRows(s)
		start := time.Now()
		got := Run(s, AllBlocks(s), runtime.GOMAXPROCS(0), p.Counter)
		t.Logf("%s %-16s count %8d ref %8d maybe rows %8d %v", q.ID, q.Class, got, q.Ref, maybe, time.Since(start))
		if got != q.Ref {
			t.Errorf("%s: count %d, want %d", q.ID, got, q.Ref)
		}
	}
}

func envString(name string) string { return os.Getenv(name) }
