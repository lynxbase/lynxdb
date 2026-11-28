package wordexp

import (
	"runtime"
	"strings"
	"sync"
	"testing"
)

// A pipe configuration of the benchmarks.
type pipeConfig struct {
	name  string
	opts  IndexOpts
	pages int
	scan  int
}

var pipeConfigs = []pipeConfig{
	{"v2-t16", IndexOpts{T: 16}, 0, ScanHash},
	{"v2-t16-p1024-pf", IndexOpts{T: 16, PageFilters: true}, 1024, ScanHash},
	{"v2-t4-p1024-pf", IndexOpts{T: 4, PageFilters: true}, 1024, ScanHash},
	{"v2-t4-p1024-pf-starts", IndexOpts{T: 4, PageFilters: true}, 1024, ScanStarts},
	{"v2-t4-p2048-pf", IndexOpts{T: 4, PageFilters: true}, 2048, ScanHash},
	{"v2-t2-p1024-pf-bi64", IndexOpts{T: 2, BigramT: 64, PageFilters: true}, 1024, ScanHash},
}

var (
	pipesMu sync.Mutex
	pipes   = map[string]*Pipe{}
	tmplOne sync.Once
	tmpl    *Templates
	countsO sync.Once
	counts  map[string]int
)

func benchPipe(s *Store, c pipeConfig) *Pipe {
	pipesMu.Lock()
	defer pipesMu.Unlock()
	key := c.name
	if i := strings.Index(key, "-starts"); i > 0 {
		key = key[:i]
	}
	if i := strings.Index(key, "-teddy"); i > 0 {
		key = key[:i]
	}
	if p, ok := pipes[key]; ok {
		return p
	}
	p := BuildPipe(s, c.opts, c.pages, runtime.GOMAXPROCS(0))
	pipes[key] = p

	return p
}

func wordCounts(s *Store) map[string]int {
	countsO.Do(func() { counts = WordRows(s, workloadWords) })

	return counts
}

func workers() int { return envInt("WORDEXP_WORKERS", runtime.GOMAXPROCS(0)) }

func only(id string) bool {
	q := envString("WORDEXP_QUERIES")
	if q == "" {
		return true
	}
	for _, x := range strings.Split(q, ",") {
		if x == id {
			return true
		}
	}

	return false
}

func benchRun(b *testing.B, s *Store, blocks []int, want int, counter Counters) {
	b.Helper()
	w := workers()
	b.ResetTimer()
	for b.Loop() {
		if got := Run(s, blocks, w, counter); got != want {
			b.Fatalf("count %d, want %d", got, want)
		}
	}
}

// BenchmarkQuery times every query under every variant, hot: the parts
// are in memory and nothing decoded is kept between queries.
func BenchmarkQuery(b *testing.B) {
	s := testStore(b)
	variants := envString("WORDEXP_VARIANTS")
	want := func(name string) bool {
		if variants == "" {
			return true
		}
		for _, v := range strings.Split(variants, ",") {
			if strings.HasPrefix(name, v) {
				return true
			}
		}

		return false
	}
	for _, q := range Workload {
		if !only(q.ID) {
			continue
		}
		if q.Today != nil {
			p := CompileToday(q.Today)
			steady := MatchingBlocks(s, p)
			if want("v0-first") {
				b.Run("v0-first/"+q.ID, func(b *testing.B) { benchRun(b, s, AllBlocks(s), q.Ref, (&Today{Plan: p}).Counter) })
			}
			if want("v0-steady") {
				b.Run("v0-steady/"+q.ID, func(b *testing.B) {
					benchRun(b, s, steady, q.Ref, (&Today{Plan: p, Steady: steady}).Counter)
				})
			}
			if want("v1b-") && q.Today.Op == OpAnd {
				sv := CompileSelective(q.Today, wordCounts(s))
				b.Run("v1b-first/"+q.ID, func(b *testing.B) { benchRun(b, s, AllBlocks(s), q.Ref, sv.Counter) })
				sv2 := CompileSelective(q.Today, wordCounts(s))
				sv2.Steady = steady
				b.Run("v1b-steady/"+q.ID, func(b *testing.B) { benchRun(b, s, steady, q.Ref, sv2.Counter) })
			}
			if p1, ok := CompileOnePass(nativeOf(q)); ok && want("v1-") {
				b.Run("v1-first/"+q.ID, func(b *testing.B) { benchRun(b, s, AllBlocks(s), q.Ref, (&OnePass{Plan: p1}).Counter) })
				b.Run("v1-steady/"+q.ID, func(b *testing.B) {
					benchRun(b, s, steady, q.Ref, (&OnePass{Plan: p1, Steady: steady}).Counter)
				})
			}
		}
		for _, c := range pipeConfigs {
			if !want(c.name) {
				continue
			}
			p := benchPipe(s, c)
			if pp, ok := p.Compile(nativeOf(q), c.scan); ok {
				b.Run(c.name+"/"+q.ID, func(b *testing.B) { benchRun(b, s, AllBlocks(s), q.Ref, p.Counter(pp, false)) })
			} else if q.Today != nil && c.scan == ScanHash {
				b.Run(c.name+"/"+q.ID, func(b *testing.B) { benchRun(b, s, AllBlocks(s), q.Ref, p.ScanCounter(q.Today)) })
			}
		}
		if want("v3-decided") {
			tmplOne.Do(func() { tmpl = BuildTemplates(s, RuleToken) })
			// The decisions on templates made before, as a cache of them
			// per part and query would keep them.
			p3 := CompileTemplates(nativeOf(q), tmpl)
			for i := range tmpl.Dicts {
				p3.decisions(i)
			}
			b.Run("v3-decided/"+q.ID, func(b *testing.B) { benchRun(b, s, AllBlocks(s), q.Ref, p3.Counter) })
		}
		if want("v3/") || variants == "" {
			tmplOne.Do(func() { tmpl = BuildTemplates(s, RuleToken) })
			b.Run("v3/"+q.ID, func(b *testing.B) {
				b.ResetTimer()
				for b.Loop() {
					// The decisions on templates are made per query.
					p3 := CompileTemplates(nativeOf(q), tmpl)
					if got := Run(s, AllBlocks(s), workers(), p3.Counter); got != q.Ref {
						b.Fatalf("count %d, want %d", got, q.Ref)
					}
				}
			})
		}
	}
}
