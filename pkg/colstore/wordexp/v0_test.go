package wordexp

import (
	"runtime"
	"testing"
	"time"
)

func TestToday(t *testing.T) {
	s := testStore(t)
	for _, q := range Workload {
		if q.Today == nil {
			continue
		}
		p := CompileToday(q.Today)
		filtered := FilteredBlocks(s, p)
		steady := MatchingBlocks(s, p)
		start := time.Now()
		got := Run(s, AllBlocks(s), runtime.GOMAXPROCS(0), (&Today{Plan: p}).Counter)
		first := time.Since(start)
		start = time.Now()
		again := Run(s, steady, runtime.GOMAXPROCS(0), (&Today{Plan: p, Steady: steady}).Counter)
		hot := time.Since(start)
		t.Logf("%s %-16s count %8d ref %8d filtered %3d matching %3d first %v steady %v", q.ID, q.Class, got, q.Ref, len(filtered), len(steady), first, hot)
		if got != q.Ref || again != q.Ref {
			t.Errorf("%s: count %d, %d, want %d", q.ID, got, again, q.Ref)
		}
	}
}

func TestOnePass(t *testing.T) {
	s := testStore(t)
	for _, q := range Workload {
		f := q.Native
		if f == nil {
			f = q.Today
		}
		p, ok := CompileOnePass(f)
		if !ok {
			continue
		}
		start := time.Now()
		got := Run(s, AllBlocks(s), runtime.GOMAXPROCS(0), (&OnePass{Plan: p}).Counter)
		t.Logf("%s %-16s count %8d ref %8d first %v", q.ID, q.Class, got, q.Ref, time.Since(start))
		if got != q.Ref {
			t.Errorf("%s: count %d, want %d", q.ID, got, q.Ref)
		}
	}
}
