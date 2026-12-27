package exec_test

import (
	"context"
	"fmt"
	"path/filepath"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/colstore"
	"github.com/lynxbase/lynxdb/pkg/colstore/exec"
	"github.com/lynxbase/lynxdb/pkg/colstore/part"
	"github.com/lynxbase/lynxdb/pkg/colstore/tokenfilter"
)

func buildUnindexedDictStore(t testing.TB, blocks, blockRows int) *colstore.Store {
	t.Helper()
	s, err := colstore.OpenStore(filepath.Join(t.TempDir(), "store"), colstore.StoreOptions{
		BlockRows:     blockRows,
		BufferBytes:   64 << 20,
		FlushInterval: -1,
		Part:          part.Options{NoWordIndex: true},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })

	templates := []string{
		"order service charge completed ok",
		"order service charging card now",
		"billing worker connection refused upstream",
		"cache hit for user session",
		"health check steady ok",
	}
	err = s.Load(context.Background(), 0, 0, func(l *colstore.Loader) error {
		ts := int64(1_700_000_000_000_000_000)
		for bi := range blocks {
			b := l.Batch()
			nbytes := 0
			for i := range blockRows {
				svc := fmt.Sprintf("svc-%d", i%5)
				var doc string
				switch {
				case bi == 0:
					// All rows match "steady"
					doc = fmt.Sprintf(`{"ts":%d,"ServiceName":%q,"Body":"health check steady ok %d"}`, ts, svc, i%64)
				case bi == 1 && i%11 == 0:
					// Sparse null Body rows
					doc = fmt.Sprintf(`{"ts":%d,"ServiceName":%q}`, ts, svc)
				default:
					doc = fmt.Sprintf(`{"ts":%d,"ServiceName":%q,"Body":"%s %d"}`, ts, svc, templates[(bi+i)%len(templates)], i%64)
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

	return s
}

func TestUnindexedDictMatchGroupByParity(t *testing.T) {
	t.Parallel()
	s := buildUnindexedDictStore(t, 4, 2048)
	snap, err := s.ReadSnapshot(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer snap.Release()

	mustRe := func(expr string) tokenfilter.Pattern {
		p, err := tokenfilter.TokenRegexp(expr)
		if err != nil {
			t.Fatal(err)
		}

		return p.IgnoreCase()
	}
	mustGlob := func(expr string) tokenfilter.Pattern {
		p, err := tokenfilter.Glob(expr)
		if err != nil {
			t.Fatal(err)
		}

		return p.IgnoreCase()
	}
	for _, tc := range []struct {
		name string
		pat  tokenfilter.Pattern
	}{
		{"regexp_charg", mustRe("charg.*")},
		{"regexp_absent", mustRe("zxyw.*")},
		{"regexp_all_block0", mustRe("stead.*")},
		{"glob_suffix", mustGlob("*tion")},
		{"glob_substring", mustGlob("*nnec*")},
		{"fuzzy_connection", tokenfilter.Fuzzy("conection", 1, 0, true).IgnoreCase()},
	} {
		t.Run(tc.name, func(t *testing.T) {
			plan := &exec.Aggregate{
				Input: &exec.Scan{Filter: exec.Match(anyOf("Body"), tc.pat)},
				Keys:  keys("ServiceName"),
				Aggs:  []exec.Agg{{Name: "n", Func: exec.Count}},
			}
			agreeCompare(t, snap, plan, false, tc.name)
		})
	}
}

func BenchmarkUnindexedDictMatch(b *testing.B) {
	s := buildUnindexedDictStore(b, 16, 16384)
	snap, err := s.ReadSnapshot(context.Background())
	if err != nil {
		b.Fatal(err)
	}
	defer snap.Release()

	// Pattern whose token filter cannot prune (short 2-char regexp) so every
	// unindexed encDict block tests its dictionary entries; 0 entries match so
	// evalMatchDict skips decoding 16384 Codes8/Codes16 per block.
	reMiss, err := tokenfilter.TokenRegexp("q.z")
	if err != nil {
		b.Fatal(err)
	}
	reMiss = reMiss.IgnoreCase()
	reHit, err := tokenfilter.TokenRegexp("ch.rg.*")
	if err != nil {
		b.Fatal(err)
	}
	reHit = reHit.IgnoreCase()

	for _, tc := range []struct {
		name string
		pat  tokenfilter.Pattern
	}{
		{"ZeroHit_GroupBy", reMiss},
		{"PartialHit_GroupBy", reHit},
	} {
		plan := &exec.Aggregate{
			Input: &exec.Scan{Filter: exec.Match(anyOf("Body"), tc.pat)},
			Keys:  keys("ServiceName"),
			Aggs:  []exec.Agg{{Name: "n", Func: exec.Count}},
		}
		b.Run(tc.name, func(b *testing.B) {
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				if _, err := exec.Run(context.Background(), snap, plan, exec.Options{Workers: 4, Forgetful: true}); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
