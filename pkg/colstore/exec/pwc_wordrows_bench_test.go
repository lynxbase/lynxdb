package exec_test

import (
	"context"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/colstore"
	"github.com/lynxbase/lynxdb/pkg/colstore/exec"
	"github.com/lynxbase/lynxdb/pkg/colstore/part"
	"github.com/lynxbase/lynxdb/pkg/colstore/tokenfilter"
)

func partDirBytes(tb testing.TB, dir string) int64 {
	tb.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		tb.Fatal(err)
	}
	var total int64
	for _, de := range entries {
		if strings.HasSuffix(de.Name(), ".part") {
			info, err := de.Info()
			if err != nil {
				tb.Fatal(err)
			}
			total += info.Size()
		}
	}

	return total
}

func buildQ08BenchStore(tb testing.TB) *colstore.Store {
	tb.Helper()
	const (
		partsCount    = 12
		blocksPerPart = 32
		blockRows     = 2048
	)
	s, err := colstore.OpenStore(filepath.Join(tb.TempDir(), "q08"), colstore.StoreOptions{
		BlockRows:     blockRows,
		BufferBytes:   64 << 10,
		MergeFanIn:    64,
		FlushInterval: -1,
		SortKey:       []string{"ServiceName"},
		Part:          part.Options{Ordered: true},
	})
	if err != nil {
		tb.Fatal(err)
	}
	tb.Cleanup(func() { _ = s.Close() })

	q08Words := []string{"error", "failed", "timeout", "exception", "denied", "refused", "invalid", "unavailable"}
	rng := rand.New(rand.NewSource(8080))
	ts := int64(1_700_000_000_000_000_000)
	pads := []string{"", " ok", " handled request", " upstream worker latency check"}

	for pi := range partsCount {
		svc := fmt.Sprintf("svc-%02d", pi)
		err := s.Load(context.Background(), 0, 0, func(l *colstore.Loader) error {
			for bi := range blocksPerPart {
				b := l.Batch()
				nbytes := 0
				for i := range blockRows {
					var sb strings.Builder
					sb.WriteString("http request processed status nominal worker")
					switch {
					case pi < 6:
						// 0 of 8 q08 tokens in parts 0..5.
					case pi < 9:
						// Exactly 1 of 8 q08 tokens in parts 6..8.
						if (bi+i)%31 == 0 {
							sb.WriteByte(' ')
							sb.WriteString(q08Words[pi-6])
						}
					default:
						// Exactly 2 of 8 q08 tokens in parts 9..11 (sparse across blocks).
						wA := q08Words[(pi-9)*2]
						wB := q08Words[(pi-9)*2+1]
						if bi%4 == 0 && i%29 == 0 {
							sb.WriteByte(' ')
							sb.WriteString(wA)
						}
						if bi%6 == 0 && i%37 == 0 {
							sb.WriteByte(' ')
							sb.WriteString(wB)
						}
					}
					fmt.Fprintf(&sb, "%s trace=%016x span=%016x", pads[i%len(pads)], rng.Uint64(), rng.Uint64())
					doc := fmt.Sprintf(`{"ts":%d,"ServiceName":%q,"Body":%q}`, ts, svc, sb.String())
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
			tb.Fatal(err)
		}
	}

	return s
}

func buildQ02MergedStore(tb testing.TB) (*colstore.Store, int64) {
	tb.Helper()
	const (
		srcParts        = 4
		blocksPerSrc    = 12
		mergedBlockRows = 2048
	)
	mDir := filepath.Join(tb.TempDir(), "merged")
	ms, err := colstore.OpenStore(mDir, colstore.StoreOptions{
		BlockRows:     mergedBlockRows,
		BufferBytes:   64 << 10,
		MergeFanIn:    64,
		FlushInterval: -1,
		SortKey:       []string{"ServiceName"},
		Part:          part.Options{Ordered: true},
	})
	if err != nil {
		tb.Fatal(err)
	}
	tb.Cleanup(func() { _ = ms.Close() })

	rng := rand.New(rand.NewSource(2020))
	ts := int64(1_700_000_000_000_000_000)
	pads := []string{"", " ok", " handled request", " upstream worker latency check"}

	for pi := range srcParts {
		err := ms.Load(context.Background(), 0, 0, func(l *colstore.Loader) error {
			for bi := range blocksPerSrc {
				rows := mergedBlockRows
				if pi == srcParts-1 && bi == blocksPerSrc-1 {
					rows = 64
				}
				b := l.Batch()
				nbytes := 0
				for i := range rows {
					var svc, body string
					switch {
					case pi == 0 && bi == 0:
						svc = "svc-00-dict"
						body = fmt.Sprintf("healthcheck probe template %d status ok", i%10)
					case pi == 0 && bi == 1:
						svc = "svc-01-const"
						body = "heartbeat steady ok"
					case pi == srcParts-1 && bi == blocksPerSrc-1:
						svc = "svc-99-tail"
						if i == 10 {
							body = fmt.Sprintf("tail request payment accepted %016x", rng.Uint64())
						} else {
							body = fmt.Sprintf("tail request finished %016x", rng.Uint64())
						}
					default:
						svc = fmt.Sprintf("svc-%02d", pi*20+bi+2)
						extra := ""
						if (pi*blocksPerSrc*mergedBlockRows+bi*mergedBlockRows+i)%575 == 0 {
							extra = " payment"
						}
						body = fmt.Sprintf("checkout handler order gateway alpha beta gamma%s req=%016x trace=%016x%s",
							extra, rng.Uint64(), rng.Uint64(), pads[i%len(pads)])
					}
					doc := fmt.Sprintf(`{"ts":%d,"ServiceName":%q,"Body":%q}`, ts, svc, body)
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
			tb.Fatal(err)
		}
	}
	if err := ms.Compact(); err != nil {
		tb.Fatal(err)
	}

	return ms, partDirBytes(tb, mDir)
}

func buildQ02Tier0Store(tb testing.TB, clustered bool) (*colstore.Store, int64) {
	tb.Helper()
	const (
		tier0Blocks = 8
		tier0Rows   = 16384
	)
	t0Dir := filepath.Join(tb.TempDir(), "tier0")
	t0s, err := colstore.OpenStore(t0Dir, colstore.StoreOptions{
		BlockRows:     tier0Rows,
		BufferBytes:   64 << 10,
		MergeFanIn:    64,
		FlushInterval: -1,
		SortKey:       []string{"ServiceName"},
		Part:          part.Options{Ordered: true, NoWordIndex: true},
	})
	if err != nil {
		tb.Fatal(err)
	}
	tb.Cleanup(func() { _ = t0s.Close() })

	vocab := []string{"alpha", "beta", "gamma", "delta", "epsilon", "zeta", "eta", "theta", "iota", "kappa",
		"lambda", "mu", "nu", "xi", "omicron", "pi", "rho", "sigma", "tau", "upsilon"}
	rng := rand.New(rand.NewSource(2025))
	ts := int64(1_700_000_000_000_000_000)

	err = t0s.Load(context.Background(), 0, 0, func(l *colstore.Loader) error {
		for bi := range tier0Blocks {
			b := l.Batch()
			nbytes := 0
			for i := range tier0Rows {
				rowIdx := bi*tier0Rows + i
				svc := fmt.Sprintf("svc-%02d", bi)
				extra := ""
				if clustered {
					// ~0.174% (~29 rows/block), clustered in first 2,000 rows.
					if i < 2000 && i%68 == 0 {
						extra = " payment"
					}
				} else if rowIdx%575 == 0 {
					extra = " payment"
				}
				body := fmt.Sprintf("service request handler %s %s status completed%s req=%016x trace=%016x",
					vocab[rowIdx%len(vocab)], vocab[(rowIdx/7)%len(vocab)], extra, rng.Uint64(), rng.Uint64())
				doc := fmt.Sprintf(`{"ts":%d,"ServiceName":%q,"Body":%q}`, ts, svc, body)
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
		tb.Fatal(err)
	}

	return t0s, partDirBytes(tb, t0Dir)
}

func BenchmarkQ08_Or8PartPruningAndNarrowing(b *testing.B) {
	s := buildQ08BenchStore(b)
	snap, err := s.ReadSnapshot(context.Background())
	if err != nil {
		b.Fatal(err)
	}
	defer snap.Release()

	mWord := func(w string) *exec.Expr { return exec.Match(anyOf("Body"), tokenfilter.Word(w).IgnoreCase()) }
	plan := &exec.Aggregate{
		Input: &exec.Scan{
			Filter: exec.Or(
				mWord("error"), mWord("failed"), mWord("timeout"), mWord("exception"),
				mWord("denied"), mWord("refused"), mWord("invalid"), mWord("unavailable"),
			),
		},
		Aggs: []exec.Agg{{Name: "n", Func: exec.Count}},
	}

	var last exec.Stats
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		res, err := exec.Run(context.Background(), snap, plan, exec.Options{Workers: 4, Forgetful: true})
		if err != nil {
			b.Fatal(err)
		}
		last = res.Stats
	}
	b.ReportMetric(float64(last.Blocks), "blks-open")
	b.ReportMetric(float64(last.CountedByIndex), "idx-blks")
	b.ReportMetric(float64(last.SkippedByToken), "tok-skip")
}

func BenchmarkQ02_PaymentMergedAndTier0(b *testing.B) {
	plan := &exec.Aggregate{
		Input: &exec.Scan{
			Filter: exec.Match(anyOf("Body"), tokenfilter.Word("payment").IgnoreCase()),
		},
		Aggs: []exec.Agg{{Name: "n", Func: exec.Count}},
	}

	b.Run("Merged", func(b *testing.B) {
		ms, mergedBytes := buildQ02MergedStore(b)
		snap, err := ms.ReadSnapshot(context.Background())
		if err != nil {
			b.Fatal(err)
		}
		defer snap.Release()

		hasPWC := 0.0
		for _, h := range snap.Parts() {
			if h.HasPartWordCounts() {
				hasPWC = 1.0
			}
		}

		var last exec.Stats
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			res, err := exec.Run(context.Background(), snap, plan, exec.Options{Workers: 4, Forgetful: true})
			if err != nil {
				b.Fatal(err)
			}
			last = res.Stats
		}
		b.ReportMetric(float64(mergedBytes), "part-bytes")
		b.ReportMetric(hasPWC, "has-pwc")
		b.ReportMetric(float64(last.Blocks), "blks-open")
		b.ReportMetric(float64(last.CountedByIndex), "idx-blks")
	})

	b.Run("Tier0_Clustered_Warm", func(b *testing.B) {
		t0s, t0Bytes := buildQ02Tier0Store(b, true)
		snap, err := t0s.ReadSnapshot(context.Background())
		if err != nil {
			b.Fatal(err)
		}
		defer snap.Release()

		var last exec.Stats
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			res, err := exec.Run(context.Background(), snap, plan, exec.Options{Workers: 4, Forgetful: true})
			if err != nil {
				b.Fatal(err)
			}
			last = res.Stats
		}
		b.ReportMetric(float64(t0Bytes), "part-bytes")
		b.ReportMetric(float64(last.TextPagesRead), "pages-read")
		b.ReportMetric(float64(last.TextPagesSkipped), "pages-skip")
	})

	b.Run("Tier0_Clustered_ColdAdvised", func(b *testing.B) {
		t0s, t0Bytes := buildQ02Tier0Store(b, true)
		snap, err := t0s.ReadSnapshot(context.Background())
		if err != nil {
			b.Fatal(err)
		}
		defer snap.Release()

		p, lease, err := snap.PinPart(context.Background(), snap.Parts()[0])
		if err != nil {
			b.Fatal(err)
		}
		defer lease.Release()

		var advisedBytes int64
		p.SetReadAhead(func(_, n int) { advisedBytes += int64(n) })

		var last exec.Stats
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			advisedBytes = 0
			p.ForgetReadAhead()
			res, err := exec.Run(context.Background(), snap, plan, exec.Options{Workers: 1, Forgetful: true})
			if err != nil {
				b.Fatal(err)
			}
			last = res.Stats
		}
		b.ReportMetric(float64(t0Bytes), "part-bytes")
		b.ReportMetric(float64(advisedBytes), "advised-bytes")
		b.ReportMetric(float64(last.TextPagesRead), "pages-read")
		b.ReportMetric(float64(last.TextPagesSkipped), "pages-skip")
	})

	b.Run("Tier0_Uniform_Warm", func(b *testing.B) {
		t0s, t0Bytes := buildQ02Tier0Store(b, false)
		snap, err := t0s.ReadSnapshot(context.Background())
		if err != nil {
			b.Fatal(err)
		}
		defer snap.Release()

		var last exec.Stats
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			res, err := exec.Run(context.Background(), snap, plan, exec.Options{Workers: 4, Forgetful: true})
			if err != nil {
				b.Fatal(err)
			}
			last = res.Stats
		}
		b.ReportMetric(float64(t0Bytes), "part-bytes")
		b.ReportMetric(float64(last.TextPagesRead), "pages-read")
		b.ReportMetric(float64(last.TextPagesSkipped), "pages-skip")
	})
}
