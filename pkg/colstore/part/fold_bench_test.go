package part

import (
	"bytes"
	"math/rand"
	"strings"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/colstore/shred"
)

type foldSink struct{ size, writes int }

func (s *foldSink) Write(p []byte) (int, error) {
	s.size += len(p)
	s.writes++
	return len(p), nil
}

// BenchmarkFoldedTimes writes two interleaved runs with exact, truncated,
// sparse and unrelated timestamps, then merges them into one part.
func BenchmarkFoldedTimes(b *testing.B) {
	const rows = 8192
	opts := Options{Ordered: true, NoWords: []string{"Timestamp", "TimestampTime", "seen", "sparse", "odd"}}
	var first *shred.Batch
	var srcs []*Part
	for seed := range 2 {
		docs := canonicalDocs(rows, rand.New(rand.NewSource(int64(seed))))
		batch := shred.NewBatch(shred.Options{TimeField: "ts"})
		if errs, _ := batch.AddNDJSON([]byte(strings.Join(docs, "\n")+"\n"), 0, shred.Intake{}, nil); len(errs) > 0 {
			b.Fatal(errs[0])
		}
		if seed == 0 {
			first = batch
		}
		var buf bytes.Buffer
		w := NewWriter(&buf, opts)
		if err := w.WriteBatch(batch); err != nil {
			b.Fatal(err)
		}
		if err := w.Close(); err != nil {
			b.Fatal(err)
		}
		p, err := Open(buf.Bytes())
		if err != nil {
			b.Fatal(err)
		}
		srcs = append(srcs, p)
	}
	for _, name := range []string{"write", "merge"} {
		b.Run(name, func(b *testing.B) {
			var sink foldSink
			w := NewWriter(&sink, opts)
			for b.Loop() {
				sink = foldSink{}
				w.Reset(&sink, opts)
				if name == "merge" {
					if err := Merge(w, srcs, rows); err != nil {
						b.Fatal(err)
					}
				} else if err := w.WriteBatch(first); err != nil {
					b.Fatal(err)
				}
				if err := w.Close(); err != nil {
					b.Fatal(err)
				}
			}
			b.ReportMetric(float64(sink.size), "part-B")
			b.ReportMetric(float64(sink.writes), "writes/op")
		})
	}
}
