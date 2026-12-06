package part_test

import (
	"bytes"
	"fmt"
	"math/rand"
	"strings"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/colstore/part"
	"github.com/lynxbase/lynxdb/pkg/colstore/shred"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

// buildPresenceBenchPart writes one 16,384-row block containing large unpaged
// and paged columns covering dense, inline list, inline holes, inline bitmap
// and shared presence encodings. Uses only exported APIs so the benchmark runs
// unmodified against base commits for benchstat comparison.
func buildPresenceBenchPart(b *testing.B) *part.Part {
	b.Helper()
	const rows = 16384
	r := rand.New(rand.NewSource(99))
	batch := shred.NewBatch(shred.Options{})
	var sb strings.Builder
	for i := range rows {
		sb.Reset()
		// Dense packed 64-byte identifier (~400 KiB unpaged chunk).
		fmt.Fprintf(&sb, `{"dense":"%016x%016x%016x%016x"`, r.Uint64(), r.Uint64(), r.Uint64(), r.Uint64())
		// Inline list (~2% present -> 328 rows, 2*328 < 2048; packed 64B strings).
		if i%50 == 0 {
			fmt.Fprintf(&sb, `,"list":"%016x%016x%016x%016x"`, r.Uint64(), r.Uint64(), r.Uint64(), r.Uint64())
		}
		// Inline holes (~98% present -> 328 holes; packed 64B strings -> ~400 KiB unpaged).
		if i%50 != 1 {
			fmt.Fprintf(&sb, `,"holes":"%016x%016x%016x%016x"`, r.Uint64(), r.Uint64(), r.Uint64(), r.Uint64())
		}
		// Inline bitmap (~33% present; packed 64B strings -> ~150 KiB unpaged).
		if i%3 == 0 {
			fmt.Fprintf(&sb, `,"bits":"%016x%016x%016x%016x"`, r.Uint64(), r.Uint64(), r.Uint64(), r.Uint64())
		}
		// Shared presence (~4.5% present, like Bluesky commit.record.reply.*; packed unpaged).
		if i%22 == 0 {
			fmt.Fprintf(&sb, `,"shared_a":"%016x%016x%016x%016x","shared_b":"%016x%016x%016x%016x"`,
				r.Uint64(), r.Uint64(), r.Uint64(), r.Uint64(),
				r.Uint64(), r.Uint64(), r.Uint64(), r.Uint64())
		}
		// Paged sparse column (~25% present, variable-length text -> flagPaged).
		if i%4 == 0 {
			fmt.Fprintf(&sb, `,"paged":"msg-%d-%016x-%016x-%016x"`, i, r.Uint64(), r.Uint64(), r.Uint64())
		}
		sb.WriteByte('}')
		if err := batch.AddJSON([]byte(sb.String()), int64(1_700_000_000_000_000+int64(i)*1000)); err != nil {
			b.Fatal(err)
		}
	}
	var buf bytes.Buffer
	w := part.NewWriter(&buf, part.Options{})
	if err := w.WriteBatch(batch); err != nil {
		b.Fatal(err)
	}
	if err := w.Close(); err != nil {
		b.Fatal(err)
	}
	p, err := part.Open(buf.Bytes())
	if err != nil {
		b.Fatal(err)
	}

	return p
}

func BenchmarkDecodePresence(b *testing.B) {
	p := buildPresenceBenchPart(b)
	var blk part.Block
	if err := p.OpenBlock(0, &blk); err != nil {
		b.Fatal(err)
	}
	cases := []string{"dense", "list", "holes", "bits", "shared_a", "paged"}
	for _, name := range cases {
		id, ok := p.PathID(name)
		if !ok {
			b.Fatalf("missing path %s", name)
		}
		ref, ok := blk.Column(id, vec.KindString)
		if !ok {
			b.Fatalf("missing column %s", name)
		}
		b.Run(name+"/verify", func(b *testing.B) {
			var col vec.Column
			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				p.Recheck()
				if err := blk.DecodePresence(ref, &col); err != nil {
					b.Fatal(err)
				}
			}
		})
		b.Run(name+"/cached", func(b *testing.B) {
			var col vec.Column
			if err := blk.DecodePresence(ref, &col); err != nil {
				b.Fatal(err)
			}
			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				if err := blk.DecodePresence(ref, &col); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
