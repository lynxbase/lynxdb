package part

import (
	"bytes"
	"math/rand/v2"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/colstore/shred"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

// Each span has a common prefix and a distinct turn. Use a fixed alphabet
// and seed so both codecs see the same compressible, non-constant text.
func spanBatch(rows, shared, delta int) *shred.Batch {
	rng := rand.New(rand.NewPCG(42, 1))
	fill := func(b []byte) {
		for i := range b {
			b[i] = 'a' + byte(rng.Uint32N(26))
		}
	}
	buf := make([]byte, shared+delta)
	fill(buf[:shared])
	b := shred.NewBatch(shred.Options{})
	f := b.FieldOfString("prompt")
	times := make([]int64, rows)
	for i := range rows {
		b.NextRow()
		fill(buf[shared:])
		b.PutString(f, i, buf)
		times[i] = int64(i + 1)
	}
	b.AppendRows(times, len(buf)*rows)
	return b
}

func spanPart(t testing.TB, batch *shred.Batch, opts Options) *Part {
	t.Helper()
	var out bytes.Buffer
	w := NewWriter(&out, opts)
	if err := w.WriteBatch(batch); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	p, err := Open(out.Bytes())
	if err != nil {
		t.Fatal(err)
	}
	return p
}

func compactSpans(t testing.TB, p *Part, opts Options) *Part {
	t.Helper()
	var out bytes.Buffer
	w := NewWriter(&out, opts)
	if err := Merge(w, []*Part{p}, 1024); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	q, err := Open(out.Bytes())
	if err != nil {
		t.Fatal(err)
	}
	return q
}

func BenchmarkZstdDict(b *testing.B) {
	const rows = 1024
	batch := spanBatch(rows, 30<<10, 4<<10)
	opts := Options{Ordered: true, NoTokenFilter: true, BlobTier: true, ZstdDict: true}
	src := spanPart(b, batch, opts)
	defer src.Close()
	b.Run("L0", func(b *testing.B) {
		b.SetBytes(int64(batch.Bytes))
		for b.Loop() {
			p := spanPart(b, batch, opts)
			p.Close()
		}
	})
	opts.Level = LevelCompact
	p := compactSpans(b, src, opts)
	defer p.Close()
	for _, tc := range []struct {
		name  string
		input *Part
	}{{"Compact", src}, {"Recompact", p}} {
		b.Run(tc.name, func(b *testing.B) {
			b.SetBytes(int64(batch.Bytes))
			for b.Loop() {
				q := compactSpans(b, tc.input, opts)
				q.Close()
			}
			_, cold, _ := p.ColdBlobRange()
			b.ReportMetric(float64(cold), "cold-B")
			b.ReportMetric(float64(p.totalSize), "part-B")
		})
	}
	b.Run("Read", func(b *testing.B) {
		var blk Block
		defer blk.Release()
		if err := p.OpenBlock(0, &blk); err != nil {
			b.Fatal(err)
		}
		id, _ := p.PathID("prompt")
		ref, _ := blk.Column(id, vec.KindString)
		var dst vec.Column
		var row [1]uint32
		b.SetBytes(34 << 10)
		for b.Loop() {
			row[0] = (row[0] + 37) % rows
			if err := blk.ReadBlobRows(ref, row[:], &dst); err != nil {
				b.Fatal(err)
			}
		}
	})
}
