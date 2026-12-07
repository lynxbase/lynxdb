package part_test

import (
	"bytes"
	"fmt"
	"strings"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/colstore/part"
	"github.com/lynxbase/lynxdb/pkg/colstore/shred"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

func buildLengthsBenchPart(b *testing.B) *part.Part {
	b.Helper()
	const rows = 16384
	dictURLs := make([]string, 4000)
	for i := range dictURLs {
		h1 := uint64(i+1) * 0x9e3779b97f4a7c15
		h2 := uint64(i+1) * 0xbf58476d1ce4e5b9
		if i%5 == 0 {
			dictURLs[i] = fmt.Sprintf("https://news-%03d.example.org/日本語/%08x/%08x?ref=%08x&tag=%s", i%500, h1>>32, h2>>32, h1&0xffffffff, strings.Repeat("a", 8+i%25))
		} else {
			dictURLs[i] = fmt.Sprintf("https://shop-%03d.example.com/c/%08x/item/%08x?utm=%08x&p=%s", i%500, h1>>32, h2>>32, h2&0xffffffff, strings.Repeat("b", 6+i%25))
		}
	}
	uniformDict := make([]string, 512)
	for i := range uniformDict {
		uniformDict[i] = fmt.Sprintf("https://cdn.example.net/assets/v1/bundle-%04d-%s.js", i, strings.Repeat("x", 32))
	}

	batch := shred.NewBatch(shred.Options{})
	var sb strings.Builder
	for i := range rows {
		sb.Reset()
		if i%5 == 0 {
			fmt.Fprintf(&sb, `{"flat_url":"https://news.example.org/日本語/post/%06d?q=%s&id=%08x"`, i, strings.Repeat("k", 10+i%30), i*2654435761)
		} else {
			fmt.Fprintf(&sb, `{"flat_url":"https://shop.example.com/p/%06d/view?session=%08x&ref=%s"`, i, i*2246822519, strings.Repeat("p", 8+i%35))
		}
		dIdx := (i * 17) % len(dictURLs)
		if i < 512 && i%2 == 0 {
			dIdx = (i / 2) % 32
		}
		fmt.Fprintf(&sb, `,"dict_url":"%s"`, dictURLs[dIdx])
		uIdx := i % len(uniformDict)
		if i < 512 && i%2 == 0 {
			uIdx = (i / 2) % 32
		}
		fmt.Fprintf(&sb, `,"dict_uniform":"%s"}`, uniformDict[uIdx])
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

func BenchmarkDecodeLengths(b *testing.B) {
	p := buildLengthsBenchPart(b)
	var blk part.Block
	if err := p.OpenBlock(0, &blk); err != nil {
		b.Fatal(err)
	}

	cases := []struct {
		name     string
		wantDict bool
	}{
		{"flat_url", false},
		{"dict_url", true},
		{"dict_uniform", true},
	}
	for _, tc := range cases {
		name := tc.name
		id, ok := p.PathID(name)
		if !ok {
			b.Fatalf("missing %s", name)
		}
		ref, ok := blk.Column(id, vec.KindString)
		if !ok {
			b.Fatalf("missing column %s", name)
		}
		if !ref.Paged() || ref.Dict() != tc.wantDict {
			b.Fatalf("%s: paged=%v dict=%v, want paged=true dict=%v", name, ref.Paged(), ref.Dict(), tc.wantDict)
		}

		// Measure read-ahead bytes per block for UseLengths vs UseValues.
		measureAhead := func(use part.Use) int64 {
			var total int64
			p.SetReadAhead(func(_, n int) { total += int64(n) })
			p.ForgetReadAhead()
			blk.Ahead([]part.Want{{ID: id, Use: use}})
			p.SetReadAhead(nil)

			return total
		}
		lengthsBytes := measureAhead(part.UseLengths)
		valuesBytes := measureAhead(part.UseValues)

		b.Run(name+"/DecodeLengths/verify", func(b *testing.B) {
			var col vec.Column
			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				p.Recheck()
				ok, err := blk.DecodeLengths(ref, &col)
				if err != nil || !ok {
					b.Fatalf("DecodeLengths=(%v, %v)", ok, err)
				}
			}
			b.ReportMetric(float64(lengthsBytes), "ahead-B/block")
			b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*blk.Rows), "ns/row")
		})
		b.Run(name+"/DecodeLengths/cached", func(b *testing.B) {
			var col vec.Column
			if ok, err := blk.DecodeLengths(ref, &col); err != nil || !ok {
				b.Fatalf("DecodeLengths=(%v, %v)", ok, err)
			}
			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				ok, err := blk.DecodeLengths(ref, &col)
				if err != nil || !ok {
					b.Fatalf("DecodeLengths=(%v, %v)", ok, err)
				}
			}
			b.ReportMetric(float64(lengthsBytes), "ahead-B/block")
			b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*blk.Rows), "ns/row")
		})
		b.Run(name+"/Decode/verify", func(b *testing.B) {
			var col vec.Column
			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				p.Recheck()
				if err := blk.Decode(ref, &col); err != nil {
					b.Fatal(err)
				}
			}
			b.ReportMetric(float64(valuesBytes), "ahead-B/block")
			b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*blk.Rows), "ns/row")
		})
		b.Run(name+"/Decode/cached", func(b *testing.B) {
			var col vec.Column
			if err := blk.Decode(ref, &col); err != nil {
				b.Fatal(err)
			}
			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				if err := blk.Decode(ref, &col); err != nil {
					b.Fatal(err)
				}
			}
			b.ReportMetric(float64(valuesBytes), "ahead-B/block")
			b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*blk.Rows), "ns/row")
		})
	}
}
