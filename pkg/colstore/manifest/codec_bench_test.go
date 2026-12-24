package manifest

import (
	"fmt"
	"testing"
)

func buildBenchCheckpoint(n int) DeltaRecord {
	parts := make([]PartEntry, n)
	for i := range n {
		parts[i] = makeTestPartEntry(i)
	}

	return DeltaRecord{
		Seq:             512,
		ParentSeq:       511,
		WriterEpoch:     4,
		WriterID:        NewUUIDv7(),
		CommitNonce:     NewUUIDv7(),
		CommittedAtMs:   1735000000000,
		WALWatermarkSeq: 1024,
		GCWatermarkSeq:  256,
		NextRunID:       uint64(n + 1),
		IsCheckpoint:    true,
		Add:             parts,
	}
}

func BenchmarkLXMFEncodeDecode(b *testing.B) {
	for _, count := range []int{1000, 10000, 50000} {
		rec := buildBenchCheckpoint(count)
		for _, compress := range []bool{false, true} {
			mode := "raw"
			if compress {
				mode = "zstd"
			}
			encoded, err := EncodeRecord(nil, &rec, compress)
			if err != nil {
				b.Fatalf("EncodeRecord: %v", err)
			}

			b.Run(fmt.Sprintf("encode/parts=%d/%s", count, mode), func(b *testing.B) {
				b.ReportAllocs()
				b.SetBytes(int64(len(encoded)))
				b.ReportMetric(float64(len(encoded)), "wire_bytes")
				var out []byte
				for b.Loop() {
					var e error
					out, e = EncodeRecord(out[:0], &rec, compress)
					if e != nil {
						b.Fatal(e)
					}
				}
			})

			b.Run(fmt.Sprintf("decode/parts=%d/%s", count, mode), func(b *testing.B) {
				b.ReportAllocs()
				b.SetBytes(int64(len(encoded)))
				b.ReportMetric(float64(len(encoded)), "wire_bytes")
				var dec DeltaRecord
				for b.Loop() {
					var e error
					dec, e = DecodeRecord(encoded)
					if e != nil {
						b.Fatal(e)
					}
				}
				if len(dec.Add) != count {
					b.Fatalf("decoded %d parts, want %d", len(dec.Add), count)
				}
			})
		}
	}
}
