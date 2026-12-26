package encode_test

import (
	"bytes"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/encode"
)

func BenchmarkQueryFormat(b *testing.B) {
	batch, schema := buildBenchStreamResult(65536)
	registry := encode.NewRegistry()
	// Count raw input bytes, independent of compression and framing.
	size := int64(16 * batch.Rows)
	for _, i := range []int{1, 3} {
		_, data, _ := batch.Columns[i].StringParts()
		size += int64(len(data))
	}
	for _, name := range []string{"json", "ndjson", "csv", "tsv", "arrow", "parquet"} {
		b.Run(name, func(b *testing.B) {
			// Include the copy into a transport buffer even for borrowed Arrow buffers.
			var sink bytes.Buffer
			sink.Grow(int(size * 2))
			cfg := encode.StreamEncoderConfig{Writer: &sink, Resolver: &encode.SchemaResolver{Plan: schema}, FixedColumns: schema.Names()}
			b.SetBytes(size)
			for b.Loop() {
				sink.Reset()
				e := registry[name].New(cfg)
				if err := e.WriteBatch(b.Context(), batch, schema); err != nil {
					b.Fatal(err)
				}
				if err := e.WriteFinalLine(nil, nil); err != nil {
					b.Fatal(err)
				}
				e.Release()
			}
		})
	}
}
