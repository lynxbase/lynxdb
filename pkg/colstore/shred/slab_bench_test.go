package shred

import (
	"bytes"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/vec"
)

// Fresh workers have no previous sizes. Include teardown so the next
// worker can reuse pages, but not the batch or its offset buffers.
func BenchmarkStringColumns(b *testing.B) {
	const rows = 32768
	const width = 96
	data := bytes.Repeat([]byte("x"), rows*width)
	offsets := make([]uint32, rows+1)
	for i := range offsets {
		offsets[i] = uint32(i * width)
	}
	times := make([]int64, rows)
	for _, method := range []string{"PutString", "AppendBytes", "AppendByteRun"} {
		b.Run(method, func(b *testing.B) {
			b.SetBytes(int64(len(data)))
			b.ReportAllocs()
			for b.Loop() {
				batch := NewBatch(Options{TargetBytes: 8 << 20})
				f := batch.FieldOfString("body")
				c := batch.Col("body", vec.KindString)
				switch method {
				case "PutString":
					for i := range rows {
						batch.NextRow()
						batch.PutString(f, i, data[offsets[i]:offsets[i+1]])
					}
				case "AppendBytes":
					for i := range rows {
						c.AppendBytes(i, data[offsets[i]:offsets[i+1]])
					}
				case "AppendByteRun":
					c.AppendByteRun(0, data, offsets)
				}
				batch.AppendRows(times, len(data))
				batch.Reset()
			}
		})
	}
}
