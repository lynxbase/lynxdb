package otlpcommon

import (
	"testing"

	"github.com/lynxbase/lynxdb/pkg/colstore/shred"
	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
)

func BenchmarkFoldIndexedAttributes50Turns(b *testing.B) {
	attrs := buildOpenInferenceAttrs(50, 3)
	batch := shred.NewBatch(shred.Options{})
	var folder shred.IndexedFolder
	b.ReportAllocs()
	for b.Loop() {
		batch.Reset()
		batch.NextRow()
		_, err := FoldIndexedAttributes(batch, 0, attrs, &folder, func(_ int, kv *commonpb.KeyValue) error {
			if f := batch.FieldOfString(kv.Key); f != nil {
				batch.PutStr(f, 0, kv.Value.GetStringValue())
			}

			return nil
		})
		if err != nil {
			b.Fatal(err)
		}
		batch.AppendRows([]int64{1}, 0)
	}
}
