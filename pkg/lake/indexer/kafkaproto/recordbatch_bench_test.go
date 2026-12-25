package kafkaproto

import (
	"fmt"
	"testing"
	"time"
)

func BenchmarkDecodeRecordStream64(b *testing.B) {
	now := time.Date(2026, 12, 24, 19, 0, 0, 0, time.UTC)
	records := make([]Record, 64)
	for i := range records {
		records[i] = Record{
			Key:   []byte(fmt.Sprintf("otel/part-%04d.parquet", i)),
			Value: []byte(fmt.Sprintf(`{"schema":"lynxdb.lake.object.v1","event":"object_created","source_uri":"s3://my-lake/otel/part-%04d.parquet","size":134217728,"etag":"d41d8cd98f00b204e9800998ecf8427e-16"}`, i)),
			Headers: []Header{
				{Key: "source", Value: []byte("iceberg-commit-hook")},
			},
			Timestamp: now.Add(time.Duration(i) * time.Millisecond),
		}
	}
	wire := EncodeRecordBatch(records, now)

	b.ReportAllocs()
	b.SetBytes(int64(len(wire)))
	var sink int
	for b.Loop() {
		out, err := DecodeRecordStream(wire, "lake.parquet.created", 0, 0)
		if err != nil {
			b.Fatal(err)
		}
		sink += len(out)
	}
	_ = sink
}
