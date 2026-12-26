package part

import (
	"fmt"
	"math/rand"
	"runtime"
	"testing"
	"time"

	"github.com/lynxbase/lynxdb/internal/benchdata"
	"github.com/lynxbase/lynxdb/pkg/colstore/shred"
)

// countingWriter counts what is written to it.
type countingWriter struct{ n int64 }

func (w *countingWriter) Write(p []byte) (int, error) {
	w.n += int64(len(p))

	return len(p), nil
}

// BenchmarkWriteBluesky encodes generated events sorted by the sort key of
// JSONBench into one part of blocks of 16384 rows at each level, as a flush
// writes them, and at the fastest level without packed identifiers; part-MB
// is the size of the part.
func BenchmarkWriteBluesky(b *testing.B) {
	data := benchdata.New(1, 1<<20).Append(nil, 300000)
	key := []string{"kind", "commit.operation", "commit.collection", "did"}
	batch := shred.NewBatch(shred.Options{TimeField: "time_us"})
	if errs, _ := batch.AddNDJSON(data, 0, shred.Intake{}, nil); len(errs) != 0 {
		b.Fatal(errs[0].Err)
	}
	batch.SortBy(key)
	var blocks []*shred.Batch
	for from := 0; from < batch.Rows; from += 16384 {
		block := shred.NewBatch(shred.Options{})
		batch.CopyRows(block, from, min(from+16384, batch.Rows))
		blocks = append(blocks, block)
	}
	for _, level := range []struct {
		name string
		opts Options
	}{
		{"fast", Options{Level: LevelFast}},
		{"fastest", Options{Level: LevelFastest}},
		{"fastest-nopack", Options{Level: LevelFastest, NoPacking: true}},
		{"compact", Options{Level: LevelCompact}},
	} {
		b.Run(level.name, func(b *testing.B) {
			opts := level.opts
			opts.Ordered, opts.SortKey = true, key
			var out countingWriter
			w := NewWriter(&out, opts)
			b.SetBytes(int64(len(data)))
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				out.n = 0
				w.Reset(&out, opts)
				for _, block := range blocks {
					if err := w.WriteBatch(block); err != nil {
						b.Fatal(err)
					}
				}
				if err := w.Close(); err != nil {
					b.Fatal(err)
				}
			}
			b.ReportMetric(float64(out.n)/1e6, "part-MB")
		})
	}
}

// BenchmarkWriteOTelWide encodes wide OpenTelemetry-shaped log blocks with a
// paged, word-indexed Body column, packed trace and span identifiers, and 36
// dense and sparse attribute columns.
func BenchmarkWriteOTelWide(b *testing.B) {
	blocks, totalBytes := buildOTelWideBlocks(b, 4, 16384)
	cores := make(chan struct{}, max(1, runtime.GOMAXPROCS(0)))
	cores <- struct{}{}
	release := func() { <-cores }
	acquire := func() (func(), bool) {
		select {
		case cores <- struct{}{}:
			return release, true
		default:
			return nil, false
		}
	}
	opts := Options{
		Ordered:     true,
		SortKey:     []string{"ServiceName"},
		Level:       LevelFast,
		AcquireCore: acquire,
	}
	var out countingWriter
	w := NewWriter(&out, opts)
	b.SetBytes(totalBytes)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		out.n = 0
		w.Reset(&out, opts)
		for _, block := range blocks {
			if err := w.WriteBatch(block); err != nil {
				b.Fatal(err)
			}
		}
		if err := w.Close(); err != nil {
			b.Fatal(err)
		}
	}
	b.ReportMetric(float64(out.n)/1e6, "part-MB")
}

func buildOTelWideBlocks(b *testing.B, numBlocks, blockRows int) ([]*shred.Batch, int64) {
	b.Helper()
	rng := rand.New(rand.NewSource(204))
	base := time.Date(2026, 11, 28, 12, 0, 0, 0, time.UTC)
	templates := []string{
		"handling incoming HTTP/2 request on envoy ingress listener cluster=frontend-prod route=checkout_v2 upstream_host=10.42.19.88:8443",
		"executing prepared PostgreSQL statement SELECT order_id, status, total_cents FROM orders WHERE account_id = $1 AND created_at >= $2",
		"publishing domain event OrderAuthorized to kafka topic payments.events.v3 partition=7 compression=zstd acks=all",
		"redis cluster pipeline completed commands=12 hits=11 misses=1 pool_active=18 pool_idle=6 endpoint=cache-shard-03.internal:6379",
	}
	var totalBytes int64
	blocks := make([]*shred.Batch, 0, numBlocks)
	var line []byte
	for blk := range numBlocks {
		batch := shred.NewBatch(shred.Options{TimeFields: []string{"Timestamp"}})
		for r := range blockRows {
			idx := blk*blockRows + r
			ts := base.Add(time.Duration(idx) * 200 * time.Microsecond)
			line = line[:0]
			line = fmt.Appendf(line,
				`{"Timestamp":%d,"TimestampTime":"%s","TraceId":"%016x%016x","SpanId":"%016x","TraceFlags":1,"SeverityText":"INFO","SeverityNumber":9,"ServiceName":"frontend-proxy","Body":"%s trace_seq=%d shard=%d",`+
					`"ResourceSchemaUrl":"https://opentelemetry.io/schemas/1.21.0","ScopeName":"io.opentelemetry.http","ScopeVersion":"1.28.0",`+
					`"ResourceAttributes":{"host.name":"ip-10-42-%d-%d.eu-west-1.compute.internal","k8s.namespace.name":"production","k8s.pod.name":"frontend-%02d-%05x","k8s.node.name":"node-%02d","cloud.region":"eu-west-1","cloud.availability_zone":"eu-west-1%c","service.instance.id":"inst-%08x","deployment.environment":"prod","telemetry.sdk.language":"go","telemetry.sdk.version":"1.31.0"},`+
					`"LogAttributes":{"http.method":"POST","http.route":"/api/v2/checkout","http.status_code":%d,"http.request_content_length":%d,"http.response_content_length":%d,"net.peer.ip":"172.16.%d.%d","net.peer.port":%d,"user.tier":"tier-%d","feature.cohort":"cohort-%02d","retry.count":%d,"db.rows_examined":%d`,
				ts.UnixNano(), ts.Format(time.RFC3339Nano),
				rng.Uint64(), rng.Uint64(), rng.Uint64(),
				templates[idx%len(templates)], idx, idx%16,
				idx%16, idx%250, idx%24, idx%4096, idx%32, 'a'+byte(idx%3), uint32(idx*2654435761),
				200+(idx%4)*100, 128+idx%4096, 512+idx%16384, (idx>>8)&255, idx&255, 10000+idx%50000,
				idx%4, idx%32, idx%3, idx%500,
			)
			for s := range 12 {
				if (idx+s)%4 == 0 {
					line = fmt.Appendf(line, `,"attr.extra_%02d":"val-%04x-%d"`, s, (idx*17+s)&0xffff, s)
				}
			}
			line = append(line, '}', '}', '\n')
			totalBytes += int64(len(line))
			if errs, _ := batch.AddNDJSON(line, 0, shred.Intake{}, nil); len(errs) != 0 {
				b.Fatal(errs[0].Err)
			}
		}
		batch.SortBy([]string{"ServiceName"})
		blocks = append(blocks, batch)
	}
	return blocks, totalBytes
}

func BenchmarkDictBuild(b *testing.B) {
	for _, tc := range []struct {
		name string
		run  int
	}{{"clustered", 64}, {"cycling", 1}} {
		b.Run(tc.name, func(b *testing.B) {
			var c shred.Column
			for i := range 16384 {
				c.AppendBytes(i, fmt.Appendf(nil, "service-%02d", i/tc.run%32))
			}
			var d dictBuilder
			d.build(&c, false)
			for b.Loop() {
				d.build(&c, false)
			}
		})
	}
}
