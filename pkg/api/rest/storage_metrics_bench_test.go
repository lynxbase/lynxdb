package rest

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/lynxbase/lynxdb/pkg/colstore"
	"github.com/lynxbase/lynxdb/pkg/colstore/part"
	"github.com/lynxbase/lynxdb/pkg/colstore/shred"
	"github.com/lynxbase/lynxdb/pkg/config"
	"github.com/lynxbase/lynxdb/pkg/engine/columnar"
)

var (
	metricsBenchDirMu   sync.Mutex
	metricsBenchDirs    = map[int]string{}
	metricsBenchTempDir string
)

func getBenchIndexFixtureDir(b *testing.B, nParts int) string {
	b.Helper()
	metricsBenchDirMu.Lock()
	defer metricsBenchDirMu.Unlock()
	if dir, ok := metricsBenchDirs[nParts]; ok {
		return dir
	}
	if metricsBenchTempDir == "" {
		dir, err := os.MkdirTemp("", "lynxdb-metrics-bench-*")
		if err != nil {
			b.Fatal(err)
		}
		metricsBenchTempDir = dir
	}
	dataDir := filepath.Join(metricsBenchTempDir, fmt.Sprintf("parts-%d", nParts))
	initSrv, err := NewServer(Config{
		Addr:    "127.0.0.1:0",
		DataDir: dataDir,
		Logger:  testLogger(),
		Storage: config.StorageConfig{
			Partition:     config.Duration(24 * time.Hour),
			FlushInterval: config.Duration(time.Hour),
		},
	})
	if err != nil {
		b.Fatal(err)
	}
	if _, _, err := initSrv.db.CreateIndex("logs", columnar.Settings{}); err != nil {
		_ = initSrv.db.Close()
		b.Fatal(err)
	}
	if err := initSrv.db.Close(); err != nil {
		b.Fatal(err)
	}

	indexDir := filepath.Join(dataDir, "indexes", "logs")
	d, err := colstore.OpenDir(indexDir)
	if err != nil {
		b.Fatal(err)
	}
	const batchSize = 64
	var batch []*colstore.PartFile
	for i := range nParts {
		pf, err := d.Create()
		if err != nil {
			b.Fatal(err)
		}
		w := part.NewWriter(pf, part.Options{Ordered: true, Codec: part.CodecNone, Level: part.LevelFastest, NoTokenFilter: true})
		sb := shred.NewBatch(shred.Options{})
		ts := int64(i*4 + 1)
		var ndjson bytes.Buffer
		for r := range 4 {
			fmt.Fprintf(&ndjson, `{"_time":%d,"k":%d,"msg":"row-%d-%d"}`+"\n", ts+int64(r), ts+int64(r), i, r)
		}
		if errs, _ := sb.AddNDJSON(ndjson.Bytes(), ts, shred.Intake{}, nil); len(errs) > 0 {
			b.Fatalf("AddNDJSON: %v", errs)
		}
		sb.SortBy(nil)
		if err := w.WriteBatch(sb); err != nil {
			b.Fatal(err)
		}
		if err := w.Close(); err != nil {
			b.Fatal(err)
		}
		batch = append(batch, pf)
		if len(batch) == batchSize || i == nParts-1 {
			if _, err := d.Commit(batch, nil); err != nil {
				b.Fatal(err)
			}
			batch = batch[:0]
		}
	}
	if err := d.Close(); err != nil {
		b.Fatal(err)
	}
	metricsBenchDirs[nParts] = dataDir
	return dataDir
}

func BenchmarkIndexCollectorScrapeWithActiveWriters(b *testing.B) {
	for _, nParts := range []int{100, 2000, 10000} {
		b.Run(fmt.Sprintf("parts=%d", nParts), func(b *testing.B) {
			dataDir := getBenchIndexFixtureDir(b, nParts)

			srv, err := NewServer(Config{
				Addr:    "127.0.0.1:0",
				DataDir: dataDir,
				Logger:  testLogger(),
				Storage: config.StorageConfig{
					Partition:     config.Duration(24 * time.Hour),
					FlushInterval: config.Duration(time.Hour),
				},
			})
			if err != nil {
				b.Fatal(err)
			}
			defer srv.db.Close()

			// Keep buffered rows active continuously while scraping /metrics.
			if _, err := srv.db.AppendLines("logs", []byte(`{"_time":9999999999,"k":1,"msg":"seed"}`+"\n")); err != nil {
				b.Fatal(err)
			}
			ctx, cancel := context.WithCancel(context.Background())
			var wg sync.WaitGroup
			line := []byte(`{"_time":9999999999,"k":2,"msg":"active-writer"}` + "\n")
			for range 2 {
				wg.Add(1)
				go func() {
					defer wg.Done()
					for ctx.Err() == nil {
						_, _ = srv.db.AppendLines("logs", line)
						time.Sleep(200 * time.Microsecond)
					}
				}()
			}
			defer func() {
				cancel()
				wg.Wait()
			}()

			col := indexCollector{db: srv.db}
			ch := make(chan prometheus.Metric, 64)

			b.ReportAllocs()
			for b.Loop() {
				col.Collect(ch)
				for len(ch) > 0 {
					<-ch
				}
				_ = srv.db.BufferedBytes()
			}
		})
	}
}
