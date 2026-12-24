package main

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/lynxbase/lynxdb/internal/benchdata"
	"github.com/lynxbase/lynxdb/pkg/database"
)

// BenchmarkLoadLocalPlain measures uncompressed local file loading (NDJSON and
// text log) through loadLocal to verify zero regression on plain inputs.
func BenchmarkLoadLocalPlain(b *testing.B) {
	ndjsonData := benchdata.New(1, 1<<20).Append(nil, 10000)
	accessData, err := os.ReadFile(filepath.Join(cliProjectRoot(), "testdata", "logs", "access.log"))
	if err != nil {
		b.Fatal(err)
	}

	cases := []struct {
		name string
		path string
		data []byte
	}{
		{"ndjson", "events.ndjson", ndjsonData},
		{"access_log", "access.log", accessData},
	}

	for _, tc := range cases {
		b.Run(tc.name, func(b *testing.B) {
			b.SetBytes(int64(len(tc.data)))
			b.ReportAllocs()
			lq := localQuery{inputFormat: ingestFormatAuto}
			ctx := context.Background()
			for b.Loop() {
				b.StopTimer()
				db, err := database.Open(database.Config{})
				if err != nil {
					b.Fatal(err)
				}
				r := bytes.NewReader(tc.data)
				b.StartTimer()
				if err := loadLocal(ctx, db, r, tc.path, lq); err != nil {
					b.Fatal(err)
				}
				b.StopTimer()
				_ = db.Close()
				b.StartTimer()
			}
		})
	}
}
