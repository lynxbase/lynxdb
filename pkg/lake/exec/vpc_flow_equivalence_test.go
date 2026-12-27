package lakeexec_test

import (
	"bytes"
	"context"
	"slices"
	"testing"

	"github.com/lynxbase/parquet-go"

	"github.com/lynxbase/lynxdb/pkg/colstore/exec"
	"github.com/lynxbase/lynxdb/pkg/lake/catalog"
	lakeexec "github.com/lynxbase/lynxdb/pkg/lake/exec"
	"github.com/lynxbase/lynxdb/pkg/lake/indexer"
	"github.com/lynxbase/lynxdb/pkg/objstore"
)

func TestLakeHivePartitionAndEpochSecondParity(t *testing.T) {
	ctx := context.Background()
	type row struct {
		ID  int64 `parquet:"id"`
		End int64 `parquet:"end"`
	}
	srcStore, idxStore := objstore.NewMemStore(), objstore.NewMemStore()
	for _, f := range []struct {
		hour string
		rows []row
	}{
		{"07", []row{{70, 1798185300}, {71, 1798185599}}},
		{"08", []row{{80, 1798185600}, {81, 1798185900}}},
	} {
		var buf bytes.Buffer
		w := parquet.NewGenericWriter[row](&buf)
		if _, err := w.Write(f.rows); err != nil {
			t.Fatal(err)
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
		putBytes(t, srcStore, "logs/hour="+f.hour+"/part.parquet", buf.Bytes())
	}
	sum, err := indexer.IndexLake(ctx, indexer.IndexLakeConfig{SourceStore: srcStore, IndexStore: idxStore, SourceBucket: "test", SourcePrefix: "logs/", Workers: 2, TimeFields: []string{"end"}, MaxOverheadRatio: 1})
	if err != nil || sum.FilesIndexed != 2 || sum.FilesFailed != 0 {
		t.Fatalf("IndexLake = %+v, %v", sum, err)
	}
	reg, err := indexer.NewShadowPrefixRegistry(indexer.ShadowRegistryOptions{Store: idxStore})
	if err != nil {
		t.Fatal(err)
	}
	cases := []struct {
		name, ppl string
		want      []string
	}{
		{"partition_num_count", `where hour = 7 | stats count() as n`, []string{"n=2"}},
		{"partition_str_count", `where hour = '07' | stats count() as n`, []string{"n=2"}},
		{"partition_num_range", `where hour >= 7 | stats count() as n`, []string{"n=4"}},
		{"partition_num_ne", `where hour != 7 | stats count() as n`, []string{"n=2"}},
		{"partition_num_in", `where hour IN (7,8) | stats count() as n`, []string{"n=4"}},
		{"partition_num_rows", `where hour IN (7,8) | fields id`, []string{"id=70", "id=71", "id=80", "id=81"}},
		{"time_numeric_control", `where end >= 1798185300 AND end < 1798185900 | stats count() as n`, []string{"n=3"}},
		{"time_range_count", `where _time >= '2026-12-25T07:55:00Z' AND _time < '2026-12-25T08:05:00Z' | stats count() as n`, []string{"n=3"}},
		{"time_range_rows", `where _time >= '2026-12-25T07:55:00Z' AND _time < '2026-12-25T08:05:00Z' | fields id`, []string{"id=70", "id=71", "id=80"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			for _, m := range []struct {
				name string
				raw  bool
			}{{"raw", true}, {"indexed", false}} {
				t.Run(m.name, func(t *testing.T) {
					tel := &lakeexec.QueryTelemetry{}
					src := &lakeexec.LakeSource{Telemetry: tel, Catalog: &catalog.S3PrefixCatalog{Store: srcStore, Bucket: "test"}, Registry: reg, SourceStore: srcStore, IndexStore: idxStore, TableURI: "s3://test/logs/", DisableSidecars: m.raw, TimeFields: []string{"end"}}
					plan := compilePPL(t, tc.ppl)
					res, err := exec.RunLake(ctx, src, plan, exec.Options{Workers: 2})
					if err != nil {
						t.Fatal(err)
					}
					got := formatResultCanonical(res)
					if !slices.Equal(got, tc.want) {
						t.Fatalf("got %v, want %v", got, tc.want)
					}
					if !m.raw && tel.Tier0Blocks.Load()+tel.Tier1Blocks.Load() == 0 {
						t.Fatal("expected actual indexed execution")
					}
				})
			}
		})
	}
}
