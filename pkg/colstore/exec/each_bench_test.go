package exec_test

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/colstore/exec"
)

func BenchmarkEachProjected(b *testing.B) {
	const rows = 65536
	tbl := buildTable(b, synthDocs(rows, 1), "ts", layout{blockRows: 16384, parts: 2})
	snap := tbl.Snapshot()
	defer snap.Release()

	plan := &exec.Project{
		Input: &exec.Scan{},
		Exprs: []exec.Named{
			named("_time", num("_time")),
			named("id", num("id")),
			named("kind", anyOf("kind")),
			named("user", anyOf("user")),
			named("msg", anyOf("msg")),
		},
	}

	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		var seen int
		if err := exec.Each(context.Background(), snap, plan, exec.Options{Workers: 4}, func(res *exec.Result) error {
			seen += res.Rows
			return nil
		}); err != nil {
			b.Fatal(err)
		}
		if seen != rows {
			b.Fatalf("seen = %d, want %d", seen, rows)
		}
	}
}

func BenchmarkEachFiltered(b *testing.B) {
	const rows = 65536
	tbl := buildTable(b, synthDocs(rows, 1), "ts", layout{blockRows: 16384, parts: 2})
	snap := tbl.Snapshot()
	defer snap.Release()

	plan := &exec.Project{
		Input: &exec.Scan{Filter: exec.Eq(anyOf("kind"), exec.Str("commit"))},
		Exprs: []exec.Named{
			named("_time", num("_time")),
			named("id", num("id")),
			named("user", anyOf("user")),
			named("msg", anyOf("msg")),
		},
	}

	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		var seen int
		if err := exec.Each(context.Background(), snap, plan, exec.Options{Workers: 4}, func(res *exec.Result) error {
			seen += res.Rows
			return nil
		}); err != nil {
			b.Fatal(err)
		}
		if seen == 0 {
			b.Fatal("expected matching rows")
		}
	}
}

func BenchmarkEachWideRest(b *testing.B) {
	const rows = 32768
	payload := strings.Repeat("x", 256)
	docs := make([][]byte, rows)
	for i := range docs {
		docs[i] = fmt.Appendf(nil, `{"ts":%d,"id":%d,"host":"web-%02d","level":"info","msg":"%s"}`,
			1_700_000_000_000_000+int64(i)*1000, i, i%16, payload)
	}
	tbl := buildTable(b, docs, "ts", layout{blockRows: 8192, parts: 2})
	snap := tbl.Snapshot()
	defer snap.Release()

	plan := &exec.Project{Input: &exec.Scan{}, Rest: true}

	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		var seen int
		if err := exec.Each(context.Background(), snap, plan, exec.Options{Workers: 4}, func(res *exec.Result) error {
			seen += res.Rows
			return nil
		}); err != nil {
			b.Fatal(err)
		}
		if seen != rows {
			b.Fatalf("seen = %d, want %d", seen, rows)
		}
	}
}
