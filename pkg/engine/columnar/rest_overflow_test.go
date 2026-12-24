package columnar

import (
	"bytes"
	"context"
	"fmt"
	"log/slog"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/lynxbase/lynxdb/pkg/colstore"
	"github.com/lynxbase/lynxdb/pkg/colstore/exec"
	"github.com/lynxbase/lynxdb/pkg/colstore/part"
	"github.com/lynxbase/lynxdb/pkg/colstore/shred"
	"github.com/lynxbase/lynxdb/pkg/event"
	"github.com/lynxbase/lynxdb/pkg/ppl"
)

type captureLogHandler struct {
	mu      sync.Mutex
	records []string
}

func (h *captureLogHandler) Enabled(context.Context, slog.Level) bool { return true }
func (h *captureLogHandler) Handle(_ context.Context, r slog.Record) error {
	var sb strings.Builder
	sb.WriteString(r.Level.String())
	sb.WriteByte(' ')
	sb.WriteString(r.Message)
	r.Attrs(func(a slog.Attr) bool {
		fmt.Fprintf(&sb, " %s=%v", a.Key, a.Value.Any())
		return true
	})
	h.mu.Lock()
	h.records = append(h.records, sb.String())
	h.mu.Unlock()
	return nil
}
func (h *captureLogHandler) WithAttrs([]slog.Attr) slog.Handler { return h }
func (h *captureLogHandler) WithGroup(string) slog.Handler      { return h }

func (h *captureLogHandler) contains(substr string) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	for _, r := range h.records {
		if strings.Contains(r, substr) {
			return true
		}
	}
	return false
}

func runPPL(t *testing.T, db *DB, q string, rowsOnly bool) *Result {
	t.Helper()
	compiled, err := ppl.Compile(q)
	if err != nil {
		t.Fatalf("compile %q: %v", q, err)
	}
	res, err := db.Query(context.Background(), compiled.Plan, Options{
		Now:  testNow,
		rows: rowsOnly,
	})
	if err != nil {
		t.Fatalf("query %q (rows=%v): %v", q, rowsOnly, err)
	}
	return res
}

func TestIssue169RestOverflowEndToEnd(t *testing.T) {
	dir := t.TempDir()
	logCap := &captureLogHandler{}
	cfg := testConfig(dir)
	cfg.Logger = slog.New(logCap)
	cfg.Store.FlushInterval = -1 // keep buffered first to also verify buffered visibility

	db, err := Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	// Exact #169 reproducer: 8,300 events each with a distinct attrs.k* key +
	// 10 events with level="ERROR" under default MaxColumns=8192.
	var payload bytes.Buffer
	baseMS := testNow.Add(-time.Minute).UnixMilli()
	for i := 0; i < 8300; i++ {
		fmt.Fprintf(&payload, `{"ts":%d,"attrs":{"k%d":"v%d"}}`+"\n", baseMS+int64(i), i, i)
	}
	for i := 0; i < 10; i++ {
		fmt.Fprintf(&payload, `{"ts":%d,"level":"ERROR","msg":"boom %d"}`+"\n", baseMS+8300+int64(i), i)
	}
	if _, err := appendTo(db, "hikeys", payload.Bytes()); err != nil {
		t.Fatal(err)
	}

	// Verify spill log and per-index spill counter fired.
	st, ok := db.Index("hikeys")
	if !ok {
		t.Fatal("hikeys index missing")
	}
	if st.Ingested.RestSpilled == 0 {
		t.Fatalf("expected RestSpilled > 0, got 0")
	}
	if !logCap.contains("ingest spilled fields into _rest overflow") || !logCap.contains("index=hikeys") || !logCap.contains("max_columns=8192") {
		t.Fatalf("expected structured spill warning log, got: %v", logCap.records)
	}

	checkQueries := func(phase string) {
		t.Helper()

		// 1. where isnotnull(attrs.k8200) | stats count() -> 1
		res := runPPL(t, db, `source=hikeys | where isnotnull(attrs.k8200) | stats count()`, false)
		maps := res.Maps()
		if len(maps) != 1 || maps[0]["count()"].AsInt() != 1 {
			t.Fatalf("[%s] isnotnull(attrs.k8200) = %v, want count()=1", phase, maps)
		}
		wantWarn := "field attrs.k8200 resolved from _rest overflow (max_columns=8192)"
		if !strings.Contains(strings.Join(res.Warnings, ";"), wantWarn) {
			t.Fatalf("[%s] missing _rest warning %q; got %v", phase, wantWarn, res.Warnings)
		}
		for _, w := range res.Warnings {
			if strings.Contains(w, "holds the field attrs.k8200") {
				t.Fatalf("[%s] unexpected false absent-field warning: %q", phase, w)
			}
		}

		// 2. where level="ERROR" | stats count() -> 10
		res = runPPL(t, db, `source=hikeys | where level="ERROR" | stats count()`, false)
		maps = res.Maps()
		if len(maps) != 1 || maps[0]["count()"].AsInt() != 10 {
			t.Fatalf("[%s] where level=ERROR count = %v, want 10", phase, maps)
		}
		wantWarn = "field level resolved from _rest overflow (max_columns=8192)"
		if !strings.Contains(strings.Join(res.Warnings, ";"), wantWarn) {
			t.Fatalf("[%s] missing _rest warning %q; got %v", phase, wantWarn, res.Warnings)
		}

		// 3. stats count() by level -> ERROR: 10, null: 8300
		colRes := runPPL(t, db, `source=hikeys | stats count() by level`, false)
		rows := colRes.Maps()
		if len(rows) != 2 {
			t.Fatalf("[%s] stats count() by level got %d groups: %v", phase, len(rows), rows)
		}
		got := map[string]int64{}
		for _, r := range rows {
			lvl := r["level"]
			key := "<null>"
			if !lvl.IsNull() && lvl.Type() != event.FieldTypeNull {
				key = lvl.AsString()
			}
			got[key] = r["count()"].AsInt()
		}
		if got["ERROR"] != 10 || got["<null>"] != 8300 {
			t.Fatalf("[%s] stats count() by level = %v, want ERROR=10 <null>=8300", phase, got)
		}

		// 4. where attrs.k8200="v8200" | fields attrs.k8200
		res = runPPL(t, db, `source=hikeys | where attrs.k8200="v8200" | fields attrs.k8200`, false)
		maps = res.Maps()
		if len(maps) != 1 || maps[0]["attrs.k8200"].AsString() != "v8200" {
			t.Fatalf("[%s] fields attrs.k8200 = %v", phase, maps)
		}

		// 5. Truly absent field still emits "no event ... holds the field".
		missingRes := runPPL(t, db, `source=hikeys | where isnotnull(attrs.definitely_missing) | stats count()`, false)
		if missingRes.Maps()[0]["count()"].AsInt() != 0 {
			t.Fatalf("[%s] expected 0 for missing field", phase)
		}
		if !strings.Contains(strings.Join(missingRes.Warnings, ";"), "holds the field attrs.definitely_missing") {
			t.Fatalf("[%s] expected absent-field warning for genuinely missing field; got %v", phase, missingRes.Warnings)
		}

		// 6. describe hikeys lists overflowed fields attrs.k8200 and level.
		descRes := runPPL(t, db, `describe hikeys`, false)
		seenDesc := map[string]bool{}
		for _, r := range descRes.Maps() {
			seenDesc[r["COLUMN_NAME"].AsString()] = true
		}
		if !seenDesc["attrs.k8200"] || !seenDesc["level"] {
			t.Fatalf("[%s] describe hikeys missing overflowed fields: k8200=%v level=%v", phase, seenDesc["attrs.k8200"], seenDesc["level"])
		}
	}

	// Verify BEFORE Sync() (buffered in-memory batchView path).
	checkQueries("buffered")

	// Flush to disk and verify committed part path.
	if err := db.Sync(); err != nil {
		t.Fatal(err)
	}
	checkQueries("committed")

	// Add a second write with native level="WARN" (few columns, no _rest) and
	// compact into a merged part that mixes native level + _rest level.
	var second bytes.Buffer
	for i := 0; i < 5; i++ {
		fmt.Fprintf(&second, `{"ts":%d,"level":"WARN","msg":"native %d"}`+"\n", baseMS+9000+int64(i), i)
	}
	if _, err := appendTo(db, "hikeys", second.Bytes()); err != nil {
		t.Fatal(err)
	}
	if _, _, err := db.Compact("hikeys"); err != nil {
		t.Fatal(err)
	}
	colMerged := runPPL(t, db, `source=hikeys | stats count() by level`, false).Maps()
	toMap := func(rows []map[string]event.Value) map[string]int64 {
		out := map[string]int64{}
		for _, r := range rows {
			lvl := r["level"]
			k := "<null>"
			if !lvl.IsNull() && lvl.Type() != event.FieldTypeNull {
				k = lvl.AsString()
			}
			out[k] = r["count()"].AsInt()
		}
		return out
	}
	gotCol := toMap(colMerged)
	wantMerged := map[string]int64{"ERROR": 10, "WARN": 5, "<null>": 8300}
	if !reflect.DeepEqual(gotCol, wantMerged) {
		t.Fatalf("merged stats count() by level: columnar=%v want=%v", gotCol, wantMerged)
	}
}

func TestRestOverflowColumnarMatchesRowOperators(t *testing.T) {
	dir := t.TempDir()
	db, err := Open(testConfig(dir))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	mc := 256
	if _, _, err := db.Create("diff", Settings{MaxColumns: &mc}); err != nil {
		t.Fatal(err)
	}
	var payload bytes.Buffer
	baseMS := testNow.Add(-time.Minute).UnixMilli()
	for i := 0; i < 300; i++ {
		fmt.Fprintf(&payload, `{"ts":%d,"attrs":{"k%d":"v%d"}}`+"\n", baseMS+int64(i), i, i)
	}
	for i := 0; i < 10; i++ {
		fmt.Fprintf(&payload, `{"ts":%d,"level":"ERROR","code":500,"ok":false}`+"\n", baseMS+400+int64(i))
	}
	if _, err := appendTo(db, "diff", payload.Bytes()); err != nil {
		t.Fatal(err)
	}
	if err := db.Sync(); err != nil {
		t.Fatal(err)
	}
	var second bytes.Buffer
	for i := 0; i < 5; i++ {
		fmt.Fprintf(&second, `{"ts":%d,"level":"WARN","code":200,"ok":true}`+"\n", baseMS+500+int64(i))
	}
	if _, err := appendTo(db, "diff", second.Bytes()); err != nil {
		t.Fatal(err)
	}
	if _, _, err := db.Compact("diff"); err != nil {
		t.Fatal(err)
	}

	queries := []string{
		`source=diff | where isnotnull(attrs.k280) | stats count()`,
		`source=diff | where isnull(attrs.k280) | stats count()`,
		`source=diff | where level="ERROR" | stats count()`,
		`source=diff | where code=500 | stats count()`,
		`source=diff | where ok=false | stats count()`,
		`source=diff | stats count() by level | sort level`,
		`source=diff | where attrs.k280="v280" | fields attrs.k280`,
	}
	for _, q := range queries {
		col := runPPL(t, db, q, false).Maps()
		row := runPPL(t, db, q, true).Maps()
		if !reflect.DeepEqual(col, row) {
			t.Fatalf("query %q mismatch:\ncolumnar=%v\nrows    =%v", q, col, row)
		}
	}
}

func TestConfiguredMaxColumns16384And65536NoRestSpill(t *testing.T) {
	for _, maxCols := range []int{16384, 65536} {
		t.Run(fmt.Sprintf("max_columns=%d", maxCols), func(t *testing.T) {
			dir := t.TempDir()
			cfg := testConfig(dir)
			db, err := Open(cfg)
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()

			mc := maxCols
			if _, created, err := db.Create("wide", Settings{MaxColumns: &mc}); err != nil || !created {
				t.Fatalf("Create(max_columns=%d): created=%v err=%v", maxCols, created, err)
			}

			var payload bytes.Buffer
			baseMS := testNow.Add(-time.Minute).UnixMilli()
			// Ingest 16,380 unique keys (+ ts + level = 16,382 <= 16,384).
			for i := 0; i < 16380; i++ {
				fmt.Fprintf(&payload, `{"ts":%d,"attrs":{"k%d":"v%d"}}`+"\n", baseMS+int64(i), i, i)
			}
			fmt.Fprintf(&payload, `{"ts":%d,"level":"ERROR"}`+"\n", baseMS+20000)

			if _, err := appendTo(db, "wide", payload.Bytes()); err != nil {
				t.Fatal(err)
			}
			if err := db.Sync(); err != nil {
				t.Fatal(err)
			}
			st, ok := db.Index("wide")
			if !ok {
				t.Fatal("wide index missing")
			}
			if st.Ingested.RestSpilled != 0 {
				t.Fatalf("expected 0 RestSpilled with max_columns=%d, got %d", maxCols, st.Ingested.RestSpilled)
			}
			snap, ok := db.Snapshot("wide")
			if !ok {
				t.Fatal("missing snapshot")
			}
			defer snap.Release()
			for _, h := range snap.Parts() {
				if _, hasRest := h.PathID(shred.RestPath); hasRest {
					t.Fatalf("expected zero _rest column with max_columns=%d", maxCols)
				}
			}
			res := runPPL(t, db, `source=wide | where isnotnull(attrs.k16379) | stats count()`, false)
			if res.Maps()[0]["count()"].AsInt() != 1 {
				t.Fatalf("expected count()=1 for attrs.k16379, got %v", res.Maps())
			}
			if len(res.Warnings) != 0 {
				t.Fatalf("expected 0 warnings for native column, got %v", res.Warnings)
			}
		})
	}
}

func TestOpenInferenceFoldedTracesQueryableAndCompact(t *testing.T) {
	dir := t.TempDir()
	cfg := testConfig(dir)
	db, err := Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	on, off := true, false
	if _, _, err := db.Create("traces_folded", Settings{FoldIndexedAttributes: &on}); err != nil {
		t.Fatal(err)
	}
	if _, _, err := db.Create("traces_raw", Settings{FoldIndexedAttributes: &off}); err != nil {
		t.Fatal(err)
	}

	var payload bytes.Buffer
	baseMS := testNow.Add(-time.Minute).UnixMilli()
	const turns = 120
	for span := 0; span < 4; span++ {
		var line strings.Builder
		fmt.Fprintf(&line, `{"ts":%d,"trace_id":"t%d","span_name":"agent.loop"`, baseMS+int64(span), span)
		for i := 0; i < turns; i++ {
			fmt.Fprintf(&line, `,"llm.input_messages.%d.message.role":"assistant"`, i)
			fmt.Fprintf(&line, `,"llm.input_messages.%d.message.content":"span-%d-turn-%d"`, i, span, i)
			for j := 0; j < 2; j++ {
				fmt.Fprintf(&line, `,"llm.input_messages.%d.message.tool_calls.%d.tool_call.function.name":"tool_%d_%d"`, i, j, span, j)
				fmt.Fprintf(&line, `,"llm.input_messages.%d.message.tool_calls.%d.tool_call.function.arguments":"needle_span%d_turn%d_tool%d"`, i, j, span, i, j)
			}
		}
		line.WriteString("}\n")
		payload.WriteString(line.String())
	}

	if _, err := appendTo(db, "traces_folded", payload.Bytes()); err != nil {
		t.Fatal(err)
	}
	if _, err := appendTo(db, "traces_raw", payload.Bytes()); err != nil {
		t.Fatal(err)
	}
	if err := db.Sync(); err != nil {
		t.Fatal(err)
	}

	// Verify >=90% reduction in physical column count and >=5x smaller block directories.
	usageFolded, ok, err := db.Usage("traces_folded", nil)
	if err != nil || !ok {
		t.Fatalf("Usage(traces_folded): %v %v", ok, err)
	}
	usageRaw, ok, err := db.Usage("traces_raw", nil)
	if err != nil || !ok {
		t.Fatalf("Usage(traces_raw): %v %v", ok, err)
	}
	if len(usageFolded.Columns) >= 100 || float64(len(usageFolded.Columns)) > float64(len(usageRaw.Columns))*0.10 {
		t.Fatalf("column reduction below gate: raw=%d folded=%d", len(usageRaw.Columns), len(usageFolded.Columns))
	}
	dirBytes := func(u IndexUsage) int64 {
		var sum int64
		for _, cu := range u.Columns {
			sum += cu.DirectoryBytes
		}
		return sum
	}
	rawDir, foldedDir := dirBytes(usageRaw), dirBytes(usageFolded)
	if foldedDir*5 > rawDir {
		t.Fatalf("directory reduction below 5x gate: raw=%d folded=%d", rawDir, foldedDir)
	}

	// Verify queryable via json_extract and full-text search.
	je := runPPL(t, db, `source=traces_folded | where trace_id="t3" | eval fn=json_extract(llm.input_messages, '$[119].message.tool_calls[1].tool_call.function.name') | fields fn`, false)
	if len(je.Maps()) != 1 || je.Maps()[0]["fn"].AsString() != "tool_3_1" {
		t.Fatalf("json_extract over folded OpenInference trace = %v, want tool_3_1", je.Maps())
	}
	fts := runPPL(t, db, `source=traces_folded needle_span2_turn119_tool1 | stats count()`, false)
	if fts.Maps()[0]["count()"].AsInt() != 1 {
		t.Fatalf("full-text search over folded OpenInference trace = %v, want 1", fts.Maps())
	}
}

func TestRestTokenFilterPrunesBlocks(t *testing.T) {
	// Build a 4-block part where _rest exists in all 4 blocks, but level="ERROR"
	// only appears in block 3. Verify exec prunes the other 3 blocks via _rest's
	// token filter.
	var buf bytes.Buffer
	w := part.NewWriter(&buf, part.Options{Ordered: true})
	for blk := 0; blk < 4; blk++ {
		b := shred.NewBatch(shred.Options{TimeField: "ts", MaxColumns: 4})
		for i := 0; i < 32; i++ {
			ts := int64(blk*1000 + i + 1)
			lvl := "INFO"
			if blk == 3 && i == 15 {
				lvl = "ERROR"
			}
			// Fill 4 native columns (ts, c1, c2, c3) so level spills to _rest.
			doc := fmt.Sprintf(`{"ts":%d,"c1":1,"c2":2,"c3":3,"level":"%s"}`, ts, lvl)
			if err := b.AddJSON([]byte(doc), ts); err != nil {
				t.Fatal(err)
			}
		}
		if err := w.WriteBatch(b); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	p, err := part.Open(buf.Bytes())
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()

	tbl := colstore.NewTable()
	if err := tbl.Apply([]*colstore.Handle{colstore.NewHandle(p, nil)}, nil); err != nil {
		t.Fatal(err)
	}
	defer tbl.Close()
	snap := tbl.Snapshot()
	defer snap.Release()
	res, err := exec.Run(context.Background(), snap, &exec.Aggregate{
		Input: &exec.Scan{
			Filter: exec.Eq(exec.Col("level", exec.KindAny), exec.Str("ERROR")),
		},
		Aggs: []exec.Agg{{Func: exec.Count, Name: "c"}},
	}, exec.Options{})
	if err != nil {
		t.Fatal(err)
	}
	if res.Rows != 1 || res.Value(0, 0).Int != 1 {
		t.Fatalf("expected count=1, got rows=%d val=%v", res.Rows, res.Value(0, 0))
	}
	if res.Stats.SkippedByToken < 3 {
		t.Fatalf("expected _rest token filter to prune >=3 blocks, SkippedByToken=%d", res.Stats.SkippedByToken)
	}
	if len(res.RestResolved) != 1 || res.RestResolved[0] != "level" {
		t.Fatalf("RestResolved = %v, want [level]", res.RestResolved)
	}
}
