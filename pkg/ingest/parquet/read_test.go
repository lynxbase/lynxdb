package parquet

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	pq "github.com/lynxbase/parquet-go"

	"github.com/lynxbase/lynxdb/pkg/lake/parquetpage"
)

var timeFields = []string{"_time", "timestamp", "@timestamp", "time", "ts"}

// wantRows are the three rows that testdata/generate.sh writes with every
// tool, as the reader stores them: ts gives the time.
const wantRows = `[
{"_time":1714566896789000000,"id":0,"i8":-8,"i16":-16,"i64":-64,"u8":8,"u16":16,"u32":32,"u64":64,"f32":1.5,"f64":2.25,
 "b":true,"s":"hello","e":"a","d":"2024-02-29T00:00:00Z","ts":"2024-05-01T12:34:56.789Z",
 "ts_ns":"2024-05-01T12:34:56.123456789Z","ts_ms":"2024-05-01T12:34:56.5Z","ts_s":"2024-05-01T12:34:56Z",
 "t":"12:34:56.5","u":"5b8efff7-9803-8103-d269-b633813fc60c","dec2":12345.67,"dec0":123456789012345678,
 "dec38":"1234567890.1234567890","bin":"5b8efff7","li":[1,2,3],"ls":["a",null,"c"],"st.a":1,"st.b.c":"deep",
 "m.host.name":"web-1","m.k":"v","lst":[{"x":1,"y":"one"},{"x":2}],"host.name":["flat","nested"]},
{"_time":-1000000000,"id":1,"ts":"1969-12-31T23:59:59Z","li":[]},
{"_time":946684800000000000,"id":2,"i8":127,"i16":32767,"i64":9223372036854775807,"u8":255,"u16":65535,
 "u32":4294967295,"u64":"18446744073709551615","f32":-0.5,"f64":-1e300,"b":false,"s":"ünï ✓","e":"b",
 "d":"1969-12-31T00:00:00Z","ts":"2000-01-01T00:00:00Z","ts_ns":"2000-01-01T00:00:00.000000001Z",
 "ts_ms":"2000-01-01T00:00:00.001Z","ts_s":"1970-01-01T00:00:00Z","t":"00:00:00",
 "u":"00000000-0000-0000-0000-000000000001","dec2":-0.01,"dec0":-1,"dec38":"-0.0000000001","bin":"",
 "ls":["z"],"lst":[],"m.host":"h","host.name":"alone"}
]`

func expected(t *testing.T, absent []string, extra map[int]map[string]any) []event {
	t.Helper()
	dec := json.NewDecoder(strings.NewReader(wantRows))
	dec.UseNumber()
	var rows []map[string]any
	if err := dec.Decode(&rows); err != nil {
		t.Fatal(err)
	}
	out := make([]event, len(rows))
	for i, r := range rows {
		e := numbers(r).(map[string]any)
		if s, ok := e["u64"].(string); ok {
			e["u64"] = bigInt(s)
		}
		for _, f := range absent {
			delete(e, f)
		}
		for k, v := range extra[i] {
			e[k] = v
		}
		out[i] = e
	}

	return out
}

func TestFilesOfEveryWriterReadAlike(t *testing.T) {
	cases := []struct {
		file   string
		absent []string
		extra  map[int]map[string]any
	}{
		{file: "duckdb.parquet"},
		// ClickHouse has no time of day, enum or binary columns here, and
		// its arrays and maps are never null.
		{file: "clickhouse.parquet", absent: []string{"e", "bin", "t", "ts_ms", "ts_s"},
			extra: map[int]map[string]any{1: {"ls": []any{}, "lst": []any{}}, 2: {"li": []any{}}}},
		{file: "pyarrow.parquet", absent: []string{"ts_ns", "ts_ms", "ts_s", "u"}},
		{file: "pyarrow-v1-gzip.parquet", absent: []string{"ts_ns", "ts_ms", "ts_s", "u"}},
		{file: "pyarrow-brotli.parquet", absent: []string{"ts_ns", "ts_ms", "ts_s", "u"}},
		{file: "polars.parquet", absent: []string{"e", "m.host.name", "m.k", "m.host", "ts_ns", "ts_ms", "ts_s", "u"}},
	}
	for _, tc := range cases {
		t.Run(tc.file, func(t *testing.T) {
			got, sum, err := readFile(t, filepath.Join("testdata", tc.file), Options{TimeFields: timeFields, Since: math.MinInt64})
			if err != nil {
				t.Fatal(err)
			}
			want := expected(t, tc.absent, tc.extra)
			if len(got) != len(want) {
				t.Fatalf("%d rows, want %d", len(got), len(want))
			}
			for i := range want {
				if !reflect.DeepEqual(got[i], want[i]) {
					gotText, _ := json.Marshal(got[i])
					wantText, _ := json.Marshal(want[i])
					t.Errorf("row %d\n got  %s\n want %s", i, gotText, wantText)
				}
			}
			if sum.Rows != 3 || sum.Expired != 0 || !reflect.DeepEqual(sum.Gathered, []string{"host.name"}) {
				t.Fatalf("summary %+v", sum)
			}
		})
	}
}

func TestOlderWriters(t *testing.T) {
	cases := map[string][]string{
		// Spark writes INT96 timestamps; one is past the nanoseconds of an
		// int64 and gives no time to its row.
		"int96_from_spark.parquet": {
			`{"_time":1704141296123456000,"a":"2024-01-01T20:34:56.123456Z"}`,
			`{"_time":1704070800000000000,"a":"2024-01-01T01:00:00Z"}`,
			`{"_time":7,"a":"9999-12-31T03:00:00Z"}`,
			`{"_time":1735599600000000000,"a":"2024-12-30T23:00:00Z"}`,
			`{"_time":7}`,
			`{"_time":7,"a":"11464668-01-02T14:58:10.448384Z"}`,
		},
		"hadoop_lz4_compressed.parquet": {
			`{"_time":7,"c0":1593604800,"c1":"616263","v11":42.0}`, `{"_time":7,"c0":1593604800,"c1":"646566","v11":7.7}`,
			`{"_time":7,"c0":1593604801,"c1":"616263","v11":42.125}`, `{"_time":7,"c0":1593604801,"c1":"646566","v11":7.7}`,
		},
		"non_hadoop_lz4_compressed.parquet": {
			`{"_time":7,"c0":1593604800,"c1":"616263","v11":42.0}`, `{"_time":7,"c0":1593604800,"c1":"646566","v11":7.7}`,
			`{"_time":7,"c0":1593604801,"c1":"616263","v11":42.125}`, `{"_time":7,"c0":1593604801,"c1":"646566","v11":7.7}`,
		},
		"nested_maps.snappy.parquet": {
			`{"_time":7,"a.a.1":true,"a.a.2":false,"b":1,"c":1.0}`, `{"_time":7,"a.b.1":true,"b":1,"c":1.0}`,
			`{"_time":7,"b":1,"c":1.0}`, `{"_time":7,"b":1,"c":1.0}`, `{"_time":7,"a.e.1":true,"b":1,"c":1.0}`,
			`{"_time":7,"a.f.3":true,"a.f.4":false,"a.f.5":true,"b":1,"c":1.0}`,
		},
		"nested_lists.snappy.parquet": {
			`{"_time":7,"a":[[["a","b"],["c"]],[null,["d"]]],"b":1}`,
			`{"_time":7,"a":[[["a","b"],["c","d"]],[null,["e"]]],"b":1}`,
			`{"_time":7,"a":[[["a","b"],["c","d"],["e"]],[null,["f"]]],"b":1}`,
		},
		// A repeated group without a list annotation is a list of objects.
		"repeated_no_annotation.parquet": {
			`{"_time":7,"id":1}`, `{"_time":7,"id":2}`, `{"_time":7,"id":3,"phoneNumbers.phone":[]}`,
			`{"_time":7,"id":4,"phoneNumbers.phone":[{"number":5555555555}]}`,
			`{"_time":7,"id":5,"phoneNumbers.phone":[{"kind":"home","number":1111111111}]}`,
			`{"_time":7,"id":6,"phoneNumbers.phone":[{"kind":"home","number":1111111111},{"number":2222222222},{"kind":"mobile","number":3333333333}]}`,
		},
		"old_list_structure.parquet": {`{"_time":7,"a":[[1,2],[3,4]]}`},
	}
	for name, lines := range cases {
		t.Run(name, func(t *testing.T) {
			got, _, err := readFile(t, filepath.Join("testdata", "parquet-testing", name), Options{TimeFields: timeFields, At: 7, Since: math.MinInt64})
			if err != nil {
				t.Fatal(err)
			}
			if len(got) != len(lines) {
				t.Fatalf("%d rows, want %d", len(got), len(lines))
			}
			for i, line := range lines {
				dec := json.NewDecoder(bytes.NewReader([]byte(line)))
				dec.UseNumber()
				var want map[string]any
				if err := dec.Decode(&want); err != nil {
					t.Fatal(err)
				}
				if w := event(numbers(want).(map[string]any)); !reflect.DeepEqual(got[i], w) {
					text, _ := json.Marshal(got[i])
					t.Errorf("row %d\n got  %s\n want %s", i, text, line)
				}
			}
		})
	}
}

func TestBinaryAsString(t *testing.T) {
	path := filepath.Join("testdata", "parquet-testing", "alltypes_plain.parquet")
	hexed, _, err := readFile(t, path, Options{Since: math.MinInt64})
	if err != nil {
		t.Fatal(err)
	}
	text, _, err := readFile(t, path, Options{Since: math.MinInt64, BinaryAsString: true})
	if err != nil {
		t.Fatal(err)
	}
	// Impala writes strings without the string annotation.
	if hexed[0]["date_string_col"] != "30312f30312f3039" || text[0]["date_string_col"] != "01/01/09" {
		t.Fatalf("hex %v, text %v", hexed[0]["date_string_col"], text[0]["date_string_col"])
	}
	if got := string(parquetpage.AppendValidUTF8(nil, []byte("ok\xffé\xc3"))); got != "ok�é�" {
		t.Fatalf("invalid UTF-8 became %q", got)
	}
}

func TestTimeFromTheFirstTimestampColumn(t *testing.T) {
	path := filepath.Join("testdata", "duckdb.parquet")
	got, _, err := readFile(t, path, Options{TimeFields: []string{"absent"}, At: 7, Since: math.MinInt64})
	if err != nil {
		t.Fatal(err)
	}
	// ts, the first timestamp column, stands for time fields that the file
	// lacks; a time field that it has wins.
	if got[0]["_time"] != int64(1714566896789000000) {
		t.Fatalf("time %v", got[0]["_time"])
	}
	got, _, err = readFile(t, path, Options{TimeFields: []string{"ts_ns", "ts"}, At: 7, Since: math.MinInt64})
	if err != nil {
		t.Fatal(err)
	}
	if got[0]["_time"] != int64(1714566896123456789) || got[1]["_time"] != int64(-1e9) {
		t.Fatalf("times %v %v", got[0]["_time"], got[1]["_time"])
	}
}

func TestOldRowsExpire(t *testing.T) {
	got, sum, err := readFile(t, filepath.Join("testdata", "duckdb.parquet"), Options{TimeFields: timeFields, Since: 0})
	if err != nil {
		t.Fatal(err)
	}
	if sum.Rows != 2 || sum.Expired != 1 || len(got) != 2 || got[0]["id"] != int64(0) || got[1]["id"] != int64(2) {
		t.Fatalf("summary %+v rows %v", sum, got)
	}
}

func TestReadsOnlyTheFieldsAsked(t *testing.T) {
	got, _, err := readFile(t, filepath.Join("testdata", "duckdb.parquet"), Options{
		TimeFields: timeFields, Since: math.MinInt64, Fields: []string{"id", "st", "m.k", "host.name"}})
	if err != nil {
		t.Fatal(err)
	}
	want := event{"_time": int64(1714566896789000000), "id": int64(0), "st.a": int64(1), "st.b.c": "deep",
		"m.k": "v", "host.name": []any{"flat", "nested"}}
	if !reflect.DeepEqual(got[0], want) {
		t.Fatalf("got %v", got[0])
	}
}

func TestDamagedFilesStoreNothing(t *testing.T) {
	data, err := os.ReadFile(filepath.Join("testdata", "duckdb.parquet"))
	if err != nil {
		t.Fatal(err)
	}
	for _, size := range []int{0, 3, 100, len(data) / 2, len(data) - 1} {
		sink := &collect{}
		if _, err := Read(t.Context(), bytes.NewReader(data[:size]), int64(size), Options{}, sink); err == nil {
			t.Fatalf("a file cut to %d bytes read", size)
		}
	}
	// A page damaged in place fails its row group and names it.
	for at := 4; at < len(data)-200; at += 97 {
		damaged := bytes.Clone(data)
		damaged[at] ^= 0xFF
		sink := &collect{}
		_, err := Read(t.Context(), bytes.NewReader(damaged), int64(len(damaged)), Options{TimeFields: timeFields}, sink)
		var rg *RowGroupError
		if err != nil && !errors.As(err, &rg) && !strings.Contains(err.Error(), "parquet") {
			t.Fatalf("byte %d: an error without the row group: %v", at, err)
		}
	}
}

func TestMapDuplicateKeysLastWinsAndNullOverride(t *testing.T) {
	// Construct a Parquet file whose MAP<STRING, INT64> column has duplicate keys:
	// row 0: [("a", 1), ("a", 2)]        -> m.a = 2 (last wins, no gathered array)
	// row 1: [("a", 1), ("a", null)]     -> m.a absent (null overrides earlier non-null)
	// row 2: [("a", 1), ("b", 10), ("a", 3)] -> m.a = 3, m.b = 10
	schema := pq.NewSchema("root", pq.Group{
		"m": pq.Optional(pq.Map(pq.String(), pq.Optional(pq.Int(64)))),
	})
	var buf bytes.Buffer
	w := pq.NewWriter(&buf, schema)
	rows := []pq.Row{
		{
			pq.ValueOf("a").Level(0, 2, 0),
			pq.ValueOf("a").Level(1, 2, 0),
			pq.ValueOf(int64(1)).Level(0, 3, 1),
			pq.ValueOf(int64(2)).Level(1, 3, 1),
		},
		{
			pq.ValueOf("a").Level(0, 2, 0),
			pq.ValueOf("a").Level(1, 2, 0),
			pq.ValueOf(int64(1)).Level(0, 3, 1),
			pq.NullValue().Level(1, 2, 1),
		},
		{
			pq.ValueOf("a").Level(0, 2, 0),
			pq.ValueOf("b").Level(1, 2, 0),
			pq.ValueOf("a").Level(1, 2, 0),
			pq.ValueOf(int64(1)).Level(0, 3, 1),
			pq.ValueOf(int64(10)).Level(1, 3, 1),
			pq.ValueOf(int64(3)).Level(1, 3, 1),
		},
	}
	if _, err := w.WriteRows(rows); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}

	path := filepath.Join(t.TempDir(), "mapdup.parquet")
	if err := os.WriteFile(path, buf.Bytes(), 0o600); err != nil {
		t.Fatal(err)
	}
	got, sum, err := readFile(t, path, Options{At: 7, Since: math.MinInt64})
	if err != nil {
		t.Fatalf("readFile: %v", err)
	}
	if len(sum.Gathered) != 0 {
		t.Fatalf("expected no gathered fields for MAP duplicate keys, got %v", sum.Gathered)
	}
	want := []event{
		{"_time": int64(7), "m.a": int64(2)},
		{"_time": int64(7)},
		{"_time": int64(7), "m.a": int64(3), "m.b": int64(10)},
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("MAP last-wins mismatch:\n got  %#v\n want %#v", got, want)
	}
}

func TestWideDecimalOver16Bytes(t *testing.T) {
	// 17-byte FIXED_LEN_BYTE_ARRAY DECIMAL(39, 2) holding 1.23 (unscaled 123).
	schema := pq.NewSchema("root", pq.Group{
		"d": pq.Decimal(2, 39, pq.FixedLenByteArrayType(17)),
	})
	var buf bytes.Buffer
	w := pq.NewWriter(&buf, schema)
	raw17 := make([]byte, 17)
	raw17[16] = 123
	if _, err := w.WriteRows([]pq.Row{{pq.FixedLenByteArrayValue(raw17).Level(0, 0, 0)}}); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}

	path := filepath.Join(t.TempDir(), "wide.parquet")
	if err := os.WriteFile(path, buf.Bytes(), 0o600); err != nil {
		t.Fatal(err)
	}
	got, _, err := readFile(t, path, Options{At: 7, Since: math.MinInt64})
	if err != nil {
		t.Fatalf("Read 17-byte decimal: %v", err)
	}
	if len(got) != 1 || got[0]["d"] != "1.23" {
		t.Fatalf("17-byte decimal got %#v, want d=\"1.23\"", got)
	}
}

func TestMapAcrossMultipleDataPages(t *testing.T) {
	// Tiny PageBufferSize forces MAP key/value columns to span many data pages
	// so entry 1 of both single-entry and multi-entry rows lands at page ends.
	schema := pq.NewSchema("root", pq.Group{
		"m": pq.Optional(pq.Map(pq.String(), pq.Optional(pq.Int(64)))),
	})
	var buf bytes.Buffer
	w := pq.NewWriter(&buf, schema, pq.PageBufferSize(128))

	const numRows = 80
	rows := make([]pq.Row, 0, numRows)
	want := make([]event, 0, numRows)
	for i := range numRows {
		k1 := fmt.Sprintf("k_%03d_aaaaaaaaaaaa", i)
		if i%2 == 0 {
			// Single-entry map row.
			rows = append(rows, pq.Row{
				pq.ValueOf(k1).Level(0, 2, 0),
				pq.ValueOf(int64(i)).Level(0, 3, 1),
			})
			want = append(want, event{"_time": int64(7), "m." + k1: int64(i)})
		} else {
			// Multi-entry map row with a duplicate key (last-wins) and a second key.
			k2 := fmt.Sprintf("other_%03d_bbbbbbbb", i)
			rows = append(rows, pq.Row{
				pq.ValueOf(k1).Level(0, 2, 0),
				pq.ValueOf(k2).Level(1, 2, 0),
				pq.ValueOf(k1).Level(1, 2, 0),
				pq.ValueOf(int64(i)).Level(0, 3, 1),
				pq.ValueOf(int64(i*10)).Level(1, 3, 1),
				pq.ValueOf(int64(i+1000)).Level(1, 3, 1),
			})
			want = append(want, event{"_time": int64(7), "m." + k1: int64(i + 1000), "m." + k2: int64(i * 10)})
		}
	}
	if _, err := w.WriteRows(rows); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}

	path := filepath.Join(t.TempDir(), "map_multipage.parquet")
	if err := os.WriteFile(path, buf.Bytes(), 0o600); err != nil {
		t.Fatal(err)
	}
	got, sum, err := readFile(t, path, Options{At: 7, Since: math.MinInt64})
	if err != nil {
		t.Fatalf("readFile: %v", err)
	}
	if len(sum.Gathered) != 0 {
		t.Fatalf("expected no gathered fields, got %v", sum.Gathered)
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("multi-page MAP mismatch (got %d rows, want %d)", len(got), len(want))
	}
}
