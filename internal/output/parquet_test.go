package output

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/parquet-go/parquet-go"
	"github.com/parquet-go/parquet-go/format"
)

// writeParquet formats rows as Parquet and returns the file and the fields
// written as strings.
func writeParquet(t *testing.T, rows []map[string]interface{}) ([]byte, []string) {
	t.Helper()
	var buf bytes.Buffer
	f, ok := DetectFormatWithOptions(FormatParquet, rows, HumanTableOptions{}).(*ParquetFormatter)
	if !ok {
		t.Fatal("parquet does not choose the ParquetFormatter")
	}
	if err := f.Format(&buf, rows); err != nil {
		t.Fatal(err)
	}

	return buf.Bytes(), f.StringFields
}

// readParquet returns the schema of the Parquet file b, its number of row
// groups and its rows, with no member for a null.
func readParquet(t *testing.T, b []byte) (string, int, []map[string]interface{}) {
	t.Helper()
	f, err := parquet.OpenFile(bytes.NewReader(b), int64(len(b)))
	if err != nil {
		t.Fatal(err)
	}
	schema := f.Schema()
	columns := schema.Columns()
	r := parquet.NewReader(bytes.NewReader(b))
	defer r.Close()

	var out []map[string]interface{}
	buf := make([]parquet.Row, 100)
	for {
		n, err := r.ReadRows(buf)
		for _, row := range buf[:n] {
			m := map[string]interface{}{}
			row.Range(func(col int, values []parquet.Value) bool {
				path := columns[col]
				leaf, _ := schema.Lookup(path...)
				switch {
				case values[0].DefinitionLevel() == 0:
				case len(path) == 1:
					m[path[0]] = parquetGoValue(leaf.Node, values[0])
				case values[0].DefinitionLevel() == 1:
					m[path[0]] = []interface{}{}
				default:
					list := make([]interface{}, len(values))
					for i, v := range values {
						if v.DefinitionLevel() == leaf.MaxDefinitionLevel {
							list[i] = parquetGoValue(leaf.Node, v)
						}
					}
					m[path[0]] = list
				}
				return true
			})
			out = append(out, m)
		}
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
	}

	return strings.TrimSpace(schema.String()), len(f.RowGroups()), out
}

func parquetGoValue(node parquet.Node, v parquet.Value) interface{} {
	switch v.Kind() {
	case parquet.Boolean:
		return v.Boolean()
	case parquet.Int64:
		if lt := node.Type().LogicalType(); lt != nil {
			if _, ok := lt.Value.(*format.TimestampType); ok {
				return time.Unix(0, v.Int64()).UTC()
			}
		}
		return v.Int64()
	case parquet.Double:
		return v.Double()
	default:
		return string(v.ByteArray())
	}
}

// checkParquet writes rows as Parquet, reads the file back and compares its
// schema, the fields written as strings and the rows read.
func checkParquet(t *testing.T, rows []map[string]interface{}, wantSchema string, wantStrings []string, want []map[string]interface{}) {
	t.Helper()
	b, strs := writeParquet(t, rows)
	schema, _, got := readParquet(t, b)
	if schema != wantSchema {
		t.Errorf("schema:\n%s\nwant:\n%s", schema, wantSchema)
	}
	if !reflect.DeepEqual(strs, wantStrings) {
		t.Errorf("string fields = %q, want %q", strs, wantStrings)
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("rows:\n%#v\nwant:\n%#v", got, want)
	}
}

// TestParquetScalarTypes pins the column of fields whose values share a
// type, from local mode values and from the json.Number of server mode,
// and that a missing or null value is a null.
func TestParquetScalarTypes(t *testing.T) {
	checkParquet(t, []map[string]interface{}{
		{"i": int64(1), "n": json.Number("1714564800123456789"), "f": 1.5, "nf": json.Number("2.5"), "b": true, "s": "a", "d": time.Second},
		{"i": int64(2), "n": json.Number("-3"), "f": int64(2), "nf": json.Number("3"), "b": nil, "s": "b"},
		{"i": nil, "null": nil},
	}, `message results {
	optional boolean b;
	optional int64 d (INT(64,true));
	optional double f;
	optional int64 i (INT(64,true));
	optional int64 n (INT(64,true));
	optional double nf;
	optional binary null (STRING);
	optional binary s (STRING);
}`, nil, []map[string]interface{}{
		{"i": int64(1), "n": int64(1714564800123456789), "f": 1.5, "nf": 2.5, "b": true, "s": "a", "d": int64(time.Second)},
		{"i": int64(2), "n": int64(-3), "f": 2.0, "nf": 3.0, "s": "b"},
		{},
	})
}

// TestParquetMixedTypesAreStrings pins that a field with values of
// different types, or with objects or arrays that are not of one scalar
// type, is a string column of their text and is named.
func TestParquetMixedTypesAreStrings(t *testing.T) {
	checkParquet(t, []map[string]interface{}{
		{"m": "a", "obj": map[string]interface{}{"k": "<v>", "n": json.Number("1")}, "arr": []interface{}{int64(1), "x"}, "nested": []interface{}{[]interface{}{int64(1)}}},
		{"m": int64(5), "obj": nil, "arr": []interface{}{}, "nested": nil},
		{"m": 2.5},
		{"m": json.Number("1714564800123456789")},
		{"m": true},
		{"m": time.Unix(1714564800, 5).UTC()},
		{"m": []interface{}{int64(1), nil}},
	}, `message results {
	optional binary arr (STRING);
	optional binary m (STRING);
	optional binary nested (STRING);
	optional binary obj (STRING);
}`, []string{"arr", "m", "nested", "obj"}, []map[string]interface{}{
		{"m": "a", "obj": `{"k":"<v>","n":1}`, "arr": `[1,"x"]`, "nested": "[[1]]"},
		{"m": "5", "arr": "[]"},
		{"m": "2.5"},
		{"m": "1714564800123456789"},
		{"m": "true"},
		{"m": "2024-05-01T12:00:00.000000005Z"},
		{"m": "[1,null]"},
	})
}

// TestParquetLists pins that arrays whose elements share a scalar type are
// a list of that type, integers mixed with floats a list of doubles, and
// that a null element, an empty list and a missing list survive.
func TestParquetLists(t *testing.T) {
	checkParquet(t, []map[string]interface{}{
		{"ints": []interface{}{int64(1), nil, int64(3)}, "nums": []interface{}{json.Number("1"), json.Number("1.5")}, "strs": []interface{}{"a"}},
		{"ints": []interface{}{}, "nums": []interface{}{int64(2)}, "strs": []interface{}{}},
		{"ints": nil},
	}, `message results {
	optional group ints (LIST) {
		repeated group list {
			optional int64 element (INT(64,true));
		}
	}
	optional group nums (LIST) {
		repeated group list {
			optional double element;
		}
	}
	optional group strs (LIST) {
		repeated group list {
			optional binary element (STRING);
		}
	}
}`, nil, []map[string]interface{}{
		{"ints": []interface{}{int64(1), nil, int64(3)}, "nums": []interface{}{1.0, 1.5}, "strs": []interface{}{"a"}},
		{"ints": []interface{}{}, "nums": []interface{}{2.0}, "strs": []interface{}{}},
		{},
	})
}

// TestParquetTime pins that _time is a timestamp both as the time.Time of
// local mode and as the RFC 3339 text of server mode, that RFC 3339 text in
// another field stays a string, and that _time with text that is not RFC
// 3339 stays a string.
func TestParquetTime(t *testing.T) {
	ts := time.Date(2024, 5, 1, 12, 0, 0, 123456789, time.UTC)
	want := `message results {
	optional int64 _time (TIMESTAMP(isAdjustedToUTC=true,unit=NANOS));
	optional binary at (STRING);
}`
	rows := []map[string]interface{}{{"_time": ts, "at": "2024-05-01T12:00:00Z"}, {}}
	checkParquet(t, rows, want, nil, []map[string]interface{}{{"_time": ts, "at": "2024-05-01T12:00:00Z"}, {}})
	rows = []map[string]interface{}{{"_time": "2024-05-01T14:00:00.123456789+02:00", "at": "2024-05-01T12:00:00Z"}, {}}
	checkParquet(t, rows, want, nil, []map[string]interface{}{{"_time": ts, "at": "2024-05-01T12:00:00Z"}, {}})

	checkParquet(t, []map[string]interface{}{{"_time": "yesterday"}}, `message results {
	optional binary _time (STRING);
}`, nil, []map[string]interface{}{{"_time": "yesterday"}})
}

// TestParquetColumnOrder pins that columns come in the order of the CSV
// header: the built-in fields first, then the others by name.
func TestParquetColumnOrder(t *testing.T) {
	rows := []map[string]interface{}{{"zeta": int64(1), "host": "web-01", "alpha": int64(2), "_raw": "line", "_time": time.Unix(0, 0).UTC()}}
	b, _ := writeParquet(t, rows)
	f, err := parquet.OpenFile(bytes.NewReader(b), int64(len(b)))
	if err != nil {
		t.Fatal(err)
	}
	var names []string
	for _, e := range f.Metadata().Schema[1:] {
		names = append(names, e.Name)
	}
	if want := collectColumns(rows); !reflect.DeepEqual(names, want) {
		t.Errorf("columns = %q, want %q", names, want)
	}
}

// TestParquetRowGroups pins that a large result is written in several row
// groups and that every row is read back.
func TestParquetRowGroups(t *testing.T) {
	rows := make([]map[string]interface{}, parquetRowGroupRows+parquetBatchRows/2)
	for i := range rows {
		rows[i] = map[string]interface{}{"i": int64(i)}
	}
	b, _ := writeParquet(t, rows)
	_, groups, got := readParquet(t, b)
	if groups != 2 {
		t.Errorf("row groups = %d, want 2", groups)
	}
	if len(got) != len(rows) {
		t.Fatalf("read %d rows, want %d", len(got), len(rows))
	}
	for i, row := range got {
		if row["i"] != int64(i) {
			t.Fatalf("row %d = %v, want i %d", i, row, i)
		}
	}
}

func TestParquetWithoutRowsKeepsAColumn(t *testing.T) {
	b, _ := writeParquet(t, nil)
	schema, n, _ := readParquet(t, b)
	if n != 0 || !strings.Contains(schema, "_time") {
		t.Fatalf("%d rows, schema %s", n, schema)
	}
}
