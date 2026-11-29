package parquet

import (
	"bytes"
	"context"
	"encoding/json"
	"math"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/colstore/shred"
	"github.com/lynxbase/lynxdb/pkg/colstore/variant"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

// collect is a sink that keeps every batch.
type collect struct {
	mu      sync.Mutex
	batches []*shred.Batch
	opts    shred.Options
}

func (c *collect) Batch() *shred.Batch { return shred.NewBatch(c.opts) }

func (c *collect) Put(b *shred.Batch) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if b.Rows > 0 {
		c.batches = append(c.batches, b)
	}

	return nil
}

// bigInt is the digits of an integer that does not fit int64.
type bigInt string

// event is a row as path -> value, with _time its time in nanoseconds.
type event map[string]any

func decodeVariant(t testing.TB, v []byte) any {
	t.Helper()
	text, err := variant.AppendJSON(nil, v)
	if err != nil {
		t.Fatal(err)
	}
	dec := json.NewDecoder(bytes.NewReader(text))
	dec.UseNumber()
	var x any
	if err := dec.Decode(&x); err != nil {
		t.Fatal(err)
	}

	return numbers(x)
}

func numbers(x any) any {
	switch v := x.(type) {
	case json.Number:
		s := v.String()
		if !strings.ContainsAny(s, ".eE") {
			if i, err := strconv.ParseInt(s, 10, 64); err == nil {
				return i
			}

			return bigInt(s)
		}
		f, _ := strconv.ParseFloat(s, 64)

		return f
	case []any:
		for i := range v {
			v[i] = numbers(v[i])
		}
	case map[string]any:
		for k := range v {
			v[k] = numbers(v[k])
		}
	}

	return x
}

// eventsOf returns the rows of the batches, ordered by the column id when
// they have one.
func eventsOf(t testing.TB, batches []*shred.Batch) []event {
	t.Helper()
	var out []event
	for _, b := range batches {
		rows := make([]event, b.Rows)
		for i := range rows {
			rows[i] = event{"_time": b.Times[i]}
		}
		for _, c := range b.Columns() {
			for i := 0; i < c.Count; i++ {
				var v any
				switch c.Kind {
				case vec.KindBool:
					v = c.Bools[i] == 1
				case vec.KindInt:
					v = c.Ints[i]
				case vec.KindFloat:
					v = c.Floats[i]
				case vec.KindString:
					v = string(c.Bytes(i))
				case vec.KindVariant:
					v = decodeVariant(t, c.Bytes(i))
				}
				row := rows[c.Row(i)]
				if _, dup := row[c.Path]; dup {
					t.Fatalf("row %d has two values for %s", c.Row(i), c.Path)
				}
				row[c.Path] = v
			}
		}
		out = append(out, rows...)
	}
	sort.SliceStable(out, func(i, j int) bool {
		a, _ := out[i]["id"].(int64)
		b, _ := out[j]["id"].(int64)

		return a < b
	})

	return out
}

func readFile(t testing.TB, path string, opts Options) ([]event, Summary, error) {
	t.Helper()
	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	st, err := f.Stat()
	if err != nil {
		t.Fatal(err)
	}
	sink := &collect{}
	sum, err := Read(context.Background(), f, st.Size(), opts, sink)

	return eventsOf(t, sink.batches), sum, err
}

func TestDumpFile(t *testing.T) {
	path := os.Getenv("PARQUET_DUMP")
	if path == "" {
		t.Skip()
	}
	events, sum, err := readFile(t, path, Options{TimeFields: []string{"_time", "timestamp", "@timestamp", "time", "ts"}, Since: math.MinInt64})
	t.Logf("summary %+v err %v", sum, err)
	for _, e := range events {
		text, _ := json.Marshal(e)
		t.Logf("%s", text)
	}
}
