package database

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/lynxbase/lynxdb/internal/panicerr"
	"github.com/lynxbase/lynxdb/pkg/engine/columnar"
	"github.com/lynxbase/lynxdb/pkg/ingest/parquet"
)

func fixture(t *testing.T, name string) []byte {
	t.Helper()
	data, err := os.ReadFile(filepath.Join("..", "ingest", "parquet", "testdata", name))
	if err != nil {
		t.Fatal(err)
	}

	return data
}

func TestLoadParquet(t *testing.T) {
	db := openTest(t, Config{})
	data := fixture(t, "duckdb.parquet")
	done, err := db.LoadParquet(context.Background(), "pq", bytes.NewReader(data), int64(len(data)), ParquetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if done.Rows != 3 || done.Expired != 0 || !reflect.DeepEqual(done.Combined, []string{"host.name"}) {
		t.Fatalf("loaded %+v", done)
	}
	if st, _ := db.Index("pq"); st.Ingested.Events != 3 || st.Ingested.Bytes != int64(len(data)) {
		t.Fatalf("Parquet ingest: %+v", st.Ingested)
	}
	got := run(t, db, "source=pq | where id = 0 | fields _time, i64, f64, b, s, ts, li, m.host.name, host.name", QueryOptions{})
	want := []string{`{"_time":"2024-05-01T12:34:56.789Z","i64":-64,"f64":2.25,"b":true,"s":"hello",` +
		`"ts":"2024-05-01T12:34:56.789Z","li":[1,2,3],"m.host.name":"web-1","host.name":["flat","nested"]}`}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got  %v\nwant %v", got, want)
	}
	if got := run(t, db, "source=pq nested | fields id", QueryOptions{}); !reflect.DeepEqual(got, []string{`{"id":0}`}) {
		t.Fatalf("search in a combined field: %v", got)
	}
	if got := run(t, db, "source=pq | where u64 > 60 | stats count()", QueryOptions{}); !reflect.DeepEqual(got, []string{`{"count()":1}`}) {
		t.Fatalf("typed comparison: %v", got)
	}
}

func TestLoadParquetFromABody(t *testing.T) {
	db := openTest(t, Config{Retention: 24 * time.Hour})
	data := fixture(t, "pyarrow.parquet")
	// Every row is years older than the retention.
	done, err := db.LoadParquetFrom(context.Background(), "", bytes.NewReader(data), ParquetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if done.Rows != 0 || done.Expired != 3 || db.Expired() != 3 {
		t.Fatalf("loaded %+v, expired %d", done, db.Expired())
	}
	if names := db.Names(); len(names) != 0 {
		t.Fatalf("expired rows created indexes %v", names)
	}
	zero := time.Duration(0)
	if _, _, err := db.CreateIndex("archive", columnar.Settings{Retention: &zero}); err != nil {
		t.Fatal(err)
	}
	done, err = db.LoadParquetFrom(t.Context(), "archive", bytes.NewReader(data), ParquetOptions{})
	if err != nil || done.Rows != 3 || done.Expired != 0 || db.Expired() != 3 {
		t.Fatalf("archive: %+v, expired %d, error %v", done, db.Expired(), err)
	}
	if ok, err := db.SetRetention("archive", nil); !ok || err != nil {
		t.Fatalf("restore server retention: %v %v", ok, err)
	}
	done, err = db.LoadParquetFrom(t.Context(), "archive", bytes.NewReader(data), ParquetOptions{})
	if err != nil || done.Rows != 0 || done.Expired != 3 || db.Expired() != 6 {
		t.Fatalf("inherited retention: %+v, expired %d, error %v", done, db.Expired(), err)
	}
	st, _ := db.Index("archive")
	if st.Ingested.Events != 3 || st.Ingested.Refused != 3 || st.Ingested.Bytes != 2*int64(len(data)) {
		t.Fatalf("archive totals across retention change: %+v", st.Ingested)
	}
	entries, _ := os.ReadDir(filepath.Join(db.core.Dir(), spoolDir))
	if len(entries) != 0 {
		t.Fatalf("the body stayed: %v", entries)
	}
}

func TestDamagedParquetStoresNothing(t *testing.T) {
	db := openTest(t, Config{})
	data := fixture(t, "duckdb.parquet")
	cut := data[:len(data)-10]
	if _, err := db.LoadParquet(context.Background(), "pq", bytes.NewReader(cut), int64(len(cut)), ParquetOptions{}); err == nil {
		t.Fatal("a cut file loaded")
	}
	broken := errors.New("connection reset")
	_, err := db.LoadParquetFrom(context.Background(), "pq", &failingReader{data[:100], broken}, ParquetOptions{})
	if !errors.Is(err, ErrBody) || !errors.Is(err, broken) {
		t.Fatalf("a body cut short: %v", err)
	}
	if _, ok := db.Index("pq"); ok {
		t.Fatal("failed loads created an index")
	}
}

type panicReaderAt struct{}

func (panicReaderAt) ReadAt([]byte, int64) (int, error) { panic("private file contents") }

func TestParquetPanicReleasesIndex(t *testing.T) {
	var logs bytes.Buffer
	db := openTest(t, Config{Logger: slog.New(slog.NewJSONHandler(&logs, &slog.HandlerOptions{Level: slog.LevelError}))})
	data := fixture(t, "duckdb.parquet")
	size := int64(len(data))
	before := panicerr.Total()
	_, err := db.LoadParquet(t.Context(), "pq", panicReaderAt{}, size, ParquetOptions{})
	if !parquet.IsFileError(err) || strings.Contains(err.Error(), "private file contents") {
		t.Fatalf("unexpected file error: %v", err)
	}
	var log struct{ Panic, Index, Stack string }
	if panicerr.Total() != before+1 || json.Unmarshal(logs.Bytes(), &log) != nil ||
		log.Index != "pq" || log.Panic != "private file contents" || !strings.Contains(log.Stack, "panicReaderAt.ReadAt") {
		t.Fatalf("expected one panic with stack, got %s", logs.String())
	}
	if _, ok := db.Index("pq"); ok {
		t.Fatal("failed load published the index")
	}
	done, err := db.LoadParquet(t.Context(), "pq", bytes.NewReader(data), size, ParquetOptions{})
	if err != nil || done.Rows != 3 {
		t.Fatalf("next load: %+v, %v", done, err)
	}
}

// failingReader yields data, then fails with err.
type failingReader struct {
	data []byte
	err  error
}

func (r *failingReader) Read(p []byte) (int, error) {
	if len(r.data) == 0 {
		return 0, r.err
	}
	n := copy(p, r.data)
	r.data = r.data[n:]

	return n, nil
}
