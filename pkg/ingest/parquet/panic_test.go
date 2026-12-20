package parquet

import (
	"bytes"
	"errors"
	"log/slog"
	"os"
	"strings"
	"testing"

	"github.com/lynxbase/parquet-go"

	"github.com/lynxbase/lynxdb/internal/panicerr"
	"github.com/lynxbase/lynxdb/pkg/colstore/shred"
)

const panicValue = "private event data"

type panicReader struct {
	*bytes.Reader
	fail bool
}

func (r *panicReader) ReadAt(buf []byte, off int64) (int, error) {
	if r.fail {
		panic(panicValue)
	}
	return r.Reader.ReadAt(buf, off)
}

type panicSink struct {
	collect
	reader     *panicReader
	fail       string
	held, puts int
}

func (s *panicSink) Batch() *shred.Batch {
	if s.fail == "Batch" {
		panic(panicValue)
	}
	return s.collect.Batch()
}

func (s *panicSink) Enter() {
	s.held++
	if s.fail == "page" || s.fail == "page and cleanup" {
		s.reader.fail = true
	}
}

func (s *panicSink) Leave() {
	s.held--
	if s.fail == "Leave" || s.fail == "cleanup" {
		panic(panicValue)
	}
}

func (s *panicSink) Put(b *shred.Batch) error {
	s.puts++
	if s.fail == "Put" || s.fail == "cleanup" || s.fail == "page and cleanup" {
		panic(panicValue)
	}
	return s.collect.Put(b)
}

func TestReadPanic(t *testing.T) {
	data, err := os.ReadFile("testdata/duckdb.parquet")
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		point, frame string
		puts         int
	}{
		{"footer", "ReadAt", 0},
		{"page", "ReadAt", 1},
		{"page and cleanup", "ReadAt", 1},
		{"Batch", "(*panicSink).Batch", 0},
		{"Put", "(*panicSink).Put", 1},
		{"Leave", "(*panicSink).Leave", 1},
		{"cleanup", "(*panicSink).Leave", 1},
	} {
		t.Run(tc.point, func(t *testing.T) {
			reader := &panicReader{Reader: bytes.NewReader(data), fail: tc.point == "footer"}
			s := &panicSink{reader: reader, fail: tc.point}
			_, err := Read(t.Context(), reader, reader.Size(), Options{Workers: 1}, s)
			p, ok := errors.AsType[*panicerr.Error](err)
			if !ok || p.Value != panicValue || !bytes.Contains(p.Stack, []byte(tc.frame)) || strings.Contains(err.Error(), panicValue) {
				t.Fatalf("want safe error with panic from %s, got %v", tc.frame, err)
			}
			switch tc.point {
			case "footer":
				if !errors.Is(err, ErrUnreadable) {
					t.Fatalf("footer error lost: %v", err)
				}
			case "page", "page and cleanup":
				if rg, ok := errors.AsType[*RowGroupError](err); !ok || rg.RowGroup != 0 {
					t.Fatalf("row group lost: %v", err)
				}
			default:
				if IsFileError(err) {
					t.Fatalf("sink panic blamed on the file: %v", err)
				}
			}
			if tc.point == "page and cleanup" || tc.point == "cleanup" {
				var log bytes.Buffer
				panicerr.ReportAll(slog.New(slog.NewTextHandler(&log, nil)), "panic", err)
				if strings.Count(log.String(), "level=ERROR") != 2 || !strings.Contains(log.String(), "(*panicSink).Put") {
					t.Fatalf("cleanup panic lost: %s", log.String())
				}
			}
			if s.puts != tc.puts || s.held != 0 || len(s.batches) != 0 {
				t.Fatalf("Put called %d times, cores held %d, batches accepted %d", s.puts, s.held, len(s.batches))
			}
			reader.fail, s.fail = false, ""
			sum, err := Read(t.Context(), reader, reader.Size(), Options{Workers: 1}, s)
			if err != nil || sum.Rows != 2 {
				t.Fatalf("next read: %+v, %v", sum, err)
			}
		})
	}
}

type failingPage struct {
	parquet.Page
	releases int
}

func (p *failingPage) Release() {
	p.releases++
	panic("release")
}

type failingPages struct {
	parquet.Pages
	closed bool
}

func (p *failingPages) Close() error {
	p.closed = true
	panic("close")
}

func TestReleasePanicClosesRemainingColumns(t *testing.T) {
	page := &failingPage{}
	first, last := &failingPages{}, &failingPages{}
	w := worker{
		cursors:     []*cursor{{page: page, pages: first}},
		timeCursors: []*cursor{{pages: last}},
	}
	var panics panicerr.Group
	var got []any
	w.release(&panics, func(err error) {
		got = append(got, err.(*panicerr.Error).Value)
	})
	if page.releases != 1 || !first.closed || !last.closed {
		t.Fatalf("releases %d, columns closed %v, %v", page.releases, first.closed, last.closed)
	}
	if len(got) != 3 || got[0] != "release" || got[1] != "close" || got[2] != "close" {
		t.Fatalf("panics %v", got)
	}
}
