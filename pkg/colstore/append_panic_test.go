package colstore

import (
	"bytes"
	"errors"
	"strings"
	"testing"

	"github.com/lynxbase/lynxdb/internal/panicerr"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

func TestAppendPanicPreservesAcknowledgedRows(t *testing.T) {
	t.Parallel()
	s, err := OpenStore(t.TempDir(), StoreOptions{TimeField: "ts", FlushInterval: -1})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	const first = `{"n":1,"ts":1700000000}`
	const next = `{"n":2,"ts":1700000001}`
	if _, err := s.Append([]byte(first)); err != nil {
		t.Fatal(err)
	}

	// The first piece fits. Leave a timestamp without a value so the
	// second piece panics after one complete row and one partial row.
	const row = `{"n":3}`
	piece := row + strings.Repeat(" ", appendPiece-len(row))
	b := s.loadShards()[0].batch
	b.Lookup("ts", vec.KindInt).AppendPlaces(b.Rows+2, 1)
	done, err := s.AppendRows([]byte(piece+"\n{\"n\":100}\n{\"n\":200}"), 1700000000_000000000, Intake{})
	p, ok := errors.AsType[*panicerr.Error](err)
	if !ok || !bytes.Contains(p.Stack, []byte("rowTime")) || done.Rows != 1 || done.Unprocessed != 2 {
		t.Fatalf("expected a panic reading the row time, got %+v, %v", done, err)
	}

	if _, err := s.Append([]byte(next)); err != nil {
		t.Fatal(err)
	}
	disk, buffered := s.StatsSnapshot()
	disk.Release()
	if buffered.Rows != 3 || buffered.Bytes != int64(len(first)+len(piece)+len(next)) ||
		buffered.First != 1700000000_000000000 || buffered.Last != 1700000001_000000000 {
		t.Fatalf("unexpected buffered events after panic: %+v", buffered)
	}
	check := func() {
		t.Helper()
		snap, err := s.ReadSnapshot(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		defer snap.Release()
		if rows, sum, _ := sumN(t, snap, ScanOptions{}); rows != 3 || sum != 6 {
			t.Fatalf("got %d rows with sum %d, want 3 rows with sum 6", rows, sum)
		}
	}
	check()
	if err := s.Sync(); err != nil {
		t.Fatal(err)
	}
	check()
}
