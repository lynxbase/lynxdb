package colstore

import (
	"bytes"
	"runtime/debug"
	"testing"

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

	// Leave the second incoming timestamp without a value. Reading the
	// time panics after one complete row and one partial row in this piece.
	b := s.shards[0].batch
	b.Lookup("ts", vec.KindInt).AppendPlaces(b.Rows+1, 1)
	func() {
		defer func() {
			if v := recover(); v == nil || !bytes.Contains(debug.Stack(), []byte("rowTime")) {
				t.Fatalf("expected a panic reading the row time, got %v", v)
			}
		}()
		_, _ = s.Append([]byte("{\"n\":100}\n{\"n\":200}"))
	}()

	if _, err := s.Append([]byte(next)); err != nil {
		t.Fatal(err)
	}
	disk, buffered := s.StatsSnapshot()
	disk.Release()
	if buffered.Rows != 2 || buffered.Bytes != int64(len(first)+len(next)) ||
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
		if rows, sum, _ := sumN(t, snap, ScanOptions{}); rows != 2 || sum != 3 {
			t.Fatalf("got %d rows with sum %d, want 2 rows with sum 3", rows, sum)
		}
	}
	check()
	if err := s.Sync(); err != nil {
		t.Fatal(err)
	}
	check()
}
