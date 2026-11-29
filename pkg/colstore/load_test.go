package colstore

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// storedRows returns the rows that a query sees in s now.
func storedRows(t *testing.T, s *Store) uint64 {
	t.Helper()
	snap, err := s.ReadSnapshot(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer snap.Release()
	var rows uint64
	for _, h := range snap.Parts() {
		rows += h.Rows
	}

	return rows
}

// loadDocs puts batches of count documents each, numbered from first, and
// checks that none of them is visible before the load ends.
func loadDocs(t *testing.T, s *Store, l *Loader, first, batches, count int) error {
	t.Helper()
	for i := range batches {
		b := l.Batch()
		docs := storeDocs(first+i*count, count)
		for _, line := range strings.Split(strings.TrimSpace(string(docs)), "\n") {
			if err := b.AddJSON([]byte(line), l.At); err != nil {
				t.Fatal(err)
			}
		}
		b.Bytes = len(docs)
		if err := l.Put(b); err != nil {
			return err
		}
		if n := storedRows(t, s); n != 0 {
			t.Fatalf("%d rows of an unfinished load are visible", n)
		}
	}

	return nil
}

func TestLoadPublishesItsRowsTogether(t *testing.T) {
	skipSyncs(t)
	path := filepath.Join(t.TempDir(), "store")
	// A budget this small writes many runs before the load ends.
	s, err := OpenStore(path, StoreOptions{SortKey: []string{"svc"}, BlockRows: 64, BufferBytes: 8 << 10, MergeFanIn: -1})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	err = s.Load(context.Background(), 0, 0, func(l *Loader) error { return loadDocs(t, s, l, 0, 40, 100) })
	if err != nil {
		t.Fatal(err)
	}
	if n := storedRows(t, s); n != 4000 {
		t.Fatalf("%d rows visible after the load, want 4000", n)
	}
	snap, _ := s.ReadSnapshot(context.Background())
	shapes := runShapes(t, snap)
	snap.Release()
	if len(shapes) < 4 {
		t.Fatalf("the load wrote %d runs; a small budget should write many", len(shapes))
	}
}

func TestLoadThatFailsKeepsNothing(t *testing.T) {
	skipSyncs(t)
	path := filepath.Join(t.TempDir(), "store")
	s, err := OpenStore(path, StoreOptions{BlockRows: 64, BufferBytes: 8 << 10, MergeFanIn: -1})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	broken := errors.New("row group 3: cut short")
	err = s.Load(context.Background(), 0, 0, func(l *Loader) error {
		if err := loadDocs(t, s, l, 0, 30, 100); err != nil {
			return err
		}

		return broken
	})
	if !errors.Is(err, broken) {
		t.Fatalf("Load = %v, want the error of fill", err)
	}
	if n := storedRows(t, s); n != 0 {
		t.Fatalf("%d rows of a failed load are visible", n)
	}
	entries, _ := os.ReadDir(path)
	for _, e := range entries {
		if strings.HasSuffix(e.Name(), partSuffix) || strings.HasSuffix(e.Name(), tmpSuffix) {
			t.Fatalf("a failed load left %s", e.Name())
		}
	}
	// A load after it stores its rows once.
	if err := s.Load(context.Background(), 0, 0, func(l *Loader) error { return loadDocs(t, s, l, 0, 3, 100) }); err != nil {
		t.Fatal(err)
	}
	if n := storedRows(t, s); n != 300 {
		t.Fatalf("%d rows after loading again, want 300", n)
	}
}

func TestLoadStopsWhenTheStoreCloses(t *testing.T) {
	skipSyncs(t)
	s, err := OpenStore(filepath.Join(t.TempDir(), "store"), StoreOptions{BlockRows: 64, BufferBytes: 8 << 10})
	if err != nil {
		t.Fatal(err)
	}
	closed := make(chan error, 1)
	err = s.Load(context.Background(), 0, 0, func(l *Loader) error {
		if err := loadDocs(t, s, l, 0, 2, 100); err != nil {
			return err
		}
		go func() { closed <- s.Close() }()
		for i := 0; ; i++ {
			b := l.Batch()
			if err := b.AddJSON([]byte(`{"n":1}`), l.At); err != nil {
				t.Fatal(err)
			}
			b.Bytes = 1 << 10
			if err := l.Put(b); err != nil {
				return err
			}
		}
	})
	if !errors.Is(err, ErrClosed) {
		t.Fatalf("Load = %v, want ErrClosed", err)
	}
	if err := <-closed; err != nil {
		t.Fatal(err)
	}
	if err := s.Load(context.Background(), 0, 0, func(*Loader) error { return nil }); !errors.Is(err, ErrClosed) {
		t.Fatalf("Load on a closed store = %v", err)
	}
}

func TestLoadOnOneCore(t *testing.T) {
	skipSyncs(t)
	s, err := OpenStore(filepath.Join(t.TempDir(), "store"), StoreOptions{SortKey: []string{"svc"}, BlockRows: 64, BufferBytes: 8 << 10, MergeFanIn: -1})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	// The producer and the writes of the runs take turns on the one core;
	// the producer gives it back before Put, which may wait for a write.
	err = s.Load(context.Background(), 0, 1, func(l *Loader) error {
		for i := range 20 {
			l.Enter()
			b := l.Batch()
			docs := storeDocs(i*100, 100)
			for _, line := range strings.Split(strings.TrimSpace(string(docs)), "\n") {
				if err := b.AddJSON([]byte(line), l.At); err != nil {
					t.Fatal(err)
				}
			}
			b.Bytes = len(docs)
			l.Leave()
			if err := l.Put(b); err != nil {
				return err
			}
		}

		return nil
	})
	if err != nil || storedRows(t, s) != 2000 {
		t.Fatalf("Load = %v, %d rows", err, storedRows(t, s))
	}
}
