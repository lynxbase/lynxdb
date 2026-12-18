//go:build unix

package database

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"golang.org/x/sys/unix"
)

func TestDiskFullStopsAllIndexesUntilWritesRecover(t *testing.T) {
	db := openTest(t, Config{FlushInterval: time.Hour})
	if _, err := db.AppendLines("web", []byte("first")); err != nil {
		t.Fatal(err)
	}
	if err := db.Sync(); err != nil {
		t.Fatal(err)
	}
	for i, errno := range []error{unix.ENOSPC, unix.EDQUOT} {
		if _, err := db.AppendLines("web", []byte("buffered")); err != nil {
			t.Fatal(err)
		}
		err := db.writeError(&os.PathError{Op: "write", Path: "index", Err: errno})
		if !errors.Is(err, ErrLowSpace) || !errors.Is(err, errno) || !db.Health().LowSpace {
			t.Fatalf("disk full: %v, health %+v", err, db.Health())
		}
		for _, index := range []string{"web", "other"} {
			if done, err := db.AppendObjects(index, []byte(`{"n":1}`)); !errors.Is(err, ErrLowSpace) || done.Rows != 0 {
				t.Fatalf("append to %s: %+v %v", index, done, err)
			}
		}
		if st, _ := db.Index("web"); st.Ingested.Refused != int64(i+1) {
			t.Fatalf("refused during low space: %+v", st.Ingested)
		}
		if _, err := db.LoadParquetFrom(t.Context(), "other", strings.NewReader(""), ParquetOptions{}); !errors.Is(err, ErrLowSpace) {
			t.Fatalf("Parquet ingest: %v", err)
		}
		if _, err := db.AttachPartition(t.Context(), "web", "absent"); !errors.Is(err, ErrLowSpace) {
			t.Fatalf("attach: %v", err)
		}
		parts, err := db.ListPartitions(t.Context(), "web")
		if err != nil || len(parts) != 1 || parts[0].Events != uint64(i+1) {
			t.Fatalf("committed partitions: %+v %v", parts, err)
		}
		if got := run(t, db, "source=web", QueryOptions{}); len(got) != i+2 {
			t.Fatalf("query during low space: %v", got)
		}
		db.checkSpace()
		if db.Health().LowSpace {
			t.Fatal("ingest did not recover")
		}
	}
	if _, err := db.AppendLines("other", []byte("second")); err != nil {
		t.Fatal(err)
	}
}

func TestCloseCountsUnwrittenEvents(t *testing.T) {
	db := openTest(t, Config{Dir: t.TempDir(), FlushInterval: time.Hour})
	if _, err := db.AppendLines("web", []byte("durable")); err != nil {
		t.Fatal(err)
	}
	if err := db.Sync(); err != nil {
		t.Fatal(err)
	}
	if _, err := db.AppendLines("web", []byte("two\nthree")); err != nil {
		t.Fatal(err)
	}
	dir := filepath.Join(db.core.Dir(), "web")
	if err := os.Rename(dir, dir+".offline"); err != nil {
		t.Fatal(err)
	}
	if err := db.Sync(); err == nil || errors.Is(err, ErrLowSpace) {
		t.Fatalf("missing directory: %v", err)
	}
	if err := db.Close(); err == nil || !strings.Contains(err.Error(), "dropped 2 buffered events") {
		t.Fatalf("close: %v", err)
	}
}
