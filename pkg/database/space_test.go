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

	"github.com/lynxbase/lynxdb/pkg/spill"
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

func TestSpillAbortsBeforeDataDirCrossesMinFreeSpace(t *testing.T) {
	dir := t.TempDir()
	free, err := freeSpace(dir)
	if err != nil {
		t.Fatalf("freeSpace: %v", err)
	}
	// Configure min_free_space slightly below actual free space so ingest stays
	// healthy while spill's same-volume safety margin sits above free space.
	const headroom = 16 << 20
	if free <= 2*headroom {
		t.Skipf("volume free space %d too small for headroom test", free)
	}
	minFree := int64(free - headroom)
	db := openTest(t, Config{
		Dir:           dir,
		DataDir:       dir,
		MinFreeSpace:  minFree,
		FlushInterval: time.Hour,
	})
	if db.Health().LowSpace {
		t.Fatalf("expected healthy ingest with free=%d > min_free_space=%d", free, minFree)
	}
	q := db.SpillQuota()
	if q == nil || !q.SharesDataVolume() {
		t.Fatalf("expected SpillQuota sharing data volume, got %+v", q)
	}
	// Attempting to spill must fail with ErrSpillDiskFull well before data_dir
	// crosses storage.min_free_space, leaving ingest uninterrupted.
	if err := q.Reserve(4 << 20); !errors.Is(err, spill.ErrSpillDiskFull) {
		t.Fatalf("SpillQuota.Reserve = %v, want ErrSpillDiskFull", err)
	}
	db.checkSpace()
	if db.Health().LowSpace {
		t.Fatal("ingest should remain healthy after spill aborted for headroom")
	}
	if _, err := db.AppendObjects("web", []byte(`{"msg":"ingest keeps moving"}`+"\n")); err != nil {
		t.Fatalf("ingest failed after spill abort: %v", err)
	}
	if err := db.Sync(); err != nil {
		t.Fatalf("Sync failed after spill abort: %v", err)
	}
}
