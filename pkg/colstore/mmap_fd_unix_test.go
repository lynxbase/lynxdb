//go:build unix

package colstore

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/colstore/part"
)

func countOpenFDs(t testing.TB) int {
	t.Helper()
	fdDir := "/dev/fd"
	if runtime.GOOS == "linux" {
		fdDir = "/proc/self/fd"
	}
	entries, err := os.ReadDir(fdDir)
	if err != nil {
		t.Fatalf("read %s: %v", fdDir, err)
	}
	return len(entries)
}

func TestPostMmapFDClosureLocalPartsAndSidecars(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "table")
	d, err := OpenDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()

	const numParts = 160
	baseFDs := countOpenFDs(t)

	files := make([]*PartFile, numParts)
	for i := range numParts {
		files[i] = writePartFile(t, d, i*10, 10, fmt.Sprintf("p%d", i))
		if err := files[i].park(); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := d.Commit(files, nil); err != nil {
		t.Fatal(err)
	}

	afterCommitFDs := countOpenFDs(t)
	if delta := afterCommitFDs - baseFDs; delta > 16 {
		t.Fatalf("open FDs grew by %d after committing %d mapped parts (base=%d after=%d)", delta, numParts, baseFDs, afterCommitFDs)
	}

	// Reopen the directory from disk to verify startup openManyEntries also keeps FDs O(1).
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}
	d, err = OpenDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()

	afterReopenFDs := countOpenFDs(t)
	if delta := afterReopenFDs - baseFDs; delta > 16 {
		t.Fatalf("open FDs grew by %d after reopening %d mapped parts (base=%d after=%d)", delta, numParts, baseFDs, afterReopenFDs)
	}
	if rows, _ := rowsAndSum(t, d); rows != numParts*10 {
		t.Fatalf("rows = %d, want %d", rows, numParts*10)
	}

	// Also verify openStagedFile and OpenLocalBlobSidecar close FDs immediately after mmap.
	stagedDir := t.TempDir()
	var stagedHandles []*Handle
	var sidecars []*part.LocalFileBlobSidecarSource
	defer func() {
		for _, h := range stagedHandles {
			h.unref()
		}
		for _, sc := range sidecars {
			_ = sc.Close()
		}
	}()

	payload := bytes.Repeat([]byte("blob-sidecar-payload-0123456789"), 256)
	beforeExtraFDs := countOpenFDs(t)
	for i := range 64 {
		pf := writePartFile(t, d, i, 4, "staged")
		stagedPath := filepath.Join(stagedDir, fmt.Sprintf("staged-%03d.part", i))
		if err := pf.seal(stagedPath); err != nil {
			t.Fatal(err)
		}
		h, _, err := d.openStagedFile(stagedPath, filepath.Base(stagedPath), PartMeta{})
		if err != nil {
			t.Fatal(err)
		}
		h.refs.Store(1)
		stagedHandles = append(stagedHandles, h)

		sink := &part.LocalBlobSidecarSink{Dir: stagedDir, Name: fmt.Sprintf("sc-%03d.lxblob", i)}
		ref, err := sink.WriteBlobSidecar(bytes.NewReader(payload), uint64(len(payload)), [16]byte{})
		if err != nil {
			t.Fatal(err)
		}
		sc, err := part.OpenLocalBlobSidecar(sink.Path, ref.Name)
		if err != nil {
			t.Fatal(err)
		}
		if view, err := sc.PinRange(context.Background(), 0, 16); err != nil || len(view.Data) != 16 {
			t.Fatalf("sidecar read failed: %v", err)
		}
		sidecars = append(sidecars, sc)
	}
	afterExtraFDs := countOpenFDs(t)
	if delta := afterExtraFDs - beforeExtraFDs; delta > 16 {
		t.Fatalf("open FDs grew by %d after opening 64 staged parts + 64 sidecars (before=%d after=%d)", delta, beforeExtraFDs, afterExtraFDs)
	}
}
