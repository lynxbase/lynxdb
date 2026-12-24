package manifest

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
)

func TestLocalStoreLifecycleRewriteAndRecovery(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	ctx := context.Background()

	st := NewLocalStore(LocalOptions{
		Dir:          dir,
		RewriteAfter: 4,
		SyncFile:     func(*os.File) error { return nil },
	})
	snap, err := st.Open(ctx)
	if err != nil {
		t.Fatalf("Open empty: %v", err)
	}
	if snap.Seq != 0 || len(snap.Parts) != 0 || snap.WriterEpoch != 1 {
		t.Fatalf("unexpected empty snapshot: %+v", snap)
	}

	var keys []string
	for i := range 10 {
		p := makeTestPartEntry(i)
		p.Location = LocationLocal
		keys = append(keys, p.Key)
		var rem []RetiredEntry
		if i > 0 && i%3 == 0 {
			rem = []RetiredEntry{{Key: keys[i-1], Location: LocationLocal, Size: 100, RetiredAtMs: 1000, RetiredAtSeq: uint64(i + 1)}}
		}
		seq, cerr := st.Commit(ctx, CommitDelta{
			Add:             []PartEntry{p},
			Remove:          rem,
			WALWatermarkSeq: uint64(i * 10),
			NextRunID:       uint64(i + 2),
		})
		if cerr != nil {
			t.Fatalf("Commit %d: %v", i, cerr)
		}
		if seq != uint64(i+1) {
			t.Fatalf("seq = %d, want %d", seq, i+1)
		}
	}

	deltas, headSeq, err := st.Poll(ctx, 7)
	if err != nil {
		t.Fatalf("Poll: %v", err)
	}
	if headSeq != 10 || len(deltas) != 3 {
		t.Fatalf("Poll = (%d deltas, head=%d), want (3, 10)", len(deltas), headSeq)
	}

	if err := st.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// Append a partial torn LXMF record to MANIFEST and verify Open truncates it cleanly.
	manifestPath := filepath.Join(dir, LocalManifestName)
	before, err := os.ReadFile(manifestPath)
	if err != nil {
		t.Fatalf("ReadFile: %v", err)
	}
	tornRec := DeltaRecord{
		Seq:         11,
		ParentSeq:   10,
		WriterEpoch: 1,
		Add:         []PartEntry{makeTestPartEntry(99)},
	}
	tornBytes, err := EncodeRecord(nil, &tornRec, false)
	if err != nil {
		t.Fatalf("EncodeRecord torn: %v", err)
	}
	if err := os.WriteFile(manifestPath, append(append([]byte(nil), before...), tornBytes[:len(tornBytes)-5]...), 0o644); err != nil {
		t.Fatalf("WriteFile torn: %v", err)
	}

	st2 := NewLocalStore(LocalOptions{
		Dir:      dir,
		SyncFile: func(*os.File) error { return nil },
	})
	snap2, err := st2.Open(ctx)
	if err != nil {
		t.Fatalf("Open after torn append: %v", err)
	}
	defer st2.Close()

	// 10 added minus 3 removed (at i=3, 6, 9) = 7 live parts.
	if snap2.Seq != 10 || len(snap2.Parts) != 7 || snap2.WriterEpoch != 2 {
		t.Fatalf("reopened snapshot = %+v, want seq=10 parts=7 epoch=2", snap2)
	}
	if st2.Epoch() != 2 {
		t.Fatalf("Epoch = %d, want 2", st2.Epoch())
	}

	// Corrupt end mark by truncating MANIFEST shorter than MANIFEST.end claims.
	_ = st2.Close()
	if err := os.WriteFile(manifestPath, before[:len(before)/2], 0o644); err != nil {
		t.Fatalf("WriteFile truncated: %v", err)
	}
	st3 := NewLocalStore(LocalOptions{Dir: dir})
	if _, err := st3.Open(ctx); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("Open truncated below EndMark: got %v, want ErrCorrupt", err)
	}
}
