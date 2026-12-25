package export_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lynxbase/lynxdb/pkg/auth"
	"github.com/lynxbase/lynxdb/pkg/export"
	"github.com/lynxbase/lynxdb/pkg/mem"
	"github.com/lynxbase/lynxdb/pkg/objstore"
)

func TestS3MultipartSink_503SlowDownRetrySucceeds(t *testing.T) {
	memStore := objstore.NewMemStore()
	faultStore := objstore.NewFaultStore(memStore)

	var slowDowns atomic.Int64
	faultStore.SetHook(func(op objstore.Op, _ string, seq int64) objstore.FaultAction {
		// Inject 503 SlowDown on the first two UploadPart calls.
		if op == objstore.OpUploadPart && (seq == 0 || seq == 2) {
			slowDowns.Add(1)
			return objstore.FaultAction{Err: fmt.Errorf("503 SlowDown: %w", objstore.ErrThrottled)}
		}
		return objstore.FaultAction{}
	})

	const partSize = 64 << 10 // 64 KiB parts for fast deterministic multi-part test
	sink, err := export.NewS3MultipartSink(export.S3SinkOptions{
		Store:          faultStore,
		Prefix:         "exports/retry/",
		PartSize:       partSize,
		ForceMultipart: true,
		RetryAttempts:  5,
		BaseBackoff:    time.Millisecond,
		MaxBackoff:     5 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}

	ctx := context.Background()
	pw, err := sink.OpenPart(ctx, "part-00000-0000.parquet")
	if err != nil {
		t.Fatal(err)
	}

	// Write 3.5 parts worth of deterministic payload.
	payload := make([]byte, partSize*3+partSize/2)
	for i := range payload {
		payload[i] = byte((i*31 + 17) & 0xff)
	}
	wantSum := sha256.Sum256(payload)

	for off := 0; off < len(payload); off += 13 << 10 {
		end := min(off+(13<<10), len(payload))
		if _, err := pw.Write(payload[off:end]); err != nil {
			t.Fatalf("Write at %d: %v", off, err)
		}
	}
	committed, err := pw.Commit(ctx)
	if err != nil {
		t.Fatalf("Commit: %v", err)
	}
	if committed.Bytes != int64(len(payload)) {
		t.Fatalf("committed bytes = %d, want %d", committed.Bytes, len(payload))
	}
	if slowDowns.Load() != 2 {
		t.Fatalf("expected 2 injected 503 SlowDown faults, got %d", slowDowns.Load())
	}

	got, _, err := memStore.Get(ctx, committed.Path, objstore.GetOptions{})
	if err != nil {
		t.Fatalf("Get committed object: %v", err)
	}
	if sha256.Sum256(got) != wantSum {
		t.Fatalf("checksum mismatch after 503 SlowDown retry")
	}
	if active := memStore.ActiveMultipartUploads(); len(active) != 0 {
		t.Fatalf("leaked active multipart uploads: %v", active)
	}
}

func TestS3MultipartSink_Fatal403AndCancelAbortsAll8Shards(t *testing.T) {
	for _, mode := range []string{"fatal_403", "context_cancel"} {
		t.Run(mode, func(t *testing.T) {
			memStore := objstore.NewMemStore()
			faultStore := objstore.NewFaultStore(memStore)

			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()

			const shards = 8
			const partSize = 32 << 10
			var partCalls atomic.Int64

			faultStore.SetHook(func(op objstore.Op, _ string, _ int64) objstore.FaultAction {
				if op == objstore.OpUploadPart {
					n := partCalls.Add(1)
					if mode == "fatal_403" && n >= 4 {
						return objstore.FaultAction{Err: fmt.Errorf("HTTP 403 AccessDenied: %w", objstore.ErrAccessDenied)}
					}
					if mode == "context_cancel" && n >= 4 {
						cancel()
						return objstore.FaultAction{Delay: 2 * time.Millisecond}
					}
				}
				return objstore.FaultAction{}
			})

			sink, err := export.NewS3MultipartSink(export.S3SinkOptions{
				Store:               faultStore,
				Prefix:              "exports/abort-test/",
				PartSize:            partSize,
				MaxInFlightPerShard: 2,
				MaxGlobalInFlight:   16,
				ForceMultipart:      true,
				RetryAttempts:       3,
				BaseBackoff:         time.Millisecond,
			})
			if err != nil {
				t.Fatal(err)
			}

			writers := make([]export.PartWriter, shards)
			for i := range shards {
				pw, err := sink.OpenPart(ctx, fmt.Sprintf("part-%05d-0000.parquet", i))
				if err != nil {
					t.Fatalf("OpenPart shard %d: %v", i, err)
				}
				writers[i] = pw
			}

			// Drive writes concurrently across all 8 active shards until failure/cancel.
			chunk := bytes.Repeat([]byte("x"), partSize+1024)
			var wg sync.WaitGroup
			var failed atomic.Int64
			for i := range shards {
				wg.Add(1)
				go func(pw export.PartWriter) {
					defer wg.Done()
					for range 4 {
						if _, err := pw.Write(chunk); err != nil {
							failed.Add(1)
							return
						}
					}
					if _, err := pw.Commit(ctx); err != nil {
						failed.Add(1)
					}
				}(writers[i])
			}
			wg.Wait()

			// Abort all remaining shards (simulating exporter cleanup on error/cancel).
			if err := sink.AbortAll(ctx); err != nil {
				t.Fatalf("AbortAll: %v", err)
			}

			if failed.Load() == 0 {
				t.Fatalf("expected at least one shard to fail under %s", mode)
			}
			if active := memStore.ActiveMultipartUploads(); len(active) != 0 {
				t.Fatalf("leaked active multipart uploads after %s: %v", mode, active)
			}
			if aborted := memStore.AbortedMultipartUploads(); len(aborted) != shards {
				t.Fatalf("aborted uploads = %d, want all %d shards aborted (%v)", len(aborted), shards, aborted)
			}
			if _, err := memStore.Head(context.Background(), "exports/abort-test/_SUCCESS"); !errors.Is(err, objstore.ErrNotFound) {
				t.Fatalf("expected _SUCCESS not written, got err=%v", err)
			}
		})
	}
}

func TestS3MultipartSink_BudgetAccountingReleasesCleanly(t *testing.T) {
	memStore := objstore.NewMemStore()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	budget := mem.NewBudget(4<<20, cancel) // 4 MiB tight budget

	const partSize = 256 << 10 // 256 KiB parts
	sink, err := export.NewS3MultipartSink(export.S3SinkOptions{
		Store:          memStore,
		Prefix:         "exports/budget/",
		PartSize:       partSize,
		Budget:         budget,
		ForceMultipart: true,
	})
	if err != nil {
		t.Fatal(err)
	}

	pw, err := sink.OpenPart(ctx, "part-00000-0000.parquet")
	if err != nil {
		t.Fatal(err)
	}
	block := bytes.Repeat([]byte("a"), 128<<10)
	for range 64 { // 8 MiB total > 4 MiB budget
		if _, err := pw.Write(block); err != nil {
			t.Fatalf("Write: %v", err)
		}
	}
	if _, err := pw.Commit(ctx); err != nil {
		t.Fatalf("Commit: %v", err)
	}
	if used := budget.Used(); used != 0 {
		t.Fatalf("budget leaked %d bytes after Commit", used)
	}
	if peak := budget.Peak(); peak > 4<<20 {
		t.Fatalf("peak budget %d exceeded 4 MiB limit", peak)
	}
}

func TestPolicyGuardAndByteSizes(t *testing.T) {
	dir := t.TempDir()
	deniedDir := t.TempDir()
	principal := auth.KeyInfo{ID: "k1"}

	// Default-deny when both allowlists are empty.
	emptyGuard := export.NewDefaultPolicyGuard(nil, nil)
	if _, err := emptyGuard.AuthorizeDestination(context.Background(), principal, "s3://bucket/out/"); !errors.Is(err, export.ErrForbidden) {
		t.Fatalf("empty guard s3: got %v, want ErrForbidden", err)
	}
	if _, err := emptyGuard.AuthorizeDestination(context.Background(), principal, "file://"+filepath.Join(dir, "out/")); !errors.Is(err, export.ErrForbidden) {
		t.Fatalf("empty guard file: got %v, want ErrForbidden", err)
	}

	guard := export.NewDefaultPolicyGuard([]string{"my-bucket/exports"}, []string{dir})

	// Allowed S3 prefix.
	dst, err := guard.AuthorizeDestination(context.Background(), principal, "s3://my-bucket/exports/2026/")
	if err != nil {
		t.Fatalf("allowed s3: %v", err)
	}
	if dst.Bucket != "my-bucket" || dst.Prefix != "exports/2026/" || dst.SingleFile {
		t.Fatalf("unexpected resolved s3 dst: %+v", dst)
	}

	// Disallowed S3 prefix.
	if _, err := guard.AuthorizeDestination(context.Background(), principal, "s3://my-bucket/private/"); !errors.Is(err, export.ErrForbidden) {
		t.Fatalf("disallowed s3 prefix: got %v, want ErrForbidden", err)
	}

	// Path traversal rejected.
	if _, err := guard.AuthorizeDestination(context.Background(), principal, "s3://my-bucket/exports/../private/"); !errors.Is(err, export.ErrInvalidSpec) {
		t.Fatalf("s3 traversal: got %v, want ErrInvalidSpec", err)
	}

	// Allowed local file.
	localOut := filepath.Join(dir, "sub", "out.parquet")
	dst, err = guard.AuthorizeDestination(context.Background(), principal, "file://"+localOut)
	if err != nil {
		t.Fatalf("allowed local: %v", err)
	}
	if !dst.SingleFile {
		t.Fatalf("expected SingleFile=true for %s", localOut)
	}

	// Symlink escape rejected.
	link := filepath.Join(dir, "escape")
	if err := os.Symlink(deniedDir, link); err == nil {
		if _, err := guard.AuthorizeDestination(context.Background(), principal, "file://"+filepath.Join(link, "pwn.parquet")); !errors.Is(err, export.ErrForbidden) {
			t.Fatalf("symlink escape: got %v, want ErrForbidden", err)
		}
	}

	// ParseByteSize coverage.
	for raw, want := range map[string]int64{
		"256mb":   256 << 20,
		"256mib":  256 << 20,
		"1gb":     1 << 30,
		"512kb":   512 << 10,
		"1048576": 1048576,
		"64m":     64 << 20,
		"1024b":   1024,
	} {
		got, err := export.ParseByteSize(raw)
		if err != nil || got != want {
			t.Errorf("ParseByteSize(%q) = (%d, %v), want (%d, nil)", raw, got, err, want)
		}
	}
}
