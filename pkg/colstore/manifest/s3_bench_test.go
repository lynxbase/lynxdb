package manifest

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"os"
	"runtime"
	"testing"
	"time"

	"github.com/lynxbase/lynxdb/pkg/objstore"
	"github.com/lynxbase/lynxdb/pkg/objstore/s3"
)

func buildRealisticS3Parts(n int, prefix string) []PartEntry {
	parts := make([]PartEntry, n)
	randBuf := make([]byte, n*16)
	_, _ = rand.Read(randBuf)
	for i := range n {
		p := makeTestPartEntry(i)
		p.SHA256 = [32]byte{}
		p.Location = LocationS3
		p.Key = fmt.Sprintf("%s/parts/%s.part", prefix, NewULIDAt(1735000000000+uint64(i)))
		p.ETag = hex.EncodeToString(randBuf[i*16 : (i+1)*16])
		parts[i] = p
	}

	return parts
}

func BenchmarkDiscoverHeadColdBoot(b *testing.B) {
	ctx := context.Background()
	for _, nParts := range []int{4000, 50000} {
		b.Run(fmt.Sprintf("parts=%d", nParts), func(b *testing.B) {
			ms := objstore.NewMemStore()
			prefix := fmt.Sprintf("indexes/01JBENCH%018d", nParts)
			w := NewS3Store(S3Options{
				Store:              ms,
				Prefix:             prefix,
				CheckpointInterval: 10000,
			})
			if _, err := w.Open(ctx); err != nil {
				b.Fatal(err)
			}
			parts := buildRealisticS3Parts(nParts, prefix)
			if _, err := w.Commit(ctx, CommitDelta{Add: parts}); err != nil {
				b.Fatal(err)
			}
			ckptSeq, err := w.WriteCheckpoint(ctx)
			if err != nil {
				b.Fatal(err)
			}
			ckptMeta, err := ms.Head(ctx, FormatCheckpointKey(prefix+"/manifest/", ckptSeq))
			if err != nil {
				b.Fatal(err)
			}
			_ = w.Close()

			fs := objstore.NewFaultStore(ms)
			b.ReportAllocs()
			b.ReportMetric(float64(ckptMeta.Size), "ckpt_bytes")
			var metaReqsPerOp int64
			for b.Loop() {
				g0, _, h0, l0, _ := fs.Counts()
				r := NewS3Store(S3Options{Store: fs, Prefix: prefix, ReadOnly: true})
				snap, err := r.Open(ctx)
				if err != nil {
					b.Fatal(err)
				}
				if len(snap.Parts) != nParts {
					b.Fatalf("got %d parts, want %d", len(snap.Parts), nParts)
				}
				_ = r.Close()
				g1, _, h1, l1, _ := fs.Counts()
				metaReqsPerOp = (g1 - g0) + (h1 - h0) + (l1 - l0)
			}
			b.ReportMetric(float64(metaReqsPerOp), "s3_meta_reqs/op")
		})
	}
}

// TestLiveS3ManifestBenchmark validates issue #405 hard acceptance gates
// against a real AWS S3 bucket in eu-north-1 when LYNXDB_S3_BENCH_BUCKET is set.
func TestLiveS3ManifestBenchmark(t *testing.T) {
	bucket := os.Getenv("LYNXDB_S3_BENCH_BUCKET")
	if bucket == "" {
		t.Skip("set LYNXDB_S3_BENCH_BUCKET to run live S3 manifest benchmark")
	}
	region := os.Getenv("LYNXDB_S3_BENCH_REGION")
	if region == "" {
		region = "eu-north-1"
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()

	runID := NewULID()
	rootPrefix := "bench-lxmf-405/" + runID
	client, err := s3.New(ctx, s3.Config{
		Bucket: bucket,
		Prefix: rootPrefix,
		Region: region,
	})
	if err != nil {
		t.Fatalf("s3.New: %v", err)
	}
	defer func() {
		// Clean up all benchmark objects from S3 before exit.
		cleanCtx, cleanCancel := context.WithTimeout(context.Background(), 2*time.Minute)
		defer cleanCancel()
		var keys []string
		_ = client.List(cleanCtx, "", func(om objstore.ObjectMeta) error {
			keys = append(keys, om.Key)

			return nil
		})
		if len(keys) > 0 {
			_ = client.DeleteBatch(cleanCtx, keys)
		}
		_ = client.Close()
	}()

	baseGoroutines := runtime.NumGoroutine()

	for _, nParts := range []int{4000, 50000} {
		prefix := fmt.Sprintf("indexes/01JLIVE%019d", nParts)
		w := NewS3Store(S3Options{
			Store:              client,
			Prefix:             prefix,
			CheckpointInterval: 10000,
			GCGracePeriod:      time.Second,
		})
		if _, err := w.Open(ctx); err != nil {
			t.Fatalf("parts=%d writer Open: %v", nParts, err)
		}
		parts := buildRealisticS3Parts(nParts, prefix)
		if _, err := w.Commit(ctx, CommitDelta{Add: parts}); err != nil {
			t.Fatalf("parts=%d Commit: %v", nParts, err)
		}
		ckptSeq, err := w.WriteCheckpoint(ctx)
		if err != nil {
			t.Fatalf("parts=%d WriteCheckpoint: %v", nParts, err)
		}
		ckptMeta, err := client.Head(ctx, FormatCheckpointKey(prefix+"/manifest/", ckptSeq))
		if err != nil {
			t.Fatalf("parts=%d Head ckpt: %v", nParts, err)
		}
		_ = w.Close()

		if nParts == 50000 && ckptMeta.Size > 2560<<10 {
			t.Fatalf("50k Zstd checkpoint on S3 = %d bytes (%.2f MiB), exceeds 2.5 MiB gate",
				ckptMeta.Size, float64(ckptMeta.Size)/(1<<20))
		}

		// Measure cold-boot DiscoverHead against live S3.
		fs := objstore.NewFaultStore(client)
		start := time.Now()
		r := NewS3Store(S3Options{Store: fs, Prefix: prefix, ReadOnly: true})
		snap, err := r.Open(ctx)
		elapsed := time.Since(start)
		if err != nil {
			t.Fatalf("parts=%d cold DiscoverHead: %v", nParts, err)
		}
		_ = r.Close()
		gets, puts, heads, lists, deletes := fs.Counts()
		totalMeta := gets + heads + lists

		t.Logf("LIVE S3 parts=%d: ckpt=%d bytes (%.2f MiB), DiscoverHead=%s, meta_reqs=%d (get=%d head=%d list=%d put=%d del=%d), part_gets=0",
			nParts, ckptMeta.Size, float64(ckptMeta.Size)/(1<<20), elapsed, totalMeta, gets, heads, lists, puts, deletes)

		if len(snap.Parts) != nParts {
			t.Fatalf("parts=%d: got %d parts", nParts, len(snap.Parts))
		}
		if nParts == 4000 {
			if elapsed > 500*time.Millisecond {
				t.Fatalf("4k S3 cold boot DiscoverHead = %s, exceeds 500ms gate", elapsed)
			}
			if totalMeta > 6 {
				t.Fatalf("4k S3 cold boot issued %d metadata requests, exceeds <= 6 gate", totalMeta)
			}
		}
	}

	// Verify live S3 zombie fencing CAS (If-None-Match: * -> 412).
	fencePrefix := "indexes/01JLIVEFENCE00000000000000"
	w1 := NewS3Store(S3Options{Store: client, Prefix: fencePrefix})
	if _, err := w1.Open(ctx); err != nil {
		t.Fatalf("live fence w1 Open: %v", err)
	}
	w2 := NewS3Store(S3Options{Store: client, Prefix: fencePrefix})
	if _, err := w2.Open(ctx); err != nil {
		t.Fatalf("live fence w2 Open: %v", err)
	}
	if _, err := w1.Commit(ctx, CommitDelta{}); err == nil || !w1.Fenced() {
		t.Fatalf("live S3 w1 commit after w2 takeover: err=%v fenced=%v, want ErrFenced", err, w1.Fenced())
	}
	_ = w1.Close()
	_ = w2.Close()

	if after := runtime.NumGoroutine(); after > baseGoroutines+8 {
		t.Fatalf("possible goroutine leak: before=%d after=%d", baseGoroutines, after)
	}
}
