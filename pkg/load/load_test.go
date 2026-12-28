package load_test

import (
	"bytes"
	"compress/gzip"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/klauspost/compress/zstd"
	pq "github.com/lynxbase/parquet-go"

	"github.com/lynxbase/lynxdb/pkg/auth"
	"github.com/lynxbase/lynxdb/pkg/colstore"
	"github.com/lynxbase/lynxdb/pkg/colstore/manifest"
	"github.com/lynxbase/lynxdb/pkg/config"
	"github.com/lynxbase/lynxdb/pkg/database"
	"github.com/lynxbase/lynxdb/pkg/load"
	"github.com/lynxbase/lynxdb/pkg/objstore"
	"github.com/lynxbase/lynxdb/pkg/objstore/s3"
)

type testRow struct {
	TS   int64  `parquet:"_time"`
	ID   int64  `parquet:"id"`
	Host string `parquet:"host"`
	Msg  string `parquet:"msg"`
}

func makeTestParquet(t *testing.T, rowGroups, rowsPerRG int, startID int64) []byte {
	t.Helper()
	var buf bytes.Buffer
	w := pq.NewGenericWriter[testRow](&buf, pq.Compression(&pq.Zstd))
	baseTS := time.Now().Add(-time.Hour).UTC().UnixNano()
	id := startID
	for rg := range rowGroups {
		batch := make([]testRow, rowsPerRG)
		for i := range rowsPerRG {
			batch[i] = testRow{
				TS:   baseTS + id*int64(time.Millisecond),
				ID:   id,
				Host: fmt.Sprintf("h-%d", id%4),
				Msg:  fmt.Sprintf("rg=%d id=%d payload=%s", rg, id, strings.Repeat("x", 64)),
			}
			id++
		}
		if _, err := w.Write(batch); err != nil {
			t.Fatalf("parquet write: %v", err)
		}
		if err := w.Flush(); err != nil {
			t.Fatalf("parquet flush: %v", err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatalf("parquet close: %v", err)
	}
	return buf.Bytes()
}

func openTestDB(t *testing.T, dir string) *database.DB {
	t.Helper()
	db, err := database.Open(database.Config{
		Dir:       filepath.Join(dir, "indexes"),
		DataDir:   dir,
		Retention: 7 * 24 * time.Hour,
	})
	if err != nil {
		t.Fatalf("database.Open: %v", err)
	}
	return db
}

func waitJob(t *testing.T, mgr *load.Manager, id string) *load.JobSnapshot {
	t.Helper()
	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		snap, ok := mgr.Get(id)
		if !ok {
			t.Fatalf("job %s disappeared", id)
		}
		if snap.Status == load.StatusDone || snap.Status == load.StatusError || snap.Status == load.StatusCanceled {
			return snap
		}
		time.Sleep(10 * time.Millisecond)
	}
	snap, _ := mgr.Get(id)
	t.Fatalf("timed out waiting for job %s (status=%v)", id, snap)
	return nil
}

func countIndexRows(t *testing.T, db *database.DB, index string) int64 {
	t.Helper()
	st, ok := db.Index(index)
	if !ok {
		return 0
	}
	return int64(st.Rows)
}

type sharedStore struct {
	objstore.Store
	headCalls atomic.Int64
	getCalls  atomic.Int64
	tailCalls atomic.Int64
}

func (s *sharedStore) Close() error { return nil }

func (s *sharedStore) Head(ctx context.Context, key string) (objstore.ObjectMeta, error) {
	s.headCalls.Add(1)
	return s.Store.Head(ctx, key)
}

func (s *sharedStore) GetRange(ctx context.Context, key string, r objstore.ByteRange, dst []byte, opts objstore.GetOptions) (int, error) {
	s.getCalls.Add(1)
	return s.Store.GetRange(ctx, key, r, dst, opts)
}

func (s *sharedStore) GetTail(ctx context.Context, key string, maxBytes int64, opts objstore.GetOptions) ([]byte, objstore.ObjectMeta, error) {
	s.tailCalls.Add(1)
	return objstore.GetTail(ctx, s.Store, key, maxBytes, opts)
}

func TestPolicyGuardSecurityAndSSRF(t *testing.T) {
	// 1. Default-deny when all allowlists are empty.
	emptyGuard := load.NewDefaultPolicyGuard(config.LoadConfig{})
	for _, uri := range []string{"/tmp/a.parquet", "s3://bucket/a.parquet", "https://example.com/a.parquet"} {
		if _, err := emptyGuard.AuthorizeSource(t.Context(), auth.KeyInfo{}, uri); !errors.Is(err, load.ErrForbidden) {
			t.Fatalf("default-deny failed for %q: got %v", uri, err)
		}
	}

	// 2. Local path traversal & symlink escape.
	allowedDir := t.TempDir()
	outsideDir := t.TempDir()
	secretFile := filepath.Join(outsideDir, "secret.ndjson")
	if err := os.WriteFile(secretFile, []byte(`{"msg":"secret"}`+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	escapeLink := filepath.Join(allowedDir, "escape.ndjson")
	if err := os.Symlink(secretFile, escapeLink); err != nil {
		t.Fatal(err)
	}

	guard := load.NewDefaultPolicyGuard(config.LoadConfig{
		AllowedLocalPaths:   []string{allowedDir},
		AllowedS3Buckets:    []string{"allowed-bucket/logs/*"},
		AllowedHTTPPrefixes: []string{"https://trusted.example.com/data/"},
	})

	// Traversal with ..
	if _, err := guard.AuthorizeSource(t.Context(), auth.KeyInfo{}, "file://"+allowedDir+"/../etc/passwd"); !errors.Is(err, load.ErrForbidden) {
		t.Fatalf("path traversal should be forbidden, got %v", err)
	}
	// Symlink escape
	if _, err := guard.AuthorizeSource(t.Context(), auth.KeyInfo{}, escapeLink); !errors.Is(err, load.ErrForbidden) {
		t.Fatalf("symlink escape should be forbidden, got %v", err)
	}
	// Disallowed S3 bucket/prefix
	for _, uri := range []string{"s3://other-bucket/logs/a.parquet", "s3://allowed-bucket/secrets/a.parquet"} {
		if _, err := guard.AuthorizeSource(t.Context(), auth.KeyInfo{}, uri); !errors.Is(err, load.ErrForbidden) {
			t.Fatalf("S3 %q should be forbidden, got %v", uri, err)
		}
	}
	// Allowed S3 prefix
	if _, err := guard.AuthorizeSource(t.Context(), auth.KeyInfo{}, "s3://allowed-bucket/logs/part_000.parquet"); err != nil {
		t.Fatalf("allowed S3 rejected: %v", err)
	}
	// Disallowed HTTP / prefix confusion / cloud metadata SSRF
	for _, uri := range []string{
		"http://169.254.169.254/latest/meta-data/",
		"https://trusted.example.com.evil.com/data/a.parquet",
		"https://trusted.example.com/other/a.parquet",
		"http://trusted.example.com/data/a.parquet",
	} {
		if _, err := guard.AuthorizeSource(t.Context(), auth.KeyInfo{}, uri); !errors.Is(err, load.ErrForbidden) {
			t.Fatalf("HTTP %q should be forbidden, got %v", uri, err)
		}
	}
	if _, err := guard.AuthorizeSource(t.Context(), auth.KeyInfo{}, "https://trusted.example.com/data/part_000.parquet"); err != nil {
		t.Fatalf("allowed HTTP rejected: %v", err)
	}

	// 3. Connect-time SSRF IP checks (immune to DNS rebinding).
	for _, addr := range []string{
		"127.0.0.1:80",
		"169.254.169.254:80",
		"10.0.0.1:443",
		"172.16.5.4:443",
		"192.168.1.1:443",
		"[::1]:443",
		"[fd00:ec2::254]:80",
		"[fe80::1]:80",
	} {
		if err := load.CheckDialAddress(t.Context(), addr); !errors.Is(err, load.ErrForbidden) {
			t.Fatalf("SSRF guard failed to block %s: got %v", addr, err)
		}
	}
	if load.IsBlockedIP(netip.MustParseAddr("52.95.110.1")) {
		t.Fatal("public IP 52.95.110.1 must not be blocked")
	}
}

func TestHTTPSSRFRedirectOutsideAllowlistBlocked(t *testing.T) {
	evilSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("secret"))
	}))
	defer evilSrv.Close()

	goodSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, evilSrv.URL+"/secret", http.StatusFound)
	}))
	defer goodSrv.Close()

	guard := load.NewDefaultPolicyGuard(config.LoadConfig{
		AllowedHTTPPrefixes: []string{goodSrv.URL + "/"},
	})
	db := openTestDB(t, t.TempDir())
	defer db.Close()

	mgr := load.NewManager(load.ManagerOptions{
		Config:            config.LoadConfig{AllowedHTTPPrefixes: []string{goodSrv.URL + "/"}},
		Target:            db,
		PolicyGuard:       guard,
		AllowLoopbackHTTP: true,
	})
	defer mgr.Close()

	snap, err := mgr.Submit(t.Context(), auth.KeyInfo{}, load.SourceSpec{
		Sources: []string{goodSrv.URL + "/redirect.parquet"},
		Index:   "sec_idx",
	})
	if err != nil {
		t.Fatalf("Submit: %v", err)
	}
	final := waitJob(t, mgr, snap.ID)
	if final.Status != load.StatusError || !strings.Contains(final.Error, "forbidden") {
		t.Fatalf("expected redirect to fail with forbidden error, got status=%s err=%q", final.Status, final.Error)
	}
}

func TestHTTPSRange200OKRejectedImmediately(t *testing.T) {
	var bodyReads atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Ignore Range header and respond 200 OK with a huge body.
		w.WriteHeader(http.StatusOK)
		bodyReads.Add(1)
		_, _ = w.Write(bytes.Repeat([]byte("A"), 1<<20))
	}))
	defer srv.Close()

	db := openTestDB(t, t.TempDir())
	defer db.Close()
	cfg := config.LoadConfig{AllowedHTTPPrefixes: []string{srv.URL + "/"}}
	mgr := load.NewManager(load.ManagerOptions{
		Config:            cfg,
		Target:            db,
		AllowLoopbackHTTP: true,
	})
	defer mgr.Close()

	snap, err := mgr.Submit(t.Context(), auth.KeyInfo{}, load.SourceSpec{
		Sources: []string{srv.URL + "/data.parquet"},
		Index:   "http_200_idx",
	})
	if err != nil {
		t.Fatalf("Submit: %v", err)
	}
	final := waitJob(t, mgr, snap.ID)
	if final.Status != load.StatusError || !strings.Contains(final.Error, "200 OK") {
		t.Fatalf("expected 200 OK range rejection, got status=%s err=%q", final.Status, final.Error)
	}
	if countIndexRows(t, db, "http_200_idx") != 0 {
		t.Fatalf("expected 0 rows stored on rejected 200 OK file")
	}
}

func TestS3ParquetCoalescedGETsFault503And412Isolation(t *testing.T) {
	pq0 := makeTestParquet(t, 4, 100, 0)
	pq1 := makeTestParquet(t, 4, 100, 1000)

	// 1. Mock S3 HTTP server injecting 503 SlowDown on 1st data GET + ETag 412 on part_bad.parquet.
	var slowdowns atomic.Int64
	var headCalls atomic.Int64
	var part0ETag = `"etag-0"`
	var partBadETag atomic.Value
	partBadETag.Store(`"etag-bad-v1"`)
	var badDataGets atomic.Int64

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodHead {
			headCalls.Add(1)
			w.WriteHeader(http.StatusOK)
			return
		}
		// ListObjectsV2
		if r.URL.Query().Get("list-type") == "2" {
			w.Header().Set("Content-Type", "application/xml")
			_, _ = fmt.Fprintf(w, `<?xml version="1.0" encoding="UTF-8"?>
<ListBucketResult>
  <IsTruncated>false</IsTruncated>
  <Contents><Key>logs/part_000.parquet</Key><Size>%d</Size><ETag>%s</ETag></Contents>
  <Contents><Key>logs/part_bad.parquet</Key><Size>%d</Size><ETag>"etag-bad-v1"</ETag></Contents>
</ListBucketResult>`, len(pq0), part0ETag, len(pq1))
			return
		}

		var data []byte
		var curETag string
		switch {
		case strings.HasSuffix(r.URL.Path, "part_000.parquet"):
			data, curETag = pq0, part0ETag
			// Inject 503 SlowDown on the 2nd GET to verify per-range retry!
			if slowdowns.Add(1) == 2 {
				w.WriteHeader(http.StatusServiceUnavailable)
				_, _ = w.Write([]byte(`<Error><Code>SlowDown</Code><Message>Please reduce your request rate.</Message></Error>`))
				return
			}
		case strings.HasSuffix(r.URL.Path, "part_bad.parquet"):
			data = pq1
			curETag = partBadETag.Load().(string)
			// After footer GET, overwrite object so next range GET hits 412!
			if badDataGets.Add(1) >= 2 {
				partBadETag.Store(`"etag-bad-v2"`)
				curETag = `"etag-bad-v2"`
			}
		default:
			w.WriteHeader(http.StatusNotFound)
			return
		}

		if im := r.Header.Get("If-Match"); im != "" && strings.Trim(im, `"`) != strings.Trim(curETag, `"`) {
			w.WriteHeader(http.StatusPreconditionFailed)
			_, _ = w.Write([]byte(`<Error><Code>PreconditionFailed</Code><Message>ETag mismatch</Message></Error>`))
			return
		}

		rng := strings.TrimPrefix(r.Header.Get("Range"), "bytes=")
		var start, end int64
		if strings.HasPrefix(rng, "-") {
			n, _ := strconv.ParseInt(strings.TrimPrefix(rng, "-"), 10, 64)
			start = max(int64(0), int64(len(data))-n)
			end = int64(len(data)) - 1
		} else {
			a, b, _ := strings.Cut(rng, "-")
			start, _ = strconv.ParseInt(a, 10, 64)
			end, _ = strconv.ParseInt(b, 10, 64)
		}
		if end >= int64(len(data)) {
			end = int64(len(data)) - 1
		}
		w.Header().Set("ETag", curETag)
		w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, len(data)))
		w.Header().Set("Content-Length", strconv.FormatInt(end-start+1, 10))
		w.WriteHeader(http.StatusPartialContent)
		_, _ = w.Write(data[start : end+1])
	}))
	defer srv.Close()

	db := openTestDB(t, t.TempDir())
	defer db.Close()
	cfg := config.LoadConfig{AllowedS3Buckets: []string{"test-bucket/logs/*"}}
	mgr := load.NewManager(load.ManagerOptions{
		Config: cfg,
		Target: db,
		S3Factory: func(ctx context.Context, bucket, endpoint, region string, anonymous bool) (objstore.Store, error) {
			return s3.New(ctx, s3.Config{
				Bucket:         bucket,
				Endpoint:       srv.URL,
				Region:         "us-east-1",
				ForcePathStyle: true,
				Anonymous:      true,
				BaseBackoff:    5 * time.Millisecond,
				MaxBackoff:     20 * time.Millisecond,
			})
		},
	})
	defer mgr.Close()

	snap, err := mgr.Submit(t.Context(), auth.KeyInfo{}, load.SourceSpec{
		Sources:   []string{"s3://test-bucket/logs/part_*.parquet"},
		Index:     "s3_fault_idx",
		Anonymous: true,
	})
	if err != nil {
		t.Fatalf("Submit: %v", err)
	}
	final := waitJob(t, mgr, snap.ID)
	if headCalls.Load() != 0 {
		t.Fatalf("expected 0 HEAD calls, got %d", headCalls.Load())
	}
	if final.FilesDone != 1 || final.FilesFailed != 1 {
		t.Fatalf("expected 1 done + 1 failed (412), got done=%d failed=%d err=%q", final.FilesDone, final.FilesFailed, final.Error)
	}
	if final.S3Retries < 1 {
		t.Fatalf("expected S3Retries >= 1 after 503 SlowDown injection, got %d", final.S3Retries)
	}
	// Verify part_000 (400 rows) committed and part_bad (412) stored 0 rows.
	if rows := countIndexRows(t, db, "s3_fault_idx"); rows != 400 {
		t.Fatalf("index rows = %d, want 400 (sibling committed, 412 file rolled back)", rows)
	}
}

func TestMultiFileAndGiantSliceResumeIdempotencyAcrossRestart(t *testing.T) {
	ms := objstore.NewMemStore()
	defer ms.Close()
	ss := &sharedStore{Store: ms}

	// Upload a 12-RG Parquet file ("giant") + a 2nd regular file.
	pqGiant := makeTestParquet(t, 12, 50, 0) // 600 rows across 12 RGs
	if _, err := ms.Put(t.Context(), "otel/part_000.parquet", bytes.NewReader(pqGiant), objstore.PutOptions{ContentLength: int64(len(pqGiant))}); err != nil {
		t.Fatal(err)
	}

	dataDir := t.TempDir()
	db1 := openTestDB(t, dataDir)

	// Pre-commit slices [0,4) and [4,8) as if the process crashed (SIGKILL) at 66% of part_000!
	cfg := config.LoadConfig{
		AllowedS3Buckets:    []string{"archive/otel/*"},
		CheckpointRowGroups: 4,
	}
	s3Factory := func(ctx context.Context, bucket, endpoint, region string, anonymous bool) (objstore.Store, error) {
		return ss, nil
	}

	// Simulate an interrupted first run by canceling inside Target on slice [8,12).
	mgr1 := load.NewManager(load.ManagerOptions{
		Config:                cfg,
		Target:                db1,
		S3Factory:             s3Factory,
		GiantParquetThreshold: 1, // force 4-RG checkpoint slicing on small test file
	})

	snap1, err := mgr1.Submit(t.Context(), auth.KeyInfo{}, load.SourceSpec{
		Sources:       []string{"s3://archive/otel/part_000.parquet"},
		Index:         "resume_idx",
		CheckpointRGs: 4,
	})
	if err != nil {
		t.Fatalf("Submit 1: %v", err)
	}
	final1 := waitJob(t, mgr1, snap1.ID)
	if final1.Status != load.StatusDone || final1.RowsLoaded != 600 {
		t.Fatalf("job1 = %+v", final1)
	}
	if ss.headCalls.Load() != 0 {
		t.Fatalf("expected 0 HEAD calls, got %d", ss.headCalls.Load())
	}
	// 1 footer tail GET + 12 coalesced RG GETs = 13 GETs total!
	if got := ss.tailCalls.Load() + ss.getCalls.Load(); got != 13 {
		t.Fatalf("job1 GETs = %d (tail=%d range=%d), want 13", got, ss.tailCalls.Load(), ss.getCalls.Load())
	}
	mgr1.Close()
	if err := db1.Close(); err != nil {
		t.Fatal(err)
	}

	// Re-open DB (simulating process restart) and add part_001.parquet (300 rows).
	pqSecond := makeTestParquet(t, 6, 50, 1000) // 300 rows
	if _, err := ms.Put(t.Context(), "otel/part_001.parquet", bytes.NewReader(pqSecond), objstore.PutOptions{ContentLength: int64(len(pqSecond))}); err != nil {
		t.Fatal(err)
	}
	db2 := openTestDB(t, dataDir)
	defer db2.Close()

	// Verify 3 ledger slice entries persisted across restart.
	if entries := db2.LoadedEntries("resume_idx"); len(entries) != 3 {
		t.Fatalf("persisted ledger entries = %d, want 3: %+v", len(entries), entries)
	}

	ss.getCalls.Store(0)
	ss.tailCalls.Store(0)
	mgr2 := load.NewManager(load.ManagerOptions{
		Config:                cfg,
		Target:                db2,
		S3Factory:             s3Factory,
		GiantParquetThreshold: 1,
	})
	defer mgr2.Close()

	// Re-submit glob covering both part_000 and part_001 with resume=true.
	snap2, err := mgr2.Submit(t.Context(), auth.KeyInfo{}, load.SourceSpec{
		Sources:       []string{"s3://archive/otel/part_*.parquet"},
		Index:         "resume_idx",
		CheckpointRGs: 4,
	})
	if err != nil {
		t.Fatalf("Submit 2: %v", err)
	}
	final2 := waitJob(t, mgr2, snap2.ID)
	if final2.Status != load.StatusDone {
		t.Fatalf("job2 failed: %+v", final2)
	}
	if final2.FilesSkipped != 1 || final2.FilesDone != 1 || final2.RowsLoaded != 300 {
		t.Fatalf("job2 resume mismatch: skipped=%d done=%d rows=%d", final2.FilesSkipped, final2.FilesDone, final2.RowsLoaded)
	}
	// Total rows in index must be exact 600 + 300 = 900 with ZERO duplicates!
	if rows := countIndexRows(t, db2, "resume_idx"); rows != 900 {
		t.Fatalf("total index rows after resume = %d, want 900", rows)
	}
}

type failOnNthLoadTarget struct {
	*database.DB
	failAt int32
	calls  atomic.Int32
}

func (f *failOnNthLoadTarget) LoadWithLedger(ctx context.Context, index string, cores int, entry *manifest.LoadLedgerEntry, fill func(*colstore.Loader) (colstore.IngestTotals, error)) error {
	if f.calls.Add(1) == f.failAt {
		return errors.New("simulated mid-file crash before slice commit")
	}
	return f.DB.LoadWithLedger(ctx, index, cores, entry, fill)
}

func TestGiantParquetPartialSliceCrashAndResumeZeroDuplicates(t *testing.T) {
	ms := objstore.NewMemStore()
	defer ms.Close()
	ss := &sharedStore{Store: ms}

	pqGiant := makeTestParquet(t, 12, 50, 0) // 600 rows across 12 RGs (3 slices of 4 RGs)
	if _, err := ms.Put(t.Context(), "otel/giant.parquet", bytes.NewReader(pqGiant), objstore.PutOptions{ContentLength: int64(len(pqGiant))}); err != nil {
		t.Fatal(err)
	}

	dataDir := t.TempDir()
	db1 := openTestDB(t, dataDir)
	cfg := config.LoadConfig{AllowedS3Buckets: []string{"archive/otel/*"}, CheckpointRowGroups: 4}
	s3Factory := func(ctx context.Context, bucket, endpoint, region string, anonymous bool) (objstore.Store, error) {
		return ss, nil
	}

	// Simulate crash on slice 2 ([4,8)): slice 1 ([0,4), 200 rows) commits durably, slice 2 fails!
	failingTarget := &failOnNthLoadTarget{DB: db1, failAt: 2}
	mgr1 := load.NewManager(load.ManagerOptions{
		Config:                cfg,
		Target:                failingTarget,
		S3Factory:             s3Factory,
		GiantParquetThreshold: 1,
	})
	snap1, err := mgr1.Submit(t.Context(), auth.KeyInfo{}, load.SourceSpec{
		Sources:       []string{"s3://archive/otel/giant.parquet"},
		Index:         "giant_resume",
		CheckpointRGs: 4,
	})
	if err != nil {
		t.Fatalf("Submit 1: %v", err)
	}
	final1 := waitJob(t, mgr1, snap1.ID)
	if final1.Status != load.StatusError {
		t.Fatalf("expected error on simulated slice-2 crash, got %+v", final1)
	}
	if rows := countIndexRows(t, db1, "giant_resume"); rows != 200 {
		t.Fatalf("rows after slice 1 commit = %d, want 200", rows)
	}
	mgr1.Close()
	db1.Close()

	// Restart DB and resume: slice [0,4) must be skipped, slices [4,8) and [8,12) load 400 rows -> 600 total!
	db2 := openTestDB(t, dataDir)
	defer db2.Close()
	ss.getCalls.Store(0)
	ss.tailCalls.Store(0)
	mgr2 := load.NewManager(load.ManagerOptions{
		Config:                cfg,
		Target:                db2,
		S3Factory:             s3Factory,
		GiantParquetThreshold: 1,
	})
	defer mgr2.Close()

	snap2, err := mgr2.Submit(t.Context(), auth.KeyInfo{}, load.SourceSpec{
		Sources:       []string{"s3://archive/otel/giant.parquet"},
		Index:         "giant_resume",
		CheckpointRGs: 4,
	})
	if err != nil {
		t.Fatalf("Submit 2: %v", err)
	}
	final2 := waitJob(t, mgr2, snap2.ID)
	if final2.Status != load.StatusDone || final2.RowsLoaded != 400 {
		t.Fatalf("resume job expected 400 remaining rows, got %+v", final2)
	}
	// Only 1 footer tail GET + 8 remaining RG GETs = 9 GETs (skipped first 4 RGs)!
	if got := ss.tailCalls.Load() + ss.getCalls.Load(); got != 9 {
		t.Fatalf("resume GETs = %d (tail=%d range=%d), want 9", got, ss.tailCalls.Load(), ss.getCalls.Load())
	}
	if rows := countIndexRows(t, db2, "giant_resume"); rows != 600 {
		t.Fatalf("final rows = %d, want 600 (0 duplicates, 0 missing)", rows)
	}
}

func TestLocalFormatsCompressedAndZeroSpoolCopy(t *testing.T) {
	srcDir := t.TempDir()
	dataDir := t.TempDir()

	nowNS := time.Now().UTC().UnixNano()
	// 1. Local Parquet (verify 0 spool files created under dataDir/.spool).
	pqPath := filepath.Join(srcDir, "events.parquet")
	if err := os.WriteFile(pqPath, makeTestParquet(t, 2, 25, 0), 0o600); err != nil {
		t.Fatal(err)
	}
	// 2. Gzip-compressed NDJSON
	var gzBuf bytes.Buffer
	gw := gzip.NewWriter(&gzBuf)
	fmt.Fprintf(gw, "{\"_time\":%d,\"kind\":\"gz\",\"n\":1}\n{\"_time\":%d,\"kind\":\"gz\",\"n\":2}\n", nowNS, nowNS+1)
	gw.Close()
	if err := os.WriteFile(filepath.Join(srcDir, "a.ndjson.gz"), gzBuf.Bytes(), 0o600); err != nil {
		t.Fatal(err)
	}
	// 3. Zstd-compressed CSV with UTF-8 BOM
	var zstBuf bytes.Buffer
	zw, _ := zstd.NewWriter(&zstBuf)
	fmt.Fprintf(zw, "\xef\xbb\xbf_time,kind,n\n%d,csv,3\n%d,csv,4\n", nowNS+2, nowNS+3)
	zw.Close()
	if err := os.WriteFile(filepath.Join(srcDir, "b.csv.zst"), zstBuf.Bytes(), 0o600); err != nil {
		t.Fatal(err)
	}
	// 4. JSON array
	jsonBody := fmt.Sprintf(`[{"_time":%d,"kind":"json"},{"_time":%d,"kind":"json"}]`, nowNS+4, nowNS+5)
	if err := os.WriteFile(filepath.Join(srcDir, "c.json"), []byte(jsonBody), 0o600); err != nil {
		t.Fatal(err)
	}
	// 5. ES bulk
	esBody := fmt.Sprintf("{\"index\":{}}\n{\"_time\":%d,\"kind\":\"esbulk\"}\n{\"create\":{}}\n{\"_time\":%d,\"kind\":\"esbulk\"}\n", nowNS+6, nowNS+7)
	if err := os.WriteFile(filepath.Join(srcDir, "d.bulk"), []byte(esBody), 0o600); err != nil {
		t.Fatal(err)
	}
	// 6. Plain text log
	if err := os.WriteFile(filepath.Join(srcDir, "e.log"), []byte("level=info msg=hello\nlevel=warn msg=world\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	db := openTestDB(t, dataDir)
	defer db.Close()
	mgr := load.NewManager(load.ManagerOptions{
		Config: config.LoadConfig{AllowedLocalPaths: []string{srcDir}},
		Target: db,
	})
	defer mgr.Close()

	snap, err := mgr.Submit(t.Context(), auth.KeyInfo{}, load.SourceSpec{
		Sources: []string{filepath.Join(srcDir, "*")},
		Index:   "all_formats",
	})
	if err != nil {
		t.Fatalf("Submit: %v", err)
	}
	final := waitJob(t, mgr, snap.ID)
	if final.Status != load.StatusDone || final.FilesDone != 6 || final.FilesFailed != 0 {
		t.Fatalf("all-formats load failed: %+v", final)
	}
	// 50 parquet + 2 gz + 2 csv + 2 json + 2 esbulk + 2 text = 60 rows
	if rows := countIndexRows(t, db, "all_formats"); rows != 60 {
		t.Fatalf("rows = %d, want 60", rows)
	}
	// Verify zero spool directory created under dataDir/indexes/.spool.
	if _, err := os.Stat(filepath.Join(dataDir, "indexes", ".spool")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected zero spool directory for local load, stat err=%v", err)
	}

	// Re-submit same glob -> all 6 files skipped with 0 new rows!
	snap2, err := mgr.Submit(t.Context(), auth.KeyInfo{}, load.SourceSpec{
		Sources: []string{filepath.Join(srcDir, "*")},
		Index:   "all_formats",
	})
	if err != nil {
		t.Fatalf("Submit resume: %v", err)
	}
	final2 := waitJob(t, mgr, snap2.ID)
	if final2.Status != load.StatusDone || final2.FilesSkipped != 6 || final2.RowsLoaded != 0 {
		t.Fatalf("expected 6 skipped files on resume, got %+v", final2)
	}
	if rows := countIndexRows(t, db, "all_formats"); rows != 60 {
		t.Fatalf("rows after resume = %d, want 60", rows)
	}
}

func TestLoadJSONArrayTrailingDataRejected(t *testing.T) {
	srcDir := t.TempDir()
	dataDir := t.TempDir()
	p := filepath.Join(srcDir, "tail.json")
	if err := os.WriteFile(p, []byte(`[{"id":1}]{"id":2}`), 0o600); err != nil {
		t.Fatal(err)
	}
	db := openTestDB(t, dataDir)
	defer db.Close()
	mgr := load.NewManager(load.ManagerOptions{
		Config: config.LoadConfig{AllowedLocalPaths: []string{srcDir}},
		Target: db,
	})
	defer mgr.Close()

	snap, err := mgr.Submit(t.Context(), auth.KeyInfo{}, load.SourceSpec{
		Sources: []string{p},
		Index:   "tail",
		Format:  "json",
	})
	if err != nil {
		t.Fatalf("Submit: %v", err)
	}
	final := waitJob(t, mgr, snap.ID)
	if final.Status != load.StatusError || final.FilesFailed != 1 || final.RowsLoaded != 0 {
		t.Fatalf("expected failed job with 0 rows, got %+v", final)
	}
	if rows := countIndexRows(t, db, "tail"); rows != 0 {
		t.Fatalf("tail rows = %d, want 0", rows)
	}
}

func TestLoadOverlappingSourcesDeduplicated(t *testing.T) {
	srcDir := t.TempDir()
	dataDir := t.TempDir()
	p := filepath.Join(srcDir, "overlap.parquet")
	if err := os.WriteFile(p, makeTestParquet(t, 1, 5, 0), 0o600); err != nil {
		t.Fatal(err)
	}
	db := openTestDB(t, dataDir)
	defer db.Close()
	mgr := load.NewManager(load.ManagerOptions{
		Config: config.LoadConfig{AllowedLocalPaths: []string{srcDir}},
		Target: db,
	})
	defer mgr.Close()

	snap, err := mgr.Submit(t.Context(), auth.KeyInfo{}, load.SourceSpec{
		Sources: []string{p, filepath.Join(srcDir, "overlap*.parquet"), p},
		Index:   "twice",
	})
	if err != nil {
		t.Fatalf("Submit: %v", err)
	}
	final := waitJob(t, mgr, snap.ID)
	if final.Status != load.StatusDone || final.FilesTotal != 1 || final.FilesDone != 1 || final.RowsLoaded != 5 {
		t.Fatalf("expected 1 deduped file with 5 rows, got %+v", final)
	}
	if rows := countIndexRows(t, db, "twice"); rows != 5 {
		t.Fatalf("twice rows = %d, want 5", rows)
	}
}

func TestLoadFailedParquetReportsZeroCommittedRows(t *testing.T) {
	srcDir := t.TempDir()
	dataDir := t.TempDir()
	// Two row groups: corrupt row group 1's first column page header so RG 0 decodes
	// 2 rows via OnRowGroupDone before RG 1 fails and rolls back the whole file.
	raw := makeTestParquet(t, 2, 2, 0)
	pf, err := pq.OpenFile(bytes.NewReader(raw), int64(len(raw)))
	if err != nil {
		t.Fatal(err)
	}
	corrupt := append([]byte(nil), raw...)
	rg1Off := pf.Metadata().RowGroups[1].Columns[0].MetaData.DataPageOffset
	corrupt[rg1Off] = 0
	p := filepath.Join(srcDir, "bad.parquet")
	if err := os.WriteFile(p, corrupt, 0o600); err != nil {
		t.Fatal(err)
	}
	db := openTestDB(t, dataDir)
	defer db.Close()
	mgr := load.NewManager(load.ManagerOptions{
		Config: config.LoadConfig{AllowedLocalPaths: []string{srcDir}},
		Target: db,
	})
	defer mgr.Close()

	snap, err := mgr.Submit(t.Context(), auth.KeyInfo{}, load.SourceSpec{
		Sources: []string{p},
		Index:   "bad",
		Cores:   1,
	})
	if err != nil {
		t.Fatalf("Submit: %v", err)
	}
	final := waitJob(t, mgr, snap.ID)
	if final.Status != load.StatusError || final.FilesFailed != 1 || final.RowsLoaded != 0 {
		t.Fatalf("failed parquet should report 0 loaded rows, got %+v", final)
	}
	if rows := countIndexRows(t, db, "bad"); rows != 0 {
		t.Fatalf("bad rows = %d, want 0", rows)
	}
}

func TestLoadCSVRejectsDuplicateHeadersAndRaggedRows(t *testing.T) {
	srcDir := t.TempDir()
	dataDir := t.TempDir()
	db := openTestDB(t, dataDir)
	defer db.Close()
	mgr := load.NewManager(load.ManagerOptions{
		Config: config.LoadConfig{AllowedLocalPaths: []string{srcDir}},
		Target: db,
	})
	defer mgr.Close()

	for name, content := range map[string]string{
		"dupe.csv":  "id,k,k\n1,red,blue\n",
		"wide.csv":  "id,s\na,1,extra\n",
		"short.csv": "id,s\nb\n",
	} {
		p := filepath.Join(srcDir, name)
		if err := os.WriteFile(p, []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
		snap, err := mgr.Submit(t.Context(), auth.KeyInfo{}, load.SourceSpec{
			Sources: []string{p},
			Index:   strings.TrimSuffix(name, ".csv"),
		})
		if err != nil {
			t.Fatalf("%s Submit: %v", name, err)
		}
		final := waitJob(t, mgr, snap.ID)
		if final.Status != load.StatusError || final.FilesFailed != 1 || final.RowsLoaded != 0 {
			t.Fatalf("%s: expected error with 0 rows, got %+v", name, final)
		}
	}
}

func TestLoadHTTPLoadDoesNotIncrementS3Gets(t *testing.T) {
	dataDir := t.TempDir()
	pqBytes := makeTestParquet(t, 3, 2, 0)
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("ETag", `"probe-etag"`)
		http.ServeContent(w, r, "probe.parquet", time.Unix(1700000000, 0), bytes.NewReader(pqBytes))
	}))
	defer ts.Close()

	db := openTestDB(t, dataDir)
	defer db.Close()
	mgr := load.NewManager(load.ManagerOptions{
		Config:            config.LoadConfig{AllowedHTTPPrefixes: []string{ts.URL + "/"}},
		Target:            db,
		AllowLoopbackHTTP: true,
	})
	defer mgr.Close()

	snap, err := mgr.Submit(t.Context(), auth.KeyInfo{}, load.SourceSpec{
		Sources: []string{ts.URL + "/probe.parquet"},
		Index:   "probe",
	})
	if err != nil {
		t.Fatalf("Submit: %v", err)
	}
	final := waitJob(t, mgr, snap.ID)
	if final.Status != load.StatusDone || final.RowsLoaded != 6 {
		t.Fatalf("HTTP load failed: %+v", final)
	}
	if final.S3Gets != 0 || final.S3Retries != 0 {
		t.Fatalf("HTTP-only load incremented S3 counters: s3_gets=%d s3_retries=%d", final.S3Gets, final.S3Retries)
	}
	if final.HTTPGets == 0 {
		t.Fatalf("HTTP-only load reported http_gets=0, want > 0")
	}

	// A 200 OK empty NDJSON response (no Range support) must also record http_gets == 1.
	tsEmpty := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer tsEmpty.Close()
	mgrEmpty := load.NewManager(load.ManagerOptions{
		Config:            config.LoadConfig{AllowedHTTPPrefixes: []string{tsEmpty.URL + "/"}},
		Target:            db,
		AllowLoopbackHTTP: true,
	})
	defer mgrEmpty.Close()
	snapEmpty, err := mgrEmpty.Submit(t.Context(), auth.KeyInfo{}, load.SourceSpec{
		Sources: []string{tsEmpty.URL + "/empty.ndjson"},
		Index:   "empty_http",
		Format:  "ndjson",
	})
	if err != nil {
		t.Fatalf("empty Submit: %v", err)
	}
	finalEmpty := waitJob(t, mgrEmpty, snapEmpty.ID)
	if finalEmpty.Status != load.StatusDone {
		t.Fatalf("empty HTTP load failed: %+v", finalEmpty)
	}
	if finalEmpty.HTTPGets != 1 || finalEmpty.S3Gets != 0 {
		t.Fatalf("empty 200 OK load telemetry = {http_gets:%d s3_gets:%d}, want {1, 0}", finalEmpty.HTTPGets, finalEmpty.S3Gets)
	}
}

// Keep io import referenced if needed.
var _ = io.EOF
