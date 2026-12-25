package rest

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/lynxbase/lynxdb/pkg/colstore"
	"github.com/lynxbase/lynxdb/pkg/config"
	"github.com/lynxbase/lynxdb/pkg/mem"
	"github.com/lynxbase/lynxdb/pkg/objstore"
)

// interceptObjStore wraps a MemStore to inject delays, barriers, or I/O errors
// on specific S3 part keys during streaming queries.
type interceptObjStore struct {
	*objstore.MemStore
	mu         sync.Mutex
	onGetRange func(ctx context.Context, key string) error
}

func newInterceptObjStore() *interceptObjStore {
	return &interceptObjStore{
		MemStore: objstore.NewMemStore(),
	}
}

func (s *interceptObjStore) hook(ctx context.Context, key string) error {
	s.mu.Lock()
	fn := s.onGetRange
	s.mu.Unlock()
	if fn != nil {
		return fn(ctx, key)
	}
	return nil
}

func (s *interceptObjStore) GetRange(ctx context.Context, key string, r objstore.ByteRange, dst []byte, opts objstore.GetOptions) (int, error) {
	if err := s.hook(ctx, key); err != nil {
		return 0, err
	}
	return s.MemStore.GetRange(ctx, key, r, dst, opts)
}

func (s *interceptObjStore) GetRangesCoalesced(ctx context.Context, key string, ranges []objstore.ByteRange, opts objstore.GetOptions, fn func(idx int, data []byte) error) error {
	if err := s.hook(ctx, key); err != nil {
		return err
	}
	return s.MemStore.GetRangesCoalesced(ctx, key, ranges, opts, fn)
}

func startS3StreamServer(t *testing.T, store objstore.Store, maxMem int64) (*Server, func()) {
	t.Helper()
	return startTestServerWithConfig(t, Config{
		Storage:     config.StorageConfig{Mode: colstore.StorageModeS3Primary.String()},
		ObjectStore: store,
		Query: config.QueryConfig{
			MaxMemory: config.ByteSize(maxMem),
		},
	})
}

func ingestSeparateParts(t *testing.T, srv *Server, numParts, rowsPerPart, payloadBytes int) {
	t.Helper()
	baseT := time.Date(2026, 6, 1, 0, 0, 0, 0, time.UTC)
	payload := strings.Repeat("p", payloadBytes)
	for p := 0; p < numParts; p++ {
		var sb strings.Builder
		for i := 0; i < rowsPerPart; i++ {
			ts := baseT.Add(time.Duration(p)*24*time.Hour + time.Duration(i)*time.Second)
			fmt.Fprintf(&sb, "{\"_time\":%q,\"part_id\":%d,\"seq\":%d,\"payload\":%q}\n",
				ts.Format(time.RFC3339), p, i, payload)
		}
		if _, err := srv.DB().AppendObjects("main", []byte(sb.String())); err != nil {
			t.Fatalf("append part %d: %v", p, err)
		}
		if err := srv.DB().Sync(); err != nil {
			t.Fatalf("sync part %d: %v", p, err)
		}
	}
}

// TestQueryStream_TTFB_BeforeScanCompletion verifies that the HTTP client
// receives row 1 of part 1 BEFORE part 2 finishes scanning.
func TestQueryStream_TTFB_BeforeScanCompletion(t *testing.T) {
	t.Parallel()

	store := newInterceptObjStore()
	srv, stop := startS3StreamServer(t, store, 32<<20)
	defer stop()

	// Create 2 distinct daily partitions so each lives in its own S3 .part object.
	ingestSeparateParts(t, srv, 2, 100, 64)

	var partKeys []string
	if err := store.List(t.Context(), "", func(m objstore.ObjectMeta) error {
		if strings.HasSuffix(m.Key, ".part") {
			partKeys = append(partKeys, m.Key)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if len(partKeys) < 2 {
		t.Fatalf("expected >= 2 S3 .part objects, got %d", len(partKeys))
	}

	// Warm part footers so the barrier specifically gates part 2's block data
	// scan rather than initial snapshot footer preparation.
	warmResp, err := http.Post(
		fmt.Sprintf("http://%s/api/v1/query/stream", srv.Addr()),
		"application/json",
		strings.NewReader(`{"q":"source=main | stats count()"}`),
	)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = io.ReadAll(warmResp.Body)
	warmResp.Body.Close()

	// Gate the second part's data reads behind a barrier that only opens after
	// the HTTP client has read line 1 from the response stream.
	firstRowRead := make(chan struct{})
	var releaseBarrier sync.Once
	defer releaseBarrier.Do(func() { close(firstRowRead) })
	var (
		mu        sync.Mutex
		firstPart string
	)
	store.mu.Lock()
	store.onGetRange = func(ctx context.Context, key string) error {
		if !strings.HasSuffix(key, ".part") {
			return nil
		}
		mu.Lock()
		if firstPart == "" {
			firstPart = key
			mu.Unlock()
			return nil
		}
		if key == firstPart {
			mu.Unlock()
			return nil
		}
		mu.Unlock()
		select {
		case <-firstRowRead:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	store.mu.Unlock()

	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost,
		fmt.Sprintf("http://%s/api/v1/query/stream", srv.Addr()),
		strings.NewReader(`{"q":"source=main | fields _time, part_id, seq, payload"}`))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("POST /query/stream (likely deadlocked waiting for part 2 before sending row 1): %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want 200", resp.StatusCode)
	}

	scanner := bufio.NewScanner(resp.Body)
	if !scanner.Scan() {
		t.Fatalf("failed to read row 1 before part 2 finished: %v", scanner.Err())
	}
	// Row 1 arrived before part 2 was unblocked! Now release part 2.
	releaseBarrier.Do(func() { close(firstRowRead) })

	lines := 1
	var lastLine []byte
	for scanner.Scan() {
		lines++
		lastLine = append(lastLine[:0], scanner.Bytes()...)
	}
	if err := scanner.Err(); err != nil {
		t.Fatalf("scanner: %v", err)
	}
	if lines != 201 {
		t.Fatalf("lines = %d, want 200 data rows + 1 __meta", lines)
	}
	if !strings.Contains(string(lastLine), `"__meta":{"total":200`) {
		t.Fatalf("unexpected terminal line: %s", lastLine)
	}
}

// TestQueryStream_MidStreamErrorInjection injects an I/O error on part 3 after
// parts 1-2 have streamed and verifies HTTP 200 + terminal __meta.error with exact total.
func TestQueryStream_MidStreamErrorInjection(t *testing.T) {
	t.Parallel()

	store := newInterceptObjStore()
	srv, stop := startS3StreamServer(t, store, 32<<20)
	defer stop()

	// Each part holds ~1.2 MiB uncompressed so parts 1-2 flush past the 1 MiB
	// buffer threshold before part 3 is scanned.
	ingestSeparateParts(t, srv, 3, 400, 3200)

	var partKeys []string
	if err := store.List(t.Context(), "", func(m objstore.ObjectMeta) error {
		if strings.HasSuffix(m.Key, ".part") {
			partKeys = append(partKeys, m.Key)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if len(partKeys) < 3 {
		t.Fatalf("expected >= 3 S3 .part objects, got %d", len(partKeys))
	}

	// Open all part footers once with a head 1 query so part 3 fails on block
	// data read mid-stream (not during footer preparation before byte 0).
	srv.DB().SetMaxQueryWorkers(1)
	warmResp, err := http.Post(
		fmt.Sprintf("http://%s/api/v1/query/stream", srv.Addr()),
		"application/json",
		strings.NewReader(`{"q":"source=main | stats count()"}`),
	)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = io.ReadAll(warmResp.Body)
	warmResp.Body.Close()

	// Fail reads on the 3rd distinct part encountered during streaming.
	var (
		mu       sync.Mutex
		seenPart = map[string]int{}
		failKey  string
	)
	store.mu.Lock()
	store.onGetRange = func(_ context.Context, key string) error {
		if !strings.HasSuffix(key, ".part") {
			return nil
		}
		mu.Lock()
		defer mu.Unlock()
		if _, ok := seenPart[key]; !ok {
			seenPart[key] = len(seenPart) + 1
			if len(seenPart) == 3 {
				failKey = key
			}
		}
		if key == failKey {
			return errors.New("injected block 3 read failure")
		}
		return nil
	}
	store.mu.Unlock()

	resp, err := http.Post(
		fmt.Sprintf("http://%s/api/v1/query/stream", srv.Addr()),
		"application/json",
		strings.NewReader(`{"q":"source=main | fields _time, part_id, seq, payload"}`),
	)
	if err != nil {
		t.Fatalf("POST /query/stream: %v", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(resp.Body)
		t.Fatalf("status = %d, want 200 (rows already streamed); body=%s", resp.StatusCode, body)
	}

	scanner := bufio.NewScanner(resp.Body)
	scanner.Buffer(make([]byte, 0, 64<<10), 1<<20)
	var dataRows int64
	var metaLine string
	for scanner.Scan() {
		line := scanner.Text()
		if strings.HasPrefix(line, `{"__meta":`) {
			metaLine = line
		} else {
			dataRows++
		}
	}
	if err := scanner.Err(); err != nil {
		t.Fatalf("scanner: %v", err)
	}
	if dataRows == 0 {
		t.Fatal("expected rows from parts 1-2 before part 3 failed")
	}
	if metaLine == "" {
		t.Fatal("missing terminal __meta.error line")
	}
	var wrapper struct {
		Meta struct {
			Error *struct {
				Code    string `json:"code"`
				Message string `json:"message"`
			} `json:"error"`
			Total  int64 `json:"total"`
			TookMS int64 `json:"took_ms"`
		} `json:"__meta"`
	}
	if err := json.Unmarshal([]byte(metaLine), &wrapper); err != nil {
		t.Fatalf("decode metaLine %q: %v", metaLine, err)
	}
	if wrapper.Meta.Error == nil || wrapper.Meta.Error.Code == "" {
		t.Fatalf("expected non-empty __meta.error, got %s", metaLine)
	}
	if wrapper.Meta.Total != dataRows {
		t.Fatalf("__meta.total = %d, want exact delivered row count %d", wrapper.Meta.Total, dataRows)
	}
}

// TestQueryStream_MidStreamDisconnect verifies closing the HTTP client mid-stream
// releases the query slot and budget and exits workers within 100ms.
func TestQueryStream_MidStreamDisconnect(t *testing.T) {
	t.Parallel()

	srv, stop := startTestServerWithConfig(t, Config{
		Query: config.QueryConfig{MaxMemory: config.ByteSize(32 << 20)},
	})
	defer stop()

	// Ingest ~8 MiB across several batches so streaming spans multiple flushes.
	line := fmt.Sprintf("{\"host\":\"h1\",\"msg\":%q}\n", strings.Repeat("d", 2048))
	chunk := []byte(strings.Repeat(line, 400))
	for range 10 {
		if _, err := srv.DB().AppendObjects("main", chunk); err != nil {
			t.Fatal(err)
		}
		if err := srv.DB().Sync(); err != nil {
			t.Fatal(err)
		}
	}

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost,
		fmt.Sprintf("http://%s/api/v1/query/stream", srv.Addr()),
		strings.NewReader(`{"q":"source=main | fields host, msg"}`))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	scanner := bufio.NewScanner(resp.Body)
	scanner.Buffer(make([]byte, 0, 64<<10), 1<<20)
	readRows := 0
	for readRows < 100 && scanner.Scan() {
		readRows++
	}
	if readRows < 100 {
		t.Fatalf("only read %d rows before disconnect: %v", readRows, scanner.Err())
	}
	cancel()
	resp.Body.Close()

	deadline := time.Now().Add(100 * time.Millisecond)
	for srv.DB().ActiveQueries() != 0 {
		if time.Now().After(deadline) {
			t.Fatalf("ActiveQueries() = %d > 0 after 100ms post-disconnect", srv.DB().ActiveQueries())
		}
		time.Sleep(2 * time.Millisecond)
	}
}

// slowResponseWriter throttles each Write to verify backpressure keeps mem.Budget flat.
type slowResponseWriter struct {
	*httptest.ResponseRecorder
	delay time.Duration
}

func (w *slowResponseWriter) Write(p []byte) (int, error) {
	time.Sleep(w.delay)
	return w.ResponseRecorder.Write(p)
}

func TestQueryStream_SlowReaderBackpressure(t *testing.T) {
	t.Parallel()

	srv, stop := startTestServer(t)
	defer stop()

	line := fmt.Sprintf("{\"host\":\"h1\",\"msg\":%q}\n", strings.Repeat("s", 2048))
	chunk := []byte(strings.Repeat(line, 500))
	for range 6 {
		if _, err := srv.DB().AppendObjects("main", chunk); err != nil {
			t.Fatal(err)
		}
		if err := srv.DB().Sync(); err != nil {
			t.Fatal(err)
		}
	}

	const memLimit = 16 << 20
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	budget := mem.NewBudget(memLimit, cancel)
	ctx = mem.WithBudget(ctx, budget)

	req := httptest.NewRequestWithContext(ctx, http.MethodPost, "/api/v1/query/stream",
		strings.NewReader(`{"q":"source=main | fields host, msg"}`))
	req.Header.Set("Content-Type", "application/json")
	w := &slowResponseWriter{ResponseRecorder: httptest.NewRecorder(), delay: 5 * time.Millisecond}

	srv.handleQueryStream(w, req)
	if w.Code != http.StatusOK {
		t.Fatalf("status = %d, body = %s", w.Code, w.Body.String())
	}
	if !strings.Contains(w.Body.String(), `"__meta":{"total":3000`) {
		t.Fatalf("missing terminal meta with total=3000")
	}
	if budget.Peak() == 0 || budget.Peak() > memLimit {
		t.Fatalf("budget.Peak() = %d, want (0, %d]", budget.Peak(), memLimit)
	}
	if budget.Used() != 0 {
		t.Fatalf("budget.Used() = %d, want 0", budget.Used())
	}
}

// TestQueryStream_MetaStats verifies that unrestricted streams include
// meta.stats in the terminal __meta line and restricted streams omit it.
func TestQueryStream_MetaStats(t *testing.T) {
	t.Parallel()

	srv, stop := startTestServer(t)
	defer stop()
	ingestTestEvents(t, srv.Addr(), 40, 2)

	// Unrestricted stream includes __meta.stats.
	resp, err := http.Post(
		fmt.Sprintf("http://%s/api/v1/query/stream", srv.Addr()),
		"application/json",
		strings.NewReader(`{"q":"source=main | fields host, _raw"}`),
	)
	if err != nil {
		t.Fatal(err)
	}
	body, err := io.ReadAll(resp.Body)
	resp.Body.Close()
	if err != nil {
		t.Fatal(err)
	}
	lines := strings.Split(strings.TrimSpace(string(body)), "\n")
	var metaWrap struct {
		Meta struct {
			Total int64          `json:"total"`
			Stats map[string]any `json:"stats"`
		} `json:"__meta"`
	}
	if err := json.Unmarshal([]byte(lines[len(lines)-1]), &metaWrap); err != nil {
		t.Fatalf("decode meta: %v", err)
	}
	if metaWrap.Meta.Total != 40 {
		t.Fatalf("total = %d, want 40", metaWrap.Meta.Total)
	}
	if metaWrap.Meta.Stats == nil || metaWrap.Meta.Stats["blocks"] == nil {
		t.Fatalf("expected __meta.stats in unrestricted stream, got %s", lines[len(lines)-1])
	}

	// Restricted stream omits __meta.stats.
	resp, err = http.Post(
		fmt.Sprintf("http://%s/api/v1/query/stream", srv.Addr()),
		"application/json",
		strings.NewReader(`{"q":"source=main | fields host, _raw","restrict":{"hide":["source"]}}`),
	)
	if err != nil {
		t.Fatal(err)
	}
	body, err = io.ReadAll(resp.Body)
	resp.Body.Close()
	if err != nil {
		t.Fatal(err)
	}
	lines = strings.Split(strings.TrimSpace(string(body)), "\n")
	var restrictedMeta struct {
		Meta struct {
			Total int64          `json:"total"`
			Stats map[string]any `json:"stats"`
		} `json:"__meta"`
	}
	if err := json.Unmarshal([]byte(lines[len(lines)-1]), &restrictedMeta); err != nil {
		t.Fatalf("decode restricted meta: %v", err)
	}
	if restrictedMeta.Meta.Stats != nil {
		t.Fatalf("restricted stream must omit __meta.stats, got %s", lines[len(lines)-1])
	}
}
