package catalog

import (
	"bytes"
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/mem"
	"github.com/lynxbase/lynxdb/pkg/objstore"
	"github.com/lynxbase/lynxdb/pkg/objstore/cache"
	"github.com/lynxbase/lynxdb/pkg/objstore/s3"
)

func TestImmutableMetadataReservesBeforeGet(t *testing.T) {
	payload := bytes.Repeat([]byte("x"), 8<<10)
	budget := mem.NewBudget(16<<10, nil)
	var gets, heads atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Length", strconv.Itoa(len(payload)))
		w.Header().Set("ETag", "\"immutable\"")
		switch r.Method {
		case http.MethodHead:
			heads.Add(1)
		case http.MethodGet:
			gets.Add(1)
			if budget.Used() != int64(len(payload)) {
				t.Errorf("GET started with %d reserved bytes, want %d", budget.Used(), len(payload))
			}
			if r.Header.Get("If-Match") != "\"immutable\"" {
				t.Errorf("missing immutable ETag: %q", r.Header.Get("If-Match"))
			}
			_, _ = w.Write(payload)
		default:
			t.Errorf("unexpected method %s", r.Method)
			w.WriteHeader(http.StatusBadRequest)
		}
	}))
	defer srv.Close()
	store, err := s3.New(t.Context(), s3.Config{Bucket: "lake", Endpoint: srv.URL, Region: "us-east-1", ForcePathStyle: true, Anonymous: true})
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()

	var mc *MetadataCache
	tiny := mem.NewBudget(4<<10, nil)
	raw, _, err := mc.getImmutableObject(t.Context(), store, "s3://lake/object", "object", tiny, 0)
	var limitErr *mem.LimitError
	if !errors.As(err, &limitErr) || raw != nil || gets.Load() != 0 || tiny.Used() != 0 {
		t.Fatalf("over budget: got %d bytes, err=%v, GETs=%d, used=%d", len(raw), err, gets.Load(), tiny.Used())
	}
	raw, hit, err := mc.getImmutableObject(t.Context(), store, "s3://lake/object", "object", budget, 0)
	defer budget.Release(int64(len(raw)))
	if err != nil || hit || !bytes.Equal(raw, payload) || gets.Load() != 1 || heads.Load() != 2 || budget.Used() != int64(len(payload)) {
		t.Fatalf("within budget: bytes=%d hit=%t err=%v GETs=%d HEADs=%d used=%d", len(raw), hit, err, gets.Load(), heads.Load(), budget.Used())
	}
}

func TestImmutableMetadataWarmCacheHonorsBudget(t *testing.T) {
	store := objstore.NewMemStore()
	defer store.Close()
	payload := bytes.Repeat([]byte("x"), 128<<10)
	if _, err := store.Put(t.Context(), "object", bytes.NewReader(payload), objstore.PutOptions{ContentLength: int64(len(payload))}); err != nil {
		t.Fatal(err)
	}
	l1, err := cache.NewL1(cache.L1Config{MaxBytes: 64 << 20})
	if err != nil {
		t.Fatal(err)
	}
	defer l1.Close()
	mc := NewMetadataCache(DefaultIcebergMetaCacheBytes, l1, nil)
	counted := &countingStore{Store: store}
	uri := "s3://lake/object"
	if _, hit, err := mc.getImmutableObject(t.Context(), counted, uri, "object", nil, 0); err != nil || hit {
		t.Fatalf("cold: hit=%t err=%v", hit, err)
	}
	tiny := mem.NewBudget(64<<10, nil)
	raw, _, err := mc.getImmutableObject(t.Context(), counted, uri, "object", tiny, 0)
	var limitErr *mem.LimitError
	if !errors.As(err, &limitErr) || raw != nil || tiny.Used() != 0 {
		t.Fatalf("warm over budget: bytes=%d err=%v used=%d", len(raw), err, tiny.Used())
	}
	budget := mem.NewBudget(256<<10, nil)
	raw, hit, err := mc.getImmutableObject(t.Context(), counted, uri, "object", budget, 0)
	defer budget.Release(int64(len(raw)))
	if err != nil || !hit || !bytes.Equal(raw, payload) || counted.gets.Load() != 1 || counted.heads.Load() != 0 || budget.Used() != int64(len(payload)) {
		t.Fatalf("warm within budget: bytes=%d hit=%t err=%v GETs=%d HEADs=%d used=%d", len(raw), hit, err, counted.gets.Load(), counted.heads.Load(), budget.Used())
	}
}

func TestImmutableMetadataConcurrentReservations(t *testing.T) {
	store := objstore.NewMemStore()
	defer store.Close()
	payload := bytes.Repeat([]byte("x"), 8<<10)
	for _, key := range []string{"a", "b"} {
		if _, err := store.Put(t.Context(), key, bytes.NewReader(payload), objstore.PutOptions{ContentLength: int64(len(payload))}); err != nil {
			t.Fatal(err)
		}
	}
	counted := &countingStore{Store: store}
	started, release := make(chan struct{}), make(chan struct{})
	budget := mem.NewBudget(12<<10, nil)
	var mc *MetadataCache
	done := make(chan error, 1)
	go func() {
		raw, _, err := mc.getImmutableObject(t.Context(), counted, "s3://lake/a", "a", budget, 0)
		if err == nil {
			// The GET has finished but the decoder still owns the buffer.
			close(started)
			<-release
			budget.Release(int64(len(raw)))
		}
		done <- err
	}()
	select {
	case <-started:
	case err := <-done:
		t.Fatalf("first read failed: %v", err)
	}
	_, _, err := mc.getImmutableObject(t.Context(), counted, "s3://lake/b", "b", budget, 0)
	var limitErr *mem.LimitError
	if !errors.As(err, &limitErr) || counted.gets.Load() != 1 || budget.Used() != int64(len(payload)) {
		t.Errorf("second read must be rejected before GET: err=%v GETs=%d used=%d", err, counted.gets.Load(), budget.Used())
	}
	close(release)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if budget.Used() != 0 {
		t.Fatalf("leaked budget bytes: %d", budget.Used())
	}
}

func TestImmutableMetadataKnownSizeAvoidsHead(t *testing.T) {
	store := objstore.NewMemStore()
	defer store.Close()
	payload := bytes.Repeat([]byte("x"), 8<<10)
	if _, err := store.Put(t.Context(), "object", bytes.NewReader(payload), objstore.PutOptions{ContentLength: int64(len(payload))}); err != nil {
		t.Fatal(err)
	}
	counted := &countingStore{Store: store}
	var mc *MetadataCache
	uri := "s3://lake/object"
	tiny := mem.NewBudget(4<<10, nil)
	_, _, err := mc.getImmutableObject(t.Context(), counted, uri, "object", tiny, int64(len(payload)))
	var limitErr *mem.LimitError
	if !errors.As(err, &limitErr) || counted.gets.Load() != 0 || counted.heads.Load() != 0 {
		t.Fatalf("over budget: err=%v GETs=%d HEADs=%d", err, counted.gets.Load(), counted.heads.Load())
	}
	budget := mem.NewBudget(16<<10, nil)
	raw, _, err := mc.getImmutableObject(t.Context(), counted, uri, "object", budget, int64(len(payload)))
	if err != nil || !bytes.Equal(raw, payload) || counted.gets.Load() != 1 || counted.heads.Load() != 0 || budget.Used() != int64(len(payload)) {
		t.Fatalf("within budget: bytes=%d err=%v GETs=%d HEADs=%d used=%d", len(raw), err, counted.gets.Load(), counted.heads.Load(), budget.Used())
	}
	budget.Release(int64(len(raw)))
	// A stale size cannot result in either an oversized allocation or a partial
	// successful read, even when the object lacks an ETag in the manifest list.
	for _, size := range []int64{int64(len(payload) - 1), int64(len(payload) + 1)} {
		raw, _, err := mc.getImmutableObject(t.Context(), counted, uri, "object", budget, size)
		if err == nil || raw != nil || budget.Used() != 0 {
			t.Fatalf("stale size %d: raw=%d err=%v used=%d", size, len(raw), err, budget.Used())
		}
	}
}

func TestLocalMetadataReadBounds(t *testing.T) {
	store := &LocalFileStore{Root: t.TempDir()}
	if err := os.WriteFile(store.resolve("metadata"), []byte("data"), 0600); err != nil {
		t.Fatal(err)
	}
	meta, err := store.Head(t.Context(), "metadata")
	if err != nil {
		t.Fatal(err)
	}
	opts := objstore.GetOptions{MaxBytes: 4, IfMatchETag: meta.ETag}
	raw, got, err := store.Get(t.Context(), "metadata", opts)
	if err != nil || string(raw) != "data" || got != meta {
		t.Fatalf("read: %q %+v %v", raw, got, err)
	}
	opts.MaxBytes--
	if raw, _, err := store.Get(t.Context(), "metadata", opts); !errors.Is(err, objstore.ErrObjectTooLarge) || raw != nil {
		t.Fatalf("oversized: %q %v", raw, err)
	}
	opts.IfMatchETag = "stale"
	opts.MaxBytes = 4
	if raw, _, err := store.Get(t.Context(), "metadata", opts); !errors.Is(err, objstore.ErrPreconditionFailed) || raw != nil {
		t.Fatalf("changed: %q %v", raw, err)
	}
}

func TestOversizedVersionHintFallsBackToListing(t *testing.T) {
	store := objstore.NewMemStore()
	defer store.Close()
	const dir = "table/metadata/"
	for key, data := range map[string]string{
		"v1.metadata.json":  "{}",
		"v2.metadata.json":  "{}",
		"version-hint.text": strings.Repeat(" ", 4096) + "1",
	} {
		if _, err := store.Put(t.Context(), dir+key, strings.NewReader(data), objstore.PutOptions{ContentLength: int64(len(data))}); err != nil {
			t.Fatal(err)
		}
	}
	direct := &DirectS3Catalog{Store: store, Bucket: "lake"}
	legacy := &IcebergCatalog{Store: store, Bucket: "lake"}
	for _, resolve := range []func(context.Context, string) (string, string, error){direct.resolveMetadataKey, legacy.resolveMetadataKey} {
		_, key, err := resolve(t.Context(), "s3://lake/table")
		if err != nil || key != dir+"v2.metadata.json" {
			t.Fatalf("resolved %q, err=%v", key, err)
		}
	}
}
