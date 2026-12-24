package wal_test

import (
	"bufio"
	"bytes"
	"context"
	"crypto/md5"
	"encoding/base64"
	"encoding/json"
	"encoding/xml"
	"fmt"
	"io"
	"math/rand"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	logscollector "go.opentelemetry.io/proto/otlp/collector/logs/v1"
	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	logspb "go.opentelemetry.io/proto/otlp/logs/v1"
	resourcepb "go.opentelemetry.io/proto/otlp/resource/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/proto"

	"github.com/lynxbase/lynxdb/pkg/api/rest"
	"github.com/lynxbase/lynxdb/pkg/colstore/wal"
	"github.com/lynxbase/lynxdb/pkg/config"
	"github.com/lynxbase/lynxdb/pkg/database"
	"github.com/lynxbase/lynxdb/pkg/objstore"
	"github.com/lynxbase/lynxdb/pkg/objstore/s3"
	"github.com/lynxbase/lynxdb/pkg/query"
)

const walKillChildEnv = "LYNXDB_WAL_KILL_CHILD"

type walKillConfig struct {
	DataDir    string `json:"data_dir"`
	Mode       string `json:"mode"` // "local_wal" or "s3_durable"
	S3Endpoint string `json:"s3_endpoint,omitempty"`
	S3Bucket   string `json:"s3_bucket,omitempty"`
	StartID    int64  `json:"start_id"`
	Seed       int64  `json:"seed"`
}

func sayLine(format string, args ...any) {
	_, _ = os.Stdout.WriteString(fmt.Sprintf(format, args...) + "\n")
}

// TestWALKillChild runs inside a subprocess spawned by TestWALSIGKILLRecoveryLocal
// and TestWALSIGKILLRecoveryS3. It starts a real LynxDB server and continuously
// ingests across native NDJSON, ES _bulk, Splunk HEC, and OTLP HTTP/gRPC until
// killed with SIGKILL.
func TestWALKillChild(t *testing.T) {
	raw := os.Getenv(walKillChildEnv)
	if raw == "" {
		t.Skip("runs as a child process of TestWALSIGKILLRecovery*")
	}
	var cfg walKillConfig
	if err := json.Unmarshal([]byte(raw), &cfg); err != nil {
		t.Fatal(err)
	}

	ingestCfg := config.DefaultConfig().Ingest
	ingestCfg.Durability = cfg.Mode
	ingestCfg.WAL.BatchBytes = config.ByteSize(8 << 10)
	ingestCfg.WAL.CommitInterval = config.Duration(2 * time.Millisecond)
	ingestCfg.WAL.SegmentBytes = config.ByteSize(64 << 10)
	ingestCfg.OTLP.HTTPListen = "127.0.0.1:0"
	ingestCfg.OTLP.GRPCListen = "127.0.0.1:0"

	storageCfg := config.DefaultConfig().Storage
	storageCfg.FlushInterval = config.Duration(15 * time.Millisecond)

	var walS3Store objstore.Store
	if cfg.Mode == "s3_durable" {
		client, err := s3.New(context.Background(), s3.Config{
			Bucket:         cfg.S3Bucket,
			Endpoint:       cfg.S3Endpoint,
			Region:         "eu-north-1",
			ForcePathStyle: true,
			Anonymous:      true,
			AllowAnonymous: true,
		})
		if err != nil {
			sayLine("err init s3: %v", err)
			os.Exit(2)
		}
		defer client.Close()
		walS3Store = client
	}

	srv, err := rest.PrepareServer(rest.Config{
		Addr:        "127.0.0.1:0",
		DataDir:     cfg.DataDir,
		Storage:     storageCfg,
		Query:       config.DefaultConfig().Query,
		Ingest:      ingestCfg,
		HTTP:        config.DefaultConfig().HTTP,
		WALObjStore: walS3Store,
	})
	if err != nil {
		sayLine("err prepare: %v", err)
		os.Exit(2)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() {
		_ = srv.Start(ctx)
	}()
	srv.WaitReady()

	baseURL := "http://" + srv.Addr()
	otlpHTTPURL := "http://" + srv.OTLPHTTPAddr() + "/v1/logs"
	otlpGRPCAddr := srv.OTLPGRPCAddr()

	sayLine("ready %s", baseURL)

	client := &http.Client{Timeout: 5 * time.Second}
	var nextID atomic.Int64
	nextID.Store(cfg.StartID)
	tsBase := time.Now().UnixNano()

	// Worker 0: Native POST /api/v1/ingest across multiple indexes.
	go func() {
		indexes := []string{"idx_a", "idx_b", "idx_c"}
		for i := 0; ; i++ {
			idx := indexes[i%len(indexes)]
			id1 := nextID.Add(1)
			id2 := nextID.Add(1)
			body := fmt.Sprintf("{\"_time\":%d,\"doc_id\":%d,\"src\":\"native\"}\n{\"_time\":%d,\"doc_id\":%d,\"src\":\"native\"}\n",
				tsBase+id1, id1, tsBase+id2, id2)
			req, _ := http.NewRequestWithContext(ctx, http.MethodPost, baseURL+"/api/v1/ingest?index="+idx, strings.NewReader(body))
			resp, err := client.Do(req)
			if err != nil {
				continue
			}
			_, _ = io.Copy(io.Discard, resp.Body)
			resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				sayLine("ack %s %d", idx, id1)
				sayLine("ack %s %d", idx, id2)
			}
		}
	}()

	// Worker 1: ES _bulk across multiple indexes.
	go func() {
		indexes := []string{"idx_a", "idx_b"}
		for i := 0; ; i++ {
			idx := indexes[i%len(indexes)]
			id := nextID.Add(1)
			body := fmt.Sprintf("{\"index\":{\"_index\":\"%s\"}}\n{\"_time\":%d,\"doc_id\":%d,\"src\":\"es_bulk\"}\n",
				idx, tsBase+id, id)
			req, _ := http.NewRequestWithContext(ctx, http.MethodPost, baseURL+"/_bulk", strings.NewReader(body))
			req.Header.Set("Content-Type", "application/x-ndjson")
			resp, err := client.Do(req)
			if err != nil {
				continue
			}
			_, _ = io.Copy(io.Discard, resp.Body)
			resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				sayLine("ack %s %d", idx, id)
			}
		}
	}()

	// Worker 2: Splunk HEC with X-Splunk-Request-Channel (HEC routes into "main").
	go func() {
		for {
			id := nextID.Add(1)
			body := fmt.Sprintf("{\"time\":%d,\"event\":\"hec-event\",\"fields\":{\"doc_id\":%d,\"src\":\"hec\"}}\n",
				(tsBase+id)/1e9, id)
			req, _ := http.NewRequestWithContext(ctx, http.MethodPost, baseURL+"/services/collector/event", strings.NewReader(body))
			req.Header.Set("X-Splunk-Request-Channel", "chan-kill-test")
			resp, err := client.Do(req)
			if err != nil {
				continue
			}
			_, _ = io.Copy(io.Discard, resp.Body)
			resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				sayLine("ack main %d", id)
			}
		}
	}()

	// Worker 3: OTLP HTTP + gRPC to main index.
	go func() {
		conn, err := grpc.NewClient(otlpGRPCAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
		var grpcClient logscollector.LogsServiceClient
		if err == nil {
			defer conn.Close()
			grpcClient = logscollector.NewLogsServiceClient(conn)
		}
		for i := 0; ; i++ {
			id := nextID.Add(1)
			otlpReq := &logscollector.ExportLogsServiceRequest{
				ResourceLogs: []*logspb.ResourceLogs{{
					Resource: &resourcepb.Resource{},
					ScopeLogs: []*logspb.ScopeLogs{{
						LogRecords: []*logspb.LogRecord{{
							TimeUnixNano: uint64(tsBase + id),
							Body:         &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: fmt.Sprintf("otlp-%d", id)}},
							Attributes: []*commonpb.KeyValue{
								{Key: "doc_id", Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_IntValue{IntValue: id}}},
							},
						}},
					}},
				}},
			}
			if i%2 == 0 || grpcClient == nil {
				rawPB, _ := proto.Marshal(otlpReq)
				req, _ := http.NewRequestWithContext(ctx, http.MethodPost, otlpHTTPURL, bytes.NewReader(rawPB))
				req.Header.Set("Content-Type", "application/x-protobuf")
				resp, err := client.Do(req)
				if err != nil {
					continue
				}
				_, _ = io.Copy(io.Discard, resp.Body)
				resp.Body.Close()
				if resp.StatusCode == http.StatusOK {
					sayLine("ack main %d", id)
				}
			} else {
				mdCtx := metadata.AppendToOutgoingContext(ctx, "x-lynxdb-durability", cfg.Mode)
				if _, err := grpcClient.Export(mdCtx, otlpReq); err == nil {
					sayLine("ack main %d", id)
				}
			}
		}
	}()

	// Keep running until SIGKILL from parent.
	select {}
}

func TestWALSIGKILLRecoveryLocal(t *testing.T) {
	cycles := 50
	if testing.Short() {
		cycles = 12
	}
	runWALSIGKILLSuite(t, "local_wal", cycles)
}

func TestWALSIGKILLRecoveryS3(t *testing.T) {
	cycles := 50
	if testing.Short() {
		cycles = 12
	}
	runWALSIGKILLSuite(t, "s3_durable", cycles)
}

func runWALSIGKILLSuite(t *testing.T, mode string, cycles int) {
	t.Helper()
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	dataDir := filepath.Join(t.TempDir(), "data")

	var (
		s3Srv    *httptest.Server
		s3Bucket = "wal-kill-bucket"
		s3Client objstore.Store
	)
	if mode == "s3_durable" {
		mock := newMockS3Server()
		s3Srv = httptest.NewServer(mock)
		defer s3Srv.Close()
		c, err := s3.New(context.Background(), s3.Config{
			Bucket:         s3Bucket,
			Endpoint:       s3Srv.URL,
			Region:         "eu-north-1",
			ForcePathStyle: true,
			Anonymous:      true,
			AllowAnonymous: true,
		})
		if err != nil {
			t.Fatal(err)
		}
		defer c.Close()
		s3Client = c
	}

	rng := rand.New(rand.NewSource(42))
	acked := make(map[string]map[int64]struct{})
	var startID int64 = 1
	totalAcked := 0

	for cycle := range cycles {
		cfg := walKillConfig{
			DataDir:  dataDir,
			Mode:     mode,
			StartID:  startID,
			Seed:     int64(cycle + 1),
			S3Bucket: s3Bucket,
		}
		if s3Srv != nil {
			cfg.S3Endpoint = s3Srv.URL
		}
		rawCfg, err := json.Marshal(cfg)
		if err != nil {
			t.Fatal(err)
		}

		cmd := exec.Command(exe, "-test.run=^TestWALKillChild$")
		cmd.Env = append(os.Environ(), walKillChildEnv+"="+string(rawCfg))
		stdout, err := cmd.StdoutPipe()
		if err != nil {
			t.Fatal(err)
		}
		var stderr bytes.Buffer
		cmd.Stderr = &stderr
		if err := cmd.Start(); err != nil {
			t.Fatal(err)
		}

		readyCh := make(chan struct{})
		gotAckCh := make(chan struct{}, 1)
		var sawReady atomic.Bool
		var maxSeenID int64 = startID
		var cycleAcked int
		readDone := make(chan struct{})
		go func() {
			defer close(readDone)
			sc := bufio.NewScanner(stdout)
			sc.Buffer(make([]byte, 64<<10), 1<<20)
			readyClosed := false
			for sc.Scan() {
				line := sc.Text()
				if strings.HasPrefix(line, "ready ") {
					sawReady.Store(true)
					if !readyClosed {
						close(readyCh)
						readyClosed = true
					}
					continue
				}
				if strings.HasPrefix(line, "ack ") {
					parts := strings.Fields(line)
					if len(parts) == 3 {
						idx := parts[1]
						id, perr := strconv.ParseInt(parts[2], 10, 64)
						if perr == nil {
							if acked[idx] == nil {
								acked[idx] = make(map[int64]struct{})
							}
							acked[idx][id] = struct{}{}
							if id > maxSeenID {
								maxSeenID = id
							}
							cycleAcked++
							select {
							case gotAckCh <- struct{}{}:
							default:
							}
						}
					}
				}
			}
			if !readyClosed {
				close(readyCh)
			}
		}()

		select {
		case <-readyCh:
			if !sawReady.Load() {
				_ = cmd.Wait()
				<-readDone
				t.Fatalf("cycle %d: child exited before ready (stderr=%s)", cycle, stderr.String())
			}
		case <-time.After(15 * time.Second):
			_ = cmd.Process.Kill()
			t.Fatalf("cycle %d: child timed out waiting for ready (stderr=%s)", cycle, stderr.String())
		}

		// Wait until at least one ack is recorded (or short timeout), then kill at a random offset.
		select {
		case <-gotAckCh:
		case <-time.After(2 * time.Second):
		}
		time.Sleep(time.Duration(5+rng.Intn(30)) * time.Millisecond)

		_ = cmd.Process.Signal(syscall.SIGKILL)
		_ = cmd.Wait()
		<-readDone

		// Advance startID well past any unacked in-flight IDs from the killed child.
		startID = maxSeenID + 10000
		totalAcked += cycleAcked
	}

	if totalAcked == 0 {
		t.Fatalf("mode=%s: expected >0 acknowledged records across %d kill cycles", mode, cycles)
	}

	// Final recovery check: open database directly (triggers WAL replay + Sync + Truncate),
	// then verify 0 lost acknowledged rows and 0 duplicates across every index.
	dur, err := wal.ParseDurability(mode)
	if err != nil {
		t.Fatal(err)
	}
	db, err := database.Open(database.Config{
		Dir:         filepath.Join(dataDir, "indexes"),
		DataDir:     dataDir,
		Durability:  dur,
		WALObjStore: s3Client,
	})
	if err != nil {
		t.Fatalf("mode=%s final recovery Open failed: %v", mode, err)
	}
	defer db.Close()

	for idx, wantIDs := range acked {
		compiled, err := query.Compile(fmt.Sprintf("source=%s | fields doc_id", idx))
		if err != nil {
			t.Fatalf("compile query for %s: %v", idx, err)
		}
		res, err := db.Query(context.Background(), compiled, database.QueryOptions{})
		if err != nil {
			t.Fatalf("query %s: %v", idx, err)
		}
		vals := res.Values("doc_id")
		seen := make(map[int64]int, len(vals))
		for _, v := range vals {
			if id, ok := v.TryAsInt(); ok {
				seen[id]++
			}
		}
		for id, count := range seen {
			if count > 1 {
				t.Fatalf("mode=%s index=%s: DUPLICATE doc_id=%d appeared %d times", mode, idx, id, count)
			}
		}
		var missing []int64
		for id := range wantIDs {
			if seen[id] == 0 {
				missing = append(missing, id)
			}
		}
		if len(missing) > 0 {
			sort.Slice(missing, func(i, j int) bool { return missing[i] < missing[j] })
			t.Fatalf("mode=%s index=%s: LOST %d/%d acknowledged rows (first missing: %v)",
				mode, idx, len(missing), len(wantIDs), missing[:min(10, len(missing))])
		}
	}
	t.Logf("mode=%s survived %d SIGKILL cycles: %d acknowledged rows verified with 0 lost, 0 duplicates",
		mode, cycles, totalAcked)
}

// mockS3Server is a lightweight thread-safe path-style S3 HTTP server supporting
// PutObject (with If-None-Match: *), GetObject, HeadObject, ListObjectsV2,
// DeleteObject, and multi-object POST ?delete for subprocess SIGKILL tests.
type mockS3Server struct {
	mu   sync.RWMutex
	objs map[string][]byte
}

func newMockS3Server() *mockS3Server {
	return &mockS3Server{objs: make(map[string][]byte)}
}

func (m *mockS3Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	path := strings.TrimPrefix(r.URL.Path, "/")
	slash := strings.IndexByte(path, '/')
	var key string
	if slash >= 0 {
		key = path[slash+1:]
	}

	switch r.Method {
	case http.MethodGet:
		if r.URL.Query().Get("list-type") == "2" {
			prefix := r.URL.Query().Get("prefix")
			startAfter := r.URL.Query().Get("start-after")
			m.mu.RLock()
			var keys []string
			for k := range m.objs {
				if strings.HasPrefix(k, prefix) && (startAfter == "" || k > startAfter) {
					keys = append(keys, k)
				}
			}
			sort.Strings(keys)
			type content struct {
				Key  string `xml:"Key"`
				Size int    `xml:"Size"`
				ETag string `xml:"ETag"`
			}
			type listResult struct {
				XMLName     xml.Name  `xml:"ListBucketResult"`
				IsTruncated bool      `xml:"IsTruncated"`
				Contents    []content `xml:"Contents"`
			}
			res := listResult{}
			for _, k := range keys {
				res.Contents = append(res.Contents, content{Key: k, Size: len(m.objs[k]), ETag: `"etag"`})
			}
			m.mu.RUnlock()
			w.Header().Set("Content-Type", "application/xml")
			_ = xml.NewEncoder(w).Encode(res)
			return
		}
		m.mu.RLock()
		data, ok := m.objs[key]
		m.mu.RUnlock()
		if !ok {
			http.Error(w, "NoSuchKey", http.StatusNotFound)
			return
		}
		w.Header().Set("ETag", `"etag"`)
		w.Header().Set("Content-Length", strconv.Itoa(len(data)))
		_, _ = w.Write(data)

	case http.MethodHead:
		m.mu.RLock()
		data, ok := m.objs[key]
		m.mu.RUnlock()
		if !ok {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		w.Header().Set("ETag", `"etag"`)
		w.Header().Set("Content-Length", strconv.Itoa(len(data)))
		w.WriteHeader(http.StatusOK)

	case http.MethodPut:
		body, err := io.ReadAll(r.Body)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		m.mu.Lock()
		if r.Header.Get("If-None-Match") == "*" {
			if _, exists := m.objs[key]; exists {
				m.mu.Unlock()
				http.Error(w, "PreconditionFailed", http.StatusPreconditionFailed)
				return
			}
		}
		m.objs[key] = body
		m.mu.Unlock()
		sum := md5.Sum(body)
		if crcHdr := r.Header.Get("X-Amz-Checksum-Crc32c"); crcHdr != "" {
			w.Header().Set("X-Amz-Checksum-Crc32c", crcHdr)
		}
		w.Header().Set("ETag", fmt.Sprintf(`"%x"`, sum))
		_ = base64.StdEncoding.EncodeToString(sum[:])
		w.WriteHeader(http.StatusOK)

	case http.MethodPost:
		if r.URL.Query().Has("delete") {
			type delObj struct {
				Key string `xml:"Key"`
			}
			type delReq struct {
				Objects []delObj `xml:"Object"`
			}
			var req delReq
			if err := xml.NewDecoder(r.Body).Decode(&req); err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			m.mu.Lock()
			for _, o := range req.Objects {
				delete(m.objs, o.Key)
			}
			m.mu.Unlock()
			w.Header().Set("Content-Type", "application/xml")
			_, _ = w.Write([]byte(`<DeleteResult></DeleteResult>`))
			return
		}
		w.WriteHeader(http.StatusMethodNotAllowed)

	case http.MethodDelete:
		m.mu.Lock()
		delete(m.objs, key)
		m.mu.Unlock()
		w.WriteHeader(http.StatusNoContent)

	default:
		w.WriteHeader(http.StatusMethodNotAllowed)
	}
}
