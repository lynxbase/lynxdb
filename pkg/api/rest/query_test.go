package rest

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"net/http"
	"sync"
	"testing"
	"time"

	"github.com/lynxbase/lynxdb/pkg/colstore"
	"github.com/lynxbase/lynxdb/pkg/config"
	"github.com/lynxbase/lynxdb/pkg/engine/columnar"
	"github.com/lynxbase/lynxdb/pkg/query"
)

func TestDetectResultType(t *testing.T) {
	t.Parallel()
	tests := []struct {
		query string
		want  ResultType
	}{
		{"source=main", ResultTypeEvents},
		{"source=main | where status >= 500 | head 5", ResultTypeEvents},
		{"source=main | stats count() by host", ResultTypeAggregate},
		{"source=main | stats count() by host | sort - `count()` | head 3", ResultTypeAggregate},
		{"source=main | stats count() as c by host | where c > 1 | fields host", ResultTypeAggregate},
		{"source=main | top 3 host", ResultTypeAggregate},
		{"source=main | eventstats count() by host", ResultTypeEvents},
		{"describe main", ResultTypeAggregate},
	}
	for _, tt := range tests {
		t.Run(tt.query, func(t *testing.T) {
			c, err := query.Compile(tt.query)
			if err != nil {
				t.Fatalf("compile: %v", err)
			}
			if got := DetectResultType(c.Plan); got != tt.want {
				t.Errorf("DetectResultType() = %q, want %q", got, tt.want)
			}
		})
	}
	if got := DetectResultType(nil); got != ResultTypeEvents {
		t.Errorf("DetectResultType(nil) = %q, want events", got)
	}
}

func TestEventPageLookahead(t *testing.T) {
	t.Parallel()
	srv, closeServer := startTestServer(t)
	defer closeServer()
	appendStatusRangeEvents(t, srv, 5)
	for _, tc := range []struct {
		q                          string
		limit, offset, total, rows int
		more                       bool
	}{
		{"source=main | where status > 800", 2, 0, 0, 0, false},
		{"source=main | where status >= 203", 2, 0, 2, 2, false},
		{"source=main | where status >= 202", 2, 0, 3, 2, true},
		{"source=main", 2, 3, 5, 2, false},
		{"source=main", 2, 100, 5, 0, false},
		{"source=main", 2, math.MaxInt - 3, 5, 0, false},
		{"source=main | head 0", 2, 0, 0, 0, false},
		{"source=main | head 2 from 2", 2, 0, 2, 2, false},
		{"source=main | head 2", 2, 0, 2, 2, false},
	} {
		code, reply := call(t, "POST", "http://"+srv.Addr()+"/api/v1/query", fmt.Sprintf(`{"q":%q,"limit":%d,"offset":%d}`, tc.q, tc.limit, tc.offset))
		if code != 200 {
			t.Fatal(reply)
		}
		d := reply["data"].(map[string]interface{})
		if d["total"] != float64(tc.total) || d["has_more"] != tc.more || len(d["events"].([]interface{})) != tc.rows {
			t.Errorf("%+v: %v", tc, d)
		}
	}
	code, _ := call(t, "POST", "http://"+srv.Addr()+"/api/v1/query", fmt.Sprintf(`{"q":"source=main","limit":2,"offset":%d}`, math.MaxInt))
	if code != 400 {
		t.Errorf("overflow status %d", code)
	}
}

func TestEventPageReportsLowerBoundAndExactCount(t *testing.T) {
	t.Parallel()
	srv, stop := startTestServer(t)
	defer stop()
	for i := 1; i <= 4; i++ {
		ingestNDJSON(t, srv.Addr(), "main", fmt.Sprintf(`{"timestamp":"2026-05-0%dT12:00:00Z","id":%d}`, i, i))
		if err := srv.DB().Sync(); err != nil {
			t.Fatal(err)
		}
	}
	for _, exact := range []bool{false, true} {
		code, reply := call(t, "POST", "http://"+srv.Addr()+"/api/v1/query", fmt.Sprintf(`{"q":"source=main","limit":1,"exact_total":%t}`, exact))
		if code != 200 {
			t.Fatal(reply)
		}
		d := reply["data"].(map[string]interface{})
		meta := reply["meta"].(map[string]interface{})
		total := 2.
		if exact {
			total = 4
		}
		if d["total"] != total || d["has_more"] != true || (d["total_exact"] == false) == exact || (meta["rows_exact"] == false) == exact {
			t.Fatalf("exact %t: %v", exact, reply)
		}
		rows := d["events"].([]interface{})
		if len(rows) != 1 || rows[0].(map[string]interface{})["id"] != 4. {
			t.Fatalf("events: %v", rows)
		}
	}
	for _, param := range []string{"offset=99999999999999999999", "limit=99999999999999999999"} {
		code, _ := call(t, "GET", "http://"+srv.Addr()+"/api/v1/query?q=source%3Dmain&"+param, "")
		if code != 400 {
			t.Fatalf("%s: status %d", param, code)
		}
	}
}

func TestDefaultEventPage(t *testing.T) {
	t.Parallel()
	srv, stop := startTestServerWithQueryConfig(t, config.DefaultConfig().Query)
	defer stop()
	appendStatusRangeEvents(t, srv, 1010)
	code, reply := call(t, "POST", "http://"+srv.Addr()+"/api/v1/query", `{"q":"source=main | fields _time","offset":5}`)
	if code != 200 {
		t.Fatal(reply)
	}
	data := reply["data"].(map[string]interface{})
	if n := len(data["events"].([]interface{})); n != 1000 || data["has_more"] != true {
		t.Fatalf("rows %d, has_more %v", n, data["has_more"])
	}
}

func TestAggregatePagingAndRowFallback(t *testing.T) {
	t.Parallel()
	srv, stop := startTestServer(t)
	defer stop()
	appendStatusRangeEvents(t, srv, 20)

	// Columnar aggregate with offset/limit paging.
	code, reply := call(t, "POST", "http://"+srv.Addr()+"/api/v1/query",
		`{"q":"source=main | stats count() as cnt by status | sort status","limit":5,"offset":3}`)
	if code != http.StatusOK {
		t.Fatalf("status=%d reply=%v", code, reply)
	}
	data := reply["data"].(map[string]interface{})
	if data["type"] != "aggregate" || data["total_rows"] != float64(20) || data["has_more"] != true {
		t.Fatalf("unexpected aggregate metadata: %v", data)
	}
	rows := data["rows"].([]interface{})
	if len(rows) != 5 {
		t.Fatalf("got %d rows, want 5", len(rows))
	}

	// Row-pipeline aggregate fallback (rand forces row execution).
	code, reply = call(t, "POST", "http://"+srv.Addr()+"/api/v1/query",
		`{"q":"source=main | eval r = rand() | where r >= 0 | stats count() as cnt by status | sort status","limit":4,"offset":2}`)
	if code != http.StatusOK {
		t.Fatalf("row fallback status=%d reply=%v", code, reply)
	}
	data = reply["data"].(map[string]interface{})
	if data["type"] != "aggregate" || data["total_rows"] != float64(20) || data["has_more"] != true {
		t.Fatalf("unexpected row fallback metadata: %v", data)
	}
	if len(data["rows"].([]interface{})) != 4 {
		t.Fatalf("got %d row fallback rows, want 4", len(data["rows"].([]interface{})))
	}
}

// TestConcurrentAggregateJobPolls exercises concurrent GET /api/v1/query/jobs/{id}
// polls against a single completed columnar aggregate job to verify race-free
// read-only serialization from the columnar table.
func TestConcurrentAggregateJobPolls(t *testing.T) {
	t.Parallel()
	srv, stop := startTestServer(t)
	defer stop()
	appendStatusRangeEvents(t, srv, 25)

	code, reply := call(t, "POST", "http://"+srv.Addr()+"/api/v1/query",
		`{"q":"source=main | stats count() as cnt by status | sort - cnt","wait":0}`)
	if code != http.StatusAccepted {
		t.Fatalf("submit async job: status=%d reply=%v", code, reply)
	}
	jobID := reply["data"].(map[string]interface{})["job_id"].(string)
	jobURL := fmt.Sprintf("http://%s/api/v1/query/jobs/%s", srv.Addr(), jobID)

	// Wait until the job completes.
	deadline := time.Now().Add(10 * time.Second)
	for {
		c, r := call(t, "GET", jobURL, "")
		if c != http.StatusOK {
			t.Fatalf("poll status=%d reply=%v", c, r)
		}
		if r["data"].(map[string]interface{})["status"] == "done" {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("job %s did not finish: %v", jobID, r)
		}
		time.Sleep(10 * time.Millisecond)
	}

	const workers = 16
	const pollsPerWorker = 10
	errs := make(chan error, workers)
	var wg sync.WaitGroup
	wg.Add(workers)
	for range workers {
		go func() {
			defer wg.Done()
			client := &http.Client{Timeout: 5 * time.Second}
			for range pollsPerWorker {
				resp, err := client.Get(jobURL)
				if err != nil {
					errs <- err
					return
				}
				var body struct {
					Data struct {
						Status  string `json:"status"`
						Results struct {
							Type      string          `json:"type"`
							Columns   []string        `json:"columns"`
							Rows      json.RawMessage `json:"rows"`
							TotalRows int             `json:"total_rows"`
						} `json:"results"`
					} `json:"data"`
				}
				decErr := json.NewDecoder(resp.Body).Decode(&body)
				resp.Body.Close()
				if resp.StatusCode != http.StatusOK || decErr != nil {
					errs <- fmt.Errorf("status=%d decode=%v", resp.StatusCode, decErr)
					return
				}
				if body.Data.Status != "done" || body.Data.Results.Type != "aggregate" || body.Data.Results.TotalRows != 25 {
					errs <- fmt.Errorf("unexpected job payload: %+v", body.Data)
					return
				}
			}
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
}

type discardResponseWriter struct {
	hdr http.Header
}

func (d *discardResponseWriter) Header() http.Header         { return d.hdr }
func (d *discardResponseWriter) Write(p []byte) (int, error) { return len(p), nil }
func (d *discardResponseWriter) WriteHeader(int)             {}

// BenchmarkAppendAggregateData_LargeResultSmallPage measures REST aggregate
// response serialization allocations and latency when encoding a small page
// (limit=100) from a large columnar aggregate result (20,000 groups).
func BenchmarkAppendAggregateData_LargeResultSmallPage(b *testing.B) {
	db, err := columnar.Open(columnar.Config{Dir: b.TempDir(), Store: colstore.StoreOptions{TimeFields: []string{"ts"}}})
	if err != nil {
		b.Fatal(err)
	}
	defer db.Close()

	const totalGroups = 20_000
	var payload []byte
	for i := range totalGroups {
		payload = fmt.Appendf(payload, "{\"ts\":1732320000,\"did\":\"did:plc:%024x\",\"n\":%d}\n", i, i%10)
	}
	if _, err := db.AppendRows("bluesky", payload, colstore.Intake{}); err != nil {
		b.Fatal(err)
	}
	if err := db.Sync(); err != nil {
		b.Fatal(err)
	}
	compiled, err := query.Compile("source=bluesky | stats count() as cnt by did | sort - cnt")
	if err != nil {
		b.Fatal(err)
	}
	res, err := db.Query(context.Background(), compiled.Plan, columnar.Options{})
	if err != nil {
		b.Fatal(err)
	}
	if !res.Columnar || res.Len() != totalGroups {
		b.Fatalf("expected %d columnar groups, got columnar=%v len=%d", totalGroups, res.Columnar, res.Len())
	}

	w := &discardResponseWriter{hdr: make(http.Header)}
	b.ReportAllocs()
	for b.Loop() {
		buf := beginRawResponse()
		buf.B = appendAggregateData(buf.B, res, 100, 0)
		finishRawResponse(w, http.StatusOK, buf)
	}
}
