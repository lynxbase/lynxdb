package rest

import (
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/lynxbase/lynxdb/pkg/config"
)

func TestQueryMaxTimeRangeEndpoints(t *testing.T) {
	t.Parallel()
	srv, stop := startTestServerWithConfig(t, Config{
		Query: config.QueryConfig{
			MaxTimeRange: config.Duration(7 * 24 * time.Hour),
		},
	})
	defer stop()

	now := time.Now().UTC().Truncate(time.Second)
	var lines strings.Builder
	for _, off := range []time.Duration{-30 * 24 * time.Hour, -2 * 24 * time.Hour, -30 * time.Minute} {
		fmt.Fprintf(&lines, `{"_time":%q,"host":"web-1","level":"info"}`+"\n", now.Add(off).Format(time.RFC3339))
	}
	ingestNDJSON(t, srv.Addr(), "logs", lines.String())
	ingestNDJSON(t, srv.Addr(), "audit", lines.String())
	if err := srv.db.Sync(); err != nil {
		t.Fatal(err)
	}

	base := "http://" + srv.Addr() + "/api/v1/"

	t.Run("rejects over-limit across POST GET stream and async job", func(t *testing.T) {
		cases := []struct {
			name   string
			method string
			path   string
			body   string
		}{
			{"POST unbounded", "POST", "query", `{"q":"source=logs | stats count()"}`},
			{"POST 30d earliest", "POST", "query", `{"q":"source=logs earliest=-30d | stats count()"}`},
			{"POST 30d from", "POST", "query", `{"q":"source=logs | stats count()","from":"-30d","to":"now"}`},
			{"POST async background job", "POST", "query", `{"q":"source=logs earliest=-30d | stats count()","wait":0}`},
			{"GET unbounded", "GET", "query?q=" + url.QueryEscape("source=logs | stats count()"), ""},
			{"GET 30d from", "GET", "query?q=" + url.QueryEscape("source=logs | stats count()") + "&from=-30d&to=now", ""},
			{"POST stream unbounded", "POST", "query/stream", `{"q":"source=logs | head 10"}`},
			{"POST stream 30d", "POST", "query/stream", `{"q":"source=logs earliest=-30d | head 10"}`},
			{"POST subsearch 30d", "POST", "query", `{"q":"source=logs earliest=-1h | where host IN [source=audit earliest=-30d | fields host] | stats count()"}`},
			{"GET explain analyze 30d", "GET", "query/explain?analyze=true&q=" + url.QueryEscape("source=logs earliest=-30d | stats count()"), ""},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				code, reply := call(t, tc.method, base+tc.path, tc.body)
				if code != http.StatusBadRequest {
					t.Fatalf("status = %d, want 400 (reply=%v)", code, reply)
				}
				errObj, _ := reply["error"].(map[string]any)
				if errObj["code"] != "TIME_RANGE_TOO_WIDE" {
					t.Fatalf("error code = %v, want TIME_RANGE_TOO_WIDE (reply=%v)", errObj["code"], reply)
				}
				msg, _ := errObj["message"].(string)
				if !strings.Contains(msg, "7d") || !strings.Contains(msg, "query.max_time_range") {
					t.Fatalf("error message %q missing limit details", msg)
				}
			})
		}

		// No jobs should have been created by rejected async/sync queries.
		if jobs := srv.db.Jobs(); len(jobs) != 0 {
			t.Fatalf("rejected queries created %d jobs, want 0", len(jobs))
		}
		m := gatherMetrics(t, srv.promMetrics)
		assertCounterVecLabelValue(t, m, "lynxdb_query_rejections_total", "reason", "TIME_RANGE_TOO_WIDE", float64(len(cases)))
		assertCounterValue(t, m, "lynxdb_query_errors_total", 0)
	})

	t.Run("permits queries within limit across all endpoints and explain without analyze", func(t *testing.T) {
		for _, tc := range []struct {
			name   string
			method string
			path   string
			body   string
			want   int
		}{
			{"POST earliest -1h", "POST", "query", `{"q":"source=logs earliest=-1h | stats count()"}`, 200},
			{"POST from/to exact 7d", "POST", "query", fmt.Sprintf(`{"q":"source=logs | stats count()","from":%q,"to":%q}`, now.Add(-7*24*time.Hour).Format(time.RFC3339), now.Format(time.RFC3339)), 200},
			{"POST timezone offset exact 7d", "POST", "query", `{"q":"source=logs | stats count()","from":"2026-06-01T02:00:00+02:00","to":"2026-06-08T00:00:00Z"}`, 200},
			{"POST now() filter -1h", "POST", "query", `{"q":"source=logs | where _time >= now() - interval 1 hour | stats count()"}`, 200},
			{"POST async job -1h", "POST", "query", `{"q":"source=logs earliest=-1h | stats count()","wait":0}`, 202},
			{"GET -1h", "GET", "query?q=" + url.QueryEscape("source=logs | stats count()") + "&from=-1h&to=now", "", 200},
			{"GET explain without analyze unbounded", "GET", "query/explain?q=" + url.QueryEscape("source=logs | stats count()"), "", 200},
			{"POST ppl explain unbounded", "POST", "query", `{"q":"explain source=logs | stats count()"}`, 200},
			{"GET fields metadata", "GET", "fields?index=logs", "", 200},
		} {
			t.Run(tc.name, func(t *testing.T) {
				code, reply := call(t, tc.method, base+tc.path, tc.body)
				if code != tc.want {
					t.Fatalf("status = %d, want %d (reply=%v)", code, tc.want, reply)
				}
			})
		}

		// POST /query/stream permitted query returns 200 NDJSON.
		status, _, body := send(t, "POST", base+"query/stream", "", `{"q":"source=logs earliest=-1h | head 10"}`)
		if status != http.StatusOK || !strings.Contains(body, `"__meta"`) {
			t.Fatalf("permitted stream: status=%d body=%s", status, body)
		}
	})

	t.Run("timezone offset over limit rejected", func(t *testing.T) {
		code, reply := call(t, "POST", base+"query", `{"q":"source=logs | stats count()","from":"2026-06-01T00:00:00+02:00","to":"2026-06-08T00:00:00Z"}`)
		if code != http.StatusBadRequest {
			t.Fatalf("status = %d, want 400 (reply=%v)", code, reply)
		}
		errObj, _ := reply["error"].(map[string]any)
		if errObj["code"] != "TIME_RANGE_TOO_WIDE" || !strings.Contains(errObj["message"].(string), "7d2h") {
			t.Fatalf("unexpected error: %v", errObj)
		}
	})

	t.Run("per-index override via PUT and PATCH", func(t *testing.T) {
		// Create new index with 90d override.
		code, reply := call(t, "PUT", base+"indexes/compliance", `{"max_time_range":"90d"}`)
		if code != http.StatusCreated {
			t.Fatalf("PUT compliance: %d %v", code, reply)
		}
		data, _ := reply["data"].(map[string]any)
		if data["max_time_range_override"] != "90d" {
			t.Fatalf("max_time_range_override = %v, want 90d", data["max_time_range_override"])
		}
		ingestNDJSON(t, srv.Addr(), "compliance", lines.String())
		if err := srv.db.SyncIndex("compliance"); err != nil {
			t.Fatal(err)
		}

		// 30d query against compliance succeeds, 100d fails naming index.
		if code, reply := call(t, "POST", base+"query", `{"q":"source=compliance earliest=-30d | stats count()"}`); code != 200 {
			t.Fatalf("compliance 30d: %d %v", code, reply)
		}
		if code, reply := call(t, "POST", base+"query", `{"q":"source=compliance earliest=-100d | stats count()"}`); code != 400 {
			t.Fatalf("compliance 100d: %d %v", code, reply)
		} else if msg := reply["error"].(map[string]any)["message"].(string); !strings.Contains(msg, `index "compliance" max_time_range`) {
			t.Fatalf("compliance 100d msg = %q", msg)
		}

		// Restricted query must not leak internal index override name.
		if code, reply := call(t, "POST", base+"query", `{"q":"source=compliance earliest=-100d | stats count()","restrict":{"filter":"level = 'info'"}}`); code != 400 {
			t.Fatalf("restricted compliance 100d: %d %v", code, reply)
		} else if msg := reply["error"].(map[string]any)["message"].(string); strings.Contains(msg, "compliance") {
			t.Fatalf("restricted query leaked index name: %q", msg)
		}

		// Restricted GET /fields still works when max_time_range is active.
		if code, reply := call(t, "GET", base+"fields?index=logs&restrict="+url.QueryEscape(`{"filter":"level = 'info'"}`), ""); code != 200 {
			t.Fatalf("restricted GET /fields: %d %v", code, reply)
		}

		// PATCH audit to 0 disables the limit for audit.
		if code, reply := call(t, "PATCH", base+"indexes/audit", `{"max_time_range":0}`); code != 200 {
			t.Fatalf("PATCH audit 0: %d %v", code, reply)
		}
		if code, reply := call(t, "POST", base+"query", `{"q":"source=audit | stats count()"}`); code != 200 {
			t.Fatalf("audit unbounded after 0 override: %d %v", code, reply)
		}

		// PATCH audit to null restores server inheritance (7d).
		if code, reply := call(t, "PATCH", base+"indexes/audit", `{"max_time_range":null}`); code != 200 {
			t.Fatalf("PATCH audit null: %d %v", code, reply)
		}
		if code, reply := call(t, "POST", base+"query", `{"q":"source=audit | stats count()"}`); code != 400 {
			t.Fatalf("audit unbounded after null reset: %d %v", code, reply)
		}
	})

	t.Run("hot reload via PATCH /config", func(t *testing.T) {
		// Raise limit to 60d via PATCH /config.
		if code, reply := call(t, "PATCH", base+"config", `{"query":{"max_time_range":"60d"}}`); code != 200 {
			t.Fatalf("PATCH config 60d: %d %v", code, reply)
		}
		if code, reply := call(t, "POST", base+"query", `{"q":"source=logs earliest=-30d | stats count()"}`); code != 200 {
			t.Fatalf("30d after hot reload to 60d: %d %v", code, reply)
		}
		// Disable via PATCH /config ("0s").
		if code, reply := call(t, "PATCH", base+"config", `{"query":{"max_time_range":"0s"}}`); code != 200 {
			t.Fatalf("PATCH config 0s: %d %v", code, reply)
		}
		if code, reply := call(t, "POST", base+"query", `{"q":"source=logs | stats count()"}`); code != 200 {
			t.Fatalf("unbounded after hot reload to 0s: %d %v", code, reply)
		}
	})
}
