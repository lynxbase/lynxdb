package rest

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/lynxbase/lynxdb/pkg/event"
)

func TestIntegration_QueryExplain_RangePredicateInPlan(t *testing.T) {
	t.Parallel()
	srv, cleanup := startTestServer(t)
	defer cleanup()
	appendStatusRangeEvents(t, srv, 1024)

	resp, err := http.Get(fmt.Sprintf("http://%s/api/v1/query/explain?q=%s", srv.Addr(),
		url.QueryEscape(statusRangeQuery)))
	if err != nil {
		t.Fatalf("GET explain: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		b, _ := io.ReadAll(resp.Body)
		t.Fatalf("status = %d, want 200; body=%s", resp.StatusCode, b)
	}

	var envelope map[string]interface{}
	if err := json.NewDecoder(resp.Body).Decode(&envelope); err != nil {
		t.Fatalf("Decode: %v", err)
	}
	data, ok := envelope["data"].(map[string]interface{})
	if !ok {
		t.Fatalf("missing data: %#v", envelope)
	}
	if data["is_valid"] != true {
		t.Fatalf("is_valid = %v, want true", data["is_valid"])
	}
	parsed, ok := data["parsed"].(map[string]interface{})
	if !ok {
		t.Fatalf("missing parsed: %#v", data)
	}
	plan, _ := parsed["optimized_plan"].(string)
	if !strings.Contains(plan, "status") {
		t.Fatalf("optimized plan missing status predicate: %s", plan)
	}
	fieldsRead, _ := parsed["fields_read"].([]interface{})
	if !slices.Contains(fieldsRead, interface{}("status")) {
		t.Fatalf("fields_read = %v, want status", fieldsRead)
	}
	scope, _ := parsed["source_scope"].(map[string]interface{})
	if scope["total_sources_available"] != float64(1) {
		t.Fatalf("source_scope = %v, want one index available", parsed["source_scope"])
	}
}

func TestIntegration_Query_RangePredicate(t *testing.T) {
	t.Parallel()
	srv, cleanup := startTestServer(t)
	defer cleanup()
	appendStatusRangeEvents(t, srv, 1024)

	events := queryEvents(t, srv.Addr(), fmt.Sprintf(`{"q":%q}`, statusRangeQuery))
	// Statuses cycle through 200..699; two full cycles reach 500..599.
	if len(events) != 200 {
		t.Fatalf("events: got %d, want 200", len(events))
	}
	for _, ev := range events {
		status, _ := ev["status"].(float64)
		if status < 500 || status > 599 || len(ev) != 1 {
			t.Fatalf("event %v, want only a status in [500, 599]", ev)
		}
	}
}

const statusRangeQuery = `source=main | where status >= 500 and status <= 599 | fields status`

func appendStatusRangeEvents(t *testing.T, srv *Server, n int) {
	t.Helper()
	base := time.Date(2026, 5, 8, 17, 0, 0, 0, time.UTC)
	events := make([]*event.Event, n)
	for i := 0; i < n; i++ {
		status := int64(200 + i%500)
		e := event.NewEvent(base.Add(time.Duration(i)*time.Millisecond), fmt.Sprintf("status=%d row=%d", status, i))
		e.Index = "main"
		e.Source = "/var/log/range-rest.log"
		e.SourceType = "json"
		e.Host = "range-rest-host"
		e.SetField("status", event.IntValue(status))
		events[i] = e
	}
	if err := srv.DB().AppendEvents(events); err != nil {
		t.Fatalf("AppendEvents: %v", err)
	}
}

func TestIntegration_Query_NowTimeFilterSkipsBlocks(t *testing.T) {
	t.Parallel()
	srv, cleanup := startTestServer(t)
	defer cleanup()

	now := time.Now().UTC()
	var events []*event.Event
	// Spread events across 5 daily partitions so a 1-hour window skips older partitions.
	for day := 4; day >= 0; day-- {
		for m := 0; m < 60; m += 2 {
			ts := now.Add(-time.Duration(day)*24*time.Hour - time.Duration(m)*time.Minute - 5*time.Second)
			e := event.NewEvent(ts, "msg")
			e.Index = "main"
			e.SetField("level", event.StringValue("ERROR"))
			events = append(events, e)
		}
	}
	if err := srv.DB().AppendEvents(events); err != nil {
		t.Fatalf("AppendEvents: %v", err)
	}
	if err := srv.DB().Sync(); err != nil {
		t.Fatalf("Sync: %v", err)
	}

	// Explain reports time bounds for now()-relative filters.
	const qNow = `source=main | where _time > now() - interval 1 hour | stats count()`
	expResp, err := http.Get(fmt.Sprintf("http://%s/api/v1/query/explain?q=%s", srv.Addr(), url.QueryEscape(qNow)))
	if err != nil {
		t.Fatalf("GET explain: %v", err)
	}
	defer expResp.Body.Close()
	if expResp.StatusCode != http.StatusOK {
		b, _ := io.ReadAll(expResp.Body)
		t.Fatalf("explain status = %d, body=%s", expResp.StatusCode, b)
	}
	var expBody struct {
		Data struct {
			Parsed struct {
				HasTimeBounds bool `json:"has_time_bounds"`
				UsesFullScan  bool `json:"uses_full_scan"`
			} `json:"parsed"`
		} `json:"data"`
	}
	if err := json.NewDecoder(expResp.Body).Decode(&expBody); err != nil {
		t.Fatalf("decode explain: %v", err)
	}
	if !expBody.Data.Parsed.HasTimeBounds || expBody.Data.Parsed.UsesFullScan {
		t.Fatalf("explain parsed = %+v, want has_time_bounds=true uses_full_scan=false", expBody.Data.Parsed)
	}

	// Query meta.stats.skipped_by_time counts skipped blocks for now() and date_sub().
	for _, q := range []string{
		qNow,
		`source=main | where _time > date_sub(now(), interval 1 hour) | stats count()`,
	} {
		resp, err := http.Post(
			fmt.Sprintf("http://%s/api/v1/query", srv.Addr()),
			"application/json",
			strings.NewReader(fmt.Sprintf(`{"q":%q}`, q)),
		)
		if err != nil {
			t.Fatalf("POST query %q: %v", q, err)
		}
		var body struct {
			Data struct {
				Rows [][]any `json:"rows"`
			} `json:"data"`
			Meta struct {
				Stats struct {
					Blocks        int64 `json:"blocks"`
					SkippedByTime int64 `json:"skipped_by_time"`
				} `json:"stats"`
			} `json:"meta"`
		}
		err = json.NewDecoder(resp.Body).Decode(&body)
		resp.Body.Close()
		if err != nil {
			t.Fatalf("decode %q: %v", q, err)
		}
		if body.Meta.Stats.SkippedByTime == 0 {
			t.Fatalf("%q: skipped_by_time = 0, want > 0 (stats=%+v)", q, body.Meta.Stats)
		}
		if len(body.Data.Rows) != 1 || len(body.Data.Rows[0]) != 1 || body.Data.Rows[0][0] != float64(30) {
			t.Fatalf("%q: rows = %v, want [[30]]", q, body.Data.Rows)
		}
	}
}
