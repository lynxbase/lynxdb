package client

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestQuerySQL_AndExplainSQL_AndLangOption(t *testing.T) {
	t.Parallel()

	var (
		gotPath     string
		gotLang     string
		gotExplainQ string
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotPath = r.URL.Path
		switch r.URL.Path {
		case "/api/v1/sql":
			var req QueryRequest
			if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
				t.Errorf("decode /sql body: %v", err)
			}
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"data":{"type":"aggregate","columns":["cnt"],"rows":[[42]],"total_rows":1,"has_more":false},"meta":{"rows":1}}`))
		case "/api/v1/sql/explain":
			var req struct {
				Query string `json:"query"`
			}
			_ = json.NewDecoder(r.Body).Decode(&req)
			gotExplainQ = req.Query
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"data":{"is_valid":true,"errors":[],"parsed":{"result_type":"aggregate","estimated_cost":"low","logical_plan":"Scan(logs)","optimized_plan":"Scan(logs)"}}}`))
		case "/api/v1/query":
			var req QueryRequest
			_ = json.NewDecoder(r.Body).Decode(&req)
			gotLang = req.Lang
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"data":{"type":"aggregate","columns":["cnt"],"rows":[[7]],"total_rows":1,"has_more":false}}`))
		case "/api/v1/query/stream":
			var req streamQueryRequest
			_ = json.NewDecoder(r.Body).Decode(&req)
			gotLang = req.Lang
			w.Header().Set("Content-Type", "application/x-ndjson")
			_, _ = w.Write([]byte("{\"cnt\":7}\n{\"__meta\":{\"total\":1,\"took_ms\":1}}\n"))
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	c := NewClient(WithBaseURL(srv.URL))
	ctx := context.Background()

	res, err := c.QuerySQL(ctx, QueryRequest{Q: "SELECT count(*) AS cnt FROM logs"})
	if err != nil {
		t.Fatalf("QuerySQL: %v", err)
	}
	if gotPath != "/api/v1/sql" || res.Type != ResultTypeAggregate || len(res.Aggregate.Rows) != 1 {
		t.Fatalf("QuerySQL unexpected result: path=%q res=%+v", gotPath, res)
	}

	exp, err := c.ExplainSQL(ctx, "SELECT count(*) FROM logs")
	if err != nil {
		t.Fatalf("ExplainSQL: %v", err)
	}
	if !exp.IsValid || gotExplainQ != "SELECT count(*) FROM logs" {
		t.Fatalf("ExplainSQL unexpected: %+v q=%q", exp, gotExplainQ)
	}

	if _, err := c.Query(ctx, QueryRequest{Q: "SELECT count(*) FROM logs", Lang: "sql"}); err != nil {
		t.Fatalf("Query with Lang: %v", err)
	}
	if gotLang != "sql" {
		t.Fatalf("Query Lang = %q, want sql", gotLang)
	}

	gotLang = ""
	var rows int
	if _, err := c.QueryStream(ctx, QueryRequest{Q: "SELECT count(*) FROM logs", Lang: "auto"}, func(raw json.RawMessage) error {
		if strings.Contains(string(raw), `"cnt":7`) {
			rows++
		}
		return nil
	}); err != nil {
		t.Fatalf("QueryStream with Lang: %v", err)
	}
	if gotLang != "auto" || rows != 1 {
		t.Fatalf("QueryStream Lang=%q rows=%d", gotLang, rows)
	}
}
