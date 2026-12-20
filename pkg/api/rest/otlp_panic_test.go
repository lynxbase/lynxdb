package rest

import (
	"bytes"
	"encoding/json"
	"log/slog"
	"net/http"
	"strings"
	"testing"

	"github.com/lynxbase/lynxdb/internal/panicerr"
	"github.com/lynxbase/lynxdb/pkg/config"
)

func TestOTLPHTTPPanicFailsOnlyOneExport(t *testing.T) {
	var logs bytes.Buffer
	cfg := config.DefaultConfig().Ingest
	cfg.OTLP.HTTPListen = "127.0.0.1:0"
	s, err := NewServer(Config{
		Addr: "127.0.0.1:0", Ingest: cfg,
		Logger: slog.New(slog.NewJSONHandler(&logs, &slog.HandlerOptions{Level: slog.LevelError})),
	})
	if err != nil {
		t.Fatal(err)
	}
	// Only an export with an empty log record touches this counter.
	s.promMetrics.ingestDroppedRecordsTotal = nil
	stop := serveTestServer(t, s)
	defer stop()
	url := "http://" + s.OTLPHTTPAddr() + "/v1/logs"
	before := panicerr.Total()
	const empty = `{"resourceLogs":[{"scopeLogs":[{"logRecords":[{}]}]}]}`
	status, _, body := send(t, http.MethodPost, url, "", empty)
	var reply struct{ Error errorBody }
	if status != http.StatusInternalServerError || json.Unmarshal([]byte(body), &reply) != nil ||
		reply.Error.Code != ErrCodeInternalError || reply.Error.Message != "internal server error" || strings.Contains(body, "stack") {
		t.Fatalf("failed export: %d %s", status, body)
	}
	const good = `{"resourceLogs":[{"scopeLogs":[{"logRecords":[{"body":{"stringValue":"hello"}}]}]}]}`
	if status, _, body := send(t, http.MethodPost, url, "", good); status != http.StatusOK {
		t.Fatalf("export after panic: %d %s", status, body)
	}
	m := gatherMetrics(t, s.promMetrics)
	assertCounterValue(t, m, "lynxdb_panics_recovered_total", float64(before+1))
	assertCounterVecLabelValue(t, m, "lynxdb_http_requests_total", "status", "500", 1)
	assertCounterVecLabelValue(t, m, "lynxdb_ingest_otlp_requests_total", "result", "error", 1)
	assertCounterVecLabelValue(t, m, "lynxdb_ingest_otlp_requests_total", "result", "success", 1)
	assertCounterVecLabelValue(t, m, "lynxdb_ingest_protocol_events_total", "protocol", "otlp", 1)
	var log struct{ Panic, Stack, Method, Path string }
	if json.Unmarshal(logs.Bytes(), &log) != nil || log.Panic == "" || !strings.Contains(log.Stack, "RecordDroppedRecords") ||
		log.Method != http.MethodPost || log.Path != "/v1/logs" {
		t.Fatalf("expected one panic log with stack, got %s", logs.String())
	}
}
