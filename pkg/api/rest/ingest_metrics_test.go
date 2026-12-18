package rest

import (
	"io"
	"net"
	"net/http"
	"testing"
	"time"

	"github.com/lynxbase/lynxdb/pkg/config"
)

func TestIngestMetricsMixedBatches(t *testing.T) {
	t.Parallel()
	srv, stop := startTestServerWithConfig(t, Config{Retention: 24 * time.Hour})
	defer stop()
	const old = `{"_time":"2000-01-01T00:00:00Z"}` + "\n"
	const doc = `{"n":1}` + "\n"
	const native = "bad\n" + old + doc
	const action = `{"index":{}}` + "\n"
	const bulk = action + "bad\n" + action + doc + action + old + `{"create":{"_index":"other"}}` + "\n" + doc
	base := "http://" + srv.Addr()
	for _, req := range []struct {
		path, body string
		status     int
	}{
		{"/api/v1/ingest?index=web", native, 200},
		{"/web/_bulk", bulk, 200},
		{"/other/_doc", doc, 201},
		{"/api/v1/ingest/raw?index=other", doc, 200},
		{"/api/v1/ingest?index=absent", "bad\n", 400},
	} {
		if status, _, body := send(t, http.MethodPost, base+req.path, "", req.body); status != req.status {
			t.Fatalf("%s: %d %s", req.path, status, body)
		}
	}
	m := gatherMetrics(t, srv.promMetrics)
	for _, tc := range []struct {
		label, value           string
		events, bytes, refused int
	}{
		{"protocol", "native", 2, len(native) + len(doc) + 4, 3},
		{"protocol", "bulk", 3, 3*len(doc) + len(old), 2},
		{"index", "web", 2, len(native) + len(doc) + len(old), 4},
		{"index", "other", 3, 3 * len(doc), 0},
	} {
		for name, want := range map[string]int{"events": tc.events, "bytes": tc.bytes, "refused": tc.refused} {
			assertCounterVecLabelValue(t, m, "lynxdb_ingest_"+tc.label+"_"+name+"_total", tc.label, tc.value, float64(want))
		}
	}
	if n := len(m["lynxdb_ingest_index_events_total"].GetMetric()); n != 2 {
		t.Fatalf("reported %d indexes, want 2", n)
	}
	assertHistogramCount(t, m, "lynxdb_ingest_request_duration_seconds", 5)
	// The original bulk counter includes the expired document.
	assertCounterValue(t, m, "lynxdb_ingest_events_total", 6)
	assertCounterValue(t, m, "lynxdb_ingest_bytes_total", float64(len(native)+4*len(doc)+len(old)))
	assertCounterValue(t, m, "lynxdb_ingest_events_expired_total", 2)
}

func TestHECIngestDuration(t *testing.T) {
	t.Parallel()
	srv, stop := startHECTestServer(t)
	defer stop()
	base := "http://" + srv.Addr() + "/services/collector"
	count := func() uint64 {
		m := gatherMetrics(t, srv.promMetrics)
		for _, metric := range m["lynxdb_ingest_request_duration_seconds"].GetMetric() {
			if metric.GetLabel()[0].GetValue() == "hec" {
				return metric.GetHistogram().GetSampleCount()
			}
		}
		return 0
	}
	for _, req := range []struct {
		method, path, body string
		want               uint64
	}{
		{"OPTIONS", "", "", 0},
		{"OPTIONS", "/event", "", 0},
		{"OPTIONS", "/event/1.0", "", 0},
		{"POST", "", `{"event":"one"}`, 1},
		{"POST", "/event", `{"event":"two"}`, 1},
		{"POST", "/event/1.0", `{"event":"three"}{"event":"four"}`, 1},
		{"POST", "/raw", "five\nsix\n", 1},
	} {
		before := count()
		if status, _, body := send(t, req.method, base+req.path, "", req.body); status != http.StatusOK {
			t.Fatalf("%s %s: %d %s", req.method, base+req.path, status, body)
		}
		if got := count() - before; got != req.want {
			t.Errorf("%s %s: got %d HEC observations, want %d", req.method, base+req.path, got, req.want)
		}
	}
}

func TestReceiverIngestMetrics(t *testing.T) {
	t.Parallel()
	cfg := config.DefaultConfig()
	cfg.Ingest.OTLP.HTTPListen = "127.0.0.1:0"
	cfg.Syslog.TCP = "127.0.0.1:0"
	cfg.Syslog.Index = "edge"
	cfg.Syslog.BatchSize = 1
	cfg.Syslog.MaxMessageBytes = 5
	srv, stop := startTestServerWithConfig(t, Config{Ingest: cfg.Ingest, Syslog: cfg.Syslog})
	defer stop()
	const logs = `{"resourceLogs":[{"scopeLogs":[{"logRecords":[{},{"body":{"stringValue":"one"}}]}]}]}`
	if status, _, body := send(t, "POST", "http://"+srv.OTLPHTTPAddr()+"/v1/logs", "", logs); status != 200 {
		t.Fatalf("otlp: %d %s", status, body)
	}
	if status, _, body := send(t, "POST", "http://"+srv.Addr()+"/services/collector", "Splunk token", `{"event":"two","index":"tag"}`+"\nbad\n"); status != 200 {
		t.Fatalf("hec: %d %s", status, body)
	}
	conn, err := net.DialTimeout("tcp", srv.syslogReceiver.TCPAddr(), time.Second)
	if err != nil {
		t.Fatal(err)
	}
	_, err = io.WriteString(conn, "3 one6 excess")
	conn.Close()
	if err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(5 * time.Second)
	for {
		st, _ := srv.db.Index("edge")
		if st.Ingested.Refused == 1 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("syslog: %+v", st.Ingested)
		}
		time.Sleep(time.Millisecond)
	}
	m := gatherMetrics(t, srv.promMetrics)
	for _, protocol := range []string{"otlp", "hec", "syslog"} {
		assertCounterVecLabelValue(t, m, "lynxdb_ingest_protocol_events_total", "protocol", protocol, 1)
		assertCounterVecLabelValue(t, m, "lynxdb_ingest_protocol_refused_total", "protocol", protocol, 1)
	}
	var total float64
	for _, metric := range m["lynxdb_ingest_protocol_bytes_total"].GetMetric() {
		n := metric.GetCounter().GetValue()
		if n <= 0 {
			t.Errorf("missing encoded bytes for %s", metric.GetLabel()[0].GetValue())
		}
		total += n
	}
	if total == 0 {
		t.Fatal("no protocol bytes")
	}
	assertCounterValue(t, m, "lynxdb_ingest_index_bytes_total", total)
	assertCounterVecLabelValue(t, m, "lynxdb_ingest_index_events_total", "index", "main", 2)
	assertCounterVecLabelValue(t, m, "lynxdb_ingest_index_refused_total", "index", "main", 2)
	assertCounterVecLabelValue(t, m, "lynxdb_ingest_index_events_total", "index", "edge", 1)
	assertCounterVecLabelValue(t, m, "lynxdb_ingest_index_refused_total", "index", "edge", 1)
	assertCounterValue(t, m, "lynxdb_ingest_events_total", 3)
	assertCounterValue(t, m, "lynxdb_ingest_bytes_total", 0)
	assertHistogramCount(t, m, "lynxdb_ingest_request_duration_seconds", 3)
}
