package rest

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/lynxbase/lynxdb/pkg/config"
)

func startHECTestServer(t *testing.T) (*Server, func()) {
	t.Helper()

	return startTestServerWithConfig(t, Config{Ingest: config.DefaultConfig().Ingest})
}

// storedRows returns the rows the indexes hold now, without a Sync.
func storedRows(srv *Server) uint64 {
	var rows uint64
	for _, ix := range srv.DB().Stats() {
		rows += ix.Rows
	}

	return rows
}

// requireSingleEvent queries every index and checks that it holds one event
// with the text raw.
func requireSingleEvent(t *testing.T, srv *Server, raw string) map[string]interface{} {
	t.Helper()
	events := queryEvents(t, srv.Addr(), `{"q":"source=*"}`)
	if len(events) != 1 {
		t.Fatalf("events = %v, want one", events)
	}
	if events[0]["_raw"] != raw {
		t.Fatalf("_raw = %v, want %q", events[0]["_raw"], raw)
	}

	return events[0]
}

// postHEC posts body to path on srv and returns the status and the decoded
// answer.
func postHEC(t *testing.T, srv *Server, path, body string) (int, map[string]interface{}) {
	t.Helper()
	resp, err := http.Post(fmt.Sprintf("http://%s%s", srv.Addr(), path), "application/json", bytes.NewBufferString(body))
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()

	raw, _ := io.ReadAll(resp.Body)
	var answer map[string]interface{}
	if err := json.Unmarshal(raw, &answer); err != nil {
		t.Fatalf("answer %s is not JSON: %v", raw, err)
	}

	return resp.StatusCode, answer
}

// requireStored queries every index and checks that it holds one event for
// each of raws, in any order, and no other.
func requireStored(t *testing.T, srv *Server, raws ...string) []map[string]interface{} {
	t.Helper()
	events := queryEvents(t, srv.Addr(), `{"q":"source=*"}`)
	count := map[string]int{}
	for _, e := range events {
		raw, _ := e["_raw"].(string)
		count[raw]++
	}
	if len(events) != len(raws) {
		t.Fatalf("stored %v, want %q", count, raws)
	}
	for _, raw := range raws {
		if count[raw] != 1 {
			t.Fatalf("stored %v, want %q once each", count, raws)
		}
	}

	return events
}

func TestIntegration_HEC_Health_Returns200(t *testing.T) {
	t.Parallel()
	srv, cleanup := startHECTestServer(t)
	defer cleanup()

	resp, err := http.Get(fmt.Sprintf("http://%s/services/collector/health", srv.Addr()))
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want 200", resp.StatusCode)
	}
	var body map[string]interface{}
	if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if body["code"] != float64(17) {
		t.Fatalf("code = %#v, want 17", body["code"])
	}
}

func TestIntegration_HEC_AuthOffAcceptsMissingToken(t *testing.T) {
	t.Parallel()
	srv, cleanup := startHECTestServer(t)
	defer cleanup()

	resp, err := http.Post(
		fmt.Sprintf("http://%s/services/collector/event", srv.Addr()),
		"application/json",
		bytes.NewBufferString(`{"event":"hello"}`),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(resp.Body)
		t.Fatalf("status = %d, want 200, body=%s", resp.StatusCode, body)
	}
	requireSingleEvent(t, srv, "hello")
}

func TestIntegration_HEC_CanonicalIngestsWithSplunkToken(t *testing.T) {
	t.Parallel()
	srv, cleanup := startHECTestServer(t)
	defer cleanup()

	req, _ := http.NewRequest(http.MethodPost,
		fmt.Sprintf("http://%s/services/collector/event", srv.Addr()),
		bytes.NewBufferString(`{"event":"hello","index":"splunk-main","fields":{"code":200}}`),
	)
	req.Header.Set("Authorization", "Splunk token")
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(resp.Body)
		t.Fatalf("status = %d, want 200, body=%s", resp.StatusCode, body)
	}
	ev := requireSingleEvent(t, srv, "hello")
	if ev["code"] != float64(200) {
		t.Fatalf("code = %v, want 200", ev["code"])
	}
}

func TestIntegration_HEC_CompressedBodies_Decoded(t *testing.T) {
	t.Parallel()
	for _, encoding := range []string{"gzip", "zstd"} {
		t.Run(encoding, func(t *testing.T) {
			srv, cleanup := startHECTestServer(t)
			defer cleanup()

			body := []byte(`{"event":"hello compressed","index":"splunk-main"}`)
			req, _ := http.NewRequest(http.MethodPost,
				fmt.Sprintf("http://%s/services/collector/event", srv.Addr()),
				encodeTestBody(t, encoding, body),
			)
			req.Header.Set("Authorization", "Splunk token")
			req.Header.Set("Content-Type", "application/json")
			req.Header.Set("Content-Encoding", encoding)
			resp, err := http.DefaultClient.Do(req)
			if err != nil {
				t.Fatal(err)
			}
			defer resp.Body.Close()

			if resp.StatusCode != http.StatusOK {
				body, _ := io.ReadAll(resp.Body)
				t.Fatalf("status = %d, want 200, body=%s", resp.StatusCode, body)
			}
			requireSingleEvent(t, srv, "hello compressed")
		})
	}
}

func TestIntegration_HEC_AckMode_RoundTrip(t *testing.T) {
	t.Parallel()
	srv, cleanup := startHECTestServer(t)
	defer cleanup()

	postOneHECEventWithAck(t, srv, `{"event":"ack hello","index":"splunk-main"}`)
}

func postOneHECEventWithAck(t *testing.T, srv *Server, body string) map[string]interface{} {
	t.Helper()
	req, _ := http.NewRequest(http.MethodPost,
		fmt.Sprintf("http://%s/services/collector/event", srv.Addr()),
		strings.NewReader(body),
	)
	req.Header.Set("Authorization", "Splunk token")
	req.Header.Set("X-Splunk-Request-Channel", "channel-a")
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(resp.Body)
		t.Fatalf("status = %d, want 200, body=%s", resp.StatusCode, body)
	}
	var eventBody map[string]interface{}
	if err := json.NewDecoder(resp.Body).Decode(&eventBody); err != nil {
		t.Fatalf("decode event response: %v", err)
	}
	ackID, ok := eventBody["ackId"].(float64)
	if !ok || ackID == 0 {
		t.Fatalf("ackId = %#v, want positive number", eventBody["ackId"])
	}
	if got := storedRows(srv); got != 1 {
		t.Fatalf("stored rows when the ack is issued = %d, want 1", got)
	}

	ackReq, _ := http.NewRequest(http.MethodPost,
		fmt.Sprintf("http://%s/services/collector/ack", srv.Addr()),
		bytes.NewBufferString(fmt.Sprintf(`{"acks":[%d]}`, int(ackID))),
	)
	ackReq.Header.Set("Authorization", "Splunk token")
	ackReq.Header.Set("X-Splunk-Request-Channel", "channel-a")
	ackReq.Header.Set("Content-Type", "application/json")
	ackResp, err := http.DefaultClient.Do(ackReq)
	if err != nil {
		t.Fatal(err)
	}
	defer ackResp.Body.Close()
	if ackResp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(ackResp.Body)
		t.Fatalf("ack status = %d, want 200, body=%s", ackResp.StatusCode, body)
	}
	var ackBody struct {
		Acks map[string]bool `json:"acks"`
	}
	if err := json.NewDecoder(ackResp.Body).Decode(&ackBody); err != nil {
		t.Fatalf("decode ack response: %v", err)
	}
	if !ackBody.Acks[fmt.Sprint(int(ackID))] {
		t.Fatalf("ack %d = false, want true", int(ackID))
	}

	return eventBody
}

func TestIntegration_HEC_ConcatenatedObjects_AllStored(t *testing.T) {
	for _, path := range []string{"/services/collector", "/services/collector/event", "/services/collector/event/1.0"} {
		t.Run(path, func(t *testing.T) {
			srv, cleanup := startHECTestServer(t)
			defer cleanup()

			status, answer := postHEC(t, srv, path, `{"event":"a"}{"event":"b"}`)
			if status != http.StatusOK {
				t.Fatalf("status = %d, want 200, answer %v", status, answer)
			}
			if _, ok := answer["skipped_lines"]; ok {
				t.Fatalf("answer = %v, want no skipped_lines", answer)
			}
			requireStored(t, srv, "a", "b")
		})
	}
}

// An unfinished value on one line does not take the next valid line with it.
func TestIntegration_HEC_UnfinishedValue_NextLineStored(t *testing.T) {
	srv, cleanup := startHECTestServer(t)
	defer cleanup()

	status, answer := postHEC(t, srv, "/services/collector/event", "{\"event\":\"a\"}\n{\"event\":\n{\"event\":\"b\"}")
	if status != http.StatusOK || answer["skipped_lines"] != float64(1) {
		t.Fatalf("status = %d, answer = %v; want 200 and one skipped line", status, answer)
	}
	requireStored(t, srv, "a", "b")
}

func TestIntegration_HEC_RecoveryKeepsValidEvents(t *testing.T) {
	for _, tc := range []struct {
		name    string
		body    string
		skipped float64
		want    []string
	}{
		{"invalid prefix and stray brace", "{bad\n{\"event\":\"b\"}\n}\n", 2, []string{"b"}},
		{"null between objects", `{"event":"a"}null{"event":"b"}`, 1, []string{"a", "b"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv, cleanup := startHECTestServer(t)
			defer cleanup()

			status, answer := postHEC(t, srv, "/services/collector/event", tc.body)
			if status != http.StatusOK || answer["skipped_lines"] != tc.skipped {
				t.Errorf("status = %d, answer = %v, want 200 and %v skips", status, answer, tc.skipped)
			}
			requireStored(t, srv, tc.want...)
		})
	}
}

// A line that is not an object is one skipped line, not one per token.
func TestIntegration_HEC_RejectedLine_CountedOnce(t *testing.T) {
	srv, cleanup := startHECTestServer(t)
	defer cleanup()

	status, answer := postHEC(t, srv, "/services/collector/event", "42 42 bad\n{\"event\":\"b\"}")
	if status != http.StatusOK || answer["skipped_lines"] != float64(1) {
		t.Fatalf("status = %d, answer = %v; want 200 and one skipped line", status, answer)
	}
	requireStored(t, srv, "b")
}

const multilineHECEvent = `{"host":"web-01","event":{
  "details":
  {"event":"inside","host":"wrong"},
  "code": 200
}}`

func TestIntegration_HEC_AckAfterUnfinishedLines(t *testing.T) {
	ingestCfg := config.DefaultConfig().Ingest
	ingestCfg.MaxLineBytes = 1024
	srv, cleanup := startTestServerWithConfig(t, Config{Ingest: ingestCfg})
	defer cleanup()

	body := strings.Repeat("{\"event\":\n", 10) + multilineHECEvent
	answer := postOneHECEventWithAck(t, srv, body)
	if answer["skipped_lines"] != float64(10) {
		t.Errorf("answer = %v, want 10 skipped lines", answer)
	}
	ev := requireSingleEvent(t, srv, `{"details":{"event":"inside","host":"wrong"},"code":200}`)
	if ev["host"] != "web-01" {
		t.Fatalf("host = %v, want web-01", ev["host"])
	}
}

// An object spread over several lines is stored as the same event as the same
// object on one line, and the objects inside it are not events of their own.
func TestIntegration_HEC_MultilineObject_SameAsOneLine(t *testing.T) {
	oneLine := `{"host":"web-01","event":{"details":{"event":"inside","host":"wrong"},"code":200}}`

	srv, cleanup := startHECTestServer(t)
	defer cleanup()
	status, answer := postHEC(t, srv, "/services/collector/event", oneLine)
	if status != http.StatusOK || answer["skipped_lines"] != nil {
		t.Fatalf("one line: status = %d, answer = %v; want 200 and no skips", status, answer)
	}
	want := requireStored(t, srv, `{"details":{"event":"inside","host":"wrong"},"code":200}`)[0]

	srv2, cleanup2 := startHECTestServer(t)
	defer cleanup2()
	status, answer = postHEC(t, srv2, "/services/collector/event", multilineHECEvent)
	if status != http.StatusOK || answer["skipped_lines"] != nil {
		t.Fatalf("several lines: status = %d, answer = %v; want 200 and no skips", status, answer)
	}
	got := requireStored(t, srv2, `{"details":{"event":"inside","host":"wrong"},"code":200}`)[0]
	if got["host"] != "web-01" || got["host"] != want["host"] || got["_raw"] != want["_raw"] {
		t.Fatalf("several lines stored %v, want the fields of %v", got, want)
	}
}

// Two objects laid out like Splunk's batched example, each over several lines.
func TestIntegration_HEC_MultilineObjects_AllStored(t *testing.T) {
	srv, cleanup := startHECTestServer(t)
	defer cleanup()

	body := "{\n  \"event\": \"a\",\n  \"host\": \"h1\"\n}\n{\n  \"event\": \"b\",\n  \"host\": \"h2\"\n}\n"
	status, answer := postHEC(t, srv, "/services/collector/event", body)
	if status != http.StatusOK || answer["skipped_lines"] != nil {
		t.Fatalf("status = %d, answer = %v; want 200 and no skips", status, answer)
	}
	hosts := map[string]string{}
	for _, e := range requireStored(t, srv, "a", "b") {
		hosts[e["_raw"].(string)], _ = e["host"].(string)
	}
	if hosts["a"] != "h1" || hosts["b"] != "h2" {
		t.Fatalf("hosts = %v, want a on h1 and b on h2", hosts)
	}
}

// ingest.max_line_bytes limits one object on the event routes, however many
// lines it spans, and one line on /raw.
func TestIntegration_HEC_MaxLineBytes_PerObjectOnEventRoutes(t *testing.T) {
	ingestCfg := config.DefaultConfig().Ingest
	ingestCfg.MaxLineBytes = 1024
	srv, cleanup := startTestServerWithConfig(t, Config{Ingest: ingestCfg})
	defer cleanup()

	// Each object is under the limit and the body is far over it.
	var body bytes.Buffer
	for i := 0; i < 20; i++ {
		fmt.Fprintf(&body, "{\n  \"event\": \"event %02d %s\",\n  \"host\": \"h\"\n}\n", i, bytes.Repeat([]byte("x"), 100))
	}
	status, answer := postHEC(t, srv, "/services/collector/event", body.String())
	if status != http.StatusOK || answer["skipped_lines"] != nil {
		t.Fatalf("status = %d, answer = %v; want 200 and no skips", status, answer)
	}
	if events := queryEvents(t, srv.Addr(), `{"q":"source=*"}`); len(events) != 20 {
		t.Fatalf("stored %d events, want 20", len(events))
	}

	// One object over the limit ends the request.
	big := "{\n  \"event\": \"" + string(bytes.Repeat([]byte("y"), 2000)) + "\"\n}\n"
	if status, answer := postHEC(t, srv, "/services/collector/event", big); status != http.StatusInternalServerError {
		t.Fatalf("object over the limit: status = %d, answer = %v; want 500", status, answer)
	}
	if status, answer := postHEC(t, srv, "/services/collector/raw", string(bytes.Repeat([]byte("z"), 70_000))); status != http.StatusInternalServerError {
		t.Fatalf("raw line over the limit: status = %d, answer = %v; want 500", status, answer)
	}
}

func TestIntegration_HEC_TruncatedGzip_FailsWithoutAck(t *testing.T) {
	srv, cleanup := startHECTestServer(t)
	defer cleanup()

	payload := []byte("{\"event\":\"a\",\"index\":\"splunk-main\"}\n{\"event\":\"b\",\"index\":\"splunk-main\"}\n")
	compressed, err := io.ReadAll(encodeTestBody(t, "gzip", payload))
	if err != nil {
		t.Fatal(err)
	}
	truncated := compressed[:len(compressed)-15]

	req, _ := http.NewRequest(http.MethodPost,
		fmt.Sprintf("http://%s/services/collector/event", srv.Addr()),
		bytes.NewReader(truncated),
	)
	req.Header.Set("Authorization", "Splunk token")
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Content-Encoding", "gzip")
	req.Header.Set("X-Splunk-Request-Channel", "channel-truncated")

	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()

	body, _ := io.ReadAll(resp.Body)
	if resp.StatusCode >= 200 && resp.StatusCode < 300 {
		t.Fatalf("status = %d, want non-2xx; body=%s", resp.StatusCode, body)
	}
	if bytes.Contains(body, []byte("ackId")) {
		t.Fatalf("body = %s, want no ackId", body)
	}
	if got := storedRows(srv); got != 0 {
		t.Fatalf("stored rows = %d, want 0", got)
	}
}

func TestIntegration_HEC_HealthVersioned(t *testing.T) {
	srv, cleanup := startHECTestServer(t)
	defer cleanup()

	for _, path := range []string{"/services/collector/health", "/services/collector/health/1.0"} {
		resp, err := http.Get("http://" + srv.Addr() + path)
		if err != nil {
			t.Fatal(err)
		}
		var body map[string]any
		_ = json.NewDecoder(resp.Body).Decode(&body)
		resp.Body.Close()
		if resp.StatusCode != http.StatusOK || body["code"] != float64(17) {
			t.Fatalf("GET %s: status=%d body=%v, want 200 code 17", path, resp.StatusCode, body)
		}
	}
}

func TestIntegration_HEC_QueryChannelAndOneShotAck(t *testing.T) {
	srv, cleanup := startHECTestServer(t)
	defer cleanup()

	const ch = "FE0ECFAD-13D5-401B-847D-77833BD77131"
	status, evResp := postHEC(t, srv, "/services/collector/event?channel="+ch, `{"event":"via-url"}`)
	if status != http.StatusOK || evResp["ackId"] == nil {
		t.Fatalf("event via ?channel=: status=%d body=%v, want ackId", status, evResp)
	}
	ackID := int(evResp["ackId"].(float64))

	// First ACK poll via ?channel= returns true and consumes it.
	status, ackResp := postHEC(t, srv, "/services/collector/ack?channel="+ch, fmt.Sprintf(`{"acks":[%d,9999]}`, ackID))
	if status != http.StatusOK {
		t.Fatalf("first ack status = %d", status)
	}
	acks := ackResp["acks"].(map[string]any)
	if acks[fmt.Sprint(ackID)] != true || acks["9999"] != false {
		t.Fatalf("first acks = %v, want %d=true, 9999=false", acks, ackID)
	}

	// Second ACK poll must return false (consumed on first read).
	status, ackResp2 := postHEC(t, srv, "/services/collector/ack?channel="+ch, fmt.Sprintf(`{"acks":[%d]}`, ackID))
	if status != http.StatusOK {
		t.Fatalf("second ack status = %d", status)
	}
	if ackResp2["acks"].(map[string]any)[fmt.Sprint(ackID)] != false {
		t.Fatalf("second ack = %v, want false (one-shot)", ackResp2)
	}
}

func TestIntegration_HEC_RetentionReportsExpiredAndNegativeAck(t *testing.T) {
	cfg := Config{
		DataDir:   t.TempDir(),
		Retention: 7 * 24 * time.Hour,
		Ingest:    config.DefaultConfig().Ingest,
	}
	srv, cleanup := startTestServerWithConfig(t, cfg)
	defer cleanup()

	const ch = "FE0ECFAD-13D5-401B-847D-77833BD77131"
	req, _ := http.NewRequest(http.MethodPost, "http://"+srv.Addr()+"/services/collector/event",
		strings.NewReader(`{"event":"expired","time":946684800}`))
	req.Header.Set("X-Splunk-Request-Channel", ch)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	var body map[string]any
	_ = json.NewDecoder(resp.Body).Decode(&body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK || body["expired"] != float64(1) {
		t.Fatalf("expired HEC event: status=%d body=%v, want 200 with expired=1", resp.StatusCode, body)
	}
	ackID := int(body["ackId"].(float64))
	status, ackResp := postHEC(t, srv, "/services/collector/ack?channel="+ch, fmt.Sprintf(`{"acks":[%d]}`, ackID))
	if status != http.StatusOK || ackResp["acks"].(map[string]any)[fmt.Sprint(ackID)] != false {
		t.Fatalf("expired ACK = %d %v, want false", status, ackResp)
	}
	if got := storedRows(srv); got != 0 {
		t.Fatalf("stored rows = %d, want 0", got)
	}
}

func TestIntegration_HEC_MissingAndBlankEventsRejected(t *testing.T) {
	srv, cleanup := startHECTestServer(t)
	defer cleanup()

	status, body := postHEC(t, srv, "/services/collector/event", `{"source":"missing"}`)
	if status != http.StatusBadRequest || body["code"] != float64(12) {
		t.Fatalf("missing event: status=%d body=%v, want 400 code 12", status, body)
	}
	status, body = postHEC(t, srv, "/services/collector/event", `{"event":"","source":"empty"}`)
	if status != http.StatusBadRequest || body["code"] != float64(13) {
		t.Fatalf("blank event: status=%d body=%v, want 400 code 13", status, body)
	}
	// Mixed batch skips empty object and stores valid siblings.
	status, body = postHEC(t, srv, "/services/collector/event", `{"event":"ok"}{}{"event":"ok2"}`)
	if status != http.StatusOK || body["skipped_lines"] != float64(1) {
		t.Fatalf("mixed batch: status=%d body=%v, want 200 skipped_lines=1", status, body)
	}
	requireStored(t, srv, "ok", "ok2")
}

func TestIntegration_HEC_ExactInt64DuplicateKeysNestedFieldsAndTimestamps(t *testing.T) {
	srv, cleanup := startHECTestServer(t)
	defer cleanup()

	// QA 08: Exact 64-bit integers in event, fields, and _raw.
	intBody := `{"event":{"a":9007199254740993,"b":9223372036854775807,"c":-9223372036854775808},"fields":{"id":9007199254740993}}`
	status, body := postHEC(t, srv, "/services/collector/event", intBody)
	if status != http.StatusOK {
		t.Fatalf("int64 post: %d %v", status, body)
	}

	// QA 09: Duplicate keys and nested/dotted collisions.
	for _, b := range []string{
		`{"event":{"id":1,"id":2}}`,
		`{"event":{"a.b":"flat","a":{"b":1},"arr":[1,2],"kid":{"n":3}}}`,
	} {
		status, body = postHEC(t, srv, "/services/collector/event", b)
		if status != http.StatusOK {
			t.Fatalf("nested post: %d %v", status, body)
		}
	}

	// QA 10: Fractional seconds and integer s/ms/us/ns epochs.
	for _, tc := range []struct {
		raw  string
		want string
	}{
		{`1798416000.123`, "2026-12-28T00:00:00.123Z"},
		{`"1798416000.123456789"`, "2026-12-28T00:00:00.123456789Z"},
		{`1798416000123`, "2026-12-28T00:00:00.123Z"},
		{`1798416000123456`, "2026-12-28T00:00:00.123456Z"},
		{`1798416000123456789`, "2026-12-28T00:00:00.123456789Z"},
	} {
		payload := fmt.Sprintf(`{"event":"ts-%s","time":%s}`, strings.Trim(tc.raw, `"`), tc.raw)
		status, body = postHEC(t, srv, "/services/collector/event", payload)
		if status != http.StatusOK {
			t.Fatalf("time %s: %d %v", tc.raw, status, body)
		}
	}

	// Query back using NDJSON format with json.Number to preserve 64-bit precision.
	resp, err := http.Get("http://" + srv.Addr() + "/api/v1/query?q=source%3Dmain&lang=ppl&format=ndjson&no_cache=true")
	if err != nil {
		t.Fatal(err)
	}
	raw, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("query status %d: %s", resp.StatusCode, raw)
	}

	var rows []map[string]any
	for _, line := range bytes.Split(bytes.TrimSpace(raw), []byte("\n")) {
		dec := json.NewDecoder(bytes.NewReader(line))
		dec.UseNumber()
		var row map[string]any
		if err := dec.Decode(&row); err != nil {
			t.Fatalf("decode row %q: %v", line, err)
		}
		if _, isMeta := row["__meta"]; isMeta {
			continue
		}
		rows = append(rows, row)
	}
	if len(rows) != 8 {
		t.Fatalf("got %d rows, want 8", len(rows))
	}

	foundInt, foundDup, foundNested := false, false, false
	timesByRaw := map[string]string{}
	for _, r := range rows {
		rawStr, _ := r["_raw"].(string)
		switch {
		case strings.Contains(rawStr, "9007199254740993"):
			foundInt = true
			if r["a"] != json.Number("9007199254740993") ||
				r["b"] != json.Number("9223372036854775807") ||
				r["c"] != json.Number("-9223372036854775808") ||
				r["id"] != json.Number("9007199254740993") {
				t.Fatalf("int64 row corrupted: %+v", r)
			}
			if rawStr != `{"a":9007199254740993,"b":9223372036854775807,"c":-9223372036854775808}` {
				t.Fatalf("int64 _raw corrupted: %q", rawStr)
			}
		case rawStr == `{"id":1,"id":2}`:
			foundDup = true
			ids, ok := r["id"].([]any)
			if !ok || len(ids) != 2 || ids[0] != json.Number("1") || ids[1] != json.Number("2") {
				t.Fatalf("duplicate key row = %+v, want id=[1,2]", r)
			}
		case strings.Contains(rawStr, `"kid"`):
			foundNested = true
			ab, ok := r["a.b"].([]any)
			if !ok || len(ab) != 2 || ab[0] != "flat" || ab[1] != json.Number("1") {
				t.Fatalf("nested collision a.b = %+v, want [flat, 1]", r["a.b"])
			}
			if r["kid.n"] != json.Number("3") {
				t.Fatalf("kid.n = %+v, want 3", r["kid.n"])
			}
			arr, ok := r["arr"].([]any)
			if !ok || len(arr) != 2 {
				t.Fatalf("arr = %+v, want [1, 2]", r["arr"])
			}
		case strings.HasPrefix(rawStr, "ts-"):
			timesByRaw[rawStr], _ = r["_time"].(string)
		}
	}
	if !foundInt || !foundDup || !foundNested {
		t.Fatalf("missing expected rows: int=%v dup=%v nested=%v", foundInt, foundDup, foundNested)
	}
	for rawKey, wantTime := range map[string]string{
		"ts-1798416000.123":       "2026-12-28T00:00:00.123Z",
		"ts-1798416000.123456789": "2026-12-28T00:00:00.123456789Z",
		"ts-1798416000123":        "2026-12-28T00:00:00.123Z",
		"ts-1798416000123456":     "2026-12-28T00:00:00.123456Z",
		"ts-1798416000123456789":  "2026-12-28T00:00:00.123456789Z",
	} {
		if got := timesByRaw[rawKey]; got != wantTime {
			t.Errorf("%s: _time = %q, want %q", rawKey, got, wantTime)
		}
	}
}

func TestHEC_EventAndFieldsOverlapPreservesScalar(t *testing.T) {
	t.Parallel()
	srv, cleanup := startHECTestServer(t)
	defer cleanup()

	body := `{"event":{"env":"prod","only_event":1},"fields":{"env":"prod","only_fields":2}}` + "\n"
	status, resp := postHEC(t, srv, "/services/collector/event", body)
	if status != http.StatusOK {
		t.Fatalf("status = %d (%v), want 200", status, resp)
	}

	events := queryEvents(t, srv.Addr(), `{"q":"source=main"}`)
	if len(events) != 1 {
		t.Fatalf("events = %d, want 1", len(events))
	}
	if got, ok := events[0]["env"].(string); !ok || got != "prod" {
		t.Fatalf("env = %#v (%T), want scalar string \"prod\"", events[0]["env"], events[0]["env"])
	}
	if events[0]["only_fields"] != float64(2) {
		t.Fatalf("only_fields = %#v, want 2", events[0]["only_fields"])
	}
}
