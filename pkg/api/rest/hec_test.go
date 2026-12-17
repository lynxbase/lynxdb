package rest

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"testing"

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

	req, _ := http.NewRequest(http.MethodPost,
		fmt.Sprintf("http://%s/services/collector/event", srv.Addr()),
		bytes.NewBufferString(`{"event":"ack hello","index":"splunk-main"}`),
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
}

func TestIntegration_HEC_ConcatenatedObjects_AllStored(t *testing.T) {
	for _, path := range []string{"/services/collector", "/services/collector/event", "/services/collector/event/1.0"} {
		t.Run(path, func(t *testing.T) {
			srv, cleanup := startHECTestServer(t)
			defer cleanup()

			resp, err := http.Post(
				fmt.Sprintf("http://%s%s", srv.Addr(), path),
				"application/json",
				bytes.NewBufferString(`{"event":"a"}{"event":"b"}`),
			)
			if err != nil {
				t.Fatal(err)
			}
			defer resp.Body.Close()

			body, _ := io.ReadAll(resp.Body)
			if resp.StatusCode != http.StatusOK {
				t.Fatalf("status = %d, want 200, body=%s", resp.StatusCode, body)
			}
			if bytes.Contains(body, []byte("skipped_lines")) {
				t.Fatalf("body = %s, want no skipped_lines", body)
			}
			if events := queryEvents(t, srv.Addr(), `{"q":"source=*"}`); len(events) != 2 {
				t.Fatalf("events = %v, want two", events)
			}
		})
	}
}

// An unfinished value on one line does not take the next valid line with it.
func TestIntegration_HEC_UnfinishedValue_NextLineStored(t *testing.T) {
	srv, cleanup := startHECTestServer(t)
	defer cleanup()

	resp, err := http.Post(
		fmt.Sprintf("http://%s/services/collector/event", srv.Addr()),
		"application/json",
		bytes.NewBufferString("{\"event\":\"a\"}\n{\"event\":\n{\"event\":\"b\"}"),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()

	body, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != http.StatusOK || !bytes.Contains(body, []byte(`"skipped_lines":1`)) {
		t.Fatalf("status = %d, body = %s; want 200 and one skipped line", resp.StatusCode, body)
	}
	raws := map[interface{}]bool{}
	for _, e := range queryEvents(t, srv.Addr(), `{"q":"source=*"}`) {
		raws[e["_raw"]] = true
	}
	if len(raws) != 2 || !raws["a"] || !raws["b"] {
		t.Fatalf("stored = %v, want a and b", raws)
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
