package splunkhec

import (
	"bufio"
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"runtime"
	"strconv"
	"strings"
	"testing"
	"testing/iotest"

	"github.com/lynxbase/lynxdb/pkg/event"
)

func TestHandler_EventRequiresSplunkToken(t *testing.T) {
	h := NewHandler(Config{Auth: AuthConfig{Check: acceptAll}}, func(context.Context, []*event.Event) error { return nil })
	rr := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/services/collector/event", strings.NewReader(`{"event":"hello"}`))

	h.HandleEvent(rr, req)

	if rr.Code != http.StatusUnauthorized {
		t.Fatalf("status = %d, want 401", rr.Code)
	}
}

func TestHandler_Raw_LinePerEvent_AllParsed(t *testing.T) {
	var submitted int
	h := NewHandler(Config{Auth: AuthConfig{Check: acceptAll}}, func(_ context.Context, events []*event.Event) error {
		submitted += len(events)
		return nil
	})
	rr := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/services/collector/raw?source=raw-src", strings.NewReader("one\ntwo\n"))
	req.Header.Set("Authorization", "Splunk token")

	h.HandleRaw(rr, req)

	if rr.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", rr.Code)
	}
	if submitted != 2 {
		t.Fatalf("submitted = %d, want 2", submitted)
	}
}

func TestHandler_EventSubmitError_UsesConfiguredResponder(t *testing.T) {
	submitErr := errors.New("backpressure")
	h := NewHandler(Config{
		Auth: AuthConfig{Check: acceptAll},
		RespondIngestError: func(w http.ResponseWriter, err error) {
			if !errors.Is(err, submitErr) {
				t.Fatalf("err = %v, want submitErr", err)
			}
			w.Header().Set("Retry-After", "5")
			respond(w, http.StatusServiceUnavailable, "custom", 9)
		},
	}, func(context.Context, []*event.Event) error {
		return submitErr
	})
	rr := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/services/collector/event", strings.NewReader(`{"event":"hello"}`))
	req.Header.Set("Authorization", "Splunk token")

	h.HandleEvent(rr, req)

	if rr.Code != http.StatusServiceUnavailable {
		t.Fatalf("status = %d, want 503", rr.Code)
	}
	if got := rr.Header().Get("Retry-After"); got != "5" {
		t.Fatalf("Retry-After = %q, want 5", got)
	}
}

func TestHandler_AckRoundTrip(t *testing.T) {
	store := NewAckStore(10)
	var flushed bool
	h := NewHandler(Config{
		Auth:     AuthConfig{Check: acceptAll},
		AckStore: store,
		AckFlush: func(context.Context) error {
			flushed = true
			return nil
		},
	}, func(context.Context, []*event.Event) error { return nil })
	eventRR := httptest.NewRecorder()
	eventReq := httptest.NewRequest(http.MethodPost, "/services/collector/event", strings.NewReader(`{"event":"hello"}`))
	eventReq.Header.Set("Authorization", "Splunk token")
	eventReq.Header.Set("X-Splunk-Request-Channel", "channel-a")

	h.HandleEvent(eventRR, eventReq)

	if eventRR.Code != http.StatusOK {
		t.Fatalf("event status = %d, want 200", eventRR.Code)
	}
	var eventBody map[string]interface{}
	if err := json.NewDecoder(eventRR.Body).Decode(&eventBody); err != nil {
		t.Fatalf("decode event response: %v", err)
	}
	ackID, ok := eventBody["ackId"].(float64)
	if !ok || ackID == 0 {
		t.Fatalf("ackId = %#v, want positive number", eventBody["ackId"])
	}
	if !flushed {
		t.Fatal("AckFlush was not called before ackId response")
	}

	ackRR := httptest.NewRecorder()
	ackReq := httptest.NewRequest(http.MethodPost, "/services/collector/ack", strings.NewReader(`{"acks":[1]}`))
	ackReq.Header.Set("Authorization", "Splunk token")
	ackReq.Header.Set("X-Splunk-Request-Channel", "channel-a")

	h.HandleAck(ackRR, ackReq)

	if ackRR.Code != http.StatusOK {
		t.Fatalf("ack status = %d, want 200", ackRR.Code)
	}
	var ackBody struct {
		Acks map[string]bool `json:"acks"`
	}
	if err := json.NewDecoder(ackRR.Body).Decode(&ackBody); err != nil {
		t.Fatalf("decode ack response: %v", err)
	}
	if !ackBody.Acks["1"] {
		t.Fatalf("acks[1] = false, want true")
	}
}

func TestHandler_AckDisabled_ReturnsFalseAcks(t *testing.T) {
	h := NewHandler(Config{Auth: AuthConfig{Check: acceptAll}}, func(context.Context, []*event.Event) error { return nil })
	rr := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/services/collector/ack", strings.NewReader(`{"acks":[1,2]}`))
	req.Header.Set("Authorization", "Splunk token")
	req.Header.Set("X-Splunk-Request-Channel", "channel-a")

	h.HandleAck(rr, req)

	if rr.Code != http.StatusOK {
		t.Fatalf("ack status = %d, want 200", rr.Code)
	}
	var body struct {
		Acks map[string]bool `json:"acks"`
	}
	if err := json.NewDecoder(rr.Body).Decode(&body); err != nil {
		t.Fatalf("decode ack response: %v", err)
	}
	if body.Acks["1"] || body.Acks["2"] {
		t.Fatalf("acks = %#v, want disabled acks false", body.Acks)
	}
}

func TestHandler_AckFlushError_UsesConfiguredResponder(t *testing.T) {
	flushErr := errors.New("flush failed")
	h := NewHandler(Config{
		Auth:     AuthConfig{Check: acceptAll},
		AckStore: NewAckStore(10),
		AckFlush: func(context.Context) error {
			return flushErr
		},
		RespondIngestError: func(w http.ResponseWriter, err error) {
			if !errors.Is(err, flushErr) {
				t.Fatalf("err = %v, want flushErr", err)
			}
			respond(w, http.StatusServiceUnavailable, "custom", 9)
		},
	}, func(context.Context, []*event.Event) error { return nil })
	rr := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/services/collector/event", strings.NewReader(`{"event":"hello"}`))
	req.Header.Set("Authorization", "Splunk token")
	req.Header.Set("X-Splunk-Request-Channel", "channel-a")

	h.HandleEvent(rr, req)

	if rr.Code != http.StatusServiceUnavailable {
		t.Fatalf("status = %d, want 503", rr.Code)
	}
	if acks := h.cfg.AckStore.Check("channel-a", []int{1}); acks[1] {
		t.Fatal("ack was recorded after flush failure")
	}
}

func TestHandler_Health_Returns200(t *testing.T) {
	h := NewHandler(Config{}, nil)
	rr := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/services/collector/health", nil)

	h.HandleHealth(rr, req)

	if rr.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", rr.Code)
	}
}

// Docker's Splunk logging driver sends the time as a string.
func TestHandler_Event_TimeAsString_Stored(t *testing.T) {
	var stored []*event.Event
	h := NewHandler(Config{Auth: AuthConfig{Check: acceptAll}}, func(_ context.Context, events []*event.Event) error {
		stored = append(stored, events...)
		return nil
	})
	rr := httptest.NewRecorder()
	body := `{"event":"as a string","time":"1700000000.250000"}` + "\n" +
		`{"event":"as a number","time":1700000000.25}` + "\n"
	req := httptest.NewRequest(http.MethodPost, "/services/collector/event", strings.NewReader(body))
	req.Header.Set("Authorization", "Splunk token")

	h.HandleEvent(rr, req)

	if rr.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", rr.Code)
	}
	var resp map[string]interface{}
	if err := json.Unmarshal(rr.Body.Bytes(), &resp); err != nil {
		t.Fatal(err)
	}
	if n, ok := resp["skipped_lines"]; ok {
		t.Fatalf("skipped_lines = %v, want none", n)
	}
	if len(stored) != 2 {
		t.Fatalf("stored %d events, want 2", len(stored))
	}
	for _, ev := range stored {
		if got := ev.Time.UnixNano(); got != 1700000000250000000 {
			t.Errorf("%q: UnixNano = %d, want 1700000000250000000", ev.Raw, got)
		}
	}
}

func TestHandler_Event_TimeNotANumber_Skipped(t *testing.T) {
	for _, tm := range []string{`"yesterday"`, `""`, `"NaN"`, `"Inf"`, `"null"`, `"0x10"`, `"1e400"`, `true`, `[1700000000]`} {
		var submitted, refused int
		h := NewHandler(Config{
			Auth:          AuthConfig{Check: acceptAll},
			RecordRefused: func(n int) { refused += n },
		}, func(_ context.Context, events []*event.Event) error {
			submitted += len(events)
			return nil
		})
		rr := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodPost, "/services/collector/event", strings.NewReader(`{"event":"hello","time":`+tm+`}`))
		req.Header.Set("Authorization", "Splunk token")

		h.HandleEvent(rr, req)

		var resp map[string]interface{}
		if err := json.Unmarshal(rr.Body.Bytes(), &resp); err != nil {
			t.Fatal(err)
		}
		if refused != 1 {
			t.Errorf("time %s: refused %d events, want 1", tm, refused)
		}
		if submitted != 0 || resp["skipped_lines"] != float64(1) {
			t.Errorf("time %s: submitted %d events, skipped_lines = %v; want 0 and 1", tm, submitted, resp["skipped_lines"])
		}
	}
}

// HEC senders such as Docker's Splunk logging driver write a batch as JSON
// objects one after another, with nothing or only spaces between them.
func TestHandler_Event_ConcatenatedObjects_AllStored(t *testing.T) {
	bodies := map[string]string{
		"nothing":  `{"event":"a"}{"event":"b"}{"event":"c"}`,
		"spaces":   `{"event":"a"} {"event":"b"}   {"event":"c"}`,
		"newlines": "{\"event\":\"a\"}\n{\"event\":\"b\"}\n\n{\"event\":\"c\"}\n",
		"mixed":    "{\"event\":\"a\"}{\"event\":\"b\"}\n{\"event\":\"c\"}",
	}
	for name, body := range bodies {
		t.Run(name, func(t *testing.T) {
			var stored []*event.Event
			h := NewHandler(Config{Auth: AuthConfig{Check: acceptAll}}, func(_ context.Context, events []*event.Event) error {
				stored = append(stored, events...)
				return nil
			})
			rr := httptest.NewRecorder()
			req := httptest.NewRequest(http.MethodPost, "/services/collector/event", strings.NewReader(body))
			req.Header.Set("Authorization", "Splunk token")

			h.HandleEvent(rr, req)

			if rr.Code != http.StatusOK {
				t.Fatalf("status = %d, want 200", rr.Code)
			}
			var resp map[string]interface{}
			if err := json.Unmarshal(rr.Body.Bytes(), &resp); err != nil {
				t.Fatal(err)
			}
			if n, ok := resp["skipped_lines"]; ok {
				t.Fatalf("skipped_lines = %v, want none", n)
			}
			if len(stored) != 3 {
				t.Fatalf("stored %d events, want 3", len(stored))
			}
		})
	}
}

// Text that is not JSON is counted, and reading resumes on the next line.
func TestHandler_Event_InvalidText_SkippedAndCounted(t *testing.T) {
	for name, tc := range map[string]struct {
		body    string
		stored  int
		skipped float64
	}{
		"bad line between good ones": {"{\"event\":\"a\"}\nnot json\n{\"event\":\"b\"}\n", 2, 1},
		"truncated last object":      {`{"event":"a"}{"event":"b"`, 1, 1},
		"not an object":              {"{\"event\":\"a\"}\n[1,2]\n{\"event\":\"b\"}", 2, 1},
		"top-level null":             {"{\"event\":\"a\"}\nnull\n{\"event\":\"b\"}", 2, 1},
		"two numbers and a word":     {"42 42 bad\n{\"event\":\"b\"}", 1, 1},
		"text after an object":       {"{\"event\":\"a\"} and then some\n{\"event\":\"b\"}", 2, 1},
		"unclosed string":            {"{\"event\":\"a\n{\"event\":\"b\"}", 1, 1},
		"invalid object between":     {"{\"event\":\"a\"}\n{\"event\": nope}\n{\"event\":\"b\"}", 2, 1},
	} {
		t.Run(name, func(t *testing.T) {
			stored := 0
			h := NewHandler(Config{Auth: AuthConfig{Check: acceptAll}}, func(_ context.Context, events []*event.Event) error {
				stored += len(events)
				return nil
			})
			rr := httptest.NewRecorder()
			req := httptest.NewRequest(http.MethodPost, "/services/collector/event", strings.NewReader(tc.body))
			req.Header.Set("Authorization", "Splunk token")

			h.HandleEvent(rr, req)

			var resp map[string]interface{}
			if err := json.Unmarshal(rr.Body.Bytes(), &resp); err != nil {
				t.Fatal(err)
			}
			if stored != tc.stored || resp["skipped_lines"] != tc.skipped {
				t.Errorf("stored %d, skipped_lines = %v; want %d and %v", stored, resp["skipped_lines"], tc.stored, tc.skipped)
			}
		})
	}
}

func TestHandler_Event_ObjectOverMaxLineBytes_Fails(t *testing.T) {
	var failed error
	h := NewHandler(Config{
		Auth:         AuthConfig{Check: acceptAll},
		MaxLineBytes: 100,
		RespondIngestError: func(w http.ResponseWriter, err error) {
			failed = err
			w.WriteHeader(http.StatusRequestEntityTooLarge)
		},
	}, func(context.Context, []*event.Event) error { return nil })
	rr := httptest.NewRecorder()
	body := `{"event":"ok"}{"event":"` + strings.Repeat("x", 1<<20) + `"}`
	req := httptest.NewRequest(http.MethodPost, "/services/collector/event", strings.NewReader(body))
	req.Header.Set("Authorization", "Splunk token")

	h.HandleEvent(rr, req)

	if rr.Code != http.StatusRequestEntityTooLarge || failed == nil {
		t.Fatalf("status = %d, err = %v; want 413 and an error", rr.Code, failed)
	}
}

func TestHandler_Event_TruncatedGzip_ErrorsWithoutAck(t *testing.T) {
	var gzBuf bytes.Buffer
	zw := gzip.NewWriter(&gzBuf)
	_, err := zw.Write([]byte("{\"event\":\"first\"}\n{\"event\":\"second\"}\n"))
	if err != nil {
		t.Fatal(err)
	}
	if err := zw.Close(); err != nil {
		t.Fatal(err)
	}
	truncated := gzBuf.Bytes()[:len(gzBuf.Bytes())-15]
	gzReader, err := gzip.NewReader(bytes.NewReader(truncated))
	if err != nil {
		t.Fatal(err)
	}
	defer gzReader.Close()

	store := NewAckStore(10)
	var stored int
	var flushed bool
	var ingestErr error
	h := NewHandler(Config{
		Auth:     AuthConfig{Check: acceptAll},
		AckStore: store,
		AckFlush: func(context.Context) error {
			flushed = true
			return nil
		},
		RespondIngestError: func(w http.ResponseWriter, err error) {
			ingestErr = err
			respond(w, http.StatusBadRequest, "bad gzip", 6)
		},
	}, func(_ context.Context, events []*event.Event) error {
		stored += len(events)
		return nil
	})

	rr := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/services/collector/event", gzReader)
	req.Header.Set("Authorization", "Splunk token")
	req.Header.Set("X-Splunk-Request-Channel", "chan-trunc")

	h.HandleEvent(rr, req)

	if rr.Code >= 200 && rr.Code < 300 {
		t.Fatalf("status = %d, want non-2xx; body = %s", rr.Code, rr.Body.String())
	}
	if ingestErr == nil {
		t.Fatal("expected ingest error for truncated gzip body")
	}
	if stored != 0 {
		t.Fatalf("stored = %d, want 0", stored)
	}
	if flushed {
		t.Fatal("AckFlush called on truncated gzip upload")
	}
	if bytes.Contains(rr.Body.Bytes(), []byte("ackId")) {
		t.Fatalf("response contained ackId: %s", rr.Body.String())
	}
	if acks := store.Check("chan-trunc", []int{1}); acks[1] {
		t.Fatal("ack was recorded for truncated gzip upload")
	}
}

type stackDepthReader struct {
	r        io.Reader
	minDepth int
	maxDepth int
}

func (s *stackDepthReader) Read(p []byte) (int, error) {
	var pcs [256]uintptr
	n := runtime.Callers(1, pcs[:])
	if s.minDepth == 0 || n < s.minDepth {
		s.minDepth = n
	}
	if n > s.maxDepth {
		s.maxDepth = n
	}
	return s.r.Read(p)
}

func TestHandler_Event_ManyMalformedLines_BoundedStackAndCrossBuffer(t *testing.T) {
	var sb strings.Builder
	const badLines = 100
	for i := 0; i < badLines; i++ {
		if i == 50 {
			// Exceed bufio.Reader's default 4096-byte buffer in a single bad line.
			sb.WriteString("not-json-")
			sb.WriteString(strings.Repeat("x", 5000))
			sb.WriteByte('\n')
			continue
		}
		sb.WriteString("not valid json line ")
		sb.WriteString(strings.Repeat("a", 80))
		sb.WriteByte('\n')
	}
	sb.WriteString(`{"event":"after-many-bad-lines"}` + "\n")

	sr := &stackDepthReader{r: strings.NewReader(sb.String())}
	var stored []*event.Event
	h := NewHandler(Config{Auth: AuthConfig{Check: acceptAll}}, func(_ context.Context, events []*event.Event) error {
		stored = append(stored, events...)
		return nil
	})

	rr := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/services/collector/event", sr)
	req.Header.Set("Authorization", "Splunk token")

	h.HandleEvent(rr, req)

	if rr.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200; body = %s", rr.Code, rr.Body.String())
	}
	var resp map[string]interface{}
	if err := json.Unmarshal(rr.Body.Bytes(), &resp); err != nil {
		t.Fatal(err)
	}
	if len(stored) != 1 || stored[0].Raw != "after-many-bad-lines" {
		t.Fatalf("stored = %v, want single valid event", stored)
	}
	if resp["skipped_lines"] != float64(badLines) {
		t.Fatalf("skipped_lines = %v, want %d", resp["skipped_lines"], badLines)
	}
	// Stack depth should stay flat rather than growing by 2 frames per bad line.
	if sr.maxDepth-sr.minDepth > 10 {
		t.Fatalf("body reader stack depth grew from %d to %d across %d bad lines", sr.minDepth, sr.maxDepth, badLines)
	}
}

// postEvents sends body to HandleEvent and returns the events stored, the
// skipped_lines the answer carried and the status.
func postEvents(t testing.TB, cfg Config, body string) ([]*event.Event, float64, int) {
	t.Helper()
	var stored []*event.Event
	cfg.Auth = AuthConfig{Check: acceptAll}
	h := NewHandler(cfg, func(_ context.Context, events []*event.Event) error {
		stored = append(stored, events...)
		return nil
	})
	rr := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/services/collector/event", strings.NewReader(body))
	req.Header.Set("Authorization", "Splunk token")
	h.HandleEvent(rr, req)
	var resp map[string]interface{}
	if err := json.Unmarshal(rr.Body.Bytes(), &resp); err != nil {
		t.Fatal(err)
	}
	skipped, _ := resp["skipped_lines"].(float64)

	return stored, skipped, rr.Code
}

// An unfinished value ends with its line: the next line is read on its own,
// at the end of the body as well as before another line.
func TestHandler_Event_UnfinishedValue_NextLineRead(t *testing.T) {
	for name, body := range map[string]string{
		"at the end of the body": "{\"event\":\"a\"}\n{\"event\":\n{\"event\":\"b\"}",
		"before another line":    "{\"event\":\"a\"}\n{\"event\":\n{\"event\":\"b\"}\n",
		"with an array":          "{\"event\":\"a\"}\n[\n{\"event\":\"b\"}\n",
	} {
		t.Run(name, func(t *testing.T) {
			stored, skipped, status := postEvents(t, Config{}, body)
			if status != http.StatusOK || skipped != 1 || len(stored) != 2 ||
				stored[0].Raw != "a" || stored[1].Raw != "b" {
				t.Fatalf("status = %d, skipped = %v, stored = %v; want 200, 1 and a, b", status, skipped, stored)
			}
		})
	}
}

// Separators on one line are outside the object budget as well.
func TestHandler_Event_LargeSameLineSeparator_OutsideObjectBudget(t *testing.T) {
	for name, sep := range map[string]string{"spaces": " ", "tabs": "\t"} {
		t.Run(name, func(t *testing.T) {
			body := `{"event":"a"}` + strings.Repeat(sep, 300_000) + `{"event":"b"}` + strings.Repeat(sep, 140_000) + `{"event":"c"}`
			stored, skipped, status := postEvents(t, Config{MaxLineBytes: 1024}, body)
			if status != http.StatusOK || skipped != 0 || len(stored) != 3 {
				t.Fatalf("status = %d, skipped = %v, stored = %d; want 200, 0 and 3", status, skipped, len(stored))
			}
		})
	}
}

// unfinishedValues is n lines that each open a value and never close it, then
// a bad line and a valid event.
func unfinishedValues(n int) string {
	return strings.Repeat("["+strings.Repeat(" ", 62)+"\n", n) + "bad\n{\"event\":\"b\"}\n"
}

func BenchmarkHandler_Event_UnfinishedValues(b *testing.B) {
	for _, n := range []int{400, 800, 1600, 3200} {
		body := unfinishedValues(n)
		b.Run(strconv.Itoa(n), func(b *testing.B) {
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				stored, skipped, status := postEvents(b, Config{}, body)
				if status != http.StatusOK || skipped != float64(n+1) || len(stored) != 1 || stored[0].Raw != "b" {
					b.Fatalf("status = %d, skipped = %v, stored = %v; want 200, %d and b", status, skipped, stored, n+1)
				}
			}
		})
	}
}

// Recovery reads each byte of the body once: four times the lines allocate
// about four times as much, not sixteen times.
func TestHandler_Event_UnfinishedValues_ScaleLinearly(t *testing.T) {
	alloc := func(n int) uint64 {
		body := unfinishedValues(n)
		var before, after runtime.MemStats
		runtime.ReadMemStats(&before)
		stored, skipped, status := postEvents(t, Config{}, body)
		runtime.ReadMemStats(&after)
		if status != http.StatusOK || skipped != float64(n+1) || len(stored) != 1 || stored[0].Raw != "b" {
			t.Fatalf("n = %d: status = %d, skipped = %v, stored = %v; want 200, %d and b", n, status, skipped, stored, n+1)
		}

		return after.TotalAlloc - before.TotalAlloc
	}
	small, large := alloc(400), alloc(1600)
	if large > 8*small+1<<20 {
		t.Fatalf("1600 lines allocated %d bytes, 400 lines %d: more than linear growth", large, small)
	}
}

func TestHandler_Event_LargeWhitespaceSeparator_OutsideObjectBudget(t *testing.T) {
	var stored []*event.Event
	h := NewHandler(Config{
		Auth:         AuthConfig{Check: acceptAll},
		MaxLineBytes: 1024,
	}, func(_ context.Context, events []*event.Event) error {
		stored = append(stored, events...)
		return nil
	})

	body := `{"event":"a"}` + strings.Repeat("\n", 140_000) + `{"event":"b"}`
	rr := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/services/collector/event", strings.NewReader(body))
	req.Header.Set("Authorization", "Splunk token")

	h.HandleEvent(rr, req)

	if rr.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200; body = %s", rr.Code, rr.Body.String())
	}
	if len(stored) != 2 {
		t.Fatalf("stored = %d, want 2", len(stored))
	}

	// Overall request body limit (http.MaxBytesReader) must still apply to separators.
	var bodyLimitErr error
	var storedLimited int
	hLimited := NewHandler(Config{
		Auth:         AuthConfig{Check: acceptAll},
		MaxLineBytes: 1024,
		RespondIngestError: func(w http.ResponseWriter, err error) {
			bodyLimitErr = err
			w.WriteHeader(http.StatusRequestEntityTooLarge)
		},
	}, func(_ context.Context, events []*event.Event) error {
		storedLimited += len(events)
		return nil
	})
	rr2 := httptest.NewRecorder()
	req2 := httptest.NewRequest(http.MethodPost, "/services/collector/event", strings.NewReader(body))
	req2.Body = http.MaxBytesReader(rr2, req2.Body, 100_000)
	req2.Header.Set("Authorization", "Splunk token")

	hLimited.HandleEvent(rr2, req2)

	if rr2.Code != http.StatusRequestEntityTooLarge || bodyLimitErr == nil {
		t.Fatalf("status = %d, err = %v; want 413 and body limit error", rr2.Code, bodyLimitErr)
	}
	if storedLimited != 0 {
		t.Fatalf("storedLimited = %d, want 0", storedLimited)
	}
}

// storedSummary renders the events a body produced as "host|raw" lines.
func storedSummary(events []*event.Event) []string {
	out := make([]string, 0, len(events))
	for _, ev := range events {
		out = append(out, ev.Host+"|"+ev.Raw)
	}

	return out
}

// An object that runs over several lines is one event, and the objects inside
// it are not events of their own.
func TestHandler_Event_MultilineObject_SameAsOneLine(t *testing.T) {
	oneLine := `{"host":"web-01","event":{"details":{"event":"inside","host":"wrong"},"code":200}}`
	multiline := "{\"host\":\"web-01\",\"event\":{\n  \"details\":\n  {\"event\":\"inside\",\"host\":\"wrong\"},\n  \"code\": 200\n}}"
	want, skipped, status := postEvents(t, Config{}, oneLine)
	if status != http.StatusOK || skipped != 0 || len(want) != 1 || want[0].Host != "web-01" {
		t.Fatalf("one line: status = %d, skipped = %v, stored = %v; want 200, 0 and one event for web-01", status, skipped, storedSummary(want))
	}
	got, skipped, status := postEvents(t, Config{}, multiline)
	if status != http.StatusOK || skipped != 0 {
		t.Fatalf("several lines: status = %d, skipped = %v; want 200 and 0", status, skipped)
	}
	if g, w := storedSummary(got), storedSummary(want); len(g) != 1 || g[0] != w[0] {
		t.Fatalf("several lines stored %q, want %q", g, w)
	}
}

// Splunk's batched example puts several objects one after another, each
// spread over several lines.
func TestHandler_Event_MultilineObjects_AllStored(t *testing.T) {
	bodies := map[string]string{
		"back to back": "{\n  \"event\": \"a\",\n  \"host\": \"h1\"\n}{\n  \"event\": {\"message\": \"b\"},\n  \"host\": \"h2\"\n}",
		"blank lines":  "{\n  \"event\": \"a\",\n  \"host\": \"h1\"\n}\n\n{\n  \"event\": {\"message\": \"b\"},\n  \"host\": \"h2\"\n}\n",
		"crlf":         "{\r\n  \"event\": \"a\",\r\n  \"host\": \"h1\"\r\n}\r\n{\r\n  \"event\": {\"message\": \"b\"},\r\n  \"host\": \"h2\"\r\n}\r\n",
	}
	for name, body := range bodies {
		t.Run(name, func(t *testing.T) {
			stored, skipped, status := postEvents(t, Config{}, body)
			got := storedSummary(stored)
			if status != http.StatusOK || skipped != 0 || len(got) != 2 || got[0] != `h1|a` || got[1] != `h2|{"message":"b"}` {
				t.Fatalf("status = %d, skipped = %v, stored = %q; want 200, 0 and h1|a, h2|{\"message\":\"b\"}", status, skipped, got)
			}
		})
	}
}

// Braces and quotes inside strings do not end an object.
func TestHandler_Event_BracesInStrings_StayInsideTheObject(t *testing.T) {
	body := "{\"event\":\"} { \\\" }\",\n \"host\":\"h1\"}\n{\"event\":\"b\"}"
	stored, skipped, status := postEvents(t, Config{}, body)
	got := storedSummary(stored)
	if status != http.StatusOK || skipped != 0 || len(got) != 2 || got[0] != "h1|} { \" }" || got[1] != "|b" {
		t.Fatalf("status = %d, skipped = %v, stored = %q; want 200, 0 and two events", status, skipped, got)
	}
}

// The line-per-event handler also read an event behind characters that
// strings.TrimSpace removes, such as a non-breaking space or a form feed.
func TestHandler_Event_LeadingUnicodeSpace_Tolerated(t *testing.T) {
	for name, lead := range map[string]string{
		"non-breaking space": " ",
		"form feed":          "\f",
		"vertical tab":       "\v",
		"next line":          "\u0085",
		"ideographic space":  "　",
	} {
		t.Run(name, func(t *testing.T) {
			stored, skipped, status := postEvents(t, Config{}, lead+`{"event":"a"}`+lead+"\n"+lead+`{"event":"b"}`)
			got := storedSummary(stored)
			if status != http.StatusOK || skipped != 0 || len(got) != 2 || got[0] != "|a" || got[1] != "|b" {
				t.Fatalf("status = %d, skipped = %v, stored = %q; want 200, 0 and a, b", status, skipped, got)
			}
		})
	}
}

// An object that is still open after MaxLineBytes fails the request, as a line
// that long always did.
func TestHandler_Event_OpenObjectOverMaxLineBytes_Fails(t *testing.T) {
	var failed error
	h := NewHandler(Config{
		Auth:         AuthConfig{Check: acceptAll},
		MaxLineBytes: 100,
		RespondIngestError: func(w http.ResponseWriter, err error) {
			failed = err
			w.WriteHeader(http.StatusRequestEntityTooLarge)
		},
	}, func(context.Context, []*event.Event) error { return nil })
	rr := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/services/collector/event", strings.NewReader("{\"event\":\n"+strings.Repeat("{\"event\":\"b\"}\n", 50)))
	req.Header.Set("Authorization", "Splunk token")

	h.HandleEvent(rr, req)

	if rr.Code != http.StatusRequestEntityTooLarge || !errors.Is(failed, bufio.ErrTooLong) {
		t.Fatalf("status = %d, err = %v; want 413 and bufio.ErrTooLong", rr.Code, failed)
	}
}

// An object of exactly MaxLineBytes is read; one byte more is not.
func TestHandler_Event_ObjectAtMaxLineBytes(t *testing.T) {
	const max = 64
	pad := func(n int) string { return `{"event":"` + strings.Repeat("x", n-len(`{"event":""}`)) + `"}` }
	stored, skipped, status := postEvents(t, Config{MaxLineBytes: max}, pad(max)+"\n"+pad(max))
	if status != http.StatusOK || skipped != 0 || len(stored) != 2 {
		t.Fatalf("status = %d, skipped = %v, stored = %d; want 200, 0 and 2", status, skipped, len(stored))
	}
	if _, _, status := postEvents(t, Config{MaxLineBytes: max, RespondIngestError: func(w http.ResponseWriter, err error) { respond(w, http.StatusRequestEntityTooLarge, "too large", 9) }}, pad(max+1)); status != http.StatusRequestEntityTooLarge {
		t.Fatalf("status = %d for an object of %d bytes, want 413", status, max+1)
	}
}

// openLines is n lines that each open an object and never close it, then a
// valid event.
func openLines(n int) string {
	return strings.Repeat("{\"event\":\n", n) + "{\"event\":\"b\"}\n"
}

// Lines that open an object and never close it are skipped one by one, and the
// body is looked at a bounded number of times however many there are.
func TestObjectScanner_OpenObjects_BoundedRereads(t *testing.T) {
	for _, n := range []int{1000, 10_000, 50_000} {
		body := openLines(n)
		sc := newObjectScanner(strings.NewReader(body), 1<<20)
		stored, skipped := 0, 0

		for {
			more, err := sc.skipSpace()
			if err != nil {
				t.Fatal(err)
			}
			if !more {
				break
			}
			if sc.buf[sc.s] != '{' {
				if err := sc.skipRejected(); err != nil {
					t.Fatal(err)
				}
				skipped++
				continue
			}
			obj, err := sc.object()
			if err != nil {
				t.Fatal(err)
			}
			if obj == nil {
				skipped++
				continue
			}
			stored++
		}
		if stored != 1 || skipped != n {
			t.Fatalf("n = %d: stored = %d, skipped = %d; want 1 and %d", n, stored, skipped, n)
		}
		if limit := 3*len(body) + 3*(1<<20); sc.scanned > limit {
			t.Fatalf("n = %d: looked at %d bytes of a %d byte body, want at most %d", n, sc.scanned, len(body), limit)
		}
	}
}

func TestHandler_Event_OpenLines_AllSkippedLastStored(t *testing.T) {
	stored, skipped, status := postEvents(t, Config{}, openLines(20_000))
	if status != http.StatusOK || skipped != 20_000 || len(stored) != 1 || stored[0].Raw != "b" {
		t.Fatalf("status = %d, skipped = %v, stored = %v; want 200, 20000 and b", status, skipped, storedSummary(stored))
	}
}

func TestHandler_Event_RecoveryPreservesQuotedBraces(t *testing.T) {
	const multi = `{"event":{
		"message":"} \" { \\",
		"details":{"event":"inner"}
	},"host":"outer"}`
	for name, tail := range map[string]string{
		"clean EOF":         "",
		"unfinished string": "\n{\"event\":\"unfinished }",
		"broken string":     "\n{\"event\":\"unfinished {\n",
	} {
		t.Run(name, func(t *testing.T) {
			const n = 512
			body := strings.Repeat("{\"event\":\n", n) + multi + tail
			want := n
			if tail != "" {
				want++
			}
			got, skipped, status := postEvents(t, Config{}, body)
			if status != http.StatusOK || skipped != float64(want) || len(got) != 1 ||
				got[0].Host != "outer" || got[0].Raw != `{"details":{"event":"inner"},"message":"} \" { \\"}` {
				t.Fatalf("status %d, skipped %v, stored %q", status, skipped, storedSummary(got))
			}
		})
	}
}

func TestHandler_Event_NullAcrossBufferBoundary(t *testing.T) {
	const first = `{"event":"a"}`
	body := strings.Repeat(" ", 65536-len(first)-2) + first + "null\t" + `{"event":"b"}`
	got, skipped, status := postEvents(t, Config{}, body)
	if status != http.StatusOK || skipped != 1 || len(got) != 2 || got[0].Raw != "a" || got[1].Raw != "b" {
		t.Fatalf("status %d, skipped %v, stored %q", status, skipped, storedSummary(got))
	}
}

func TestHandler_Event_RecoveryAtBufferEnd(t *testing.T) {
	const prefix = "  {\"event\":\n"
	const last = `{"event":"{{"}`
	for _, size := range []int{65535, 65536, 65537} {
		body := prefix + strings.Repeat(" ", size-len(prefix)-len(last)) + last
		got, skipped, status := postEvents(t, Config{}, body)
		if status != http.StatusOK || skipped != 1 || len(got) != 1 || got[0].Raw != "{{" {
			t.Fatalf("%d bytes: status %d, skipped %v, stored %q", size, status, skipped, storedSummary(got))
		}
	}
}

func TestHandler_Event_StrayBackslashAfterUnfinishedObjects(t *testing.T) {
	const n = 400
	body := strings.Repeat("{\"event\":\n", n) + `{"event":"{{"}` + "\n" + `\""`
	got, skipped, status := postEvents(t, Config{}, body)
	if status != http.StatusOK || skipped != n+1 || len(got) != 1 || got[0].Raw != "{{" {
		t.Fatalf("status %d, skipped %v, stored %q", status, skipped, storedSummary(got))
	}
}

// oneEventPerLine is n lines of about 250 bytes, the shape most HEC senders
// produce.
func oneEventPerLine(n int) string {
	var sb strings.Builder
	for i := 0; i < n; i++ {
		sb.WriteString(`{"time":1700000000.25,"host":"web-01","source":"app","sourcetype":"json","index":"main","fields":{"k":"v"},"event":"line `)
		sb.WriteString(strconv.Itoa(i))
		sb.WriteString(` `)
		sb.WriteString(strings.Repeat("x", 100))
		sb.WriteString("\"}\n")
	}

	return sb.String()
}

func BenchmarkHandler_Event_OneEventPerLine(b *testing.B) {
	const lines = 1000
	body := oneEventPerLine(lines)
	b.SetBytes(int64(len(body)))
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		stored, skipped, status := postEvents(b, Config{}, body)
		if status != http.StatusOK || skipped != 0 || len(stored) != lines {
			b.Fatalf("status = %d, skipped = %v, stored = %d; want 200, 0 and %d", status, skipped, len(stored), lines)
		}
	}
}

func BenchmarkHandler_Event_MultilineObjects(b *testing.B) {
	const objects = 1000
	body := strings.ReplaceAll(strings.ReplaceAll(oneEventPerLine(objects), `,"`, ",\n  \""), `{"time"`, "{\n  \"time\"")
	b.SetBytes(int64(len(body)))
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		stored, skipped, status := postEvents(b, Config{}, body)
		if status != http.StatusOK || skipped != 0 || len(stored) != objects {
			b.Fatalf("status = %d, skipped = %v, stored = %d; want 200, 0 and %d", status, skipped, len(stored), objects)
		}
	}
}

// RecordRefused counts the lines that were rejected and the events of a batch
// that was never submitted because the body failed.
func TestHandler_Event_RecordRefused_CountsRejectedAndUnsubmitted(t *testing.T) {
	bodyErr := errors.New("connection reset")
	for name, tc := range map[string]struct {
		body    io.Reader
		refused int
	}{
		"rejected lines only":     {strings.NewReader("{\"event\":\"a\"}\n42 42 bad\n{\"event\":\n{\"event\":\"b\"}\n"), 2},
		"nothing rejected":        {strings.NewReader("{\"event\":\"a\"}\n{\"event\":\"b\"}\n"), 0},
		"body fails part way":     {io.MultiReader(strings.NewReader("{\"event\":\"a\"}\nbad\n"), iotest.ErrReader(bodyErr)), 2},
		"body fails in an object": {io.MultiReader(strings.NewReader("{\"event\":\"a\"}\n{\"event\":"), iotest.ErrReader(bodyErr)), 1},
	} {
		t.Run(name, func(t *testing.T) {
			refused := 0
			h := NewHandler(Config{
				Auth:               AuthConfig{Check: acceptAll},
				RecordRefused:      func(n int) { refused += n },
				RespondIngestError: func(w http.ResponseWriter, err error) { w.WriteHeader(http.StatusBadRequest) },
			}, func(context.Context, []*event.Event) error { return nil })
			rr := httptest.NewRecorder()
			req := httptest.NewRequest(http.MethodPost, "/services/collector/event", tc.body)
			req.Header.Set("Authorization", "Splunk token")

			h.HandleEvent(rr, req)

			if refused != tc.refused {
				t.Fatalf("refused %d events, want %d (status %d)", refused, tc.refused, rr.Code)
			}
		})
	}
}
