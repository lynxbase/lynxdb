package splunkhec

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"

	"github.com/lynxbase/lynxdb/pkg/event"
)

type SubmitFunc func(context.Context, []*event.Event) error

type Config struct {
	Auth               AuthConfig
	MaxBatchSize       int
	MaxLineBytes       int
	AckStore           *AckStore
	AckFlush           func(context.Context) error
	RespondIngestError func(http.ResponseWriter, error)
}

type Handler struct {
	cfg    Config
	submit SubmitFunc
}

func NewHandler(cfg Config, submit SubmitFunc) *Handler {
	if cfg.MaxBatchSize <= 0 {
		cfg.MaxBatchSize = 1000
	}
	if cfg.MaxLineBytes <= 0 {
		cfg.MaxLineBytes = 1 << 20
	}
	return &Handler{cfg: cfg, submit: submit}
}

func (h *Handler) HandleEvent(w http.ResponseWriter, r *http.Request) {
	if err := h.cfg.Auth.Authorize(r); err != nil {
		respondAuthError(w, err)
		return
	}
	skipped, err := h.scanObjects(r, func(obj []byte) (*event.Event, bool) {
		var hec Event
		if err := json.Unmarshal(obj, &hec); err != nil {
			return nil, false
		}
		return hec.ToEvent(), true
	})
	if err != nil {
		h.respondIngestError(w, err)
		return
	}
	resp := map[string]interface{}{"text": "Success", "code": 0}
	if ackID, err := h.recordAckAfterFlush(r); err != nil {
		h.respondIngestError(w, err)
		return
	} else if ackID > 0 {
		resp["ackId"] = ackID
	}
	if skipped > 0 {
		resp["skipped_lines"] = skipped
	}
	writeJSON(w, http.StatusOK, resp)
}

func (h *Handler) HandleRaw(w http.ResponseWriter, r *http.Request) {
	if err := h.cfg.Auth.Authorize(r); err != nil {
		respondAuthError(w, err)
		return
	}
	source := r.URL.Query().Get("source")
	sourceType := r.URL.Query().Get("sourcetype")
	host := r.URL.Query().Get("host")
	index := r.URL.Query().Get("index")
	_, err := h.scan(r, func(line string) (*event.Event, bool) {
		return RawEvent(line, source, sourceType, host, index), true
	})
	if err != nil {
		h.respondIngestError(w, err)
		return
	}
	resp := map[string]interface{}{"text": "Success", "code": 0}
	if ackID, err := h.recordAckAfterFlush(r); err != nil {
		h.respondIngestError(w, err)
		return
	} else if ackID > 0 {
		resp["ackId"] = ackID
	}
	writeJSON(w, http.StatusOK, resp)
}

func (h *Handler) HandleHealth(w http.ResponseWriter, r *http.Request) {
	respond(w, http.StatusOK, "HEC is healthy", 17)
}

func (h *Handler) HandleAck(w http.ResponseWriter, r *http.Request) {
	if err := h.cfg.Auth.Authorize(r); err != nil {
		respondAuthError(w, err)
		return
	}
	var req struct {
		Acks []int `json:"acks"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		respond(w, http.StatusBadRequest, "Invalid ack request", 5)
		return
	}
	channel := r.Header.Get("X-Splunk-Request-Channel")
	writeJSON(w, http.StatusOK, map[string]interface{}{
		"acks": h.cfg.AckStore.Check(channel, req.Acks),
	})
}

func (h *Handler) recordAckAfterFlush(r *http.Request) (int, error) {
	channel := r.Header.Get("X-Splunk-Request-Channel")
	if channel == "" || h.cfg.AckStore == nil {
		return 0, nil
	}
	if h.cfg.AckFlush != nil {
		if err := h.cfg.AckFlush(r.Context()); err != nil {
			return 0, err
		}
	}
	return h.cfg.AckStore.Record(channel, true), nil
}

// batcher collects events and submits them in batches of MaxBatchSize.
type batcher struct {
	h     *Handler
	ctx   context.Context
	batch []*event.Event
}

func (b *batcher) add(ev *event.Event) error {
	b.batch = append(b.batch, ev)
	if len(b.batch) >= b.h.cfg.MaxBatchSize {
		return b.flush()
	}
	return nil
}

func (b *batcher) flush() error {
	if len(b.batch) == 0 {
		return nil
	}
	err := b.h.submit(b.ctx, b.batch)
	b.batch = b.batch[:0]
	return err
}

// scan reads the body line by line and turns each non-empty line into an
// event. It returns the number of lines build rejected.
func (h *Handler) scan(r *http.Request, build func(string) (*event.Event, bool)) (int, error) {
	scanner := bufio.NewScanner(r.Body)
	scanner.Buffer(make([]byte, 64*1024), h.cfg.MaxLineBytes)

	b := &batcher{h: h, ctx: r.Context(), batch: make([]*event.Event, 0, h.cfg.MaxBatchSize)}
	skipped := 0
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" {
			continue
		}
		ev, ok := build(line)
		if !ok || ev == nil {
			skipped++
			continue
		}
		if err := b.add(ev); err != nil {
			return skipped, err
		}
	}
	if err := scanner.Err(); err != nil {
		return skipped, err
	}
	return skipped, b.flush()
}

// scanObjects reads the body as a sequence of JSON objects, however they are
// separated: by nothing, by spaces or by newlines. HEC senders such as
// Docker's Splunk logging driver write a batch as back-to-back objects.
//
// It returns how many objects build rejected plus how many runs of text were
// not JSON. A JSON decoder cannot resume inside invalid text, so after one
// reading restarts at the next line. MaxLineBytes bounds one object.
func (h *Handler) scanObjects(r *http.Request, build func([]byte) (*event.Event, bool)) (int, error) {
	b := &batcher{h: h, ctx: r.Context(), batch: make([]*event.Event, 0, h.cfg.MaxBatchSize)}
	skipped := 0
	var src io.Reader = r.Body
	for {
		lr := &limitedReader{r: src, limit: int64(h.cfg.MaxLineBytes) + decoderSlack}
		dec := json.NewDecoder(lr)
		lr.dec = dec
		for {
			var raw json.RawMessage
			err := dec.Decode(&raw)
			if err == nil {
				if len(raw) > h.cfg.MaxLineBytes {
					return skipped, bufio.ErrTooLong
				}
				ev, ok := build(raw)
				if !ok || ev == nil {
					skipped++
					continue
				}
				if err := b.add(ev); err != nil {
					return skipped, err
				}
				continue
			}
			if errors.Is(err, io.EOF) {
				return skipped, b.flush()
			}
			if errors.Is(err, io.ErrUnexpectedEOF) {
				// The body ends inside an object.
				return skipped + 1, b.flush()
			}
			var syntaxErr *json.SyntaxError
			if !errors.As(err, &syntaxErr) {
				return skipped, err
			}
			skipped++
			br := bufio.NewReader(io.MultiReader(dec.Buffered(), lr.r))
			if err := discardLine(br); err != nil {
				if errors.Is(err, io.EOF) {
					return skipped, b.flush()
				}
				return skipped, err
			}
			src = br
			break
		}
	}
}

// decoderSlack is how far past MaxLineBytes a decoder may read ahead before
// the object it is reading is too big.
const decoderSlack = 64 * 1024

// limitedReader stops reading once the decoder holds more unread data than
// limit, so one huge object cannot exhaust memory.
type limitedReader struct {
	r     io.Reader
	dec   *json.Decoder
	limit int64
	read  int64
}

func (l *limitedReader) Read(p []byte) (int, error) {
	if l.dec != nil && l.read-l.dec.InputOffset() > l.limit {
		return 0, bufio.ErrTooLong
	}
	n, err := l.r.Read(p)
	l.read += int64(n)
	return n, err
}

func isSpace(c byte) bool {
	return strings.IndexByte(" \t\r\n", c) >= 0
}

// discardLine drops the line that holds the next non-space byte, up to and
// including its newline. Whitespace before it, such as the newline that ends
// the last good object, is not a line of its own.
func discardLine(br *bufio.Reader) error {
	for {
		c, err := br.ReadByte()
		if err != nil {
			return err
		}
		if !isSpace(c) {
			if err := br.UnreadByte(); err != nil {
				return err
			}

			break
		}
	}
	for {
		_, err := br.ReadSlice('\n')
		if !errors.Is(err, bufio.ErrBufferFull) {
			return err
		}
	}
}

func respondAuthError(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, ErrMissingToken):
		respond(w, http.StatusUnauthorized, "Token is required", 2)
	case errors.Is(err, ErrInvalidToken):
		respond(w, http.StatusUnauthorized, "Invalid token", 3)
	case errors.Is(err, ErrForbidden):
		respond(w, http.StatusForbidden, "Token may not send events", 1)
	default:
		respond(w, http.StatusUnauthorized, "Unauthorized", 2)
	}
}

func (h *Handler) respondIngestError(w http.ResponseWriter, err error) {
	if h.cfg.RespondIngestError != nil {
		h.cfg.RespondIngestError(w, err)
		return
	}
	respond(w, http.StatusServiceUnavailable, "Ingest failed", 9)
}

func respond(w http.ResponseWriter, status int, text string, code int) {
	writeJSON(w, status, map[string]interface{}{"text": text, "code": code})
}

func writeJSON(w http.ResponseWriter, status int, body interface{}) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(body)
}
