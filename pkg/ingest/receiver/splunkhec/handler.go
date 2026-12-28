package splunkhec

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/lynxbase/lynxdb/pkg/auth"
	"github.com/lynxbase/lynxdb/pkg/event"
)

type SubmitFunc func(context.Context, []*event.Event) error

// SubmitResult reports per-batch ingest outcomes from the storage layer.
type SubmitResult struct {
	Accepted int64
	Expired  int64
}

type Config struct {
	Auth               AuthConfig
	MaxBatchSize       int
	MaxLineBytes       int
	AckStore           *AckStore
	AckFlush           func(context.Context) error
	RespondIngestError func(http.ResponseWriter, error)
	// RecordRefused counts events discarded before submission.
	RecordRefused func(count int)
	// SubmitWithStats, when set, is called instead of SubmitFunc and reports
	// accepted and expired counts so HEC responses and ACKs reflect retention.
	SubmitWithStats func(context.Context, []*event.Event) (SubmitResult, error)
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
	r, err := h.cfg.Auth.AuthorizeRequest(r)
	if err != nil {
		respondAuthError(w, err)
		return
	}
	if h.cfg.Auth.AuthorizeIndex != nil && !h.cfg.Auth.AuthorizeIndex(r.Context(), "main") {
		respondAuthError(w, ErrForbiddenIndex)
		return
	}
	skipped, stats, err := h.scanObjects(r)
	if err != nil {
		switch {
		case errors.Is(err, ErrForbiddenIndex):
			respondAuthError(w, err)
		case errors.Is(err, errMissingEvent):
			respond(w, http.StatusBadRequest, "Event field is required", 12)
		case errors.Is(err, errBlankEvent):
			respond(w, http.StatusBadRequest, "Event field cannot be blank", 13)
		default:
			h.respondIngestError(w, err)
		}
		return
	}
	resp := map[string]interface{}{"text": "Success", "code": 0}
	if ackID, err := h.recordAckAfterFlush(r, stats); err != nil {
		h.respondIngestError(w, err)
		return
	} else if ackID > 0 {
		resp["ackId"] = ackID
	}
	if skipped > 0 {
		resp["skipped_lines"] = skipped
	}
	if stats.Expired > 0 {
		resp["expired"] = stats.Expired
	}
	writeJSON(w, http.StatusOK, resp)
}

func (h *Handler) HandleRaw(w http.ResponseWriter, r *http.Request) {
	r, err := h.cfg.Auth.AuthorizeRequest(r)
	if err != nil {
		respondAuthError(w, err)
		return
	}
	if h.cfg.Auth.AuthorizeIndex != nil && !h.cfg.Auth.AuthorizeIndex(r.Context(), "main") {
		respondAuthError(w, ErrForbiddenIndex)
		return
	}
	source := r.URL.Query().Get("source")
	sourceType := r.URL.Query().Get("sourcetype")
	host := r.URL.Query().Get("host")
	index := r.URL.Query().Get("index")
	if auth.IsSystemIndex(index) {
		respondAuthError(w, ErrForbiddenIndex)
		return
	}
	_, stats, err := h.scan(r, func(line string) (*event.Event, bool) {
		return RawEvent(line, source, sourceType, host, index), true
	})
	if err != nil {
		if errors.Is(err, ErrForbiddenIndex) {
			respondAuthError(w, err)
			return
		}
		h.respondIngestError(w, err)
		return
	}
	resp := map[string]interface{}{"text": "Success", "code": 0}
	if ackID, err := h.recordAckAfterFlush(r, stats); err != nil {
		h.respondIngestError(w, err)
		return
	} else if ackID > 0 {
		resp["ackId"] = ackID
	}
	if stats.Expired > 0 {
		resp["expired"] = stats.Expired
	}
	writeJSON(w, http.StatusOK, resp)
}

func (h *Handler) HandleHealth(w http.ResponseWriter, r *http.Request) {
	respond(w, http.StatusOK, "HEC is healthy", 17)
}

func (h *Handler) HandleAck(w http.ResponseWriter, r *http.Request) {
	r, err := h.cfg.Auth.AuthorizeRequest(r)
	if err != nil {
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
	channel := requestChannel(r)
	writeJSON(w, http.StatusOK, map[string]interface{}{
		"acks": h.cfg.AckStore.Check(channel, req.Acks),
	})
}

func requestChannel(r *http.Request) string {
	if ch := strings.TrimSpace(r.Header.Get("X-Splunk-Request-Channel")); ch != "" {
		return ch
	}
	return strings.TrimSpace(r.URL.Query().Get("channel"))
}

func (h *Handler) recordAckAfterFlush(r *http.Request, stats SubmitResult) (int, error) {
	channel := requestChannel(r)
	if channel == "" || h.cfg.AckStore == nil {
		return 0, nil
	}
	if stats.Expired > 0 && stats.Accepted == 0 {
		return h.cfg.AckStore.Record(channel, false), nil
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
	stats SubmitResult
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
	var err error
	if b.h.cfg.SubmitWithStats != nil {
		var res SubmitResult
		res, err = b.h.cfg.SubmitWithStats(b.ctx, b.batch)
		b.stats.Accepted += res.Accepted
		b.stats.Expired += res.Expired
	} else {
		err = b.h.submit(b.ctx, b.batch)
		if err == nil {
			b.stats.Accepted += int64(len(b.batch))
		}
	}
	b.batch = b.batch[:0]
	return err
}

// recordRefused reports to RecordRefused the lines that were rejected and the
// events of a batch that was never submitted, such as when the body fails
// part way through.
func (b *batcher) recordRefused(skipped int) {
	if b.h.cfg.RecordRefused == nil {
		return
	}
	if n := skipped + len(b.batch); n > 0 {
		b.h.cfg.RecordRefused(n)
	}
}

// scan reads the body line by line and turns each non-empty line into an
// event. It returns the number of lines build rejected.
func (h *Handler) scan(r *http.Request, build func(string) (*event.Event, bool)) (int, SubmitResult, error) {
	scanner := bufio.NewScanner(r.Body)
	scanner.Buffer(make([]byte, 64*1024), h.cfg.MaxLineBytes)

	b := &batcher{h: h, ctx: r.Context(), batch: make([]*event.Event, 0, h.cfg.MaxBatchSize)}
	skipped := 0
	defer func() { b.recordRefused(skipped) }()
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
			return skipped, b.stats, err
		}
	}
	if err := scanner.Err(); err != nil {
		return skipped, b.stats, err
	}
	err := b.flush()
	return skipped, b.stats, err
}

// scanObjects accepts concatenated and multiline HEC objects. Only the
// bytes from the opening brace through its matching brace count toward
// MaxLineBytes. The request body limit still applies to separators.
func (h *Handler) scanObjects(r *http.Request) (int, SubmitResult, error) {
	b := &batcher{h: h, ctx: r.Context(), batch: make([]*event.Event, 0, h.cfg.MaxBatchSize)}
	sc := newObjectScanner(r.Body, h.cfg.MaxLineBytes)
	skipped := 0
	validCount := 0
	var firstEventErr error
	defer func() { b.recordRefused(skipped) }()
	for {
		more, err := sc.skipSpace()
		if err != nil {
			return skipped, b.stats, err
		}
		if !more {
			if validCount == 0 && firstEventErr != nil {
				return skipped, b.stats, firstEventErr
			}
			err := b.flush()
			return skipped, b.stats, err
		}
		if sc.buf[sc.s] != '{' {
			if err := sc.skipRejected(); err != nil {
				return skipped, b.stats, err
			}
			skipped++
			continue
		}
		ev, err := sc.readEvent()
		if err != nil {
			if errors.Is(err, errMissingEvent) || errors.Is(err, errBlankEvent) {
				if firstEventErr == nil {
					firstEventErr = err
				}
				skipped++
				continue
			}
			return skipped, b.stats, err
		}
		if ev == nil {
			skipped++
		} else {
			validCount++
			if err := b.add(ev); err != nil {
				return skipped, b.stats, err
			}
		}
	}
}

// Most NDJSON events fit on a single buffered line. Try that line once
// before scanning for matching braces. Searching for the newline again at
// every object in a concatenated batch would be quadratic.
func (o *objectScanner) readEvent() (*event.Event, error) {
	if o.s == 0 || o.buf[o.s-1] == '\n' {
		data := o.buf[o.s:o.w]
		if end := bytes.IndexByte(data, '\n'); end > 0 && end <= o.max {
			line := bytes.TrimSuffix(data[:end], []byte{'\r'})
			var hec wireEvent
			if len(line) > 0 && line[len(line)-1] == '}' && json.Unmarshal(line, &hec) == nil {
				o.s += end + 1
				if auth.IsSystemIndex(hec.Index) {
					return nil, ErrForbiddenIndex
				}
				ev, err := hec.toEvent()
				if err != nil {
					if errors.Is(err, errMissingEvent) || errors.Is(err, errBlankEvent) {
						return nil, err
					}
					return nil, nil
				}
				return ev, nil
			}
		}
	}
	obj, err := o.object()
	if err != nil || obj == nil {
		return nil, err
	}
	var hec wireEvent
	if json.Unmarshal(obj, &hec) != nil {
		return nil, nil
	}
	if auth.IsSystemIndex(hec.Index) {
		return nil, ErrForbiddenIndex
	}
	ev, err := hec.toEvent()
	if err != nil {
		if errors.Is(err, errMissingEvent) || errors.Is(err, errBlankEvent) {
			return nil, err
		}
		return nil, nil
	}
	return ev, nil
}

// objectScanner cuts a body into JSON objects without parsing them. It keeps
// the unread bytes in buf[s:w] and refills from r.
type objectScanner struct {
	r       io.Reader
	buf     []byte
	s, w    int
	max     int // largest object, in bytes
	scanned int // bytes looked at while cutting objects, re-reads included
	err     error
}

func newObjectScanner(r io.Reader, max int) *objectScanner {
	return &objectScanner{r: r, buf: make([]byte, 64*1024), max: max}
}

// fill reads more of the body behind buf[w:], making room first. It reports
// whether bytes were added; the reason it did not is in o.err.
func (o *objectScanner) fill() bool {
	if o.err != nil {
		return false
	}
	if o.w == len(o.buf) {
		if o.s > 0 {
			copy(o.buf, o.buf[o.s:o.w])
			o.w -= o.s
			o.s = 0
		} else {
			size := min(2*len(o.buf), o.max+utf8.UTFMax)
			if size <= len(o.buf) {
				o.err = bufio.ErrTooLong

				return false
			}
			grown := make([]byte, size)
			copy(grown, o.buf[:o.w])
			o.buf = grown
		}
	}
	for tries := 0; tries < 100; tries++ {
		n, err := o.r.Read(o.buf[o.w:])
		o.w += n
		if err != nil {
			o.err = err

			return n > 0
		}
		if n > 0 {
			return true
		}
	}
	o.err = io.ErrNoProgress

	return false
}

// failure is the error that ended the body, nil for a clean end.
func (o *objectScanner) failure() error {
	if errors.Is(o.err, io.EOF) {
		return nil
	}

	return o.err
}

// skipSpace drops the whitespace, newlines included, in front of the next
// object. It accepts what strings.TrimSpace does, so a line that starts with a
// non-breaking space or a form feed is still read. It reports false at the end
// of the body.
func (o *objectScanner) skipSpace() (bool, error) {
	for {
		if o.s == o.w && !o.fill() {
			return false, o.failure()
		}
		c := o.buf[o.s]
		if c < utf8.RuneSelf {
			if c != ' ' && c != '\t' && c != '\n' && c != '\v' && c != '\f' && c != '\r' {
				return true, nil
			}
			o.s++

			continue
		}
		for o.w-o.s < utf8.UTFMax && o.fill() {
		}
		r, size := utf8.DecodeRune(o.buf[o.s:o.w])
		if r == utf8.RuneError || !unicode.IsSpace(r) {
			return true, nil
		}
		o.s += size
	}
}

// skipLine drops the rest of the current line, its newline included.
func (o *objectScanner) skipLine() error {
	for {
		if i := bytes.IndexByte(o.buf[o.s:o.w], '\n'); i >= 0 {
			o.s += i + 1

			return nil
		}
		o.s = o.w
		if !o.fill() {
			return o.failure()
		}
	}
}

// A null between events is a complete JSON value with a known end.
// For arbitrary text, the next line is the first safe place to resume.
func (o *objectScanner) skipRejected() error {
	if o.buf[o.s] == 'n' {
		for o.w-o.s < len("null") && o.fill() {
		}
		if bytes.HasPrefix(o.buf[o.s:o.w], []byte("null")) {
			o.s += len("null")
			for {
				if o.s == o.w && !o.fill() {
					return o.failure()
				}
				switch o.buf[o.s] {
				case ' ', '\t', '\r':
					o.s++
				case '{':
					return nil
				default:
					return o.skipLine()
				}
			}
		}
	}
	return o.skipLine()
}

// object returns a slice valid until the next read, or nil after discarding
// a malformed line. A read error always takes precedence over recovery.
func (o *objectScanner) object() ([]byte, error) {
	depth, off := 1, 1
	quote := -1
	escaped, multiline := false, false
	defer func() { o.scanned += off }()
	for {
		end := min(o.w-o.s, o.max)
		data := o.buf[o.s : o.s+end]
		for ; off < end; off++ {
			c := data[off]
			if quote >= 0 {
				switch {
				case c == '\n':
					return nil, o.recoverLines(data[:quote])
				case escaped:
					escaped = false
				case c == '\\':
					escaped = true
				case c == '"':
					quote = -1
				}
				continue
			}
			switch c {
			case '"':
				quote = off
			case '\\':
				// A backslash outside a string is invalid. Stop here so
				// recovery cannot mistake the next quote for an escape.
				return nil, o.recoverLines(data[:off])
			case '{':
				depth++
			case '}':
				depth--
				if depth == 0 {
					o.s += off + 1
					return data[:off+1], nil
				}
			case '\n':
				if !multiline {
					// An incomplete prefix fails at EOF. An earlier syntax
					// error means this line cannot begin a multiline event.
					var empty struct{}
					err := json.Unmarshal(data[:off+1], &empty)
					if syntax, ok := err.(*json.SyntaxError); ok && syntax.Offset <= int64(off) {
						o.s += off + 1
						return nil, nil
					}
					multiline = true
				}
			}
		}
		if end >= o.max {
			return nil, bufio.ErrTooLong
		}
		if !o.fill() {
			if err := o.failure(); err != nil {
				return nil, err
			}
			// Even a read that returns EOF may have moved the unread bytes.
			data = o.buf[o.s:o.w]
			if quote >= 0 {
				data = data[:quote]
			}
			return nil, o.recoverLines(data)
		}
	}
}

// recoverLines runs at a clean EOF or an invalid string boundary.
// The caller excludes any unfinished string. Match braces backwards once
// and mark unmatched openers in the private buffer as invalid line starts.
// Retrying those openers would repeatedly scan the entire suffix. Complete
// objects, including multiline events and their nested fields, stay intact.
func (o *objectScanner) recoverLines(data []byte) error {
	o.scanned += len(data)
	closed := 0
	quoted := false
	for i := len(data) - 1; i >= 0; i-- {
		if data[i] == '"' {
			j := i
			for j > 0 && data[j-1] == '\\' {
				j--
			}
			if (i-j)%2 == 0 {
				quoted = !quoted
			}
			i = j
		} else if !quoted {
			switch data[i] {
			case '}':
				closed++
			case '{':
				if closed > 0 {
					closed--
				} else {
					data[i] = '!'
				}
			}
		}
	}
	return o.skipLine()
}

func respondAuthError(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, ErrMissingToken):
		respond(w, http.StatusUnauthorized, "Token is required", 2)
	case errors.Is(err, ErrInvalidToken):
		respond(w, http.StatusUnauthorized, "Invalid token", 3)
	case errors.Is(err, ErrForbiddenIndex):
		respond(w, http.StatusForbidden, "Incorrect index", 7)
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
