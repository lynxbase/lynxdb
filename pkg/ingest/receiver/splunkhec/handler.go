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
	// RecordRefused counts events discarded before submission.
	RecordRefused func(count int)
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
		if len(obj) == 0 || obj[0] != '{' || json.Unmarshal(obj, &hec) != nil {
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
func (h *Handler) scan(r *http.Request, build func(string) (*event.Event, bool)) (int, error) {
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
// Docker's Splunk logging driver write a batch as back-to-back objects, and
// Splunk's own batched example spreads each object over several lines.
//
// An object is the text from a "{" to its matching "}", read as one unit even
// when it runs over several lines; the objects inside it never become events
// of their own. A line that does not start with an object is not JSON: it is
// counted once and skipped. An object still open when the body ends, or at the
// end of a line in which a string is open, is counted once and its first line is
// dropped; reading resumes on the next line, as the line-per-event handler did.
// Re-reading is limited to the amount of the body already read, plus one
// object; after that every object has to end on the line it starts on, so each
// byte of the body is read a bounded number of times. MaxLineBytes bounds one
// object; whitespace between objects is outside that budget.
func (h *Handler) scanObjects(r *http.Request, build func([]byte) (*event.Event, bool)) (int, error) {
	b := &batcher{h: h, ctx: r.Context(), batch: make([]*event.Event, 0, h.cfg.MaxBatchSize)}
	sc := newObjectScanner(r.Body, h.cfg.MaxLineBytes)
	skipped, reread := 0, 0
	defer func() { b.recordRefused(skipped) }()
	oneLine := false
	for {
		more, err := sc.skipSpace()
		if err != nil {
			return skipped, err
		}
		if !more {
			return skipped, b.flush()
		}
		if sc.buf[sc.s] != '{' {
			if err := sc.skipLine(); err != nil {
				return skipped, err
			}
			skipped++

			continue
		}
		obj, rest, err := sc.object(oneLine)
		if err != nil {
			return skipped, err
		}
		if obj == nil {
			skipped++
			reread += rest
			if reread > sc.consumed()+h.cfg.MaxLineBytes {
				oneLine = true
			}

			continue
		}
		if ev, ok := build(obj); !ok || ev == nil {
			skipped++
		} else if err := b.add(ev); err != nil {
			return skipped, err
		}
	}
}

// objectScanner cuts a body into JSON objects without parsing them. It keeps
// the unread bytes in buf[s:w] and refills from r.
type objectScanner struct {
	r       io.Reader
	buf     []byte
	s, w    int
	base    int // body offset of buf[0]
	max     int // largest object, in bytes
	scanned int // bytes looked at while cutting objects, re-reads included
	err     error
}

func newObjectScanner(r io.Reader, max int) *objectScanner {
	return &objectScanner{r: r, buf: make([]byte, 64*1024), max: max}
}

// consumed is how many bytes of the body have been dropped or handed out.
func (o *objectScanner) consumed() int { return o.base + o.s }

// fill reads more of the body behind buf[w:], making room first. It reports
// whether bytes were added; the reason it did not is in o.err.
func (o *objectScanner) fill() bool {
	if o.err != nil {
		return false
	}
	if o.w == len(o.buf) {
		if o.s > 0 {
			copy(o.buf, o.buf[o.s:o.w])
			o.base += o.s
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

// object reads the object that starts at buf[s] and returns it; the bytes stay
// valid until the next call. An object that is not finished returns a nil
// slice, after setting s to where reading resumes: the line after the one the
// object began on, or the whole line when oneLine is set. rest is how many of
// the bytes behind s were read once already and will be read again.
func (o *objectScanner) object(oneLine bool) (obj []byte, rest int, err error) {
	var depth, off int
	var inString, escaped bool
	firstLine := -1 // offset of the first newline outside a string
	defer func() { o.scanned += off }()
	for {
		end := min(o.w-o.s, o.max)
		data := o.buf[o.s : o.s+end]
		for ; off < end; off++ {
			c := data[off]
			if inString {
				switch {
				case c == '\n':
					return o.restart(off, firstLine, off)
				case escaped:
					escaped = false
				case c == '\\':
					escaped = true
				case c == '"':
					inString = false
				}

				continue
			}
			switch c {
			case '"':
				inString = true
			case '{':
				depth++
			case '}':
				depth--
				if depth == 0 {
					obj = data[:off+1]
					o.s += off + 1

					return obj, 0, nil
				}
			case '\n':
				if firstLine < 0 {
					firstLine = off
				}
				if oneLine {
					return o.restart(off, firstLine, off)
				}
			}
		}
		if end >= o.max {
			return nil, 0, bufio.ErrTooLong
		}
		if !o.fill() {
			if err := o.failure(); err != nil {
				return nil, 0, err
			}

			return o.restart(off, firstLine, -1)
		}
	}
}

// restart gives up on the object being read: s moves past the first line of
// it, or past the line it stopped on when that is the first. It returns how
// many bytes after the new s were already read. read is the number of bytes
// read so far; stop is the offset of the newline that stopped the object, or
// -1 at the end of the body.
func (o *objectScanner) restart(read, firstLine, stop int) ([]byte, int, error) {
	if firstLine < 0 {
		firstLine = stop
	}
	if firstLine < 0 {
		o.s += read

		return nil, 0, nil
	}
	o.s += firstLine + 1
	rest := read - firstLine
	if stop >= 0 {
		rest = stop + 1 - (firstLine + 1)
	}

	return nil, rest, nil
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
