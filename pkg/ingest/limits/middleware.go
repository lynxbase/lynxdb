package limits

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync/atomic"
	"time"

	"github.com/klauspost/compress/gzip"
	"github.com/klauspost/compress/snappy"
	"github.com/klauspost/compress/zstd"
)

const (
	StageCompressed   = "compressed"
	StageDecompressed = "decompressed"
)

type Config struct {
	MaxCompressedBytes   int64
	MaxDecompressedBytes int64
	// CompressedSetting and DecompressedSetting name the settings that set
	// the limits, for the error that a rejected body gets.
	CompressedSetting   string
	DecompressedSetting string
	// WriteError optionally overrides the default JSON error envelope (used by
	// OTLP/HTTP to return serialized google.rpc.Status responses).
	WriteError func(w http.ResponseWriter, r *http.Request, status int, msg string)
}

type Hook interface {
	OnReject(stage, encoding string)
}

type TooLargeError struct {
	Stage    string
	Encoding string
	Limit    int64
	Setting  string
}

func (e *TooLargeError) Error() string {
	msg := fmt.Sprintf("%s body exceeds limit %d", e.Stage, e.Limit)
	if e.Encoding != "" {
		msg += " for " + e.Encoding + " encoding"
	}
	if e.Setting != "" {
		msg += " set by " + e.Setting
	}
	return msg
}

func IsTooLarge(err error) bool {
	var tooLarge *TooLargeError
	return errors.As(err, &tooLarge)
}

func DualLimitMiddleware(cfg Config, hook Hook) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Body == nil || r.Body == http.NoBody {
				next.ServeHTTP(w, r)
				return
			}

			writeErr := func(dst http.ResponseWriter, status int, msg string) {
				if cfg.WriteError != nil {
					cfg.WriteError(dst, r, status, msg)
					return
				}
				writeError(dst, status, msg)
			}

			encoding := normalizeEncoding(r.Header.Get("Content-Encoding"))
			if cfg.MaxCompressedBytes > 0 && r.ContentLength > cfg.MaxCompressedBytes {
				recordReject(hook, StageCompressed, encoding)
				writeErr(w, http.StatusRequestEntityTooLarge, (&TooLargeError{
					Stage:    StageCompressed,
					Encoding: encoding,
					Limit:    cfg.MaxCompressedBytes,
					Setting:  cfg.CompressedSetting,
				}).Error())
				return
			}

			state := &state{}
			wrapped, err := WrapBody(r.Body, encoding, cfg, hook, state)
			if err != nil {
				status := http.StatusBadRequest
				if IsTooLarge(err) {
					status = http.StatusRequestEntityTooLarge
				}
				writeErr(w, status, err.Error())
				return
			}

			defer wrapped.Close()
			r.Body = wrapped
			r.Header.Del("Content-Encoding")

			if encoding == "" || encoding == "identity" {
				next.ServeHTTP(w, r)
				return
			}
			r.ContentLength = -1

			rw := newCaptureResponseWriter(w)
			next.ServeHTTP(rw, r)
			// A handler that answered the limit, backpressure, or service
			// availability itself keeps its reply, which may say what it took
			// of the body before stopping.
			if tooLarge := state.tooLarge(); tooLarge != nil &&
				rw.code != http.StatusRequestEntityTooLarge &&
				rw.code != http.StatusTooManyRequests &&
				rw.code != http.StatusServiceUnavailable {
				if conn := rw.header.Get("Connection"); conn != "" {
					w.Header().Set("Connection", conn)
				}
				writeErr(w, http.StatusRequestEntityTooLarge, tooLarge.Error())
				return
			}
			rw.flush()
		})
	}
}

func WrapBody(body io.ReadCloser, encoding string, cfg Config, hook Hook, shared *state) (io.ReadCloser, error) {
	if shared == nil {
		shared = &state{}
	}

	raw := newCapReadCloser(body, cfg.MaxCompressedBytes, StageCompressed, encoding, hook, shared)
	raw.setting = cfg.CompressedSetting
	var decoded io.ReadCloser = raw

	switch encoding {
	case "", "identity":
	case "gzip":
		gz, err := gzip.NewReader(raw)
		if err != nil {
			_ = raw.Close()
			return nil, fmt.Errorf("gzip decode: %w", err)
		}
		decoded = &joinedReadCloser{Reader: gz, closers: []io.Closer{gz, raw}}
	case "zstd":
		// Keep reads and decoding on the goroutine protected by the receiver.
		zr, err := zstd.NewReader(raw, zstd.WithDecoderConcurrency(1))
		if err != nil {
			_ = raw.Close()
			return nil, fmt.Errorf("zstd decode: %w", err)
		}
		decoded = &joinedReadCloser{Reader: zr, closers: []io.Closer{zstdCloser{zr}, raw}}
	case "snappy":
		decoded = &joinedReadCloser{Reader: snappy.NewReader(raw), closers: []io.Closer{raw}}
	default:
		_ = raw.Close()
		return nil, fmt.Errorf("unsupported content encoding %q", encoding)
	}

	capped := newCapReadCloser(decoded, cfg.MaxDecompressedBytes, StageDecompressed, encoding, hook, shared)
	capped.setting = cfg.DecompressedSetting

	return capped, nil
}

type state struct {
	err atomic.Pointer[TooLargeError]
}

func (s *state) setTooLarge(err *TooLargeError) {
	s.err.CompareAndSwap(nil, err)
}

func (s *state) tooLarge() *TooLargeError {
	return s.err.Load()
}

type capReadCloser struct {
	r        io.ReadCloser
	limit    int64
	read     int64
	stage    string
	encoding string
	setting  string
	hook     Hook
	state    *state
}

func newCapReadCloser(r io.ReadCloser, limit int64, stage, encoding string, hook Hook, shared *state) *capReadCloser {
	return &capReadCloser{r: r, limit: limit, stage: stage, encoding: encoding, hook: hook, state: shared}
}

func (r *capReadCloser) Read(p []byte) (int, error) {
	if r.limit <= 0 {
		return r.r.Read(p)
	}
	if r.state.tooLarge() != nil {
		return 0, r.state.tooLarge()
	}
	if r.read >= r.limit {
		var one [1]byte
		n, err := r.r.Read(one[:])
		if n > 0 {
			return 0, r.reject()
		}
		return 0, err
	}

	remaining := r.limit - r.read
	if int64(len(p)) > remaining+1 {
		p = p[:remaining+1]
	}
	n, err := r.r.Read(p)
	if n == 0 {
		if tooLarge := r.state.tooLarge(); tooLarge != nil {
			return 0, tooLarge
		}
		return 0, err
	}
	if r.read+int64(n) > r.limit {
		return 0, r.reject()
	}
	r.read += int64(n)
	return n, err
}

func (r *capReadCloser) Close() error {
	return r.r.Close()
}

func (r *capReadCloser) reject() error {
	err := &TooLargeError{Stage: r.stage, Encoding: r.encoding, Limit: r.limit, Setting: r.setting}
	r.state.setTooLarge(err)
	recordReject(r.hook, r.stage, r.encoding)
	return err
}

type joinedReadCloser struct {
	io.Reader
	closers []io.Closer
}

type zstdCloser struct {
	*zstd.Decoder
}

func (c zstdCloser) Close() error {
	c.Decoder.Close()
	return nil
}

func (r *joinedReadCloser) Close() error {
	var first error
	for _, c := range r.closers {
		if err := c.Close(); err != nil && first == nil {
			first = err
		}
	}
	return first
}

// SetErrorReason attaches a fixed error code to an instrumented response.
// A buffered response only forwards its reason if it reaches the client.
func SetErrorReason(w http.ResponseWriter, reason string) {
	if dst, ok := w.(interface{ SetErrorReason(string) }); ok {
		dst.SetErrorReason(reason)
	}
}

type captureResponseWriter struct {
	dst    http.ResponseWriter
	reason string
	header http.Header
	code   int
	body   []byte
}

func newCaptureResponseWriter(w http.ResponseWriter) *captureResponseWriter {
	h := make(http.Header)
	for k, values := range w.Header() {
		h[k] = append([]string(nil), values...)
	}
	return &captureResponseWriter{dst: w, header: h}
}

func (w *captureResponseWriter) SetReadDeadline(t time.Time) error {
	return http.NewResponseController(w.dst).SetReadDeadline(t)
}

func (w *captureResponseWriter) SetErrorReason(reason string) { w.reason = reason }

func (w *captureResponseWriter) Header() http.Header {
	return w.header
}

func (w *captureResponseWriter) WriteHeader(code int) {
	if w.code == 0 {
		w.code = code
	}
}

func (w *captureResponseWriter) Write(p []byte) (int, error) {
	if w.code == 0 {
		w.code = http.StatusOK
	}
	w.body = append(w.body, p...)
	return len(p), nil
}

func (w *captureResponseWriter) flush() {
	dst := w.dst
	for k, values := range w.header {
		dst.Header()[k] = append([]string(nil), values...)
	}
	if w.code == 0 {
		w.code = http.StatusOK
	}
	if w.reason != "" {
		SetErrorReason(dst, w.reason)
	}
	dst.WriteHeader(w.code)
	_, _ = dst.Write(w.body)
}

func normalizeEncoding(v string) string {
	return strings.ToLower(strings.TrimSpace(v))
}

func recordReject(hook Hook, stage, encoding string) {
	if hook != nil {
		hook.OnReject(stage, encoding)
	}
}

func writeError(w http.ResponseWriter, status int, reason string) {
	errType := "invalid_request"
	if status == http.StatusRequestEntityTooLarge {
		errType = "request_body_too_large"
	}
	SetErrorReason(w, strings.ToUpper(errType))
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(map[string]interface{}{
		"error": map[string]interface{}{
			"type":   errType,
			"reason": reason,
		},
		"status": status,
	})
}
