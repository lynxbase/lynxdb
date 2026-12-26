package rest

import (
	"io"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"sync"

	"github.com/klauspost/compress/gzip"
	"github.com/klauspost/compress/zstd"
	"github.com/lynxbase/lynxdb/pkg/ingest/limits"
)

const minCompressBytes = 1024

type compressor interface {
	io.WriteCloser
	Reset(io.Writer)
	Flush() error
}

var gzipPool = sync.Pool{New: func() any {
	w, _ := gzip.NewWriterLevel(io.Discard, gzip.BestSpeed)
	return w
}}
var zstdPool = sync.Pool{New: func() any {
	w, _ := zstd.NewWriter(nil, zstd.WithEncoderLevel(zstd.SpeedDefault), zstd.WithEncoderConcurrency(1), zstd.WithWindowSize(256<<10))
	return w
}}

func weightedToken(s string) (string, float64) {
	name, params, _ := strings.Cut(s, ";")
	for part := range strings.SplitSeq(params, ";") {
		key, val, ok := strings.Cut(part, "=")
		if ok && strings.EqualFold(strings.TrimSpace(key), "q") {
			q, err := strconv.ParseFloat(strings.TrimSpace(val), 64)
			if err != nil || !(q >= 0 && q <= 1) {
				q = 0
			}
			return strings.TrimSpace(name), q
		}
	}
	return strings.TrimSpace(name), 1
}

// An implicit identity is a fallback. Explicit weights win, with zstd
// preferred over gzip at equal quality.
func responseCoding(header string) (string, bool) {
	z, g, id, star := -1., -1., -1., -1.
	for part := range strings.SplitSeq(header, ",") {
		name, q := weightedToken(part)
		switch strings.ToLower(name) {
		case "zstd":
			z = q
		case "gzip":
			g = q
		case "identity":
			id = q
		case "*":
			star = q
		}
	}
	if z < 0 {
		z = star
	}
	if g < 0 {
		g = star
	}
	required := id == 0 || id < 0 && star == 0
	if z > 0 && z >= g && z >= id {
		return "zstd", required
	}
	if g > 0 && g >= id {
		return "gzip", required
	}
	return "", required
}

func compressMiddleware(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		w.Header().Add("Vary", "Accept-Encoding")
		header := r.Header.Values("Accept-Encoding")
		if len(header) == 0 {
			next(w, r)
			return
		}
		coding, required := responseCoding(strings.Join(header, ","))
		if coding == "" {
			if required {
				w.WriteHeader(http.StatusNotAcceptable)
				return
			}
			next(w, r)
			return
		}
		cw := &compressionWriter{ResponseWriter: w, coding: coding, required: required}
		next(cw, r)
		if err := cw.finish(); err != nil {
			slog.Warn("rest: compressed response failed", "error", err)
		}
	}
}

type compressionWriter struct {
	http.ResponseWriter
	coding   string
	required bool
	code     int
	prefix   []byte
	dst      io.Writer
	enc      compressor
	pool     *sync.Pool
}

func (w *compressionWriter) Unwrap() http.ResponseWriter { return w.ResponseWriter }

func (w *compressionWriter) SetErrorReason(reason string) {
	limits.SetErrorReason(w.ResponseWriter, reason)
}

func (w *compressionWriter) WriteHeader(code int) {
	if w.code != 0 {
		return
	}
	if code < 200 {
		w.ResponseWriter.WriteHeader(code)
		return
	}
	w.code = code
}

// Delay committing headers until the size threshold or an explicit flush.
// A small first flush commits identity for the remainder of this response.
func (w *compressionWriter) start(compress bool) error {
	if w.dst != nil {
		return nil
	}
	if w.code == 0 {
		w.code = http.StatusOK
	}
	w.dst = w.ResponseWriter
	h := w.Header()
	if (compress || w.required) && w.coding != "" && h.Get("Content-Encoding") == "" && h.Get("Content-Type") != "application/vnd.apache.parquet" && w.code != 204 && w.code != 304 {
		w.pool = &gzipPool
		if w.coding == "zstd" {
			w.pool = &zstdPool
		}
		w.enc = w.pool.Get().(compressor)
		w.enc.Reset(w.ResponseWriter)
		w.dst = w.enc
		h.Del("Content-Length")
		h.Set("Content-Encoding", w.coding)
	}
	w.ResponseWriter.WriteHeader(w.code)
	if len(w.prefix) > 0 {
		_, err := w.dst.Write(w.prefix)
		w.prefix = nil
		return err
	}
	return nil
}

func (w *compressionWriter) Write(p []byte) (int, error) {
	if w.dst == nil {
		if w.code == 0 {
			w.code = http.StatusOK
		}
		if w.coding != "" && !w.required && len(w.prefix)+len(p) < minCompressBytes {
			w.prefix = append(w.prefix, p...)
			return len(p), nil
		}
		if err := w.start(true); err != nil {
			return 0, err
		}
	}
	return w.dst.Write(p)
}

func (w *compressionWriter) Flush() { _ = w.FlushError() }

func (w *compressionWriter) FlushError() error {
	if err := w.start(false); err != nil {
		return err
	}
	if w.enc != nil {
		if err := w.enc.Flush(); err != nil {
			return err
		}
	}
	return http.NewResponseController(w.ResponseWriter).Flush()
}

func (w *compressionWriter) finish() error {
	if w.code == 0 {
		return nil
	}
	if err := w.start(false); err != nil {
		return err
	}
	if w.enc == nil {
		return nil
	}
	err := w.enc.Close()
	w.enc.Reset(io.Discard)
	w.pool.Put(w.enc)
	return err
}
