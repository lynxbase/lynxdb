package rest

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"mime"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/lynxbase/lynxdb/pkg/auth"
	"github.com/lynxbase/lynxdb/pkg/colstore"
	"github.com/lynxbase/lynxdb/pkg/colstore/manifest"
	"github.com/lynxbase/lynxdb/pkg/colstore/wal"
	"github.com/lynxbase/lynxdb/pkg/config"
	"github.com/lynxbase/lynxdb/pkg/database"
	"github.com/lynxbase/lynxdb/pkg/engine/columnar"
	"github.com/lynxbase/lynxdb/pkg/ingest/compress"
	"github.com/lynxbase/lynxdb/pkg/ingest/limits"
	"github.com/lynxbase/lynxdb/pkg/ingest/ndjson"
	"github.com/lynxbase/lynxdb/pkg/ingest/parquet"
	"github.com/lynxbase/lynxdb/pkg/ingest/pipeline"
	"github.com/lynxbase/lynxdb/pkg/panicerr"
)

// maxHeaderValue bounds the X-Index, X-Source, X-Source-Type and X-Host
// headers of raw ingest.
const maxHeaderValue = 256

func ingestPipelineForConfig(cfg config.IngestConfig) *pipeline.Pipeline {
	if cfg.Mode == "lightweight" {
		return pipeline.LightweightPipeline()
	}
	return pipeline.DefaultPipeline()
}

// respondIngestError maps database errors to the appropriate HTTP status and error code.
// Returns true if an error response was written, false if err is nil.
func respondIngestError(w http.ResponseWriter, err error) bool {
	return respondIngestErrorAfter(w, err, "")
}

func ingestRetryAfterHeader(wait time.Duration) string {
	return strconv.Itoa(max(1, int((wait+time.Second-1)/time.Second)))
}

// respondIngestErrorAfter is respondIngestError for a body that was appended
// as it was read: taken ends the message with the lines appended before err.
func respondIngestErrorAfter(w http.ResponseWriter, err error, taken string) bool {
	if err == nil {
		return false
	}
	var memory *colstore.MergeMemoryError
	switch wait := colstore.IngestRetryAfter(err); {
	case wait > 0:
		w.Header().Set("Retry-After", ingestRetryAfterHeader(wait))
		respondError(w, ErrCodeTooManyRequests, http.StatusTooManyRequests, err.Error()+taken,
			WithSuggestion("Retry after the Retry-After interval or reduce ingest concurrency."))
	case errors.Is(err, columnar.ErrMaxIndexes):
		respondError(w, ErrCodeTooManyRequests, http.StatusTooManyRequests, err.Error()+taken,
			WithSuggestion("Reuse existing indexes or raise ingest.max_indexes."))
	case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
		respondError(w, ErrCodeInvalidRequest, http.StatusRequestTimeout, err.Error()+taken)
	case errors.As(err, &memory):
		respondError(w, ErrCodeMergeMemoryLimit, http.StatusUnprocessableEntity, memory.Error()+taken,
			WithSuggestion("Increase storage.merge_memory and restart the server."))
	case errors.Is(err, database.ErrLowSpace):
		w.Header().Set("Retry-After", "1")
		respondError(w, ErrCodeLowSpace, http.StatusServiceUnavailable, database.ErrLowSpace.Error()+taken)
	case errors.Is(err, manifest.ErrFenced), errors.Is(err, wal.ErrFenced):
		w.Header().Set("Retry-After", "1")
		respondError(w, ErrCodeWriterFenced, http.StatusServiceUnavailable, err.Error()+taken)
	case errors.Is(err, wal.ErrUnavailable):
		w.Header().Set("Retry-After", "1")
		respondError(w, ErrCodeWALUnavailable, http.StatusServiceUnavailable, err.Error()+taken)
	case errors.Is(err, colstore.ErrStagingFull), errors.Is(err, colstore.ErrS3Unavailable):
		w.Header().Set("Retry-After", "1")
		respondError(w, ErrCodeS3Unavailable, http.StatusServiceUnavailable, err.Error()+taken)
	case errors.Is(err, columnar.ErrIndexUnavailable):
		w.Header().Set("Retry-After", "5")
		respondError(w, ErrCodeIndexUnavailable, http.StatusServiceUnavailable, err.Error()+taken)
	case errors.Is(err, columnar.ErrIndexName):
		respondError(w, ErrCodeValidationError, http.StatusBadRequest, err.Error()+taken)
	case errors.Is(err, columnar.ErrClosed), errors.Is(err, colstore.ErrClosed):
		w.Header().Set("Retry-After", "5")
		respondError(w, ErrCodeShuttingDown, http.StatusServiceUnavailable, "server is shutting down"+taken)
	default:
		slog.Warn("ingest: internal error", "error", err)
		respondInternalError(w, "ingest failed: internal error"+taken)
	}

	return true
}

// linesTaken says how many lines of a body were appended before what
// stopped it, for the message of the error; a client that sends the body
// again repeats those lines.
func linesTaken(lines int64, before string) string {
	if lines == 0 {
		return ""
	}

	return fmt.Sprintf("; the %d lines before %s were taken", lines, before)
}

// requestDurability resolves the effective durability mode for r from:
//  1. ?durability=memory|local_wal|s3_durable
//  2. X-LynxDB-Durability header
//  3. X-Ack: stored|memory header
//  4. Server-wide default (ingest.durability).
func (s *Server) requestDurability(r *http.Request) (wal.Durability, error) {
	def := wal.DurabilityMemory
	if s.db != nil {
		def = s.db.DefaultDurability()
	}
	if q := strings.TrimSpace(r.URL.Query().Get("durability")); q != "" {
		return wal.ParseDurability(q)
	}
	if h := strings.TrimSpace(r.Header.Get("X-LynxDB-Durability")); h != "" {
		return wal.ParseDurability(h)
	}
	if ack := strings.ToLower(strings.TrimSpace(r.Header.Get("X-Ack"))); ack != "" {
		switch ack {
		case "stored":
			if def == wal.DurabilityS3Durable {
				return wal.DurabilityS3Durable, nil
			}
			return wal.DurabilityLocalWAL, nil
		case "memory":
			return wal.DurabilityMemory, nil
		default:
			return wal.DurabilityMemory, fmt.Errorf("invalid X-Ack value %q (want stored or memory)", ack)
		}
	}
	return def, nil
}

// requestIndex returns the index a request names in ?index= or the X-Index
// header, or the default index.
func requestIndex(r *http.Request, headerFirst bool) string {
	query, header := r.URL.Query().Get("index"), r.Header.Get("X-Index")
	if headerFirst {
		query, header = header, query
	}
	switch {
	case query != "":
		return query
	case header != "":
		return header
	}

	return database.DefaultSource
}

// bodyPiece is the input that a body is read in before it is appended.
const bodyPiece = 1 << 20

// pieces holds the buffers that bodies are read into.
var pieces = sync.Pool{New: func() any {
	b := make([]byte, bodyPiece)

	return &b
}}

// piece is lines read from a body into the buffer held.
type piece struct {
	held  *[]byte
	lines []byte
}

// readLines reads r in pieces of whole lines, the last of which may lack its
// newline, and calls fn with each while it reads the next, so that reading
// and decoding a body take a core of their own. A line longer than a piece
// grows the piece until it holds the line. It returns the first error of
// fn, or else of reading, once it has stopped reading r; the lines read
// since the last piece are dropped when reading fails, because the last of
// them may be cut.
func readLines(w http.ResponseWriter, r io.Reader, fn func(lines []byte) error) error {
	free := make(chan *[]byte, 2)
	free <- pieces.Get().(*[]byte)
	free <- pieces.Get().(*[]byte)
	full, stop, readerDone := make(chan piece), make(chan struct{}), make(chan struct{})
	var readErr error
	var reachedEOF atomic.Bool
	go func() {
		defer close(readerDone)
		defer close(full)
		defer panicerr.Recover(&readErr)
		readErr = fillPieces(r, free, full, stop, &reachedEOF)
	}()
	// A failed append must still stop and join the reader before the
	// handler returns its body to net/http.
	consume := func(lines []byte) (err error) {
		defer panicerr.Recover(&err)
		return fn(lines)
	}
	var err error
	var deadlineSet bool
	for p := range full {
		if err == nil {
			if err = consume(p.lines); err != nil {
				close(stop)
				if !reachedEOF.Load() {
					// Closing stop cannot interrupt a Read already waiting for
					// the client to send the next piece.
					deadlineSet = true
					_ = http.NewResponseController(w).SetReadDeadline(time.Now())
				}
			}
		}
		free <- p.held
	}
	<-readerDone
	if deadlineSet {
		if reachedEOF.Load() {
			// Clear the deadline if the reader reached EOF before it took effect
			// so keep-alive reuse does not inherit an expired read deadline.
			_ = http.NewResponseController(w).SetReadDeadline(time.Time{})
		} else {
			// Unread body bytes remain after aborting the reader; close the
			// connection cleanly rather than draining into an expired deadline.
			w.Header().Set("Connection", "close")
		}
	}
	close(free)
	for held := range free {
		if cap(*held) == bodyPiece {
			pieces.Put(held)
		}
	}
	if err != nil {
		if _, ok := readErr.(*panicerr.Error); ok {
			return errors.Join(err, readErr)
		}
		return err
	}

	return readErr
}

// fillPieces reads r into the buffers of free and sends the lines of each to
// full, keeping the line a buffer ends inside for the next; every buffer it
// takes goes back to free or to full.
func fillPieces(r io.Reader, free chan *[]byte, full chan<- piece, stop <-chan struct{}, reachedEOF *atomic.Bool) error {
	cur, n := <-free, 0
	defer func() {
		if cur != nil {
			free <- cur
		}
	}()
	for {
		buf := *cur
		// io.ReadFull would turn the end of r inside a piece into
		// io.ErrUnexpectedEOF, which is also what a body cut short of its
		// length or of its compressed stream gives.
		var err error
		for n < len(buf) && err == nil {
			select {
			case <-stop:
				return nil
			default:
			}
			var read int
			read, err = r.Read(buf[n:])
			n += read
		}
		switch {
		case err == io.EOF:
			reachedEOF.Store(true)
			if n > 0 {
				select {
				case full <- piece{cur, buf[:n]}:
					cur = nil
				case <-stop:
				}
			}

			return nil
		case err != nil:
			return err
		}
		end := bytes.LastIndexByte(buf, '\n') + 1
		if end == 0 {
			*cur = slices.Grow(buf, len(buf))[:2*len(buf)]

			continue
		}
		var next *[]byte
		select {
		case next = <-free:
		case <-stop:
			return nil
		}
		if tail := len(buf) - end; tail >= len(*next) {
			*next = slices.Grow((*next)[:0], 2*tail)[:2*tail]
		}
		n = copy(*next, buf[end:])
		select {
		case full <- piece{cur, buf[:end]}:
			cur = next
		case <-stop:
			free <- next

			return nil
		}
	}
}

// handleIngestEvents takes NDJSON, one JSON object per line, and appends it
// to an index as it is; a line that is not a JSON object is counted as
// failed, and a body without one object is refused. The body is appended as
// it is read, so the lines before a body turns out too large, cut short or
// not to decode are taken, and the error says how many.
func (s *Server) handleIngestEvents(w http.ResponseWriter, r *http.Request) {
	if !s.requireScope(w, r, auth.ScopeIngest) {
		return
	}
	index := requestIndex(r, false)
	if !s.requireIndexWrite(w, r, index) {
		return
	}
	if err := s.admitIngestQuota(r.Context(), r, index, max(r.ContentLength, 0)); err != nil {
		w.Header().Set("Retry-After", "1")
		respondError(w, ErrCodeTooManyRequests, http.StatusTooManyRequests, err.Error())
		return
	}
	dur, durErr := s.requestDurability(r)
	if durErr != nil {
		respondError(w, ErrCodeValidationError, http.StatusBadRequest, durErr.Error())
		return
	}
	if isParquetMediaType(r) {
		s.handleIngestParquet(w, r, index, r.Body)
		return
	}
	maxDec, setting := s.maxDecompressedIngestBytes()
	stream, openErr := compress.Open(r.Body, "", compress.Options{
		MaxDecompressedBytes:   maxDec,
		MaxDecompressedSetting: setting,
	})
	if openErr != nil {
		respondCompressOpenError(w, openErr)
		return
	}
	defer stream.Close()
	if stream.IsParquet {
		s.handleIngestParquet(w, r, index, stream)
		return
	}
	ingestStart := time.Now()
	var accepted, rejected, expired int64
	var maxWALSeq uint64
	size := 0
	var appendErr error
	readErr := readLines(w, stream, func(lines []byte) error {
		var done colstore.Appended
		var seq uint64
		var err error
		if dur == wal.DurabilityMemory {
			done, err = s.db.AppendObjectsContext(r.Context(), index, lines)
		} else {
			done, seq, err = s.db.AppendWithDurability(r.Context(), index, lines, colstore.Intake{}, dur)
			if seq > maxWALSeq {
				maxWALSeq = seq
			}
		}
		s.promMetrics.recordProtocol("native", done.IngestTotals(len(lines)))
		accepted, rejected, expired = accepted+done.Rows, rejected+done.Rejected, expired+done.Expired
		size += len(lines)
		appendErr = err

		return err
	})
	if accepted > 0 {
		s.promMetrics.RecordIngest(int(accepted), size)
	}
	if _, ok := errors.AsType[*panicerr.Error](readErr); ok {
		panicerr.ReportAll(s.logger, "ingest panicked", readErr, "index", index, "path", r.URL.Path)
		s.promMetrics.RecordIngestError()
		s.recordIngestOutcome(r.Context(), "native", index, accepted, int64(size), rejected+expired, time.Since(ingestStart), readErr)
		respondInternalError(w, "ingest failed: internal error"+linesTaken(accepted+rejected+expired, "the error"))
		return
	}
	if appendErr != nil {
		s.promMetrics.RecordIngestError()
		s.recordIngestOutcome(r.Context(), "native", index, accepted, int64(size), rejected+expired, time.Since(ingestStart), appendErr)
		respondIngestErrorAfter(w, appendErr, linesTaken(accepted+rejected+expired, "the error"))
		return
	}
	if readErr != nil {
		s.recordIngestOutcome(r.Context(), "native", index, accepted, int64(size), rejected+expired, time.Since(ingestStart), readErr)
		var wire *http.MaxBytesError
		var decoded *limits.TooLargeError
		switch {
		case errors.As(readErr, &wire):
			respondError(w, ErrCodeInvalidRequest, http.StatusRequestEntityTooLarge,
				fmt.Sprintf("request body exceeds %d bytes", wire.Limit)+linesTaken(accepted+rejected+expired, "the limit"),
				WithSuggestion("Send smaller batches or raise ingest.max_body_size."))
		case errors.As(readErr, &decoded):
			respondError(w, ErrCodeInvalidRequest, http.StatusRequestEntityTooLarge,
				decoded.Error()+linesTaken(accepted+rejected+expired, "the limit"),
				WithSuggestion(tooLargeSuggestion(decoded.Setting)))
		default:
			respondError(w, ErrCodeInvalidRequest, http.StatusBadRequest,
				"request body is cut short or does not decode"+linesTaken(accepted+rejected+expired, "that"))
		}
		return
	}
	if accepted == 0 && expired == 0 && rejected > 0 {
		s.recordIngestOutcome(r.Context(), "native", index, 0, int64(size), rejected+expired, time.Since(ingestStart), errors.New("no valid JSON objects"))
		respondError(w, ErrCodeInvalidRequest, http.StatusBadRequest,
			fmt.Sprintf("none of the %d lines is a JSON object", rejected),
			WithSuggestion("Send one JSON object per line, or send log text to /api/v1/ingest/raw."))
		return
	}
	s.recordIngestOutcome(r.Context(), "native", index, accepted, int64(size), rejected+expired, time.Since(ingestStart), nil)
	resp := map[string]interface{}{
		"accepted": accepted,
		"failed":   rejected,
		"expired":  expired,
	}
	if maxWALSeq > 0 {
		resp["wal_seq"] = maxWALSeq
	}
	s.emitAudit(r.Context(), r, auth.AuditEvent{
		Action:       "ingest.write",
		Resource:     index,
		StatusCode:   http.StatusOK,
		RowsReturned: accepted,
	})
	respondData(w, http.StatusOK, resp)
}

// handleIngestRaw takes lines of log text; the ingest pipeline extracts the
// time and fields of each line that is not a JSON object.
func (s *Server) handleIngestRaw(w http.ResponseWriter, r *http.Request) {
	if !s.requireScope(w, r, auth.ScopeIngest) {
		return
	}

	source := r.Header.Get("X-Source")
	if source == "" {
		source = "http"
	}
	sourceType := r.Header.Get("X-Source-Type")
	if sourceType == "" {
		sourceType = "raw"
	}
	host := r.Header.Get("X-Host")
	index := requestIndex(r, true)
	if !s.requireIndexWrite(w, r, index) {
		return
	}
	if err := s.admitIngestQuota(r.Context(), r, index, max(r.ContentLength, 0)); err != nil {
		w.Header().Set("Retry-After", "1")
		respondError(w, ErrCodeTooManyRequests, http.StatusTooManyRequests, err.Error())
		return
	}
	dur, durErr := s.requestDurability(r)
	if durErr != nil {
		respondError(w, ErrCodeValidationError, http.StatusBadRequest, durErr.Error())
		return
	}
	for name, v := range map[string]string{"X-Source": source, "X-Source-Type": sourceType, "X-Host": host, "X-Index": index} {
		if len(v) > maxHeaderValue {
			respondError(w, ErrCodeValidationError, http.StatusBadRequest,
				fmt.Sprintf("%s header exceeds maximum length of %d characters", name, maxHeaderValue))
			return
		}
	}

	maxDec, setting := s.maxDecompressedIngestBytes()
	stream, openErr := compress.Open(r.Body, "", compress.Options{
		MaxDecompressedBytes:   maxDec,
		MaxDecompressedSetting: setting,
	})
	if openErr != nil {
		respondCompressOpenError(w, openErr)
		return
	}
	defer stream.Close()
	if stream.IsParquet {
		respondError(w, ErrCodeInvalidRequest, http.StatusBadRequest,
			"request body is a Parquet file; /api/v1/ingest/raw accepts text lines",
			WithSuggestion("Send Parquet files to POST /api/v1/ingest."))
		return
	}

	conv, err := ndjson.NewText("syslog")
	if err != nil {
		respondInternalError(w, err.Error())
		return
	}
	conv.Source, conv.SourceType, conv.Host = source, sourceType, host

	ingestStart := time.Now()
	accepted, failed, expired := 0, 0, 0
	var totalBytes int64
	var maxWALSeq uint64
	var appendErr error
	readErr := conv.Read(stream, func(chunk []byte) error {
		var done colstore.Appended
		var seq uint64
		var err error
		if dur == wal.DurabilityMemory {
			done, err = s.db.AppendLinesContext(r.Context(), index, chunk)
		} else {
			done, seq, err = s.db.AppendWithDurability(r.Context(), index, chunk, colstore.Intake{Text: true}, dur)
			if seq > maxWALSeq {
				maxWALSeq = seq
			}
		}
		s.promMetrics.recordProtocol("native", done.IngestTotals(len(chunk)))
		accepted += int(done.Rows)
		failed += int(done.Rejected)
		expired += int(done.Expired)
		totalBytes += int64(len(chunk))
		if done.Rows > 0 {
			s.promMetrics.RecordIngest(int(done.Rows), len(chunk))
		}
		appendErr = err
		return err
	})
	if appendErr != nil {
		s.promMetrics.RecordIngestError()
		s.recordIngestOutcome(r.Context(), "native", index, int64(accepted), totalBytes, int64(failed+expired), time.Since(ingestStart), appendErr)
		respondIngestErrorAfter(w, appendErr, linesTaken(int64(accepted+failed+expired), "the error"))
		return
	}
	truncated := false
	if readErr != nil {
		var wire *http.MaxBytesError
		var decoded *limits.TooLargeError
		switch {
		case errors.As(readErr, &wire):
			s.recordIngestOutcome(r.Context(), "native", index, int64(accepted), totalBytes, int64(failed+expired), time.Since(ingestStart), readErr)
			respondError(w, ErrCodeInvalidRequest, http.StatusRequestEntityTooLarge,
				fmt.Sprintf("request body exceeds %d bytes", wire.Limit)+linesTaken(int64(accepted+failed+expired), "the limit"),
				WithSuggestion("Send smaller batches or raise ingest.max_body_size."))
			return
		case errors.As(readErr, &decoded):
			s.recordIngestOutcome(r.Context(), "native", index, int64(accepted), totalBytes, int64(failed+expired), time.Since(ingestStart), readErr)
			respondError(w, ErrCodeInvalidRequest, http.StatusRequestEntityTooLarge,
				decoded.Error()+linesTaken(int64(accepted+failed+expired), "the limit"),
				WithSuggestion(tooLargeSuggestion(decoded.Setting)))
			return
		case stream.Codec != compress.CodecNone:
			s.recordIngestOutcome(r.Context(), "native", index, int64(accepted), totalBytes, int64(failed+expired), time.Since(ingestStart), readErr)
			respondError(w, ErrCodeInvalidRequest, http.StatusBadRequest,
				"request body is cut short or does not decode"+linesTaken(int64(accepted+failed+expired), "that"))
			return
		}
		if accepted == 0 {
			s.recordIngestOutcome(r.Context(), "native", index, 0, totalBytes, int64(failed+expired), time.Since(ingestStart), readErr)
			respondError(w, ErrCodeInvalidRequest, http.StatusBadRequest, "request body read error")
			return
		}
		truncated = true
		slog.Warn("ingest: request body truncated", "accepted_so_far", accepted, "error", readErr.Error()) //nolint:gosec // err is from the body reader, not user-controlled
	}
	s.recordIngestOutcome(r.Context(), "native", index, int64(accepted), totalBytes, int64(failed+expired), time.Since(ingestStart), nil)

	resp := map[string]interface{}{
		"accepted": accepted,
		"failed":   failed,
		"expired":  expired,
	}
	if maxWALSeq > 0 {
		resp["wal_seq"] = maxWALSeq
	}
	if truncated {
		resp["truncated"] = true
		resp["warning"] = "Request body exceeded max_body_size limit. Some events were not processed. " +
			"Use smaller batches or increase ingest.max_body_size."
	}
	s.emitAudit(r.Context(), r, auth.AuditEvent{
		Action:       "ingest.write",
		Resource:     index,
		StatusCode:   http.StatusOK,
		RowsReturned: int64(accepted),
	})
	respondData(w, http.StatusOK, resp)
}

// isParquetMediaType reports whether Content-Type declares a Parquet payload.
func isParquetMediaType(r *http.Request) bool {
	mt, _, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
	return err == nil && mt == parquet.MediaType
}

// maxDecompressedIngestBytes returns the byte cap and setting name applied to
// magic-decompressed bodies on native ingest endpoints.
func (s *Server) maxDecompressedIngestBytes() (int64, string) {
	cfg := s.currentIngestConfig()
	if n := int64(cfg.Limits.MaxDecompressedBodyBytes); n > 0 {
		if maxBody := int64(cfg.MaxBodySize); maxBody > 0 && maxBody < n {
			return maxBody, "ingest.max_body_size"
		}
		return n, "ingest.limits.max_decompressed_body_bytes"
	}
	if maxBody := int64(cfg.MaxBodySize); maxBody > 0 {
		return maxBody, "ingest.max_body_size"
	}
	return 0, ""
}

func respondCompressOpenError(w http.ResponseWriter, err error) {
	var wire *http.MaxBytesError
	var decoded *limits.TooLargeError
	switch {
	case errors.As(err, &wire):
		respondError(w, ErrCodeInvalidRequest, http.StatusRequestEntityTooLarge,
			fmt.Sprintf("request body exceeds %d bytes", wire.Limit),
			WithSuggestion("Send smaller batches or raise ingest.max_body_size."))
	case errors.As(err, &decoded):
		respondError(w, ErrCodeInvalidRequest, http.StatusRequestEntityTooLarge,
			decoded.Error(),
			WithSuggestion(tooLargeSuggestion(decoded.Setting)))
	case errors.Is(err, compress.ErrUnsupportedCompression),
		errors.Is(err, compress.ErrBinaryInput),
		errors.Is(err, compress.ErrCompressedParquet):
		respondError(w, ErrCodeInvalidRequest, http.StatusBadRequest, err.Error())
	default:
		respondError(w, ErrCodeInvalidRequest, http.StatusBadRequest,
			"request body is cut short or does not decode")
	}
}

func tooLargeSuggestion(setting string) string {
	if setting != "" && setting != "ingest.max_body_size" {
		return fmt.Sprintf("Send smaller batches or raise %s.", setting)
	}
	return "Send smaller batches or raise ingest.max_body_size."
}

// handleIngestParquet loads a Parquet file, which the body holds whole, into
// an index as one unit, and answers with the counts that an NDJSON body
// gets and the fields whose values it kept as arrays.
func (s *Server) handleIngestParquet(w http.ResponseWriter, r *http.Request, index string, body io.Reader) {
	opts := database.ParquetOptions{}
	switch v := r.URL.Query().Get("binary_as_string"); v {
	case "", "false":
	case "true":
		opts.BinaryAsString = true
	default:
		respondError(w, ErrCodeValidationError, http.StatusBadRequest,
			fmt.Sprintf("binary_as_string must be true or false, not %q", v))
		return
	}
	if v := r.URL.Query().Get("cores"); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil || n < 1 {
			respondError(w, ErrCodeValidationError, http.StatusBadRequest,
				fmt.Sprintf("cores must be a positive integer, not %q", v))
			return
		}
		opts.Cores = n
	}
	ingestStart := time.Now()
	counted := &countingBody{r: body}
	done, err := s.db.LoadParquetFrom(r.Context(), index, counted, opts)
	if err != nil {
		s.promMetrics.RecordIngestError()
		s.recordIngestOutcome(r.Context(), "parquet_load", index, 0, counted.n, 0, time.Since(ingestStart), err)
		var wire *http.MaxBytesError
		var decoded *limits.TooLargeError
		switch {
		case errors.Is(err, database.ErrLowSpace):
			respondIngestError(w, err)
		case errors.As(err, &wire):
			respondError(w, ErrCodeInvalidRequest, http.StatusRequestEntityTooLarge,
				fmt.Sprintf("request body exceeds %d bytes; nothing was stored", wire.Limit),
				WithSuggestion("Raise ingest.max_body_size to the size of the file."))
		case errors.As(err, &decoded):
			respondError(w, ErrCodeInvalidRequest, http.StatusRequestEntityTooLarge,
				decoded.Error()+"; nothing was stored",
				WithSuggestion("Raise ingest.max_body_size to the size of the file."))
		case errors.Is(err, database.ErrBody):
			respondError(w, ErrCodeInvalidRequest, http.StatusBadRequest,
				"request body is cut short or does not decode; nothing was stored")
		case parquet.IsFileError(err):
			respondError(w, ErrCodeInvalidRequest, http.StatusBadRequest,
				fmt.Sprintf("the body is not a Parquet file that loads: %v; nothing was stored", err))
		default:
			respondIngestError(w, err)
		}
		return
	}
	s.promMetrics.recordProtocol("native", colstore.IngestTotals{Events: done.Rows, Bytes: counted.n, Refused: done.Expired})
	s.promMetrics.RecordIngest(int(done.Rows), int(counted.n))
	s.recordIngestOutcome(r.Context(), "parquet_load", index, done.Rows, counted.n, done.Expired, time.Since(ingestStart), nil)
	resp := map[string]interface{}{
		"accepted": done.Rows,
		"failed":   0,
		"expired":  done.Expired,
	}
	if len(done.Combined) > 0 {
		resp["combined_fields"] = done.Combined
	}
	if len(done.Folded) > 0 {
		resp["folded_into_time"] = done.Folded
	}
	respondData(w, http.StatusOK, resp)
}

// countingBody counts the bytes read through it.
type countingBody struct {
	r io.Reader
	n int64
}

func (c *countingBody) Read(p []byte) (int, error) {
	n, err := c.r.Read(p)
	c.n += int64(n)

	return n, err
}
