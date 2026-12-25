package chhttp

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/lynxbase/lynxdb/pkg/api/transport"
	"github.com/lynxbase/lynxdb/pkg/colstore"
	"github.com/lynxbase/lynxdb/pkg/colstore/exec"
	"github.com/lynxbase/lynxdb/pkg/database"
	"github.com/lynxbase/lynxdb/pkg/engine/columnar"
	"github.com/lynxbase/lynxdb/pkg/engine/physical"
	"github.com/lynxbase/lynxdb/pkg/ir"
	"github.com/lynxbase/lynxdb/pkg/lake"
	"github.com/lynxbase/lynxdb/pkg/lake/indexer"
	"github.com/lynxbase/lynxdb/pkg/load"
	"github.com/lynxbase/lynxdb/pkg/mem"
	"github.com/lynxbase/lynxdb/pkg/objstore"
	"github.com/lynxbase/lynxdb/pkg/query"
	"github.com/lynxbase/lynxdb/pkg/spill"
	"github.com/lynxbase/lynxdb/pkg/sql/ast"
	"github.com/lynxbase/lynxdb/pkg/sql/parser"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

// ClickHouse error codes matching ClickHouse's src/Common/ErrorCodes.cpp.
const (
	chCodeBadArguments             = 36
	chCodeUnknownIdentifier        = 47
	chCodeNotImplemented           = 48
	chCodeLogicalError             = 49
	chCodeTypeMismatch             = 53
	chCodeUnknownTable             = 60
	chCodeSyntaxError              = 62
	chCodeUnknownFormat            = 73
	chCodeTimeoutExceeded          = 159
	chCodeTooManySimultaneousQuery = 202
	chCodeMemoryLimitExceeded      = 241
	chCodeAccessDenied             = 497
	chCodeAuthenticationFailed     = 516
)

// Config configures a ClickHouse HTTP protocol Handler.
type Config struct {
	Executor           transport.QueryExecutor
	Authenticator      transport.SessionAuthenticator
	MaxQueryLength     int
	Logger             *slog.Logger
	SessionFromRequest func(*http.Request, *transport.Session) (*transport.Session, error)
}

// Handler serves ClickHouse HTTP protocol queries over transport.QueryExecutor.
type Handler struct {
	exec               transport.QueryExecutor
	streamExec         transport.StreamingQueryExecutor
	tableLister        transport.TableLister
	auth               transport.SessionAuthenticator
	maxQueryLength     int
	logger             *slog.Logger
	sessionFromRequest func(*http.Request, *transport.Session) (*transport.Session, error)
	querySeq           atomic.Uint64
}

// NewHandler constructs a ClickHouse HTTP protocol handler.
func NewHandler(cfg Config) *Handler {
	logger := cfg.Logger
	if logger == nil {
		logger = slog.Default()
	}
	h := &Handler{
		exec:               cfg.Executor,
		auth:               cfg.Authenticator,
		maxQueryLength:     cfg.MaxQueryLength,
		logger:             logger,
		sessionFromRequest: cfg.SessionFromRequest,
	}
	if se, ok := cfg.Executor.(transport.StreamingQueryExecutor); ok {
		h.streamExec = se
	}
	if tl, ok := cfg.Executor.(transport.TableLister); ok {
		h.tableLister = tl
	}
	return h
}

// ServeHTTP dispatches ClickHouse HTTP requests (/ping, /ch/ping, /, /ch).
func (h *Handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if isPingPath(r.URL.Path) {
		if r.Method != http.MethodGet && r.Method != http.MethodHead {
			writeCHError(w, http.StatusMethodNotAllowed, chCodeBadArguments, "Method not allowed")
			return
		}
		w.Header().Set("Content-Type", "text/plain; charset=UTF-8")
		w.WriteHeader(http.StatusOK)
		if r.Method == http.MethodGet {
			_, _ = w.Write([]byte("Ok.\n"))
		}
		return
	}

	if r.Method != http.MethodGet && r.Method != http.MethodPost {
		writeCHError(w, http.StatusMethodNotAllowed, chCodeBadArguments, "Method not allowed; use GET or POST")
		return
	}

	sess, ok := h.authenticate(w, r)
	if !ok {
		return
	}
	restricted := sess != nil && sess.Policy.Active()

	rawSQL, ok := h.readQueryText(w, r)
	if !ok {
		return
	}

	cleanSQL, sqlFmt := stripTrailingFormat(rawSQL)
	if cleanSQL == "" {
		writeCHError(w, http.StatusBadRequest, chCodeSyntaxError, "Empty query")
		return
	}

	params := r.URL.Query()
	fmtName := sqlFmt
	if fmtName == "" {
		fmtName = params.Get("default_format")
	}
	if fmtName == "" {
		fmtName = r.Header.Get("X-ClickHouse-Format")
	}
	format, err := ParseFormat(fmtName)
	if err != nil {
		writeCHError(w, http.StatusBadRequest, chCodeUnknownFormat, err.Error())
		return
	}

	timeoutNS, maxMemBytes, err := parseCHSettings(params)
	if err != nil {
		writeCHError(w, http.StatusBadRequest, chCodeBadArguments, err.Error())
		return
	}

	queryID := params.Get("query_id")
	if queryID == "" {
		queryID = r.Header.Get("X-Request-ID")
	}
	if queryID == "" {
		queryID = fmt.Sprintf("ch-%x-%04x", time.Now().UnixNano()>>20, h.querySeq.Add(1)&0xFFFF)
	}
	w.Header().Set("X-ClickHouse-Query-Id", queryID)
	w.Header().Set("X-Query-ID", queryID)

	if handled := h.tryShowTables(w, r, sess, cleanSQL, format); handled {
		return
	}

	req := transport.QueryRequest{
		QueryID:   queryID,
		Text:      cleanSQL,
		Dialect:   query.DialectSQL,
		Timeout:   timeoutNS,
		MaxMemory: maxMemBytes,
	}

	if h.streamExec != nil {
		var wroteHeaders bool
		err = h.streamExec.ExecuteInto(r.Context(), sess, req, func(res *columnar.Result, _ *query.Compiled, elapsed time.Duration) error {
			wroteHeaders = true
			return h.writeResultResponse(r.Context(), w, res, format, elapsed)
		})
		if err != nil && !wroteHeaders {
			h.writeQueryError(w, err, restricted)
		}
		return
	}

	start := time.Now()
	res, _, err := h.exec.Execute(r.Context(), sess, req)
	if err != nil {
		h.writeQueryError(w, err, restricted)
		return
	}
	_ = h.writeResultResponse(r.Context(), w, res, format, time.Since(start))
}

func isPingPath(path string) bool {
	return path == "/ping" || path == "/ch/ping"
}

func (h *Handler) authenticate(w http.ResponseWriter, r *http.Request) (*transport.Session, bool) {
	var sess *transport.Session
	if h.auth != nil {
		token, err := extractCHToken(r)
		if err != nil {
			w.Header().Set("WWW-Authenticate", `Basic realm="lynxdb", charset="UTF-8"`)
			writeCHError(w, http.StatusUnauthorized, chCodeAuthenticationFailed, err.Error())
			return nil, false
		}
		sess, err = h.auth.Authenticate(r.Context(), token)
		if err != nil {
			if errors.Is(err, transport.ErrForbidden) {
				writeCHError(w, http.StatusForbidden, chCodeAccessDenied, err.Error())
			} else {
				w.Header().Set("WWW-Authenticate", `Basic realm="lynxdb", charset="UTF-8"`)
				writeCHError(w, http.StatusUnauthorized, chCodeAuthenticationFailed, err.Error())
			}
			return nil, false
		}
	}
	if h.sessionFromRequest != nil {
		var err error
		sess, err = h.sessionFromRequest(r, sess)
		if err != nil {
			if errors.Is(err, transport.ErrForbidden) {
				writeCHError(w, http.StatusForbidden, chCodeAccessDenied, err.Error())
			} else {
				writeCHError(w, http.StatusBadRequest, chCodeBadArguments, err.Error())
			}
			return nil, false
		}
	}
	return sess, true
}

// extractCHToken extracts credentials in ClickHouse HTTP order:
// Authorization: Bearer <key>, Authorization: Basic <user:password>,
// X-ClickHouse-Key header, or URL ?password=<key>.
func extractCHToken(r *http.Request) (string, error) {
	if authz := r.Header.Get("Authorization"); authz != "" {
		switch {
		case strings.HasPrefix(authz, "Bearer "):
			tok := strings.TrimSpace(authz[7:])
			if tok == "" {
				return "", transport.ErrInvalidToken
			}
			return tok, nil
		case strings.HasPrefix(authz, "Basic "):
			decoded, err := base64.StdEncoding.DecodeString(strings.TrimSpace(authz[6:]))
			if err != nil {
				return "", transport.ErrInvalidToken
			}
			parts := strings.SplitN(string(decoded), ":", 2)
			if len(parts) != 2 || parts[1] == "" {
				return "", transport.ErrInvalidToken
			}
			return parts[1], nil
		default:
			return "", transport.ErrInvalidToken
		}
	}
	if key := strings.TrimSpace(r.Header.Get("X-ClickHouse-Key")); key != "" {
		return key, nil
	}
	if pwd := strings.TrimSpace(r.URL.Query().Get("password")); pwd != "" {
		return pwd, nil
	}
	return "", transport.ErrAuthRequired
}

func (h *Handler) readQueryText(w http.ResponseWriter, r *http.Request) (string, bool) {
	qParam := r.URL.Query().Get("query")
	var bodyStr string
	if r.Method == http.MethodPost && r.Body != nil {
		var reader io.Reader = r.Body
		if h.maxQueryLength > 0 {
			reader = io.LimitReader(r.Body, int64(h.maxQueryLength)+1)
		}
		raw, err := io.ReadAll(reader)
		if err != nil {
			writeCHError(w, http.StatusBadRequest, chCodeBadArguments, "failed to read request body: "+err.Error())
			return "", false
		}
		bodyStr = string(raw)
	}

	var combined string
	switch {
	case qParam != "" && bodyStr != "":
		combined = qParam + "\n" + bodyStr
	case qParam != "":
		combined = qParam
	default:
		combined = bodyStr
	}
	combined = strings.TrimSpace(combined)
	if h.maxQueryLength > 0 && len(combined) > h.maxQueryLength {
		writeCHError(w, http.StatusBadRequest, chCodeBadArguments,
			fmt.Sprintf("query length %d exceeds maximum allowed length of %d bytes", len(combined), h.maxQueryLength))
		return "", false
	}
	return combined, true
}

func parseCHSettings(params map[string][]string) (timeoutNS, maxMemBytes int64, err error) {
	if vals := params["max_execution_time"]; len(vals) > 0 && strings.TrimSpace(vals[0]) != "" {
		secs, perr := strconv.ParseFloat(strings.TrimSpace(vals[0]), 64)
		if perr != nil || math.IsNaN(secs) || math.IsInf(secs, 0) || secs < 0 {
			return 0, 0, fmt.Errorf("invalid max_execution_time %q: expected non-negative number of seconds", vals[0])
		}
		if secs > 0 {
			if secs > float64(math.MaxInt64/int64(time.Second)) {
				timeoutNS = math.MaxInt64
			} else {
				timeoutNS = int64(secs * float64(time.Second))
			}
		}
	}
	if vals := params["max_memory_usage"]; len(vals) > 0 && strings.TrimSpace(vals[0]) != "" {
		bytes, perr := strconv.ParseInt(strings.TrimSpace(vals[0]), 10, 64)
		if perr != nil || bytes < 0 {
			return 0, 0, fmt.Errorf("invalid max_memory_usage %q: expected non-negative integer bytes", vals[0])
		}
		maxMemBytes = bytes
	}
	return timeoutNS, maxMemBytes, nil
}

func (h *Handler) tryShowTables(w http.ResponseWriter, r *http.Request, sess *transport.Session, sqlText string, format Format) bool {
	if !startsWithShowTables(sqlText) {
		return false
	}
	stmt, err := parser.Parse(sqlText)
	if err != nil {
		return false
	}
	show, ok := stmt.(*ast.ShowTablesStmt)
	if !ok {
		return false
	}
	if h.tableLister == nil {
		writeCHError(w, http.StatusBadRequest, chCodeNotImplemented, "SHOW TABLES is not supported by this executor")
		return true
	}

	start := time.Now()
	names, err := h.tableLister.ListTables(r.Context(), sess)
	if err != nil {
		h.writeQueryError(w, err, sess != nil && sess.Policy.Active())
		return true
	}
	sort.Strings(names)
	if show.Like != "" {
		filtered := names[:0]
		for _, n := range names {
			if matchSQLLike(n, show.Like) {
				filtered = append(filtered, n)
			}
		}
		names = filtered
	}

	res := buildSingleStringColumnResult("name", names)
	_ = h.writeResultResponse(r.Context(), w, res, format, time.Since(start))
	return true
}

func buildSingleStringColumnResult(colName string, values []string) *columnar.Result {
	vals := make([]exec.Value, len(values))
	for i, v := range values {
		vals[i] = exec.Value{Kind: vec.KindString, Bytes: []byte(v)}
	}
	col := exec.NewColumn(colName, false, vals)
	table := &exec.Result{
		Columns: []exec.Column{col},
		Rows:    len(values),
	}
	schema := ir.ClosedSchema(ir.Column{Name: colName, Type: ir.String})
	return columnar.NewTableResult(table, schema, []string{colName})
}

func (h *Handler) writeResultResponse(ctx context.Context, w http.ResponseWriter, res *columnar.Result, format Format, elapsed time.Duration) error {
	var readRows, readBytes int64
	if st, ok := res.Stats(); ok {
		readRows = st.RowsMatched
		readBytes = st.HeldBytes
	}
	summary := Summary{
		ReadRows:   readRows,
		ReadBytes:  readBytes,
		ResultRows: int64(res.Len()),
		ElapsedNS:  elapsed.Nanoseconds(),
	}

	w.Header().Set("Content-Type", format.ContentType())
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.Header().Set("X-ClickHouse-Format", format.CanonicalName())
	w.Header().Set("X-ClickHouse-Summary", formatSummaryHeader(summary))
	w.WriteHeader(http.StatusOK)

	if err := WriteResult(ctx, w, res, format, summary); err != nil {
		if ctx.Err() == nil {
			h.logger.Warn("chhttp: stream write failed", "error", err)
		}
		return err
	}
	return nil
}

func formatSummaryHeader(s Summary) string {
	var buf [160]byte
	b := buf[:0]
	b = append(b, `{"read_rows":"`...)
	b = strconv.AppendInt(b, s.ReadRows, 10)
	b = append(b, `","read_bytes":"`...)
	b = strconv.AppendInt(b, s.ReadBytes, 10)
	b = append(b, `","result_rows":"`...)
	b = strconv.AppendInt(b, s.ResultRows, 10)
	b = append(b, `","elapsed_ns":"`...)
	b = strconv.AppendInt(b, s.ElapsedNS, 10)
	b = append(b, `"}`...)
	return string(b)
}

func (h *Handler) writeQueryError(w http.ResponseWriter, err error, restricted bool) {
	status, code, msg := mapCHError(err, restricted)
	if status == http.StatusTooManyRequests {
		retryAfter := 1
		if ae, ok := errors.AsType[*database.AdmissionError](err); ok && ae.RetryAfter > 0 {
			retryAfter = ae.RetryAfter
		}
		w.Header().Set("Retry-After", strconv.Itoa(retryAfter))
	}
	writeCHError(w, status, code, msg)
}

func writeCHError(w http.ResponseWriter, status, code int, msg string) {
	w.Header().Set("Content-Type", "text/plain; charset=UTF-8")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.Header().Set("X-ClickHouse-Exception-Code", strconv.Itoa(code))
	w.WriteHeader(status)
	_, _ = fmt.Fprintf(w, "Code: %d. DB::Exception: %s\n", code, msg)
}

func mapCHError(err error, restricted bool) (status, code int, msg string) {
	var ce query.CompileError
	if errors.As(err, &ce) {
		switch ce.ErrorKind() {
		case "syntax":
			return http.StatusBadRequest, chCodeSyntaxError, ce.Error()
		case "type":
			return http.StatusBadRequest, chCodeTypeMismatch, ce.Error()
		case "semantic":
			return http.StatusBadRequest, chCodeUnknownIdentifier, ce.Error()
		case "unsupported_command", "unsupported_function", "unsupported_feature":
			return http.StatusBadRequest, chCodeNotImplemented, ce.Error()
		default:
			return http.StatusBadRequest, chCodeSyntaxError, ce.Error()
		}
	}

	var me *mem.LimitError
	var ue *physical.UnsupportedError
	var internal *database.QueryInternalError
	switch {
	case errors.Is(err, transport.ErrAuthRequired), errors.Is(err, transport.ErrInvalidToken):
		return http.StatusUnauthorized, chCodeAuthenticationFailed, err.Error()
	case errors.Is(err, transport.ErrForbidden), errors.Is(err, load.ErrForbidden),
		errors.Is(err, database.ErrSystemFlushForbidden), errors.Is(err, database.ErrLakeIndexerForbidden):
		return http.StatusForbidden, chCodeAccessDenied, err.Error()
	case errors.Is(err, transport.ErrValidation), errors.Is(err, transport.ErrQueryTooLarge),
		errors.Is(err, database.ErrTimeRangeTooWide),
		errors.Is(err, load.ErrNoMatch), errors.Is(err, load.ErrInvalidSpec),
		errors.Is(err, lake.ErrInvalidTable), errors.Is(err, lake.ErrUnsupportedFormat),
		errors.Is(err, indexer.ErrIndexerExists), errors.Is(err, indexer.ErrIndexerReadOnly),
		errors.Is(err, indexer.ErrInvalidIndexer):
		if restricted && errors.Is(err, database.ErrTimeRangeTooWide) {
			if tre, ok := errors.AsType[*database.TimeRangeError](err); ok && tre.Index != "" {
				cp := *tre
				cp.Index = ""
				return http.StatusBadRequest, chCodeBadArguments, cp.Error()
			}
		}
		return http.StatusBadRequest, chCodeBadArguments, err.Error()
	case errors.Is(err, database.ErrTooManyQueries):
		return http.StatusTooManyRequests, chCodeTooManySimultaneousQuery, err.Error()
	case errors.Is(err, context.DeadlineExceeded):
		if restricted {
			return http.StatusGatewayTimeout, chCodeTimeoutExceeded, "restricted query timed out"
		}
		return http.StatusGatewayTimeout, chCodeTimeoutExceeded, err.Error()
	case errors.As(err, &me):
		if restricted {
			if me.Total {
				return http.StatusInternalServerError, chCodeMemoryLimitExceeded, "restricted query exceeded query.max_total_memory"
			}
			return http.StatusInternalServerError, chCodeMemoryLimitExceeded, "restricted query exceeded query.max_memory"
		}
		return http.StatusInternalServerError, chCodeMemoryLimitExceeded, err.Error()
	case errors.Is(err, spill.ErrSpillDiskFull):
		if restricted {
			return http.StatusInternalServerError, chCodeMemoryLimitExceeded, "restricted query exceeded storage.max_spill_bytes"
		}
		return http.StatusInternalServerError, chCodeMemoryLimitExceeded, err.Error()
	case errors.As(err, &ue):
		return http.StatusBadRequest, chCodeNotImplemented, err.Error()
	case errors.Is(err, columnar.ErrNoIndex), errors.Is(err, lake.ErrTableNotFound),
		errors.Is(err, indexer.ErrIndexerNotFound):
		return http.StatusNotFound, chCodeUnknownTable, err.Error()
	case errors.Is(err, colstore.ErrS3Unavailable), errors.Is(err, objstore.ErrUnavailable),
		errors.Is(err, columnar.ErrIndexUnavailable):
		return http.StatusServiceUnavailable, chCodeLogicalError, err.Error()
	case errors.As(err, &internal):
		return http.StatusInternalServerError, chCodeLogicalError, internal.Error()
	default:
		if restricted {
			return http.StatusInternalServerError, chCodeLogicalError, "restricted query execution failed"
		}
		return http.StatusInternalServerError, chCodeLogicalError, err.Error()
	}
}

// stripTrailingFormat removes a top-level trailing `FORMAT <Fmt>` clause
// (allowing trailing whitespace, comments, and semicolons) without modifying
// string literals, comments, or `EXPLAIN FORMAT ... SELECT ...`.
func stripTrailingFormat(src string) (queryText, formatName string) {
	type tok struct {
		start int
		end   int
		word  bool
	}
	var prev2, prev1, last tok
	depth := 0
	i := 0
	n := len(src)

	for i < n {
		c := src[i]
		switch {
		case c == ' ' || c == '\t' || c == '\n' || c == '\r':
			i++
		case c == '-' && i+1 < n && src[i+1] == '-':
			i += 2
			for i < n && src[i] != '\n' {
				i++
			}
		case c == '/' && i+1 < n && src[i+1] == '*':
			i += 2
			for i+1 < n && !(src[i] == '*' && src[i+1] == '/') {
				i++
			}
			if i+1 < n {
				i += 2
			} else {
				i = n
			}
		case c == '\'' || c == '"' || c == '`':
			quote := c
			start := i
			i++
			for i < n {
				if src[i] == '\\' && quote == '\'' && i+1 < n {
					i += 2
					continue
				}
				if src[i] == quote {
					if i+1 < n && src[i+1] == quote {
						i += 2
						continue
					}
					i++
					break
				}
				i++
			}
			if depth == 0 {
				prev2, prev1, last = prev1, last, tok{start: start, end: i}
			}
		case c == '(':
			if depth == 0 {
				prev2, prev1, last = prev1, last, tok{start: i, end: i + 1}
			}
			depth++
			i++
		case c == ')':
			if depth > 0 {
				depth--
			}
			if depth == 0 {
				prev2, prev1, last = prev1, last, tok{start: i, end: i + 1}
			}
			i++
		case c == ';':
			i++
		case isIdentStart(c):
			start := i
			i++
			for i < n && isIdentCont(src[i]) {
				i++
			}
			if depth == 0 {
				prev2, prev1, last = prev1, last, tok{start: start, end: i, word: true}
			}
		default:
			start := i
			i++
			if depth == 0 {
				prev2, prev1, last = prev1, last, tok{start: start, end: i}
			}
		}
	}

	if prev1.word && last.word && strings.EqualFold(src[prev1.start:prev1.end], "FORMAT") {
		// Guard against malformed "EXPLAIN FORMAT JSON" without a query body.
		if !prev2.word || !strings.EqualFold(src[prev2.start:prev2.end], "EXPLAIN") {
			return strings.TrimSpace(src[:prev1.start]), src[last.start:last.end]
		}
	}
	return strings.TrimSpace(src), ""
}

func isIdentStart(b byte) bool {
	return (b >= 'a' && b <= 'z') || (b >= 'A' && b <= 'Z') || b == '_'
}

func isIdentCont(b byte) bool {
	return isIdentStart(b) || (b >= '0' && b <= '9')
}

func startsWithShowTables(s string) bool {
	w1, rest := nextSQLWord(s)
	if !strings.EqualFold(w1, "SHOW") {
		return false
	}
	w2, _ := nextSQLWord(rest)
	return strings.EqualFold(w2, "TABLES")
}

func nextSQLWord(s string) (string, string) {
	i := 0
	for i < len(s) {
		switch {
		case s[i] == ' ' || s[i] == '\t' || s[i] == '\n' || s[i] == '\r':
			i++
		case s[i] == '-' && i+1 < len(s) && s[i+1] == '-':
			i += 2
			for i < len(s) && s[i] != '\n' {
				i++
			}
		case s[i] == '/' && i+1 < len(s) && s[i+1] == '*':
			i += 2
			for i+1 < len(s) && !(s[i] == '*' && s[i+1] == '/') {
				i++
			}
			if i+1 < len(s) {
				i += 2
			} else {
				return "", ""
			}
		default:
			start := i
			for i < len(s) && isIdentCont(s[i]) {
				i++
			}
			return s[start:i], s[i:]
		}
	}
	return "", ""
}

// matchSQLLike evaluates SQL LIKE pattern matching (% = any sequence, _ = single char).
func matchSQLLike(s, pattern string) bool {
	si, pi := 0, 0
	starIdx, matchIdx := -1, 0
	for si < len(s) {
		if pi < len(pattern) && (pattern[pi] == '_' || pattern[pi] == s[si]) {
			si++
			pi++
		} else if pi < len(pattern) && pattern[pi] == '%' {
			starIdx = pi
			matchIdx = si
			pi++
		} else if starIdx != -1 {
			pi = starIdx + 1
			matchIdx++
			si = matchIdx
		} else {
			return false
		}
	}
	for pi < len(pattern) && pattern[pi] == '%' {
		pi++
	}
	return pi == len(pattern)
}
