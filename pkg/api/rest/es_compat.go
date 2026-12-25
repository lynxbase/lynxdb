package rest

import (
	"bufio"
	"bytes"
	"compress/gzip"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/lynxbase/lynxdb/pkg/auth"
	"github.com/lynxbase/lynxdb/pkg/colstore"
	"github.com/lynxbase/lynxdb/pkg/colstore/wal"
	"github.com/lynxbase/lynxdb/pkg/config"
	"github.com/lynxbase/lynxdb/pkg/database"
	"github.com/lynxbase/lynxdb/pkg/engine/columnar"
	"github.com/lynxbase/lynxdb/pkg/ingest/limits"
)

// setESHeaders sets standard Elasticsearch compatibility headers.
// Filebeat 8.x checks X-Elastic-Product and rejects responses without it.
func setESHeaders(w http.ResponseWriter) {
	w.Header().Set("X-Elastic-Product", "Elasticsearch")
}

// decompressBody returns an io.ReadCloser that decompresses the request body
// if Content-Encoding is gzip, or returns r.Body unchanged otherwise.
// The caller must close the returned reader.
func decompressBody(r *http.Request) (io.ReadCloser, error) {
	if r.Header.Get("Content-Encoding") != "gzip" {
		return r.Body, nil
	}
	gz, err := gzip.NewReader(r.Body)
	if err != nil {
		return nil, fmt.Errorf("gzip decode: %w", err)
	}
	return gz, nil
}

type esBulkAction struct {
	Index  *esBulkActionMeta `json:"index,omitempty"`
	Create *esBulkActionMeta `json:"create,omitempty"`
	Update *esBulkActionMeta `json:"update,omitempty"`
	Delete *esBulkActionMeta `json:"delete,omitempty"`
}

type esBulkActionMeta struct {
	Index string `json:"_index"`
	ID    string `json:"_id"`
	Type  string `json:"_type"` // ignored

	indexSet bool
}

func (m *esBulkActionMeta) UnmarshalJSON(data []byte) error {
	type alias esBulkActionMeta
	var raw map[string]json.RawMessage
	if err := json.Unmarshal(data, &raw); err != nil {
		return err
	}
	var a alias
	if v, ok := raw["_index"]; ok {
		a.indexSet = true
		if err := json.Unmarshal(v, &a.Index); err != nil {
			return fmt.Errorf("_index must be a string")
		}
	}
	if v, ok := raw["_id"]; ok {
		if err := json.Unmarshal(v, &a.ID); err != nil {
			return fmt.Errorf("_id must be a string")
		}
	}
	if v, ok := raw["_type"]; ok {
		if err := json.Unmarshal(v, &a.Type); err != nil {
			return fmt.Errorf("_type must be a string")
		}
	}

	*m = esBulkActionMeta(a)
	return nil
}

func (a *esBulkAction) meta() (*esBulkActionMeta, string) {
	if a.Index != nil {
		return a.Index, "index"
	}
	if a.Create != nil {
		return a.Create, "create"
	}
	if a.Update != nil {
		return a.Update, "update"
	}
	if a.Delete != nil {
		return a.Delete, "delete"
	}

	return nil, ""
}

type esBulkResponse struct {
	Took   int64              `json:"took"`
	Errors bool               `json:"errors"`
	Items  []esBulkItemResult `json:"items"`
}

type esBulkItemResult struct {
	Index  *esBulkItemStatus `json:"index,omitempty"`
	Create *esBulkItemStatus `json:"create,omitempty"`
}

type esBulkItemStatus struct {
	ID     string           `json:"_id"`
	Index  string           `json:"_index"`
	Status int              `json:"status"`
	Result string           `json:"result,omitempty"`
	Error  *esBulkItemError `json:"error,omitempty"`
}

type esBulkItemError struct {
	Type   string `json:"type"`
	Reason string `json:"reason"`
}

type esIndexDocResponse struct {
	ID     string `json:"_id"`
	Index  string `json:"_index"`
	Result string `json:"result"`
}

func generateESDocID() string {
	b := make([]byte, 12)
	if _, err := rand.Read(b); err != nil {
		return fmt.Sprintf("lynxdb-%d", time.Now().UnixNano())
	}

	return hex.EncodeToString(b)
}

func validateESIndexName(indexName string) (string, error) {
	if indexName == "" {
		return "", fmt.Errorf("index name is empty")
	}
	if len(indexName) > 255 {
		return "", fmt.Errorf("index name %q exceeds 255 bytes", indexName)
	}
	if indexName == "." || indexName == ".." || strings.Contains(indexName, "..") {
		return "", fmt.Errorf("index name %q contains path traversal", indexName)
	}
	if strings.ContainsAny(indexName, `/\`) {
		return "", fmt.Errorf("index name %q must not contain path separators", indexName)
	}
	if strings.HasPrefix(indexName, "-") || strings.HasPrefix(indexName, "_") || strings.HasPrefix(indexName, "+") ||
		strings.HasPrefix(indexName, ".") {
		return "", fmt.Errorf("index name %q starts with an unsupported character", indexName)
	}
	for _, ch := range indexName {
		switch {
		case ch >= 'a' && ch <= 'z':
		case ch >= '0' && ch <= '9':
		case ch == '.' || ch == '_' || ch == '-':
		default:
			return "", fmt.Errorf("index name %q contains unsupported character %q", indexName, ch)
		}
	}

	return indexName, nil
}

// esIndexDocs gathers the documents of a bulk request bound for one index
// and the item slots they answer.
type esIndexDocs struct {
	docs  []byte
	items []esPendingItem
}

// esPendingItem is a document waiting for its append; itemIdx is its slot
// in the items of the response, which keep the order of the request.
type esPendingItem struct {
	action  string
	docID   string
	itemIdx int
}

func respondESError(w http.ResponseWriter, status int, errType, reason string) {
	respondJSON(w, status, map[string]interface{}{
		"error":  map[string]interface{}{"type": errType, "reason": reason},
		"status": status,
	})
}

func (s *Server) esIngestDisabled(w http.ResponseWriter) bool {
	if esCompatEnabled(s.currentIngestConfig()) {
		return false
	}
	w.Header().Set("Retry-After", "5")
	respondESError(w, http.StatusServiceUnavailable, "unavailable", "Elasticsearch compatibility ingest is disabled")

	return true
}

// esDocument reports whether line is a JSON object.
func esDocument(line []byte) bool {
	return len(line) > 0 && line[0] == '{' && json.Valid(line)
}

// handleESBulk takes an Elasticsearch bulk body: it drops the action lines
// and appends each document line, as it is, to the index its action names,
// else the index or data stream of the URL, else the default index.
func (s *Server) handleESBulk(w http.ResponseWriter, r *http.Request) {
	setESHeaders(w)
	if s.esIngestDisabled(w) {
		return
	}
	if !s.requireESIngestKey(w, r) {
		return
	}
	contentType := strings.ToLower(strings.TrimSpace(strings.Split(r.Header.Get("Content-Type"), ";")[0]))
	if contentType != "" && contentType != "application/x-ndjson" && contentType != "application/json" {
		respondESError(w, http.StatusBadRequest, "content_type_exception",
			"bulk endpoint requires application/x-ndjson or application/json")
		return
	}
	dur, durErr := s.requestDurability(r)
	if durErr != nil {
		respondESError(w, http.StatusBadRequest, "illegal_argument_exception", durErr.Error())
		return
	}

	start := time.Now()
	metricResult := "error"
	defer func() {
		s.promMetrics.RecordESBulkRequest(metricResult, time.Since(start).Seconds())
	}()

	defaultIndex := database.DefaultSource
	if name := r.PathValue("index"); name != "" {
		defaultIndex = name
	} else if name := r.PathValue("data_stream"); name != "" {
		defaultIndex = name
	}

	body, err := decompressBody(r)
	if err != nil {
		respondESError(w, http.StatusBadRequest, "mapper_parsing_exception",
			fmt.Sprintf("failed to decompress request body: %v", err))
		return
	}
	defer body.Close()

	maxLineBytes := s.currentIngestConfig().MaxLineBytes
	if maxLineBytes <= 0 {
		maxLineBytes = 1 << 20
	}
	scanner := bufio.NewScanner(body)
	scanner.Buffer(make([]byte, 64*1024), maxLineBytes+2) // allow CRLF after a full line
	scanner.Split(func(data []byte, atEOF bool) (int, []byte, error) {
		n, line, err := bufio.ScanLines(data, atEOF)
		if len(line) > maxLineBytes {
			return 0, nil, bufio.ErrTooLong
		}
		return n, line, err
	})

	var items []esBulkItemResult
	byIndex := map[string]*esIndexDocs{}
	var order []string
	hasErrors := false
	forbiddenCount := 0
	var firstForbiddenReason string
	// A valid item later in the same request can create the target index.
	// Wait for appends before attributing rejected items to live indexes.
	refused := make(map[string]int)
	defer func() {
		for index, n := range refused {
			s.recordRefused("bulk", index, n)
		}
	}()
	reject := func(action, index, id string, status int, errType, reason string) {
		target := index
		if target == "" {
			target = defaultIndex
		}
		refused[target]++
		items = append(items, makeErrorItem(action, index, id, status, errType, reason))
		s.recordESBulkItem(action, "rejected")
		hasErrors = true
	}

	for scanner.Scan() {
		actionLine := bytes.TrimSpace(scanner.Bytes())
		if len(actionLine) == 0 {
			continue
		}

		var action esBulkAction
		if err := json.Unmarshal(actionLine, &action); err != nil {
			reject("index", "", "", http.StatusBadRequest, "mapper_parsing_exception",
				fmt.Sprintf("malformed action line: %v", err))
			scanner.Scan()
			continue
		}
		meta, actionName := action.meta()
		switch {
		case meta == nil:
			reject("index", "", "", http.StatusBadRequest, "mapper_parsing_exception", "no recognized action")
			scanner.Scan()
			continue
		case actionName == "update":
			reject("index", meta.Index, meta.ID, http.StatusBadRequest,
				"action_request_validation_exception", "update action is not supported")
			scanner.Scan()
			continue
		case actionName == "delete":
			reject("index", meta.Index, meta.ID, http.StatusBadRequest,
				"action_request_validation_exception", "delete action is not supported")
			continue
		}

		if !scanner.Scan() {
			reject(actionName, meta.Index, meta.ID, http.StatusBadRequest,
				"mapper_parsing_exception", "missing data line after action")
			continue
		}
		doc := bytes.TrimSpace(scanner.Bytes())
		if !esDocument(doc) {
			reject(actionName, meta.Index, meta.ID, http.StatusBadRequest,
				"mapper_parsing_exception", "data line is not a JSON object")
			continue
		}
		index := defaultIndex
		if meta.indexSet {
			index = meta.Index
		}
		if _, err := validateESIndexName(index); err != nil {
			reject(actionName, index, meta.ID, http.StatusBadRequest, "invalid_index_name_exception", err.Error())
			continue
		}
		if !s.canWriteIndexCtx(r.Context(), index) {
			reason := fmt.Sprintf("this key may not write to index %s", index)
			if auth.IsSystemIndex(index) {
				reason = fmt.Sprintf("cannot write to reserved system table %s", index)
			}
			if firstForbiddenReason == "" {
				firstForbiddenReason = reason
			}
			forbiddenCount++
			s.emitAudit(r.Context(), r, auth.AuditEvent{
				Action:     "ingest.reject",
				Resource:   index,
				StatusCode: http.StatusForbidden,
				ErrorCode:  string(ErrCodeForbidden),
			})
			reject(actionName, index, meta.ID, http.StatusForbidden, "security_exception", reason)
			continue
		}

		docID := meta.ID
		if docID == "" {
			docID = generateESDocID()
		}
		d := byIndex[index]
		if d == nil {
			d = &esIndexDocs{}
			byIndex[index] = d
			order = append(order, index)
		}
		d.docs = append(append(d.docs, doc...), '\n')
		d.items = append(d.items, esPendingItem{action: actionName, docID: docID, itemIdx: len(items)})
		items = append(items, esBulkItemResult{})
	}
	if err := scanner.Err(); err != nil {
		for index, d := range byIndex {
			refused[index] += len(d.items)
		}
		if limits.IsTooLarge(err) {
			respondESError(w, http.StatusRequestEntityTooLarge, "request_entity_too_large", err.Error())
			return
		}
		respondESError(w, http.StatusBadRequest, "mapper_parsing_exception", err.Error())
		return
	}
	if len(order) == 0 && forbiddenCount > 0 && forbiddenCount == len(items) {
		respondESError(w, http.StatusForbidden, "security_exception", firstForbiddenReason)
		return
	}
	if s.quotaEnforcer != nil && len(order) > 0 {
		for _, index := range order {
			if err := s.admitIngestQuota(r.Context(), r, index, int64(len(byIndex[index].docs))); err != nil {
				w.Header().Set("Retry-After", "1")
				respondESError(w, http.StatusTooManyRequests, "es_rejected_execution_exception", err.Error())
				return
			}
		}
	}

	if dur != wal.DurabilityMemory && len(order) > 0 {
		inputs := make([]database.DurableIndexInput, len(order))
		for i, index := range order {
			inputs[i] = database.DurableIndexInput{
				Index: index,
				Lines: byIndex[index].docs,
				Text:  true,
			}
		}
		results, _, err := s.db.AppendMultiWithDurability(r.Context(), inputs, dur)
		elapsed := time.Since(start)
		for i, done := range results {
			s.promMetrics.recordProtocol("bulk", done.IngestTotals(len(inputs[i].Lines)))
			s.recordIngestOutcome(r.Context(), "native", inputs[i].Index, done.Rows, int64(len(inputs[i].Lines)), done.Rejected+done.Expired, elapsed, err)
		}
		if err != nil {
			s.promMetrics.RecordIngestError()
			if errors.Is(err, colstore.ErrIngestBufferFull) || errors.Is(err, columnar.ErrMaxIndexes) {
				if errors.Is(err, colstore.ErrIngestBufferFull) {
					w.Header().Set("Retry-After", ingestRetryAfterHeader(err))
				}
				respondESError(w, http.StatusTooManyRequests, "es_rejected_execution_exception", err.Error())
				for _, index := range order {
					for _, p := range byIndex[index].items {
						s.recordESBulkItem(p.action, "rejected")
					}
				}
				return
			}
			respondIngestError(w, err)
			for _, index := range order {
				for _, p := range byIndex[index].items {
					s.recordESBulkItem(p.action, "rejected")
				}
			}
			return
		}
		for _, index := range order {
			d := byIndex[index]
			s.promMetrics.RecordIngest(len(d.items), len(d.docs))
			for _, p := range d.items {
				items[p.itemIdx] = makeSuccessItem(p.action, index, p.docID)
				s.recordESBulkItem(p.action, "ok")
			}
		}
	} else {
		appended := 0
		for i, index := range order {
			d := byIndex[index]
			idxStart := time.Now()
			done, err := s.db.AppendLinesContext(r.Context(), index, d.docs)
			s.promMetrics.recordProtocol("bulk", done.IngestTotals(len(d.docs)))
			s.recordIngestOutcome(r.Context(), "native", index, done.Rows, int64(len(d.docs)), done.Rejected+done.Expired, time.Since(idxStart), err)
			if err == nil {
				appended += len(d.items)
				s.promMetrics.RecordIngest(len(d.items), len(d.docs))
				continue
			}
			s.promMetrics.RecordIngestError()
			if errors.Is(err, colstore.ErrIngestBufferFull) || errors.Is(err, columnar.ErrMaxIndexes) {
				for _, pending := range order[i+1:] {
					refused[pending] += len(byIndex[pending].items)
				}
				if errors.Is(err, colstore.ErrIngestBufferFull) {
					w.Header().Set("Retry-After", ingestRetryAfterHeader(err))
				}
				respondESError(w, http.StatusTooManyRequests, "es_rejected_execution_exception", err.Error())
				for _, p := range d.items {
					s.recordESBulkItem(p.action, "rejected")
				}
				return
			}
			if appended == 0 || errors.Is(err, database.ErrLowSpace) {
				for _, pending := range order[i+1:] {
					refused[pending] += len(byIndex[pending].items)
				}
				respondIngestError(w, err)
				for _, p := range d.items {
					s.recordESBulkItem(p.action, "rejected")
				}
				return
			}
			itemStatus, itemType := http.StatusInternalServerError, "ingest_exception"
			if errors.Is(err, columnar.ErrIndexUnavailable) {
				itemStatus, itemType = http.StatusServiceUnavailable, "service_unavailable"
			}
			for _, p := range d.items {
				items[p.itemIdx] = makeErrorItem(p.action, index, p.docID,
					itemStatus, itemType, err.Error())
				s.recordESBulkItem(p.action, "rejected")
			}
			d.items = nil
			hasErrors = true
		}
		// Shippers count a 200 as stored, so the documents are durable first.
		for _, index := range order {
			if len(byIndex[index].items) > 0 && respondIngestError(w, s.db.SyncIndex(index)) {
				return
			}
		}
		for _, index := range order {
			for _, p := range byIndex[index].items {
				items[p.itemIdx] = makeSuccessItem(p.action, index, p.docID)
				s.recordESBulkItem(p.action, "ok")
			}
		}
	}

	if items == nil {
		items = []esBulkItemResult{}
	}
	if hasErrors {
		metricResult = "partial"
	} else {
		metricResult = "success"
	}
	if len(order) > 0 {
		s.emitAudit(r.Context(), r, auth.AuditEvent{
			Action:       "ingest.write",
			Resource:     strings.Join(order, ","),
			StatusCode:   http.StatusOK,
			RowsReturned: int64(len(items) - forbiddenCount),
		})
	}
	respondJSON(w, http.StatusOK, esBulkResponse{
		Took:   time.Since(start).Milliseconds(),
		Errors: hasErrors,
		Items:  items,
	})
}

// requireESIngestKey answers 403 in the Elasticsearch format unless auth is
// off or the principal of the request has the ingest scope.
func (s *Server) requireESIngestKey(w http.ResponseWriter, r *http.Request) bool {
	if !s.authEnabled() {
		return true
	}
	if p := auth.PrincipalFromContext(r.Context()); p != nil && p.Allows(auth.ScopeIngest) {
		return true
	}
	s.emitAudit(r.Context(), r, auth.AuditEvent{
		Action:     "ingest.reject",
		Resource:   r.URL.Path,
		StatusCode: http.StatusForbidden,
		ErrorCode:  string(ErrCodeForbidden),
	})
	respondESError(w, http.StatusForbidden, "security_exception", "the API key lacks the ingest scope")

	return false
}

func (s *Server) recordESBulkItem(action, result string) {
	s.promMetrics.RecordESBulkItem(action, result)
}

func esCompatEnabled(ingest config.IngestConfig) bool {
	if ingest.ESCompat.AdvertisedVersion == "" && ingest.ESCompat.ClusterName == "" {
		return true
	}
	return ingest.ESCompat.Enabled
}

func makeSuccessItem(action, index, id string) esBulkItemResult {
	status := &esBulkItemStatus{
		ID:     id,
		Index:  index,
		Status: http.StatusCreated,
		Result: "created",
	}
	switch action {
	case "create":
		return esBulkItemResult{Create: status}
	default:
		return esBulkItemResult{Index: status}
	}
}

func makeErrorItem(action, index, id string, httpStatus int, errType, reason string) esBulkItemResult {
	status := &esBulkItemStatus{
		ID:     id,
		Index:  index,
		Status: httpStatus,
		Error:  &esBulkItemError{Type: errType, Reason: reason},
	}
	switch action {
	case "create":
		return esBulkItemResult{Create: status}
	default:
		return esBulkItemResult{Index: status}
	}
}

// handleESIndexDoc appends the body of a single-document index request to
// the index of its path as one line.
func (s *Server) handleESIndexDoc(w http.ResponseWriter, r *http.Request) {
	setESHeaders(w)
	if s.esIngestDisabled(w) {
		return
	}
	if !s.requireESIngestKey(w, r) {
		return
	}

	indexName, ok := requirePathValue(r, w, "index")
	if !ok {
		return
	}
	dur, durErr := s.requestDurability(r)
	if durErr != nil {
		respondESError(w, http.StatusBadRequest, "illegal_argument_exception", durErr.Error())
		return
	}
	indexName, err := validateESIndexName(indexName)
	if err != nil {
		s.promMetrics.protocolRefused.WithLabelValues("bulk").Inc()
		respondESError(w, http.StatusBadRequest, "invalid_index_name_exception", err.Error())
		return
	}
	if !s.canWriteIndexCtx(r.Context(), indexName) {
		reason := fmt.Sprintf("this key may not write to index %s", indexName)
		if auth.IsSystemIndex(indexName) {
			reason = fmt.Sprintf("cannot write to reserved system table %s", indexName)
		}
		s.emitAudit(r.Context(), r, auth.AuditEvent{
			Action:     "ingest.reject",
			Resource:   indexName,
			StatusCode: http.StatusForbidden,
			ErrorCode:  string(ErrCodeForbidden),
		})
		respondESError(w, http.StatusForbidden, "security_exception", reason)
		return
	}
	if err := s.admitIngestQuota(r.Context(), r, indexName, max(r.ContentLength, 0)); err != nil {
		w.Header().Set("Retry-After", "1")
		respondESError(w, http.StatusTooManyRequests, "es_rejected_execution_exception", err.Error())
		return
	}

	body, err := decompressBody(r)
	if err != nil {
		respondESError(w, http.StatusBadRequest, "mapper_parsing_exception",
			fmt.Sprintf("failed to decompress request body: %v", err))
		return
	}
	defer body.Close()

	raw, err := io.ReadAll(body)
	if err != nil {
		respondESError(w, http.StatusBadRequest, "mapper_parsing_exception", fmt.Sprintf("read body: %v", err))
		return
	}
	var line bytes.Buffer
	if err := json.Compact(&line, raw); err != nil || !esDocument(line.Bytes()) {
		s.recordRefused("bulk", indexName, 1)
		reason := "body is not a JSON object"
		if err != nil {
			reason = fmt.Sprintf("invalid JSON: %v", err)
		}
		respondESError(w, http.StatusBadRequest, "mapper_parsing_exception", reason)
		return
	}
	line.WriteByte('\n')

	ingestStart := time.Now()
	var done colstore.Appended
	if dur == wal.DurabilityMemory {
		done, err = s.db.AppendLinesContext(r.Context(), indexName, line.Bytes())
	} else {
		done, _, err = s.db.AppendWithDurability(r.Context(), indexName, line.Bytes(), colstore.Intake{Text: true}, dur)
	}
	s.promMetrics.recordProtocol("bulk", done.IngestTotals(line.Len()))
	s.recordIngestOutcome(r.Context(), "native", indexName, done.Rows, int64(line.Len()), done.Rejected+done.Expired, time.Since(ingestStart), err)
	if err != nil {
		s.promMetrics.RecordIngestError()
		if errors.Is(err, colstore.ErrIngestBufferFull) || errors.Is(err, columnar.ErrMaxIndexes) {
			if errors.Is(err, colstore.ErrIngestBufferFull) {
				w.Header().Set("Retry-After", ingestRetryAfterHeader(err))
			}
			respondESError(w, http.StatusTooManyRequests, "es_rejected_execution_exception", err.Error())
			return
		}
		respondIngestError(w, err)
		return
	}
	s.promMetrics.RecordIngest(1, line.Len())

	respondJSON(w, http.StatusCreated, esIndexDocResponse{
		ID:     generateESDocID(),
		Index:  indexName,
		Result: "created",
	})
}

func (s *Server) esCompatibilityHandler(kind string, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		s.promMetrics.RecordESHandshake(kind)
		next.ServeHTTP(w, r)
	})
}
