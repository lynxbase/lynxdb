package rest

import (
	"bufio"
	"bytes"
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
	"github.com/lynxbase/lynxdb/pkg/colstore/manifest"
	"github.com/lynxbase/lynxdb/pkg/colstore/wal"
	"github.com/lynxbase/lynxdb/pkg/config"
	"github.com/lynxbase/lynxdb/pkg/database"
	"github.com/lynxbase/lynxdb/pkg/engine/columnar"
	"github.com/lynxbase/lynxdb/pkg/ingest/limits"
)

var errESBulkMissingNewline = errors.New(`the bulk request must be terminated by a newline [\n]`)

const (
	esExpiredErrorType = "document_expired_exception"
	esExpiredReason    = "document timestamp is older than index retention"
)

// setESHeaders sets standard Elasticsearch compatibility headers.
// Filebeat 8.x checks X-Elastic-Product and rejects responses without it.
func setESHeaders(w http.ResponseWriter) {
	w.Header().Set("X-Elastic-Product", "Elasticsearch")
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
	Update *esBulkItemStatus `json:"update,omitempty"`
	Delete *esBulkItemStatus `json:"delete,omitempty"`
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

	maxLineBytes := s.currentIngestConfig().MaxLineBytes
	if maxLineBytes <= 0 {
		maxLineBytes = 1 << 20
	}
	scanner := bufio.NewScanner(r.Body)
	scanner.Buffer(make([]byte, 64*1024), maxLineBytes+2) // allow CRLF after a full line
	scanner.Split(func(data []byte, atEOF bool) (int, []byte, error) {
		if len(data) == 0 {
			return 0, nil, nil
		}
		if i := bytes.IndexByte(data, '\n'); i >= 0 {
			line := bytes.TrimSuffix(data[:i], []byte{'\r'})
			if len(line) > maxLineBytes {
				return 0, nil, bufio.ErrTooLong
			}
			return i + 1, line, nil
		}
		if len(data) > maxLineBytes+1 {
			return 0, nil, bufio.ErrTooLong
		}
		if atEOF {
			return 0, nil, errESBulkMissingNewline
		}
		return 0, nil, nil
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
	resolveIndex := func(meta *esBulkActionMeta) string {
		if meta != nil && meta.indexSet {
			return meta.Index
		}
		return defaultIndex
	}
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
			reject("index", defaultIndex, "", http.StatusBadRequest, "mapper_parsing_exception",
				fmt.Sprintf("malformed action line: %v", err))
			scanner.Scan()
			continue
		}
		meta, actionName := action.meta()
		targetIndex := resolveIndex(meta)
		switch {
		case meta == nil:
			reject("index", defaultIndex, "", http.StatusBadRequest, "mapper_parsing_exception", "no recognized action")
			scanner.Scan()
			continue
		case actionName == "update":
			reject("update", targetIndex, meta.ID, http.StatusBadRequest,
				"action_request_validation_exception", "update action is not supported")
			scanner.Scan()
			continue
		case actionName == "delete":
			reject("delete", targetIndex, meta.ID, http.StatusBadRequest,
				"action_request_validation_exception", "delete action is not supported")
			continue
		}

		if !scanner.Scan() {
			if scanner.Err() != nil {
				break
			}
			reject(actionName, targetIndex, meta.ID, http.StatusBadRequest,
				"mapper_parsing_exception", "missing data line after action")
			continue
		}
		doc := bytes.TrimSpace(scanner.Bytes())
		if !esDocument(doc) {
			reject(actionName, targetIndex, meta.ID, http.StatusBadRequest,
				"mapper_parsing_exception", "data line is not a JSON object")
			continue
		}
		index := targetIndex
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
		var maxBytesErr *http.MaxBytesError
		switch {
		case errors.Is(err, errESBulkMissingNewline):
			respondESError(w, http.StatusBadRequest, "illegal_argument_exception", err.Error())
		case limits.IsTooLarge(err), errors.As(err, &maxBytesErr):
			respondESError(w, http.StatusRequestEntityTooLarge, "request_entity_too_large", err.Error())
		default:
			respondESError(w, http.StatusBadRequest, "mapper_parsing_exception", err.Error())
		}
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

	esAppendItemError := func(err error) (int, string, string) {
		switch {
		case colstore.IngestRetryAfter(err) > 0 || errors.Is(err, columnar.ErrMaxIndexes):
			return http.StatusTooManyRequests, "es_rejected_execution_exception", err.Error()
		case errors.Is(err, columnar.ErrIndexUnavailable),
			errors.Is(err, database.ErrLowSpace),
			errors.Is(err, manifest.ErrFenced),
			errors.Is(err, wal.ErrFenced),
			errors.Is(err, wal.ErrUnavailable),
			errors.Is(err, colstore.ErrStagingFull),
			errors.Is(err, colstore.ErrS3Unavailable),
			errors.Is(err, columnar.ErrClosed),
			errors.Is(err, colstore.ErrClosed):
			return http.StatusServiceUnavailable, "service_unavailable", err.Error()
		case errors.Is(err, columnar.ErrIndexName):
			return http.StatusBadRequest, "invalid_index_name_exception", err.Error()
		default:
			return http.StatusInternalServerError, "ingest_exception", err.Error()
		}
	}

	var acceptedCount int64
	applyIndexOutcome := func(index string, d *esIndexDocs, done colstore.Appended, failErr error) {
		processed := len(d.items)
		if failErr != nil || done.Unprocessed > 0 {
			processed = min(len(d.items), int(done.Rows+done.Expired+done.Rejected))
		}
		allExpired := processed > 0 && done.Expired >= int64(processed) && done.Rows == 0
		expPos := 0
		for idx := 0; idx < processed; idx++ {
			p := d.items[idx]
			expired := allExpired
			if !expired && expPos < len(done.ExpiredLines) && done.ExpiredLines[expPos] == idx {
				expired = true
				expPos++
			}
			if expired {
				items[p.itemIdx] = makeErrorItem(p.action, index, p.docID,
					http.StatusBadRequest, esExpiredErrorType, esExpiredReason)
				s.recordESBulkItem(p.action, "rejected")
				hasErrors = true
				continue
			}
			items[p.itemIdx] = makeSuccessItem(p.action, index, p.docID)
			s.recordESBulkItem(p.action, "ok")
			acceptedCount++
		}
		if processed < len(d.items) {
			itemStatus, itemType, itemReason := http.StatusInternalServerError, "ingest_exception", "document not processed"
			if failErr != nil {
				itemStatus, itemType, itemReason = esAppendItemError(failErr)
			}
			for _, p := range d.items[processed:] {
				items[p.itemIdx] = makeErrorItem(p.action, index, p.docID,
					itemStatus, itemType, itemReason)
				s.recordESBulkItem(p.action, "rejected")
			}
			hasErrors = true
		}
	}

	if dur != wal.DurabilityMemory && len(order) > 0 {
		inputs := make([]database.DurableIndexInput, len(order))
		for i, index := range order {
			inputs[i] = database.DurableIndexInput{
				Index:        index,
				Lines:        byIndex[index].docs,
				Text:         true,
				TrackExpired: true,
			}
		}
		results, _, err := s.db.AppendMultiWithDurability(r.Context(), inputs, dur)
		elapsed := time.Since(start)
		var anyStored bool
		for i, done := range results {
			s.promMetrics.recordProtocol("bulk", done.IngestTotals(len(inputs[i].Lines)))
			s.recordIngestOutcome(r.Context(), "bulk", inputs[i].Index, done.Rows, int64(len(inputs[i].Lines)), done.Rejected+done.Expired, elapsed, err)
			if done.Rows > 0 {
				anyStored = true
			}
		}
		if err != nil {
			s.promMetrics.RecordIngestError()
			if !anyStored {
				if wait := colstore.IngestRetryAfter(err); wait > 0 || errors.Is(err, columnar.ErrMaxIndexes) {
					if wait > 0 {
						w.Header().Set("Retry-After", ingestRetryAfterHeader(wait))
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
			for i, index := range order {
				d := byIndex[index]
				var done colstore.Appended
				if i < len(results) {
					done = results[i]
				}
				if done.Rows > 0 {
					s.promMetrics.RecordIngest(int(done.Rows), len(d.docs))
				}
				applyIndexOutcome(index, d, done, err)
			}
		} else {
			for i, index := range order {
				d := byIndex[index]
				done := results[i]
				s.promMetrics.RecordIngest(int(done.Rows), len(d.docs))
				applyIndexOutcome(index, d, done, nil)
			}
		}
	} else {
		appended := 0
		doneByIndex := make(map[string]colstore.Appended, len(order))
		errByIndex := make(map[string]error)
		for i, index := range order {
			d := byIndex[index]
			idxStart := time.Now()
			done, err := s.db.AppendLinesWithIntakeContext(r.Context(), index, d.docs, colstore.Intake{
				Text:         true,
				TrackExpired: true,
			})
			s.promMetrics.recordProtocol("bulk", done.IngestTotals(len(d.docs)))
			s.recordIngestOutcome(r.Context(), "bulk", index, done.Rows, int64(len(d.docs)), done.Rejected+done.Expired, time.Since(idxStart), err)
			if done.Rows > 0 {
				appended += int(done.Rows)
				s.promMetrics.RecordIngest(int(done.Rows), len(d.docs))
			}
			if err == nil {
				doneByIndex[index] = done
				continue
			}
			s.promMetrics.RecordIngestError()
			if appended == 0 {
				for _, pending := range order[i+1:] {
					refused[pending] += len(byIndex[pending].items)
				}
				if wait := colstore.IngestRetryAfter(err); wait > 0 || errors.Is(err, columnar.ErrMaxIndexes) {
					if wait > 0 {
						w.Header().Set("Retry-After", ingestRetryAfterHeader(wait))
					}
					respondESError(w, http.StatusTooManyRequests, "es_rejected_execution_exception", err.Error())
				} else {
					respondIngestError(w, err)
				}
				for _, p := range d.items {
					s.recordESBulkItem(p.action, "rejected")
				}
				for _, pending := range order[i+1:] {
					for _, p := range byIndex[pending].items {
						s.recordESBulkItem(p.action, "rejected")
					}
				}
				return
			}
			doneByIndex[index] = done
			errByIndex[index] = err
			if errors.Is(err, database.ErrLowSpace) {
				for _, pending := range order[i+1:] {
					refused[pending] += len(byIndex[pending].items)
					errByIndex[pending] = err
				}
				break
			}
		}
		// Shippers count a 200 as stored, so the documents are durable first.
		var syncedAny bool
		for _, index := range order {
			if doneByIndex[index].Rows == 0 {
				continue
			}
			if syncErr := s.db.SyncIndex(index); syncErr != nil {
				if !syncedAny {
					respondIngestError(w, syncErr)
					return
				}
				doneByIndex[index] = colstore.Appended{Unprocessed: int64(len(byIndex[index].items))}
				errByIndex[index] = syncErr
				continue
			}
			syncedAny = true
		}
		for _, index := range order {
			applyIndexOutcome(index, byIndex[index], doneByIndex[index], errByIndex[index])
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
			RowsReturned: acceptedCount,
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
	case "update":
		return esBulkItemResult{Update: status}
	case "delete":
		return esBulkItemResult{Delete: status}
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

	raw, err := io.ReadAll(r.Body)
	if err != nil {
		var maxBytesErr *http.MaxBytesError
		if limits.IsTooLarge(err) || errors.As(err, &maxBytesErr) {
			respondESError(w, http.StatusRequestEntityTooLarge, "request_entity_too_large", err.Error())
			return
		}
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
	s.recordIngestOutcome(r.Context(), "bulk", indexName, done.Rows, int64(line.Len()), done.Rejected+done.Expired, time.Since(ingestStart), err)
	if err != nil {
		s.promMetrics.RecordIngestError()
		if wait := colstore.IngestRetryAfter(err); wait > 0 || errors.Is(err, columnar.ErrMaxIndexes) {
			if wait > 0 {
				w.Header().Set("Retry-After", ingestRetryAfterHeader(wait))
			}
			respondESError(w, http.StatusTooManyRequests, "es_rejected_execution_exception", err.Error())
			return
		}
		respondIngestError(w, err)
		return
	}
	if done.Expired > 0 && done.Rows == 0 {
		respondESError(w, http.StatusBadRequest, esExpiredErrorType, esExpiredReason)
		return
	}
	s.promMetrics.RecordIngest(int(done.Rows), line.Len())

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
