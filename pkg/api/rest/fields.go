package rest

import (
	"errors"
	"fmt"
	"net/http"
	"sort"
	"strings"
	"time"

	"github.com/lynxbase/lynxdb/pkg/auth"
	"github.com/lynxbase/lynxdb/pkg/engine/columnar"
	"github.com/lynxbase/lynxdb/pkg/timerange"
)

// pplName quotes an index or field name for a PPL query; * stays as it is.
func pplName(name string) (string, error) {
	if name == "*" {
		return name, nil
	}
	if name == "" || strings.ContainsAny(name, "`\n\r") {
		return "", fmt.Errorf("name %q cannot be used in a query", name)
	}

	return "`" + name + "`", nil
}

// runInternalQuery compiles and runs a query the server builds itself over
// [from, to); a zero end leaves that side open.
func (s *Server) runInternalQuery(r *http.Request, src string, from, to time.Time) (*columnar.Result, error) {
	return s.runInternalQueryWithLimit(r, src, from, to, 0)
}

func (s *Server) runInternalQueryWithLimit(r *http.Request, src string, from, to time.Time, maxTimeRange time.Duration) (*columnar.Result, error) {
	c, err := requestPolicy(r).Compile(src)
	if err != nil {
		return nil, err
	}
	opts, _ := queryTimeRange("", "")
	opts.From, opts.To = from, to
	opts.MaxTimeRange = maxTimeRange
	opts.Weight = 1
	if principal := auth.PrincipalFromContext(r.Context()); principal != nil {
		opts.KeyID = principal.ID
		if principal.HasReadRestriction() {
			opts.AllowIndex = principal.CanReadIndexFunc()
		}
	}

	return s.runQuery(r.Context(), c, opts)
}

// handleListFields lists the fields of the indexes, each with the indexes
// that hold it; ?index= or ?source= narrows them to one index and ?prefix=
// to the names that start with it.
func (s *Server) handleListFields(w http.ResponseWriter, r *http.Request) {
	if !s.requireScope(w, r, auth.ScopeQuery) {
		return
	}
	var names []string
	if index := firstNonEmpty(r.URL.Query().Get("index"), r.URL.Query().Get("source")); index != "" {
		if index == "*" || strings.ContainsRune(index, '*') {
			s.syncForRead()
			for _, n := range s.db.Names() {
				if !strings.HasPrefix(index, auth.SystemNamespacePrefix) && auth.IsSystemIndex(n) {
					continue
				}
				if auth.MatchIndex([]string{index}, n) && s.canReadIndex(r, n) {
					names = append(names, n)
				}
			}
		} else {
			if !s.requireIndexRead(w, r, index) {
				return
			}
			s.syncForRead()
			names = []string{index}
		}
	} else {
		s.syncForRead()
		for _, n := range s.db.Names() {
			if s.canReadIndex(r, n) {
				names = append(names, n)
			}
		}
	}
	prefix := strings.TrimSpace(r.URL.Query().Get("prefix"))
	byField := map[string][]string{}
	for _, index := range names {
		var fields []string
		if requestPolicy(r).Active() {
			name, err := pplName(index)
			if err != nil {
				respondError(w, ErrCodeValidationError, http.StatusBadRequest, err.Error())
				return
			}
			// /api/v1/fields discovers column metadata and takes no time range parameters.
			res, err := s.runInternalQueryWithLimit(r, "describe "+name, time.Time{}, time.Time{}, -1)
			if errors.Is(err, columnar.ErrNoIndex) {
				continue
			}
			if err != nil {
				respondQueryFailure(w, err, requestPolicy(r).Active())
				return
			}
			for _, v := range res.Values("COLUMN_NAME") {
				fields = append(fields, v.AsString())
			}
		} else {
			fields, _ = s.db.Fields(index)
		}
		for _, f := range fields {
			if strings.HasPrefix(f, prefix) {
				byField[f] = append(byField[f], index)
			}
		}
	}
	out := make([]map[string]interface{}, 0, len(byField))
	for name, indexes := range byField {
		out = append(out, map[string]interface{}{"name": name, "indexes": indexes})
	}
	sort.Slice(out, func(i, j int) bool { return out[i]["name"].(string) < out[j]["name"].(string) })
	respondData(w, http.StatusOK, map[string]interface{}{"fields": out})
}

// handleFieldValues returns the most frequent values of a field with their
// counts, among the events that hold it.
func (s *Server) handleFieldValues(w http.ResponseWriter, r *http.Request) {
	if !s.requireScope(w, r, auth.ScopeQuery) {
		return
	}
	start := time.Now()
	fieldName, ok := requirePathValue(r, w, "name")
	if !ok {
		return
	}
	limit := parseIntParam(r, "limit", 10)
	if limit <= 0 {
		limit = 10
	}
	if limit > 100 {
		limit = 100
	}
	field, err := pplName(fieldName)
	if err != nil {
		respondError(w, ErrCodeValidationError, http.StatusBadRequest, err.Error())
		return
	}
	rawIndex := firstNonEmpty(r.URL.Query().Get("index"), "*")
	if rawIndex != "*" && !strings.ContainsRune(rawIndex, '*') {
		if !s.requireIndexRead(w, r, rawIndex) {
			return
		}
	}
	index, err := pplName(rawIndex)
	if err != nil {
		respondError(w, ErrCodeValidationError, http.StatusBadRequest, err.Error())
		return
	}
	now := time.Now()
	tr, err := timerange.ParseOptionalRange(
		firstNonEmpty(r.URL.Query().Get("from"), sinceParam(r.URL.Query().Get("since"))), r.URL.Query().Get("to"), now)
	if err != nil {
		respondError(w, ErrCodeValidationError, http.StatusBadRequest, err.Error())
		return
	}
	var from, to time.Time
	if tr != nil {
		from, to = tr.Earliest, tr.Latest
	}

	// Events without the field would form a group of their own.
	src := fmt.Sprintf("source=%s | where isnotnull(%s) | stats count() as count by %s | sort - count | head %d",
		index, field, field, limit)
	res, err := s.runInternalQuery(r, src, from, to)
	if err != nil {
		respondQueryFailure(w, err, requestPolicy(r).Active())
		return
	}
	values := make([]map[string]interface{}, 0, res.Len())
	for _, row := range res.Maps() {
		var value interface{}
		if v, ok := row[fieldName]; ok {
			value = v.Interface()
		}
		var count interface{}
		if v, ok := row["count"]; ok {
			count = v.Interface()
		}
		values = append(values, map[string]interface{}{"value": value, "count": count})
	}

	respondData(w, http.StatusOK, map[string]interface{}{
		"field":  fieldName,
		"values": values,
	}, WithTook(time.Since(start)))
}

// sinceParam turns a since of the form 15m into the relative time -15m.
func sinceParam(since string) string {
	since = strings.TrimSpace(since)
	if since == "" || strings.HasPrefix(since, "-") {
		return since
	}

	return "-" + since
}

func firstNonEmpty(values ...string) string {
	for _, value := range values {
		if strings.TrimSpace(value) != "" {
			return value
		}
	}

	return ""
}
