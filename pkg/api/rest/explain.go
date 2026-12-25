package rest

import (
	"encoding/json"
	"net/http"
	"time"

	"github.com/lynxbase/lynxdb/pkg/auth"
	"github.com/lynxbase/lynxdb/pkg/database"
	"github.com/lynxbase/lynxdb/pkg/engine/physical"
	"github.com/lynxbase/lynxdb/pkg/ir"
	"github.com/lynxbase/lynxdb/pkg/query"
)

// handleQueryExplain compiles a query without running it and describes its
// logical and optimized plans and the hints its scans carry; with
// analyze=true it also runs the query and reports its time and rows.
func (s *Server) handleQueryExplain(w http.ResponseWriter, r *http.Request) {
	defer s.recoverQuery(w)
	if !s.requireScope(w, r, auth.ScopeQuery, auth.ScopeAdmin) {
		return
	}
	params := r.URL.Query()
	q := params.Get("q")
	if q == "" {
		q = params.Get("query")
	}
	dialect, err := parseDialect(params.Get("lang"), query.DialectPPL)
	if err != nil {
		respondError(w, ErrCodeValidationError, http.StatusBadRequest, err.Error())
		return
	}
	var timeout queryTimeout
	if err := timeout.fromURL(params); err != nil {
		respondError(w, ErrCodeValidationError, http.StatusBadRequest, err.Error())
		return
	}
	s.executeExplain(w, r, q, params.Get("from"), params.Get("to"), dialect, params.Get("analyze") == "true", timeout, nil)
}

func (s *Server) executeExplain(
	w http.ResponseWriter,
	r *http.Request,
	q, from, to string,
	dialect query.Dialect,
	analyze bool,
	timeout queryTimeout,
	restrictRaw json.RawMessage,
) {
	if q == "" {
		respondError(w, ErrCodeValidationError, http.StatusBadRequest, "q parameter is required")

		return
	}
	if !s.checkQueryLength(w, q) {
		return
	}

	p := requestPolicy(r)
	if restrictRaw != nil {
		var err error
		p, err = narrowPolicy(p, restrictRaw)
		if err != nil {
			respondError(w, ErrCodeValidationError, http.StatusBadRequest, err.Error())
			return
		}
	}

	start := time.Now()
	c, err := p.CompileWith(q, query.Options{Dialect: dialect})
	compileTook := time.Since(start)
	if err != nil {
		info, ok := extractCompileError(err)
		if !ok {
			respondError(w, ErrCodePlanningError, http.StatusBadRequest, err.Error())

			return
		}
		respondData(w, http.StatusOK, map[string]interface{}{
			"is_valid": false,
			"errors":   []interface{}{explainError(info)},
		})

		return
	}
	if c.SystemFlushLogs && !s.requireScope(w, r, auth.ScopeAdmin) {
		return
	}
	if c.LakeIndexerOp != nil && c.LakeIndexerOp.IsMutation() && !s.requireScope(w, r, auth.ScopeAdmin) {
		return
	}
	principal := s.requestPrincipal(r)
	if principal != nil {
		if denied, ok := s.checkPlanReadAccess(principal, c.Logical.Root, database.DefaultSource); !ok {
			s.emitAudit(r.Context(), r, auth.AuditEvent{
				Action:     "query.reject",
				Resource:   denied,
				StatusCode: http.StatusForbidden,
				ErrorCode:  string(ErrCodeForbidden),
			})
			respondError(w, ErrCodeForbidden, http.StatusForbidden,
				"this key may not read the index "+denied)
			return
		}
	}
	opts, err := queryTimeRange(from, to)
	if err != nil {
		respondError(w, ErrCodeValidationError, http.StatusBadRequest, err.Error())

		return
	}

	resp := map[string]interface{}{
		"is_valid": true,
		"errors":   []interface{}{},
		"parsed":   s.explainParsed(c, opts, compileTook, principal),
	}
	if analyze {
		quota, releaseQuota, admitted := s.admitQueryQuota(w, r)
		if !admitted {
			return
		}
		defer releaseQuota()
		opts.Timeout = time.Duration(timeout)
		opts.Weight = 1
		applyTenantQuota(&opts, quota)
		if principal != nil {
			opts.Principal = principal
			opts.KeyID = principal.ID
			if principal.HasReadRestriction() {
				opts.AllowIndex = principal.CanReadIndexFunc()
			}
		}
		runStart := time.Now()
		res, err := s.runQuery(r.Context(), c, opts)
		if err != nil {
			respondQueryFailure(w, err, p.Active())
			return
		}
		s.chargeScanQuota(r.Context(), principal, opts.IOStats)
		resp["execution"] = map[string]interface{}{
			"took_ms": durationMS(time.Since(runStart)),
			"rows":    res.Len(),
		}
	}
	respondData(w, http.StatusOK, resp)
}

func explainError(info compileErrorInfo) map[string]interface{} {
	obj := map[string]interface{}{
		"kind":    info.kind,
		"message": info.shortMsg,
	}
	if info.line > 0 || info.end > info.offset {
		pos := map[string]interface{}{
			"offset": info.offset,
			"end":    info.end,
		}
		if info.line > 0 {
			pos["line"] = info.line
			pos["column"] = info.col
		}
		obj["position"] = pos
	}
	if len(info.expected) > 0 {
		obj["expected"] = info.expected
	}
	if info.suggestion != "" {
		obj["suggestion"] = info.suggestion
	}

	return obj
}

func (s *Server) explainParsed(c *query.Compiled, opts database.QueryOptions, compileTook time.Duration, principal *auth.Principal) map[string]interface{} {
	hints := physical.PlanHints(c.Plan, database.DefaultSource, opts.Now)
	hasTimeBounds := hints.TimeBounds != nil || !opts.From.IsZero() || !opts.To.IsZero()
	hasSearchHints := len(hints.SearchTerms) > 0 || len(hints.TokenGlobs) > 0 || len(hints.FieldPredicates) > 0 || len(hints.FieldTerms) > 0
	cost := "low"
	switch {
	case !hasTimeBounds && !hasSearchHints:
		cost = "high"
	case !hasTimeBounds || !hasSearchHints:
		cost = "medium"
	}
	rules := make([]interface{}, 0, len(c.Applied))
	for _, a := range c.Applied {
		rules = append(rules, map[string]interface{}{"name": a.Rule, "count": a.Count})
	}
	parsed := map[string]interface{}{
		"result_type":     string(DetectResultType(c.Plan)),
		"estimated_cost":  cost,
		"uses_full_scan":  !hasTimeBounds && !hasSearchHints,
		"fields_read":     hints.RequiredCols,
		"search_terms":    hints.SearchTerms,
		"has_time_bounds": hasTimeBounds,
		"logical_plan":    ir.Render(c.Logical),
		"optimized_plan":  ir.Render(c.Plan),
		"compile_ms":      durationMS(compileTook),
		"optimizer_rules": rules,
	}
	if hints.SourceScopeType != "" {
		scope := map[string]interface{}{
			"type": hints.SourceScopeType,
		}
		if c.PolicyID == [32]byte{} {
			names := s.db.Names()
			avail := len(names)
			if principal != nil && principal.HasReadRestriction() {
				avail = 0
				for _, n := range names {
					if !auth.IsSystemIndex(n) && principal.CanReadIndex(n) {
						avail++
					}
				}
			}
			scope["total_sources_available"] = avail
		}
		if len(hints.SourceScopeSources) > 0 {
			scope["sources"] = hints.SourceScopeSources
		}
		if hints.SourceScopePattern != "" {
			scope["pattern"] = hints.SourceScopePattern
		}
		parsed["source_scope"] = scope
	}

	return parsed
}
