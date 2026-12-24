package rest

import (
	"net/http"
	"time"

	"github.com/lynxbase/lynxdb/pkg/auth"
	"github.com/lynxbase/lynxdb/pkg/database"
	"github.com/lynxbase/lynxdb/pkg/engine/physical"
	"github.com/lynxbase/lynxdb/pkg/ir"
	"github.com/lynxbase/lynxdb/pkg/ppl"
	"github.com/lynxbase/lynxdb/pkg/query"
)

// handleQueryExplain compiles a query without running it and describes its
// logical and optimized plans and the hints its scans carry; with
// analyze=true it also runs the query and reports its time and rows.
func (s *Server) handleQueryExplain(w http.ResponseWriter, r *http.Request) {
	defer s.recoverQuery(w)
	if !s.requireScope(w, r, auth.ScopeQuery) {
		return
	}
	q := r.URL.Query().Get("q")
	if q == "" {
		q = r.URL.Query().Get("query")
	}
	if q == "" {
		respondError(w, ErrCodeValidationError, http.StatusBadRequest, "q parameter is required")

		return
	}
	if !s.checkQueryLength(w, q) {
		return
	}
	from, to := r.URL.Query().Get("from"), r.URL.Query().Get("to")

	start := time.Now()
	c, err := requestPolicy(r).Compile(q)
	compileTook := time.Since(start)
	if err != nil {
		pe, ok := ppl.AsError(err)
		if !ok {
			respondError(w, ErrCodePlanningError, http.StatusBadRequest, err.Error())

			return
		}
		respondData(w, http.StatusOK, map[string]interface{}{
			"is_valid": false,
			"errors":   []interface{}{explainError(pe)},
		})

		return
	}
	principal := s.requestPrincipal(r)
	if principal != nil {
		if denied, ok := checkPlanReadAccess(principal, c.Logical.Root, database.DefaultSource); !ok {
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
	if r.URL.Query().Get("analyze") == "true" {
		var timeout queryTimeout
		if err := timeout.fromURL(r.URL.Query()); err != nil {
			respondError(w, ErrCodeValidationError, http.StatusBadRequest, err.Error())
			return
		}
		quota, releaseQuota, admitted := s.admitQueryQuota(w, r)
		if !admitted {
			return
		}
		defer releaseQuota()
		opts.Timeout = time.Duration(timeout)
		opts.Weight = 1
		applyTenantQuota(&opts, quota)
		if principal != nil {
			opts.KeyID = principal.ID
			if principal.HasReadRestriction() {
				opts.AllowIndex = principal.CanReadIndexFunc()
			}
		}
		runStart := time.Now()
		res, err := s.runQuery(r.Context(), c, opts)
		if err != nil {
			respondQueryFailure(w, err, requestPolicy(r).Active())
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

func explainError(pe *ppl.Error) map[string]interface{} {
	obj := map[string]interface{}{
		"kind":    string(pe.Kind),
		"message": pe.Msg,
	}
	if pe.Pos.Line > 0 {
		obj["position"] = map[string]interface{}{"line": pe.Pos.Line, "column": pe.Pos.Col}
	}
	if len(pe.Expected) > 0 {
		obj["expected"] = pe.Expected
	}
	if pe.Hint != "" {
		obj["suggestion"] = pe.Hint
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
