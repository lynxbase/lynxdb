package rest

import (
	"context"
	"fmt"
	"net/http"
	"time"

	"github.com/lynxbase/lynxdb/pkg/auth"
	"github.com/lynxbase/lynxdb/pkg/ir"
	"github.com/lynxbase/lynxdb/pkg/lake"
	"github.com/lynxbase/lynxdb/pkg/objstore"
	"github.com/lynxbase/lynxdb/pkg/sysdb"
)

func (s *Server) authEnabled() bool {
	return s.authenticator != nil
}

func (s *Server) requestPrincipal(r *http.Request) *auth.Principal {
	return auth.PrincipalFromContext(r.Context())
}

// systemTableMinScope returns the minimum scope required to read a builtin system.* table (#486).
func systemTableMinScope(table string) auth.Scope {
	switch table {
	case "system.tables", "system.columns", "system.parts", "system.processes",
		"system.functions", "system.build_info", "system.system_tables", "system.query_log":
		return auth.ScopeQuery
	default:
		return auth.ScopeAdmin
	}
}

func (s *Server) sysManager() *sysdb.Manager {
	if s == nil || s.db == nil {
		return nil
	}
	return s.db.SystemTables()
}

func (s *Server) resolveSystemTableMinScope(table string) auth.Scope {
	if mgr := s.sysManager(); mgr != nil {
		if sc, ok := mgr.MinScope(table); ok && sc != "" {
			return sc
		}
		return auth.ScopeAdmin
	}
	return systemTableMinScope(table)
}

// canReadIndex reports whether the request's principal may read index.
// When auth is disabled, every index is readable.
func (s *Server) canReadIndex(r *http.Request, index string) bool {
	if !s.authEnabled() {
		return true
	}
	p := s.requestPrincipal(r)
	if p == nil {
		return false
	}
	if auth.IsSystemIndex(index) {
		return p.CanReadSystemTable(index, s.resolveSystemTableMinScope(index))
	}
	return p.CanReadIndex(index)
}

// requireIndexRead checks whether the caller may read index and writes 403
// FORBIDDEN with an audit record if denied.
func (s *Server) requireIndexRead(w http.ResponseWriter, r *http.Request, index string) bool {
	if s.canReadIndex(r, index) {
		return true
	}
	s.emitAudit(r.Context(), r, auth.AuditEvent{
		Action:     "index.read.reject",
		Resource:   index,
		StatusCode: http.StatusForbidden,
		ErrorCode:  string(ErrCodeForbidden),
	})
	respondError(w, ErrCodeForbidden, http.StatusForbidden,
		fmt.Sprintf("this key may not read the index %s", index))
	return false
}

// requireIndexWrite checks whether the caller may write to or mutate index
// and writes 403 FORBIDDEN with an audit record if denied. Writes and DDL on
// the reserved system.* namespace are always rejected, whether auth is enabled
// or disabled.
func (s *Server) requireIndexWrite(w http.ResponseWriter, r *http.Request, index string) bool {
	if auth.IsSystemIndex(index) {
		s.emitAudit(r.Context(), r, auth.AuditEvent{
			Action:     "ingest.reject",
			Resource:   index,
			StatusCode: http.StatusForbidden,
			ErrorCode:  string(ErrCodeForbidden),
		})
		respondError(w, ErrCodeForbidden, http.StatusForbidden,
			fmt.Sprintf("cannot write to or mutate reserved system table %s", index))
		return false
	}
	if !s.authEnabled() {
		return true
	}
	p := s.requestPrincipal(r)
	if p != nil && p.CanWriteIndex(index) {
		return true
	}
	s.emitAudit(r.Context(), r, auth.AuditEvent{
		Action:     "ingest.reject",
		Resource:   index,
		StatusCode: http.StatusForbidden,
		ErrorCode:  string(ErrCodeForbidden),
	})
	respondError(w, ErrCodeForbidden, http.StatusForbidden,
		fmt.Sprintf("this key may not write to index %s", index))
	return false
}

// canWriteIndexCtx reports whether the request context may write to index
// without writing an HTTP response (used by protocol-specific handlers such as
// ES, HEC, and OTLP). Reserved system.* tables are never writable.
func (s *Server) canWriteIndexCtx(ctx context.Context, index string) bool {
	if auth.IsSystemIndex(index) {
		return false
	}
	if !s.authEnabled() {
		return true
	}
	p := auth.PrincipalFromContext(ctx)
	return p != nil && p.CanWriteIndex(index)
}

// canReadJob reports whether the request's principal may view a query job owned
// by ownerKeyID. Only the submitting key or a root key may read a job.
func (s *Server) canReadJob(r *http.Request, ownerKeyID string) bool {
	if !s.authEnabled() {
		return true
	}
	p := s.requestPrincipal(r)
	if p == nil {
		return false
	}
	return p.IsRoot || (p.ID != "" && p.ID == ownerKeyID)
}

// canCancelJob reports whether the request's principal may cancel a query job
// owned by ownerKeyID. Owners and root keys may always cancel; unrestricted
// admin/full keys may also cancel any job.
func (s *Server) canCancelJob(r *http.Request, ownerKeyID string) bool {
	if !s.authEnabled() {
		return true
	}
	p := s.requestPrincipal(r)
	if p == nil {
		return false
	}
	if p.IsRoot || (p.ID != "" && p.ID == ownerKeyID) {
		return true
	}
	return p.Allows(auth.ScopeAdmin) && !p.HasIndexRestriction()
}

// checkPlanReadAccess walks the IR plan rooted at root (including joins,
// unions, CTEs, and expression subqueries) with zero heap allocations and
// verifies that p may read every concrete source index. Wildcard sources are
// permitted here and intersected with p's read permissions at execution time.
func checkPlanReadAccess(p *auth.Principal, root ir.Node, defaultSource string) (deniedIndex string, ok bool) {
	if p == nil || root == nil {
		return "", true
	}
	return checkNodeReadAccess(p, root, defaultSource, nil)
}

func (s *Server) checkPlanReadAccess(p *auth.Principal, root ir.Node, defaultSource string) (deniedIndex string, ok bool) {
	if p == nil || root == nil {
		return "", true
	}
	if p.Allows(auth.ScopeQuery) && p.Allows(auth.ScopeAdmin) && !p.HasReadRestriction() {
		return "", true
	}
	return checkNodeReadAccess(p, root, defaultSource, s.sysManager())
}

func checkNodeReadAccess(p *auth.Principal, n ir.Node, defaultSource string, mgr *sysdb.Manager) (string, bool) {
	if n == nil {
		return "", true
	}
	switch x := n.(type) {
	case *ir.Scan:
		if x.TableFunc != nil {
			return "", true
		}
		if len(x.Sources) == 0 {
			if !principalCanReadConcrete(p, defaultSource, mgr) {
				return defaultSource, false
			}
			return "", true
		}
		for i := range x.Sources {
			src := x.Sources[i]
			if src.Pattern || src.Name == "*" {
				if !auth.IsSystemIndex(src.Name) && !p.Allows(auth.ScopeQuery) {
					return src.Name, false
				}
				continue
			}
			if isExternalURISource(src.Name) {
				if !p.Allows(auth.ScopeQuery) {
					return src.Name, false
				}
				continue
			}
			if !principalCanReadConcrete(p, src.Name, mgr) {
				return src.Name, false
			}
		}
		return "", true
	case *ir.SourceSchema:
		if x.Source.Pattern || x.Source.Name == "*" {
			if !auth.IsSystemIndex(x.Source.Name) && !p.Allows(auth.ScopeQuery) {
				return x.Source.Name, false
			}
		} else if isExternalURISource(x.Source.Name) {
			if !p.Allows(auth.ScopeQuery) {
				return x.Source.Name, false
			}
		} else if !principalCanReadConcrete(p, x.Source.Name, mgr) {
			return x.Source.Name, false
		}
		if x.Input != nil {
			return checkNodeReadAccess(p, x.Input, defaultSource, mgr)
		}
		return "", true
	case *ir.Filter:
		if denied, ok := checkExprReadAccess(p, x.Cond, defaultSource, mgr); !ok {
			return denied, false
		}
		return checkNodeReadAccess(p, x.Input, defaultSource, mgr)
	case *ir.Compute:
		for i := range x.Assigns {
			if denied, ok := checkExprReadAccess(p, x.Assigns[i].Expr, defaultSource, mgr); !ok {
				return denied, false
			}
		}
		return checkNodeReadAccess(p, x.Input, defaultSource, mgr)
	case *ir.Aggregate:
		for i := range x.Groups {
			if denied, ok := checkExprReadAccess(p, x.Groups[i].Expr, defaultSource, mgr); !ok {
				return denied, false
			}
		}
		for i := range x.Aggs {
			if denied, ok := checkExprReadAccess(p, x.Aggs[i].Agg, defaultSource, mgr); !ok {
				return denied, false
			}
		}
		return checkNodeReadAccess(p, x.Input, defaultSource, mgr)
	case *ir.Window:
		for i := range x.PartitionBy {
			if denied, ok := checkExprReadAccess(p, x.PartitionBy[i].Expr, defaultSource, mgr); !ok {
				return denied, false
			}
		}
		for i := range x.OrderBy {
			if denied, ok := checkExprReadAccess(p, x.OrderBy[i].Expr, defaultSource, mgr); !ok {
				return denied, false
			}
		}
		for i := range x.Funcs {
			if denied, ok := checkExprReadAccess(p, x.Funcs[i].Agg, defaultSource, mgr); !ok {
				return denied, false
			}
		}
		return checkNodeReadAccess(p, x.Input, defaultSource, mgr)
	case *ir.Sort:
		for i := range x.Keys {
			if denied, ok := checkExprReadAccess(p, x.Keys[i].Expr, defaultSource, mgr); !ok {
				return denied, false
			}
		}
		return checkNodeReadAccess(p, x.Input, defaultSource, mgr)
	case *ir.TopN:
		for i := range x.Keys {
			if denied, ok := checkExprReadAccess(p, x.Keys[i].Expr, defaultSource, mgr); !ok {
				return denied, false
			}
		}
		return checkNodeReadAccess(p, x.Input, defaultSource, mgr)
	case *ir.Dedup:
		for _, k := range x.Keys {
			if denied, ok := checkExprReadAccess(p, k, defaultSource, mgr); !ok {
				return denied, false
			}
		}
		return checkNodeReadAccess(p, x.Input, defaultSource, mgr)
	case *ir.Join:
		for _, k := range x.LeftKeys {
			if denied, ok := checkExprReadAccess(p, k, defaultSource, mgr); !ok {
				return denied, false
			}
		}
		for _, k := range x.RightKeys {
			if denied, ok := checkExprReadAccess(p, k, defaultSource, mgr); !ok {
				return denied, false
			}
		}
		if denied, ok := checkExprReadAccess(p, x.Cond, defaultSource, mgr); !ok {
			return denied, false
		}
		if denied, ok := checkNodeReadAccess(p, x.Left, defaultSource, mgr); !ok {
			return denied, false
		}
		return checkNodeReadAccess(p, x.Right, defaultSource, mgr)
	case *ir.Union:
		for _, src := range x.Sources {
			if denied, ok := checkNodeReadAccess(p, src, defaultSource, mgr); !ok {
				return denied, false
			}
		}
		return "", true
	case *ir.ZipColumns:
		if denied, ok := checkNodeReadAccess(p, x.Left, defaultSource, mgr); !ok {
			return denied, false
		}
		return checkNodeReadAccess(p, x.Right, defaultSource, mgr)
	case *ir.With:
		for i := range x.CTEs {
			if denied, ok := checkNodeReadAccess(p, x.CTEs[i].Plan, defaultSource, mgr); !ok {
				return denied, false
			}
		}
		return checkNodeReadAccess(p, x.Body, defaultSource, mgr)
	case *ir.Extract:
		if denied, ok := checkExprReadAccess(p, x.Source, defaultSource, mgr); !ok {
			return denied, false
		}
		return checkNodeReadAccess(p, x.Input, defaultSource, mgr)
	case *ir.Patterns:
		if denied, ok := checkExprReadAccess(p, x.Source, defaultSource, mgr); !ok {
			return denied, false
		}
		for _, g := range x.GroupBy {
			if denied, ok := checkExprReadAccess(p, g, defaultSource, mgr); !ok {
				return denied, false
			}
		}
		return checkNodeReadAccess(p, x.Input, defaultSource, mgr)
	case *ir.FillNull:
		for i := range x.Fields {
			if denied, ok := checkExprReadAccess(p, x.Fields[i].Expr, defaultSource, mgr); !ok {
				return denied, false
			}
		}
		if denied, ok := checkExprReadAccess(p, x.Default, defaultSource, mgr); !ok {
			return denied, false
		}
		return checkNodeReadAccess(p, x.Input, defaultSource, mgr)
	case *ir.Values:
		for _, row := range x.Rows {
			for _, cell := range row {
				if denied, ok := checkExprReadAccess(p, cell, defaultSource, mgr); !ok {
					return denied, false
				}
			}
		}
		return "", true
	}

	var inBuf [2]ir.Node
	for _, in := range ir.AppendInputs(inBuf[:0], n) {
		if denied, ok := checkNodeReadAccess(p, in, defaultSource, mgr); !ok {
			return denied, false
		}
	}
	return "", true
}

func checkExprReadAccess(p *auth.Principal, e ir.Expr, defaultSource string, mgr *sysdb.Manager) (string, bool) {
	switch x := e.(type) {
	case nil, *ir.Literal, *ir.FieldRef, *ir.RelativeTime, *ir.Search, *ir.LambdaParam:
		return "", true
	case *ir.Binary:
		if denied, ok := checkExprReadAccess(p, x.L, defaultSource, mgr); !ok {
			return denied, false
		}
		return checkExprReadAccess(p, x.R, defaultSource, mgr)
	case *ir.Unary:
		return checkExprReadAccess(p, x.X, defaultSource, mgr)
	case *ir.Call:
		for _, a := range x.Args {
			if denied, ok := checkExprReadAccess(p, a, defaultSource, mgr); !ok {
				return denied, false
			}
		}
		return "", true
	case *ir.AggCall:
		for _, a := range x.Args {
			if denied, ok := checkExprReadAccess(p, a, defaultSource, mgr); !ok {
				return denied, false
			}
		}
		return checkExprReadAccess(p, x.Filter, defaultSource, mgr)
	case *ir.Subquery:
		if denied, ok := checkNodeReadAccess(p, x.Plan, defaultSource, mgr); !ok {
			return denied, false
		}
		for _, a := range x.Args {
			if denied, ok := checkExprReadAccess(p, a, defaultSource, mgr); !ok {
				return denied, false
			}
		}
		return "", true
	}
	var buf [4]ir.Expr
	for _, c := range ir.AppendExprChildren(buf[:0], e) {
		if denied, ok := checkExprReadAccess(p, c, defaultSource, mgr); !ok {
			return denied, false
		}
	}
	return "", true
}

func principalCanReadConcrete(p *auth.Principal, name string, mgr *sysdb.Manager) bool {
	if base, _, hasSnap, err := lake.SplitSnapshotSuffix(name); hasSnap && err == nil && base != "" {
		name = base
	}
	if auth.IsSystemIndex(name) {
		minScope := systemTableMinScope(name)
		if mgr != nil {
			if sc, ok := mgr.MinScope(name); ok && sc != "" {
				minScope = sc
			} else {
				minScope = auth.ScopeAdmin
			}
		}
		return p.CanReadSystemTable(name, minScope)
	}
	return p.Allows(auth.ScopeQuery) && p.CanReadIndex(name)
}

func isExternalURISource(name string) bool {
	return lake.IsExternalURI(name)
}

func (s *Server) admitQueryQuota(w http.ResponseWriter, r *http.Request) (auth.TenantQuota, func(), bool) {
	if s.quotaEnforcer == nil {
		return auth.TenantQuota{}, func() {}, true
	}
	p := s.requestPrincipal(r)
	q, rel, err := s.quotaEnforcer.AdmitQuery(r.Context(), p)
	if err != nil {
		s.emitAudit(r.Context(), r, auth.AuditEvent{
			Action:     "quota.reject",
			Resource:   r.URL.Path,
			StatusCode: http.StatusTooManyRequests,
			ErrorCode:  string(ErrCodeTooManyRequests),
		})
		w.Header().Set("Retry-After", "1")
		respondError(w, ErrCodeTooManyRequests, http.StatusTooManyRequests, err.Error())
		return auth.TenantQuota{}, nil, false
	}
	if rel == nil {
		rel = func() {}
	}
	return q, rel, true
}

func (s *Server) admitIngestQuota(ctx context.Context, r *http.Request, index string, bytes int64) error {
	if s.quotaEnforcer == nil {
		return nil
	}
	p := auth.PrincipalFromContext(ctx)
	if err := s.quotaEnforcer.AdmitIngest(ctx, p, index, bytes); err != nil {
		s.emitAudit(ctx, r, auth.AuditEvent{
			Action:     "quota.reject",
			Resource:   index,
			StatusCode: http.StatusTooManyRequests,
			ErrorCode:  string(ErrCodeTooManyRequests),
		})
		return err
	}
	return nil
}

func (s *Server) chargeScanQuota(ctx context.Context, p *auth.Principal, ioSt *objstore.IOStats) {
	if s.quotaEnforcer == nil || ioSt == nil {
		return
	}
	snap := ioSt.Snapshot()
	if snap.S3BytesFetched == 0 && snap.S3GetsTotal == 0 {
		return
	}
	_ = s.quotaEnforcer.ChargeScanBytes(ctx, p, snap.S3BytesFetched, snap.S3GetsTotal)
}

func (s *Server) emitAudit(ctx context.Context, r *http.Request, ev auth.AuditEvent) {
	if s.auditSink == nil {
		return
	}
	if ev.Timestamp.IsZero() {
		ev.Timestamp = time.Now().UTC()
	}
	if p := auth.PrincipalFromContext(ctx); p != nil {
		if ev.PrincipalID == "" {
			ev.PrincipalID = p.ID
		}
		if ev.TenantID == "" {
			ev.TenantID = p.TenantID
		}
	}
	if r != nil && ev.RequestID == "" {
		ev.RequestID = r.Header.Get("X-Request-ID")
	}
	s.auditSink.Emit(ctx, ev)
}

func (s *Server) policyResolverMiddleware(mux *http.ServeMux, next http.Handler) http.Handler {
	if s.policyResolver == nil {
		return next
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		p := auth.PrincipalFromContext(r.Context())
		if p != nil {
			_, route := mux.Handler(r)
			if isRestrictionAwareRoute(route, s.restrictionAwareRoutes) {
				pol, err := s.policyResolver.ResolvePolicy(r.Context(), p, r)
				if err != nil {
					s.emitAudit(r.Context(), r, auth.AuditEvent{
						Action:     "policy.reject",
						Resource:   r.URL.Path,
						StatusCode: http.StatusForbidden,
						ErrorCode:  string(ErrCodeForbidden),
					})
					respondError(w, ErrCodeForbidden, http.StatusForbidden, "policy resolution failed")
					return
				}
				if pol.Active() {
					r = r.WithContext(WithRequestPolicy(r.Context(), pol))
				}
			}
		}
		next.ServeHTTP(w, r)
	})
}

func isRestrictionAwareRoute(route string, extra map[string]struct{}) bool {
	switch route {
	case "GET /api/v1/query", "POST /api/v1/query", "POST /api/v1/query/stream", "GET /api/v1/query/explain",
		"GET /api/v1/sql", "POST /api/v1/sql", "GET /api/v1/sql/explain", "POST /api/v1/sql/explain",
		"GET /ch", "POST /ch", "GET /ch/{$}", "POST /ch/{$}",
		"GET /api/v1/query/jobs", "GET /api/v1/query/jobs/{id}", "DELETE /api/v1/query/jobs/{id}",
		"GET /api/v1/fields", "GET /api/v1/fields/{name}/values", "GET /api/v1/histogram":
		return true
	default:
		_, ok := extra[route]
		return ok
	}
}
