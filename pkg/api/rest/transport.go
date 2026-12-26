package rest

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"sort"
	"strings"
	"time"

	"github.com/lynxbase/lynxdb/pkg/api/transport"
	"github.com/lynxbase/lynxdb/pkg/auth"
	"github.com/lynxbase/lynxdb/pkg/database"
	"github.com/lynxbase/lynxdb/pkg/engine/columnar"
	"github.com/lynxbase/lynxdb/pkg/engine/physical"
	"github.com/lynxbase/lynxdb/pkg/ir"
	"github.com/lynxbase/lynxdb/pkg/mem"
	"github.com/lynxbase/lynxdb/pkg/objstore"
	"github.com/lynxbase/lynxdb/pkg/query"
)

// QueryExecutor returns a protocol-neutral transport.QueryExecutor (also
// implementing transport.StreamingQueryExecutor and transport.TableLister)
// backed by s.
func (s *Server) QueryExecutor() transport.QueryExecutor {
	return &serverQueryExecutor{s: s}
}

// SessionAuthenticator returns a transport.SessionAuthenticator backed by s's
// configured auth.Authenticator, or nil when authentication is disabled.
func (s *Server) SessionAuthenticator() transport.SessionAuthenticator {
	if !s.authEnabled() {
		return nil
	}
	return &serverSessionAuthenticator{s: s}
}

// effectiveQueryMaxMemory returns the effective per-query memory ceiling in
// bytes (explicit query.max_memory or auto-sized from RootPool.Query), or 0 if
// unbounded. Client-requested limits are strictly clamped to this ceiling.
func (s *Server) effectiveQueryMaxMemory() int64 {
	if s.db != nil {
		if limit := s.db.MaxMemory(); limit > 0 {
			return limit
		}
	}
	if cfgLimit := int64(s.currentQueryConfig().MaxMemory); cfgLimit > 0 {
		return cfgLimit
	}
	if s.rootPool != nil && s.rootPool.Query != nil {
		return mem.AutoQueryMaxMemory(s.rootPool.Query.ElasticLimit())
	}
	return 0
}

type serverSessionAuthenticator struct {
	s *Server
}

func (a *serverSessionAuthenticator) Authenticate(ctx context.Context, token string) (*transport.Session, error) {
	if strings.TrimSpace(token) == "" {
		return nil, transport.ErrAuthRequired
	}
	p, err := a.s.authenticator.Authenticate(ctx, auth.Credentials{
		Scheme: "Bearer",
		Secret: token,
	})
	if err != nil || p == nil {
		a.s.emitAudit(ctx, nil, auth.AuditEvent{
			Action:     "auth.fail",
			Resource:   "transport",
			StatusCode: http.StatusUnauthorized,
			ErrorCode:  string(ErrCodeInvalidToken),
		})
		return nil, transport.ErrInvalidToken
	}
	if !p.Allows(auth.ScopeQuery) && !p.Allows(auth.ScopeAdmin) {
		a.s.emitAudit(auth.WithPrincipal(ctx, p), nil, auth.AuditEvent{
			Action:     "auth.forbid",
			Resource:   "transport",
			StatusCode: http.StatusForbidden,
			ErrorCode:  string(ErrCodeForbidden),
		})
		return nil, fmt.Errorf("%w: this operation requires scope: %s (your key has scope: %s)",
			transport.ErrForbidden, auth.ScopeQuery, p.PrimaryScope())
	}
	var pol query.Policy
	if a.s.policyResolver != nil {
		pol, err = a.s.policyResolver.ResolvePolicy(ctx, p, nil)
		if err != nil {
			a.s.emitAudit(auth.WithPrincipal(ctx, p), nil, auth.AuditEvent{
				Action:     "policy.reject",
				Resource:   "transport",
				StatusCode: http.StatusForbidden,
				ErrorCode:  string(ErrCodeForbidden),
			})
			return nil, fmt.Errorf("%w: policy resolution failed", transport.ErrForbidden)
		}
	}
	return &transport.Session{
		KeyID:     p.ID,
		Subject:   p.Subject,
		Policy:    pol,
		Indexes:   p.Indexes.Read,
		Principal: p,
	}, nil
}

type serverQueryExecutor struct {
	s *Server
}

var (
	_ transport.QueryExecutor          = (*serverQueryExecutor)(nil)
	_ transport.StreamingQueryExecutor = (*serverQueryExecutor)(nil)
	_ transport.TableLister            = (*serverQueryExecutor)(nil)
)

func sessionPrincipal(sess *transport.Session) *auth.Principal {
	if sess == nil {
		return nil
	}
	if sess.Principal != nil {
		return sess.Principal
	}
	if sess.KeyID == "" && sess.Subject == "" && len(sess.Indexes) == 0 {
		return nil
	}
	return &auth.Principal{
		ID:      sess.KeyID,
		Subject: sess.Subject,
		Scopes:  []auth.Scope{auth.ScopeQuery},
		Indexes: auth.IndexAccess{Read: sess.Indexes},
	}
}

func (e *serverQueryExecutor) Compile(sess *transport.Session, req transport.QueryRequest) (*query.Compiled, database.QueryOptions, error) {
	if req.Text == "" {
		return nil, database.QueryOptions{}, fmt.Errorf("%w: query is required", transport.ErrValidation)
	}
	if maxLen := e.s.currentQueryConfig().MaxQueryLength; maxLen > 0 && len(req.Text) > maxLen {
		return nil, database.QueryOptions{}, fmt.Errorf("%w: query length %d exceeds maximum allowed length of %d bytes",
			transport.ErrQueryTooLarge, len(req.Text), maxLen)
	}

	var pol query.Policy
	if sess != nil {
		pol = sess.Policy
	}
	c, err := pol.CompileWith(req.Text, query.Options{Dialect: req.Dialect})
	if err != nil {
		return nil, database.QueryOptions{}, err
	}

	principal := sessionPrincipal(sess)
	if c.SystemFlushLogs && e.s.authEnabled() && (principal == nil || !principal.Allows(auth.ScopeAdmin)) {
		return nil, database.QueryOptions{}, fmt.Errorf("%w: SYSTEM FLUSH LOGS requires scope: %s", transport.ErrForbidden, auth.ScopeAdmin)
	}
	if c.LakeIndexerOp != nil && c.LakeIndexerOp.IsMutation() && e.s.authEnabled() && (principal == nil || !principal.Allows(auth.ScopeAdmin)) {
		return nil, database.QueryOptions{}, fmt.Errorf("%w: lake indexer mutations require scope: %s", transport.ErrForbidden, auth.ScopeAdmin)
	}
	if principal != nil {
		if denied, ok := e.s.checkPlanReadAccess(principal, c.Logical.Root, database.DefaultSource); !ok {
			return nil, database.QueryOptions{}, fmt.Errorf("%w: this key may not read the index %s", transport.ErrForbidden, denied)
		}
	}

	opts, err := queryTimeRange(req.From, req.To)
	if err != nil {
		return nil, database.QueryOptions{}, fmt.Errorf("%w: %s", transport.ErrValidation, err.Error())
	}

	// Clients may only tighten execution timeout and memory budget, never loosen
	// or disable server-side limits.
	if req.Timeout > 0 {
		opts.Timeout = time.Duration(req.Timeout)
	}
	if req.MaxMemory > 0 {
		serverCap := e.s.effectiveQueryMaxMemory()
		if serverCap > 0 && req.MaxMemory > serverCap {
			opts.MaxMemory = serverCap
		} else {
			opts.MaxMemory = req.MaxMemory
		}
	}
	opts.QueryID = req.QueryID
	opts.NoCache = req.NoCache
	opts.PageBound = req.PageBound
	if DetectResultType(c.Plan) == ResultTypeAggregate {
		opts.Weight = 2
	} else {
		opts.Weight = 1
	}
	if principal != nil {
		opts.Principal = principal
		opts.KeyID = principal.ID
		if principal.HasReadRestriction() {
			opts.AllowIndex = principal.CanReadIndexFunc()
		}
	}
	return c, opts, nil
}

func (e *serverQueryExecutor) Execute(ctx context.Context, sess *transport.Session, req transport.QueryRequest) (*columnar.Result, *query.Compiled, error) {
	var (
		outRes      *columnar.Result
		outCompiled *query.Compiled
	)
	err := e.ExecuteInto(ctx, sess, req, func(res *columnar.Result, compiled *query.Compiled, _ time.Duration) error {
		outRes = res
		outCompiled = compiled
		return nil
	})
	if err != nil {
		return nil, nil, err
	}
	return outRes, outCompiled, nil
}

func (e *serverQueryExecutor) ExecuteInto(
	ctx context.Context,
	sess *transport.Session,
	req transport.QueryRequest,
	consume func(*columnar.Result, *query.Compiled, time.Duration) error,
) error {
	principal := sessionPrincipal(sess)
	if e.s.authEnabled() && principal != nil && !principal.Allows(auth.ScopeQuery) && !principal.Allows(auth.ScopeAdmin) {
		return fmt.Errorf("%w: this operation requires scope: %s", transport.ErrForbidden, auth.ScopeQuery)
	}
	c, opts, err := e.Compile(sess, req)
	if err != nil {
		return err
	}

	releaseQuota := func() {}
	if e.s.quotaEnforcer != nil {
		q, rel, qerr := e.s.quotaEnforcer.AdmitQuery(ctx, principal)
		if qerr != nil {
			return fmt.Errorf("%w: %v", database.ErrTooManyQueries, qerr)
		}
		if rel != nil {
			releaseQuota = rel
		}
		applyTenantQuota(&opts, q)
	}
	defer releaseQuota()

	if (e.s.remoteStorageActive() || e.s.quotaEnforcer != nil || e.s.auditSink != nil) && opts.IOStats == nil {
		opts.IOStats = &objstore.IOStats{}
	}
	if e.s.beforeQuery != nil {
		e.s.beforeQuery(c)
	}

	start := time.Now()
	rt := string(DetectResultType(c.Plan))
	var (
		took         time.Duration
		rowsReturned int64
		consumeErr   error
	)
	err = e.s.db.QueryInto(ctx, c, opts, func(res *columnar.Result) {
		took = time.Since(start)
		rowsReturned = int64(res.Len())
		consumeErr = consume(res, c, took)
	})
	if took == 0 {
		took = time.Since(start)
	}
	if !errors.Is(err, database.ErrTimeRangeTooWide) {
		e.s.recordQuery(rt, took, err)
	}
	e.s.chargeScanQuota(ctx, principal, opts.IOStats)
	if e.s.auditSink != nil {
		var s3Bytes int64
		if opts.IOStats != nil {
			s3Bytes = opts.IOStats.Snapshot().S3BytesFetched
		}
		ev := auth.AuditEvent{
			Timestamp:    time.Now().UTC(),
			Action:       "query.run",
			PolicyID:     c.PolicyID,
			Resource:     "transport",
			StatusCode:   http.StatusOK,
			Duration:     took,
			RowsReturned: rowsReturned,
			S3BytesRead:  s3Bytes,
		}
		if principal != nil {
			ev.PrincipalID = principal.ID
			ev.TenantID = principal.TenantID
		}
		if err != nil {
			code, status := queryErrorCode(err)
			ev.StatusCode = status
			ev.ErrorCode = string(code)
		}
		e.s.auditSink.Emit(ctx, ev)
	}
	if err != nil {
		return err
	}
	return consumeErr
}

func (e *serverQueryExecutor) Explain(ctx context.Context, sess *transport.Session, req transport.QueryRequest, analyze bool) (*transport.ExplainResult, error) {
	compileStart := time.Now()
	c, opts, err := e.Compile(sess, req)
	compileTook := time.Since(compileStart)
	if err != nil {
		return nil, err
	}

	principal := sessionPrincipal(sess)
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
	rules := make([]transport.ExplainRule, 0, len(c.Applied))
	for _, a := range c.Applied {
		rules = append(rules, transport.ExplainRule{Name: a.Rule, Count: a.Count})
	}
	out := &transport.ExplainResult{
		ResultType:    string(DetectResultType(c.Plan)),
		EstimatedCost: cost,
		UsesFullScan:  !hasTimeBounds && !hasSearchHints,
		FieldsRead:    hints.RequiredCols,
		SearchTerms:   hints.SearchTerms,
		HasTimeBounds: hasTimeBounds,
		Logical:       ir.Render(c.Logical),
		Optimized:     ir.Render(c.Plan),
		CompileMS:     durationMS(compileTook),
		Rules:         rules,
	}
	if hints.SourceScopeType != "" {
		scope := &transport.ExplainSourceScope{
			Type:    hints.SourceScopeType,
			Sources: hints.SourceScopeSources,
			Pattern: hints.SourceScopePattern,
		}
		if c.PolicyID == [32]byte{} {
			names := e.s.db.Names()
			avail := len(names)
			if principal != nil && principal.HasReadRestriction() {
				avail = 0
				for _, n := range names {
					if !auth.IsSystemIndex(n) && principal.CanReadIndex(n) {
						avail++
					}
				}
			}
			scope.TotalSourcesAvailable = avail
		}
		out.SourceScope = scope
	}

	if analyze {
		releaseQuota := func() {}
		if e.s.quotaEnforcer != nil {
			q, rel, qerr := e.s.quotaEnforcer.AdmitQuery(ctx, principal)
			if qerr != nil {
				return nil, fmt.Errorf("%w: %v", database.ErrTooManyQueries, qerr)
			}
			if rel != nil {
				releaseQuota = rel
			}
			applyTenantQuota(&opts, q)
		}
		defer releaseQuota()

		opts.Weight = 1
		runStart := time.Now()
		res, runErr := e.s.runQuery(ctx, c, opts)
		if runErr != nil {
			return nil, runErr
		}
		e.s.chargeScanQuota(ctx, principal, opts.IOStats)
		out.Execution = &transport.ExplainExecution{
			TookMS: durationMS(time.Since(runStart)),
			Rows:   res.Len(),
		}
	}

	return out, nil
}

func (e *serverQueryExecutor) ListTables(_ context.Context, sess *transport.Session) ([]string, error) {
	names := e.s.db.Names()
	principal := sessionPrincipal(sess)
	out := make([]string, 0, len(names))
	for _, n := range names {
		if auth.IsSystemIndex(n) {
			continue
		}
		if principal != nil && !principal.CanReadIndex(n) {
			continue
		}
		out = append(out, n)
	}
	sort.Strings(out)
	return out, nil
}
