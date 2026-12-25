// Package transport defines the open-core execution, authentication, and
// protocol-listener contracts shared by REST, ClickHouse HTTP, and pluggable
// wire protocols (such as pgwire v3 or enterprise Arrow Flight SQL).
package transport

import (
	"context"
	"errors"
	"time"

	"github.com/lynxbase/lynxdb/pkg/auth"
	"github.com/lynxbase/lynxdb/pkg/database"
	"github.com/lynxbase/lynxdb/pkg/engine/columnar"
	"github.com/lynxbase/lynxdb/pkg/query"
)

// Sentinel errors returned by SessionAuthenticator and QueryExecutor
// implementations so wire protocol adapters can map them to protocol-specific
// status codes without coupling to concrete server packages.
var (
	ErrAuthRequired  = errors.New("authentication required")
	ErrInvalidToken  = errors.New("invalid credentials")
	ErrForbidden     = errors.New("forbidden")
	ErrQueryTooLarge = errors.New("query exceeds maximum allowed length")
	ErrValidation    = errors.New("validation error")
)

// Session holds the authenticated identity and immutable row/field restriction
// policy bound to one request or wire connection.
type Session struct {
	KeyID     string
	Subject   string
	Policy    query.Policy
	Indexes   []string // optional allowed index patterns
	Principal *auth.Principal
}

// SessionAuthenticator authenticates an incoming request or wire connection
// and returns its scoped Session.
type SessionAuthenticator interface {
	Authenticate(ctx context.Context, token string) (*Session, error)
}

// QueryRequest describes one protocol-neutral query submission.
type QueryRequest struct {
	QueryID   string
	Text      string
	Dialect   query.Dialect
	From      string
	To        string
	Limit     int
	Offset    int
	Timeout   int64 // nanoseconds; 0 uses server default
	MaxMemory int64 // bytes; 0 uses server default, clamped by server ceiling
	NoCache   bool
	PageBound int
}

// ExplainRule records one optimizer rule and how many times it fired.
type ExplainRule struct {
	Name  string `json:"name"`
	Count int    `json:"count"`
}

// ExplainSourceScope describes the resolved source scope of a compiled query.
type ExplainSourceScope struct {
	Type                  string   `json:"type"`
	Sources               []string `json:"sources,omitempty"`
	Pattern               string   `json:"pattern,omitempty"`
	TotalSourcesAvailable int      `json:"total_sources_available,omitempty"`
}

// ExplainExecution holds execution statistics when EXPLAIN runs with analyze=true.
type ExplainExecution struct {
	TookMS float64 `json:"took_ms"`
	Rows   int     `json:"rows"`
}

// ExplainResult describes the logical plan, optimized plan, hints, and optional
// execution profile of a query.
type ExplainResult struct {
	ResultType    string              `json:"result_type"`
	EstimatedCost string              `json:"estimated_cost"`
	UsesFullScan  bool                `json:"uses_full_scan"`
	FieldsRead    []string            `json:"fields_read"`
	SearchTerms   []string            `json:"search_terms,omitempty"`
	HasTimeBounds bool                `json:"has_time_bounds,omitempty"`
	Logical       string              `json:"logical_plan"`
	Optimized     string              `json:"optimized_plan"`
	CompileMS     float64             `json:"compile_ms,omitempty"`
	Rules         []ExplainRule       `json:"optimizer_rules,omitempty"`
	SourceScope   *ExplainSourceScope `json:"source_scope,omitempty"`
	Execution     *ExplainExecution   `json:"execution,omitempty"`
}

// QueryExecutor compiles, enforces Policy + concurrency/memory limits, and
// executes queries against the underlying database.
type QueryExecutor interface {
	Compile(sess *Session, req QueryRequest) (*query.Compiled, database.QueryOptions, error)
	Execute(ctx context.Context, sess *Session, req QueryRequest) (*columnar.Result, *query.Compiled, error)
	Explain(ctx context.Context, sess *Session, req QueryRequest, analyze bool) (*ExplainResult, error)
}

// StreamingQueryExecutor is optionally implemented by a QueryExecutor that can
// hold query admission slots and memory budgets across result streaming.
type StreamingQueryExecutor interface {
	QueryExecutor
	ExecuteInto(ctx context.Context, sess *Session, req QueryRequest, consume func(*columnar.Result, *query.Compiled, time.Duration) error) error
}

// TableLister is optionally implemented by a QueryExecutor to answer catalog
// probes such as SHOW TABLES scoped to sess.
type TableLister interface {
	ListTables(ctx context.Context, sess *Session) ([]string, error)
}

// Listener is a lifecycle-managed protocol server attached to the LynxDB
// server (for example ClickHouse HTTP on a dedicated port, future pgwire v3,
// or downstream Arrow Flight SQL listeners).
type Listener interface {
	Name() string
	Start(ctx context.Context, exec QueryExecutor, auth SessionAuthenticator) error
	Shutdown(ctx context.Context) error
}
