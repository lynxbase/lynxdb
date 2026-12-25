package auth

import (
	"context"
	"net/http"
	"time"

	"github.com/lynxbase/lynxdb/pkg/query"
)

// Principal is the authenticated identity attached to every request context
// across REST, ES, Splunk HEC, OTLP HTTP/gRPC, and future transports.
type Principal struct {
	ID       string      // Key ID, OIDC sub, or SAML NameID
	TenantID string      // Multi-tenant isolation identifier (empty in single-tenant OSS)
	Subject  string      // Human-readable name or email
	Scopes   []Scope     // Effective scopes (ingest, query, admin, full)
	Groups   []string    // IdP or RBAC role names
	Indexes  IndexAccess // Read/write index glob allowlists
	IsRoot   bool
	Attrs    map[string]string // Extra claims for policy/quota evaluation

	// matcher holds pre-compiled read/write glob matchers when constructed by
	// KeyStore so per-request authorization allocates zero bytes.
	matcher *compiledIndexAccess
	// canReadFn is a pre-bound method value for CanReadIndex built once per
	// storedKey so passing AllowIndex into query options allocates zero bytes.
	canReadFn func(string) bool
}

// Allows reports whether p holds the given scope. Root principals and
// ScopeFull principals satisfy every scope.
func (p *Principal) Allows(s Scope) bool {
	if p == nil {
		return false
	}
	if p.IsRoot {
		return true
	}
	for _, sc := range p.Scopes {
		if sc == ScopeFull || sc == s {
			return true
		}
	}
	return false
}

// PrimaryScope returns the principal's first declared scope for diagnostics,
// or ScopeFull for root principals without an explicit scope slice.
func (p *Principal) PrimaryScope() Scope {
	if p == nil {
		return ""
	}
	if len(p.Scopes) > 0 {
		return p.Scopes[0]
	}
	if p.IsRoot {
		return ScopeFull
	}
	return ""
}

// HasReadRestriction reports whether p restricts readable indexes via an
// explicit allowlist.
func (p *Principal) HasReadRestriction() bool {
	return p != nil && len(p.Indexes.Read) > 0
}

// HasIndexRestriction reports whether p carries either a read or write index
// allowlist.
func (p *Principal) HasIndexRestriction() bool {
	return p != nil && (len(p.Indexes.Read) > 0 || len(p.Indexes.Write) > 0)
}

// CanReadIndex reports whether p may read the named user index.
func (p *Principal) CanReadIndex(name string) bool {
	if p == nil {
		return false
	}
	if p.matcher != nil {
		return p.matcher.matchRead(name)
	}
	return MatchIndex(p.Indexes.Read, name)
}

// CanReadIndexFunc returns a function matching CanReadIndex without allocating
// a per-request method-value closure when p was constructed by KeyStore.
func (p *Principal) CanReadIndexFunc() func(string) bool {
	if p == nil {
		return nil
	}
	if p.canReadFn != nil {
		return p.canReadFn
	}
	return p.CanReadIndex
}

// CanWriteIndex reports whether p may write to or mutate the named index.
// Writes to the reserved system.* namespace are always rejected, even for
// unrestricted root or admin principals.
func (p *Principal) CanWriteIndex(name string) bool {
	if p == nil || IsSystemIndex(name) {
		return false
	}
	if p.matcher != nil {
		return p.matcher.matchWrite(name)
	}
	return MatchIndex(p.Indexes.Write, name)
}

// CanReadSystemTable reports whether p may read the named system.* table
// requiring at least minScope. Scope checks always run first (admin satisfies
// both query and admin system table scopes); if explicit read_indexes are
// configured, the table name must also match them.
func (p *Principal) CanReadSystemTable(table string, minScope Scope) bool {
	if p == nil || !IsSystemIndex(table) {
		return false
	}
	if minScope == ScopeQuery {
		if !p.Allows(ScopeQuery) && !p.Allows(ScopeAdmin) {
			return false
		}
	} else if !p.Allows(minScope) {
		return false
	}
	if len(p.Indexes.Read) == 0 {
		return true
	}
	return p.CanReadIndex(table)
}

// KeyInfo converts p into a legacy KeyInfo view for backward compatibility
// with callers still reading KeyInfoFromContext.
func (p *Principal) KeyInfo() *KeyInfo {
	if p == nil {
		return nil
	}
	return &KeyInfo{
		ID:      p.ID,
		Name:    p.Subject,
		Scope:   p.PrimaryScope(),
		IsRoot:  p.IsRoot,
		Indexes: p.Indexes.Clone(),
	}
}

// Credentials holds transport-extracted authentication material.
type Credentials struct {
	Scheme string // "Bearer", "ApiKey", "Basic", "Splunk", "Cookie"
	KeyID  string
	Secret string
	Header string
}

// Authenticator verifies credentials and resolves a Principal.
// OSS default: KeyStoreAuthenticator wrapping *auth.KeyStore.
type Authenticator interface {
	Authenticate(ctx context.Context, creds Credentials) (*Principal, error)
}

// PolicyResolver resolves the base query.Policy for a Principal and request.
// Any caller-supplied ?restrict= or body restrict narrows this monotonically
// via Policy.Narrow. Exported as an open-core extension seam (#175, #350).
type PolicyResolver interface {
	ResolvePolicy(ctx context.Context, p *Principal, r *http.Request) (query.Policy, error)
}

// TenantQuota specifies per-request execution and scan bounds (#334).
type TenantQuota struct {
	MaxQueryMemoryBytes int64
	MaxQueryTimeout     time.Duration
	MaxS3ScanBytes      int64
	MaxS3Requests       int64
	MaxConcurrent       int
}

// QuotaEnforcer enforces per-tenant/per-key rate, concurrency, memory, and S3
// byte budgets. Exported as an open-core extension seam (#175, #334).
type QuotaEnforcer interface {
	AdmitQuery(ctx context.Context, p *Principal) (quota TenantQuota, release func(), err error)
	AdmitIngest(ctx context.Context, p *Principal, index string, bytes int64) error
	ChargeScanBytes(ctx context.Context, p *Principal, s3Bytes int64, s3Reqs int64) error
}

// AuditEvent is an immutable compliance record for auth, query, ingest, and
// admin actions.
type AuditEvent struct {
	Timestamp    time.Time
	RequestID    string
	QueryID      string
	Action       string // "auth.fail", "query.run", "ingest.reject", "index.delete", "key.create", ...
	PrincipalID  string
	TenantID     string
	PolicyID     [32]byte
	Resource     string
	StatusCode   int
	Duration     time.Duration
	RowsReturned int64
	S3BytesRead  int64
	ErrorCode    string
}

// AuditSink receives security and operational audit records.
// Exported as an open-core extension seam (#175).
type AuditSink interface {
	Emit(ctx context.Context, ev AuditEvent)
}

// KeyStoreAuthenticator adapts *KeyStore to the Authenticator interface.
type KeyStoreAuthenticator struct {
	Store *KeyStore
}

// NewKeyStoreAuthenticator wraps store as an Authenticator. Returns nil when
// store is nil so callers can check authenticator == nil for disabled auth.
func NewKeyStoreAuthenticator(store *KeyStore) *KeyStoreAuthenticator {
	if store == nil {
		return nil
	}
	return &KeyStoreAuthenticator{Store: store}
}

// Authenticate verifies API key credentials against the underlying KeyStore.
func (a *KeyStoreAuthenticator) Authenticate(_ context.Context, creds Credentials) (*Principal, error) {
	if a == nil || a.Store == nil {
		return nil, ErrInvalidCredentials
	}
	if creds.Secret == "" {
		return nil, ErrMissingCredentials
	}
	p := a.Store.VerifyPrincipal(creds.Secret)
	if p == nil || (creds.KeyID != "" && creds.KeyID != p.ID) {
		return nil, ErrInvalidCredentials
	}
	return p, nil
}
