package rest

import (
	"net/http"

	"github.com/lynxbase/lynxdb/pkg/api/transport"
	"github.com/lynxbase/lynxdb/pkg/auth"
	"github.com/lynxbase/lynxdb/pkg/export"
	"github.com/lynxbase/lynxdb/pkg/lake"
	"github.com/lynxbase/lynxdb/pkg/lake/indexer"
	"github.com/lynxbase/lynxdb/pkg/load"
	"github.com/lynxbase/lynxdb/pkg/objstore"
	"github.com/lynxbase/lynxdb/pkg/sysdb"
)

// ServerOption customizes a Server during PrepareServerWithOptions or
// NewServerWithOptions before routes and middleware are frozen.
type ServerOption func(*Server) error

// WithRoutes registers a callback that mounts additional routes on the
// server's ServeMux before the middleware chain freezes. Added routes are
// rejected on requests carrying a query.Policy unless explicitly opted in
// with WithRestrictionAwareRoutes.
func WithRoutes(fn func(mux *http.ServeMux, s *Server)) ServerOption {
	return func(s *Server) error {
		if fn != nil {
			s.extraRoutes = append(s.extraRoutes, fn)
		}
		return nil
	}
}

// WithRestrictionAwareRoutes marks route patterns registered via WithRoutes as
// restriction-aware so requests carrying a query.Policy may reach them.
// Patterns must match the exact ServeMux pattern string (for example
// "POST /api/v1/custom/query").
func WithRestrictionAwareRoutes(patterns ...string) ServerOption {
	return func(s *Server) error {
		if len(patterns) == 0 {
			return nil
		}
		if s.restrictionAwareRoutes == nil {
			s.restrictionAwareRoutes = make(map[string]struct{}, len(patterns))
		}
		for _, p := range patterns {
			if p != "" {
				s.restrictionAwareRoutes[p] = struct{}{}
			}
		}
		return nil
	}
}

// WithMiddleware appends an HTTP middleware wrapper that runs inside
// RecoveryMiddleware, RequestIDMiddleware, LoggingMiddleware, and
// KeyAuthMiddleware, and outside restrictRoutes(mux). Multiple options execute
// in registration order (first registered is outermost).
func WithMiddleware(mw func(http.Handler) http.Handler) ServerOption {
	return func(s *Server) error {
		if mw != nil {
			s.extraMiddleware = append(s.extraMiddleware, mw)
		}
		return nil
	}
}

// WithObjectStore supplies a pre-configured object store to the server.
// Ownership remains with the caller; the server will not close st on shutdown.
func WithObjectStore(st objstore.Store) ServerOption {
	return func(s *Server) error {
		s.objStore = st
		s.ownsObjStore = false
		return nil
	}
}

// WithLoadPolicyGuard replaces the default allowlist PolicyGuard for
// server-side loads (/api/v1/load). Downstream editions use this to enforce
// per-tenant bucket RBAC or custom URI authorization.
func WithLoadPolicyGuard(g load.PolicyGuard) ServerOption {
	return func(s *Server) error {
		s.loadPolicyGuard = g
		return nil
	}
}

// WithLoadS3Factory overrides S3 client construction for server-side loads
// (/api/v1/load), supporting custom IAM/KMS brokers and deterministic tests.
func WithLoadS3Factory(fn load.S3ClientFactory) ServerOption {
	return func(s *Server) error {
		s.loadS3Factory = fn
		return nil
	}
}

// WithExportPolicyGuard replaces the default allowlist PolicyGuard for
// server-side exports (/api/v1/export and PPL `into "<uri>"`).
func WithExportPolicyGuard(g export.PolicyGuard) ServerOption {
	return func(s *Server) error {
		s.exportPolicyGuard = g
		return nil
	}
}

// WithExportS3Factory overrides S3 client construction for server-side exports,
// supporting custom IAM/KMS brokers and deterministic tests.
func WithExportS3Factory(fn export.S3ClientFactory) ServerOption {
	return func(s *Server) error {
		s.exportS3Factory = fn
		return nil
	}
}

// WithLakeCatalog injects an external table catalog (such as an Iceberg/Glue
// catalog in downstream editions) in place of the default local Registry.
func WithLakeCatalog(cat lake.Catalog) ServerOption {
	return func(s *Server) error {
		s.lakeCatalog = cat
		return nil
	}
}

// WithIcebergHTTPClient injects a custom HTTP client for Iceberg REST Catalog
// requests (e.g. mTLS, custom CA, or in-process test transports).
func WithIcebergHTTPClient(client *http.Client) ServerOption {
	return func(s *Server) error {
		s.icebergHTTPClient = client
		return nil
	}
}

// WithLakeIndexerFactories overrides S3, SQS, and Kafka client construction for
// managed event-driven Lake Indexer workers (#485), supporting custom credential
// brokers and deterministic unit/integration tests.
func WithLakeIndexerFactories(
	s3Fn indexer.S3StoreFactory,
	sqsFn indexer.SQSFactory,
	kafkaFn indexer.KafkaFactory,
) ServerOption {
	return func(s *Server) error {
		if s3Fn != nil {
			s.lakeS3Factory = s3Fn
		}
		if sqsFn != nil {
			s.lakeSQSFactory = sqsFn
		}
		if kafkaFn != nil {
			s.lakeKafkaFactory = kafkaFn
		}
		return nil
	}
}

// WithAuthenticator replaces the default KeyStoreAuthenticator across REST,
// Elasticsearch compatibility, Splunk HEC, and OTLP HTTP/gRPC transports.
// Exported as an open-core extension seam for OIDC/SAML/custom identity providers (#175).
func WithAuthenticator(a auth.Authenticator) ServerOption {
	return func(s *Server) error {
		s.authenticator = a
		return nil
	}
}

// WithPolicyResolver attaches a PolicyResolver that computes the base
// query.Policy for each authenticated query/metadata request before caller
// restrict parameters are narrowed monotonically (#175, #350).
func WithPolicyResolver(r auth.PolicyResolver) ServerOption {
	return func(s *Server) error {
		s.policyResolver = r
		return nil
	}
}

// WithQuotaEnforcer attaches a QuotaEnforcer for per-tenant/per-key query
// admission, ingest admission, and S3 scan byte accounting (#175, #334).
func WithQuotaEnforcer(q auth.QuotaEnforcer) ServerOption {
	return func(s *Server) error {
		s.quotaEnforcer = q
		return nil
	}
}

// WithAuditSink attaches an AuditSink that receives compliance records for
// authentication, query, ingest, key management, and DDL events (#175).
func WithAuditSink(sink auth.AuditSink) ServerOption {
	return func(s *Server) error {
		s.auditSink = sink
		return nil
	}
}

// WithListener attaches a lifecycle-managed transport.Listener (for example
// a dedicated ClickHouse HTTP port, future pgwire v3, or downstream Arrow
// Flight SQL listener) started and shut down with the server (#402).
func WithListener(l transport.Listener) ServerOption {
	return func(s *Server) error {
		if l != nil {
			s.listeners = append(s.listeners, l)
		}
		return nil
	}
}

// WithSystemTables registers additional declarative system.* TableSpecs prior
// to sysdb.Manager.Bootstrap (#486). Open-core extension seam for downstream
// audit, RBAC, and distributed cluster system tables.
func WithSystemTables(fn func(reg *sysdb.Registry)) ServerOption {
	return func(s *Server) error {
		if fn == nil {
			return nil
		}
		prev := s.dbCfg.RegisterSystemTables
		if prev == nil {
			s.dbCfg.RegisterSystemTables = fn
		} else {
			s.dbCfg.RegisterSystemTables = func(reg *sysdb.Registry) {
				prev(reg)
				fn(reg)
			}
		}
		return nil
	}
}

// NewServerWithOptions opens the database in cfg.DataDir and builds the API
// server with the supplied ServerOptions applied.
func NewServerWithOptions(cfg Config, opts ...ServerOption) (*Server, error) {
	s, err := PrepareServerWithOptions(cfg, opts...)
	if err != nil {
		return nil, err
	}
	if err := s.openDatabase(); err != nil {
		if s.rateLimiter != nil {
			s.rateLimiter.Stop()
		}
		return nil, err
	}

	return s, nil
}
