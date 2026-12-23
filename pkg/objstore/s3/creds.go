package s3

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"
	"strings"
	"sync/atomic"
	"time"

	"golang.org/x/sync/singleflight"

	"github.com/lynxbase/lynxdb/pkg/objstore"
)

const (
	// credRefreshWindow triggers proactive credential renewal 5 minutes before
	// temporary STS / Pod Identity / IMDSv2 credentials expire.
	credRefreshWindow = 5 * time.Minute
)

// ErrNoCredentials reports that no provider in the AWS credential chain yielded
// valid credentials and anonymous mode was not enabled.
var ErrNoCredentials = errors.New("s3: no valid credentials found in credential chain")

// ChainOptions configures the AWS credential resolution chain.
type ChainOptions struct {
	AccessKeyID     string
	SecretAccessKey string
	SessionToken    string
	Region          string
	Anonymous       bool
	AllowAnonymous  bool

	// CustomProvider overrides the built-in chain when non-nil.
	CustomProvider objstore.CredentialsProvider

	// Optional overrides used by tests to isolate filesystem, environment,
	// container-detection, and STS/IMDS HTTP endpoints.
	Getenv           func(string) string
	HTTPClient       *http.Client
	STSEndpoint      string
	IMDSEndpoint     string
	ContainerCheckFn func() bool
	NowFn            func() time.Time
}

func (o *ChainOptions) getenv(key string) string {
	if o.Getenv != nil {
		return o.Getenv(key)
	}

	return os.Getenv(key)
}

func (o *ChainOptions) now() time.Time {
	if o.NowFn != nil {
		return o.NowFn()
	}

	return time.Now()
}

// StaticCredentialsProvider returns a fixed Credentials value.
type StaticCredentialsProvider struct {
	Creds objstore.Credentials
}

// Retrieve returns p.Creds immediately with zero allocations.
func (p StaticCredentialsProvider) Retrieve(_ context.Context) (objstore.Credentials, error) {
	if p.Creds.AccessKeyID == "" || p.Creds.SecretAccessKey == "" {
		return objstore.Credentials{}, fmt.Errorf("s3 static credentials: missing access_key_id or secret_access_key")
	}

	return p.Creds, nil
}

// CachedCredentialsProvider wraps a CredentialsProvider with lock-free atomic
// reads on the hot path and singleflight deduplication during token refresh.
type CachedCredentialsProvider struct {
	inner         objstore.CredentialsProvider
	refreshWindow time.Duration
	nowFn         func() time.Time

	current atomic.Pointer[objstore.Credentials]
	sf      singleflight.Group
}

// NewCachedCredentialsProvider wraps inner in a lock-free atomic cache that
// refreshes expiring credentials singleflighted 5 minutes before expiry.
func NewCachedCredentialsProvider(inner objstore.CredentialsProvider, nowFn func() time.Time) *CachedCredentialsProvider {
	if nowFn == nil {
		nowFn = time.Now
	}

	return &CachedCredentialsProvider{
		inner:         inner,
		refreshWindow: credRefreshWindow,
		nowFn:         nowFn,
	}
}

// Retrieve returns cached credentials via a single atomic pointer load on the
// steady-state hot path, refreshing via singleflight when within 5 minutes of expiry.
func (c *CachedCredentialsProvider) Retrieve(ctx context.Context) (objstore.Credentials, error) {
	now := c.nowFn()
	cur := c.current.Load()
	if cur != nil {
		if cur.ExpiresAt.IsZero() {
			return *cur, nil
		}
		if now.Add(c.refreshWindow).Before(cur.ExpiresAt) {
			return *cur, nil
		}
	}

	type sfResult struct {
		creds objstore.Credentials
	}
	val, err, _ := c.sf.Do("refresh", func() (any, error) {
		// Re-check after entering singleflight in case an earlier waiter just refreshed.
		nowInner := c.nowFn()
		if latest := c.current.Load(); latest != nil {
			if latest.ExpiresAt.IsZero() || nowInner.Add(c.refreshWindow).Before(latest.ExpiresAt) {
				return sfResult{creds: *latest}, nil
			}
		}
		fresh, rerr := c.inner.Retrieve(ctx)
		if rerr != nil {
			return sfResult{}, rerr
		}
		stored := fresh
		c.current.Store(&stored)

		return sfResult{creds: fresh}, nil
	})
	if err != nil {
		// If proactive refresh failed while cached credentials have not yet hard-expired,
		// continue serving the still-valid credentials rather than failing live queries.
		if cur != nil && !cur.Expired(c.nowFn()) {
			return *cur, nil
		}

		return objstore.Credentials{}, err
	}

	return val.(sfResult).creds, nil
}

// chainProvider evaluates configured credential sources in AWS precedence order.
type chainProvider struct {
	providers []namedProvider
	allowAnon bool
}

type namedProvider struct {
	name string
	p    objstore.CredentialsProvider
}

func (cp *chainProvider) Retrieve(ctx context.Context) (objstore.Credentials, error) {
	var errs []string
	for _, np := range cp.providers {
		creds, err := np.p.Retrieve(ctx)
		if err == nil && creds.AccessKeyID != "" && creds.SecretAccessKey != "" {
			return creds, nil
		}
		if err != nil && !errors.Is(err, errProviderNotConfigured) {
			// Actionable security/configuration errors (such as SSRF rejection or
			// IMDSv2 hop-limit timeout diagnostics) must surface clearly.
			if errors.Is(err, errFatalCredConfig) {
				return objstore.Credentials{}, err
			}
			errs = append(errs, fmt.Sprintf("%s: %v", np.name, err))
		}
	}
	if cp.allowAnon {
		return objstore.Credentials{}, nil
	}
	if len(errs) > 0 {
		return objstore.Credentials{}, fmt.Errorf("%w (%s)", ErrNoCredentials, strings.Join(errs, "; "))
	}

	return objstore.Credentials{}, ErrNoCredentials
}

var (
	errProviderNotConfigured = errors.New("provider not configured")
	errFatalCredConfig       = errors.New("invalid credential provider configuration")
)

// ResolveCredentialsProvider constructs the full cached AWS credential chain
// and reports whether requests should be sent unsigned (anonymous).
func ResolveCredentialsProvider(opts ChainOptions) (provider objstore.CredentialsProvider, anonymous bool, err error) {
	if opts.Anonymous {
		if opts.AccessKeyID != "" || opts.SecretAccessKey != "" {
			return nil, false, fmt.Errorf("s3 credentials: cannot combine anonymous mode with static credentials")
		}

		return nil, true, nil
	}
	if (opts.AccessKeyID != "") != (opts.SecretAccessKey != "") {
		return nil, false, fmt.Errorf("s3 credentials: access_key_id and secret_access_key must both be set")
	}
	if opts.CustomProvider != nil {
		return NewCachedCredentialsProvider(opts.CustomProvider, opts.NowFn), false, nil
	}
	if opts.AccessKeyID != "" && opts.SecretAccessKey != "" {
		return StaticCredentialsProvider{
			Creds: objstore.Credentials{
				AccessKeyID:     opts.AccessKeyID,
				SecretAccessKey: opts.SecretAccessKey,
				SessionToken:    opts.SessionToken,
			},
		}, false, nil
	}

	chain := &chainProvider{
		allowAnon: opts.AllowAnonymous,
		providers: []namedProvider{
			{name: "env", p: &envCredentialsProvider{getenv: opts.getenv}},
			{name: "shared_file", p: &sharedFileCredentialsProvider{getenv: opts.getenv}},
			{name: "pod_identity", p: newPodIdentityProvider(opts)},
			{name: "irsa_sts", p: newIRSAProvider(opts)},
			{name: "ec2_imdsv2", p: newIMDSv2Provider(opts)},
		},
	}

	return NewCachedCredentialsProvider(chain, opts.NowFn), false, nil
}

type envCredentialsProvider struct {
	getenv func(string) string
}

func (p *envCredentialsProvider) Retrieve(_ context.Context) (objstore.Credentials, error) {
	akid := strings.TrimSpace(p.getenv("AWS_ACCESS_KEY_ID"))
	secret := strings.TrimSpace(p.getenv("AWS_SECRET_ACCESS_KEY"))
	if akid == "" && secret == "" {
		return objstore.Credentials{}, errProviderNotConfigured
	}
	if akid == "" || secret == "" {
		return objstore.Credentials{}, fmt.Errorf("%w: incomplete AWS_ACCESS_KEY_ID / AWS_SECRET_ACCESS_KEY environment variables", errFatalCredConfig)
	}

	return objstore.Credentials{
		AccessKeyID:     akid,
		SecretAccessKey: secret,
		SessionToken:    strings.TrimSpace(p.getenv("AWS_SESSION_TOKEN")),
	}, nil
}
