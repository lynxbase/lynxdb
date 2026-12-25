package catalog

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/lynxbase/lynxdb/pkg/objstore"
)

const (
	defaultRESTTimeout       = 30 * time.Second
	defaultOAuth2RefreshSkew = 60 * time.Second
	maxRESTResponseBytes     = 32 << 20
)

// RESTCatalogConfig configures an Apache Iceberg REST Catalog client
// compatible with AWS Glue Iceberg REST, Apache Polaris, Tabular, and Lakekeeper.
type RESTCatalogConfig struct {
	// BaseURL is the catalog endpoint root, e.g. "https://catalog.internal:8181".
	BaseURL string
	// Warehouse is the optional warehouse query parameter sent to GET /v1/config.
	Warehouse string
	// Prefix overrides the optional REST path prefix (/v1/{prefix}/namespaces/...).
	// When empty, discovered automatically from GET /v1/config.
	Prefix string
	// BearerToken is an optional static Authorization bearer token.
	BearerToken string
	// OAuth2ClientID, OAuth2ClientSecret, OAuth2Scope, and OAuth2TokenURL enable
	// OAuth2 client_credentials token exchange & automatic refresh.
	// When OAuth2TokenURL is empty, defaults to BaseURL + "/v1/oauth/tokens".
	OAuth2ClientID     string
	OAuth2ClientSecret string
	OAuth2Scope        string
	OAuth2TokenURL     string
	// ExtraHeaders are attached to every catalog HTTP request.
	ExtraHeaders map[string]string
	// HTTPClient optionally overrides the default HTTP client (e.g. SSRF-safe transport).
	HTTPClient *http.Client
	// StoreFactory optionally builds an objstore.Store when the REST catalog
	// returns only metadata-location without inline metadata JSON.
	StoreFactory func(ctx context.Context, bucket string, creds *S3Credentials) (objstore.Store, error)
	// Cache caches immutable metadata fetched via metadata-location fallback.
	Cache *MetadataCache
}

// RESTCatalog implements TableCatalog against the Apache Iceberg REST Catalog
// OpenAPI specification (GET /v1/config, POST /v1/oauth/tokens,
// GET /v1/{prefix}/namespaces/{ns}/tables/{table}).
type RESTCatalog struct {
	cfg        RESTCatalogConfig
	baseURL    string
	httpClient *http.Client

	cfgMu      sync.Mutex
	configInit bool
	prefix     string
	defaults   map[string]string
	overrides  map[string]string

	tokMu       sync.Mutex
	accessToken string
	tokenExpiry time.Time
}

var _ TableCatalog = (*RESTCatalog)(nil)

// NewRESTCatalog constructs a new Iceberg REST Catalog client.
func NewRESTCatalog(cfg RESTCatalogConfig) (*RESTCatalog, error) {
	base := strings.TrimRight(strings.TrimSpace(cfg.BaseURL), "/")
	if base == "" {
		return nil, errors.New("catalog: RESTCatalog requires a non-empty BaseURL")
	}
	u, err := url.Parse(base)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Hostname() == "" {
		return nil, fmt.Errorf("catalog: invalid RESTCatalog BaseURL %q", cfg.BaseURL)
	}
	client := cfg.HTTPClient
	if client == nil {
		client = &http.Client{Timeout: defaultRESTTimeout}
	}

	return &RESTCatalog{
		cfg:        cfg,
		baseURL:    base,
		httpClient: client,
		prefix:     strings.Trim(cfg.Prefix, "/"),
	}, nil
}

type restConfigResponse struct {
	Defaults  map[string]string `json:"defaults"`
	Overrides map[string]string `json:"overrides"`
}

type restOAuthTokenResponse struct {
	AccessToken string `json:"access_token"`
	TokenType   string `json:"token_type"`
	ExpiresIn   int64  `json:"expires_in"`
}

type restStorageCredential struct {
	Prefix string            `json:"prefix"`
	Config map[string]string `json:"config"`
}

type restLoadTableResponse struct {
	MetadataLocation   string                  `json:"metadata-location"`
	Metadata           json.RawMessage         `json:"metadata"`
	Config             map[string]string       `json:"config"`
	StorageCredentials []restStorageCredential `json:"storage-credentials"`
}

// FetchConfig queries GET /v1/config (once per client) to discover catalog
// prefix routing and default/override configuration properties.
func (c *RESTCatalog) FetchConfig(ctx context.Context) error {
	c.cfgMu.Lock()
	defer c.cfgMu.Unlock()
	if c.configInit {
		return nil
	}
	endpoint := c.baseURL + "/v1/config"
	if c.cfg.Warehouse != "" {
		endpoint += "?warehouse=" + url.QueryEscape(c.cfg.Warehouse)
	}
	body, status, err := c.doGET(ctx, endpoint)
	if err != nil {
		return fmt.Errorf("catalog: rest GET /v1/config: %w", err)
	}
	if status < 200 || status >= 300 {
		return fmt.Errorf("catalog: rest GET /v1/config returned HTTP %d: %s", status, truncateErrBody(body))
	}
	var resp restConfigResponse
	if err := json.Unmarshal(body, &resp); err != nil {
		return fmt.Errorf("catalog: parse /v1/config response: %w", err)
	}
	c.defaults = resp.Defaults
	c.overrides = resp.Overrides
	if c.prefix == "" {
		if p := resp.Overrides["prefix"]; p != "" {
			c.prefix = strings.Trim(p, "/")
		} else if p := resp.Defaults["prefix"]; p != "" {
			c.prefix = strings.Trim(p, "/")
		}
	}
	c.configInit = true

	return nil
}

// LoadTable loads an Iceberg table snapshot from the REST Catalog, extracting
// any vended S3 credentials and resolving inline metadata or metadata-location.
func (c *RESTCatalog) LoadTable(ctx context.Context, ident TableIdent, opts LoadOptions) (*TableSnapshot, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if len(ident.Namespace) == 0 || ident.Name == "" {
		return nil, fmt.Errorf("catalog: RESTCatalog requires non-empty namespace and table name")
	}
	if err := c.FetchConfig(ctx); err != nil {
		return nil, err
	}

	c.cfgMu.Lock()
	prefix := c.prefix
	defaults := c.defaults
	overrides := c.overrides
	c.cfgMu.Unlock()

	// Per Iceberg REST OpenAPI spec, multi-level namespaces are joined by ASCII
	// Unit Separator (0x1F) and URL-escaped.
	nsJoined := strings.Join(ident.Namespace, "\x1f")
	pathBuilder := strings.Builder{}
	pathBuilder.WriteString(c.baseURL)
	pathBuilder.WriteString("/v1/")
	if prefix != "" {
		pathBuilder.WriteString(prefix)
		pathBuilder.WriteByte('/')
	}
	pathBuilder.WriteString("namespaces/")
	pathBuilder.WriteString(url.PathEscape(nsJoined))
	pathBuilder.WriteString("/tables/")
	pathBuilder.WriteString(url.PathEscape(ident.Name))

	body, status, err := c.doGET(ctx, pathBuilder.String())
	if err != nil {
		return nil, fmt.Errorf("catalog: rest load table %s.%s: %w", strings.Join(ident.Namespace, "."), ident.Name, err)
	}
	if status == http.StatusNotFound {
		return nil, fmt.Errorf("%w: %s.%s", ErrTableNotFound, strings.Join(ident.Namespace, "."), ident.Name)
	}
	if status < 200 || status >= 300 {
		return nil, fmt.Errorf("catalog: rest load table %s.%s returned HTTP %d: %s",
			strings.Join(ident.Namespace, "."), ident.Name, status, truncateErrBody(body))
	}

	var resp restLoadTableResponse
	if err := json.Unmarshal(body, &resp); err != nil {
		return nil, fmt.Errorf("catalog: parse rest load table response: %w", err)
	}

	// Merge catalog defaults < table config < storage-credentials < catalog overrides.
	mergedCfg := make(map[string]string, len(defaults)+len(resp.Config)+len(overrides))
	for k, v := range defaults {
		mergedCfg[k] = v
	}
	for k, v := range resp.Config {
		mergedCfg[k] = v
	}
	for _, sc := range resp.StorageCredentials {
		for k, v := range sc.Config {
			mergedCfg[k] = v
		}
	}
	for k, v := range overrides {
		mergedCfg[k] = v
	}
	vended := extractVendedS3Credentials(mergedCfg)

	var snap *TableSnapshot
	if len(resp.Metadata) > 0 && string(resp.Metadata) != "null" {
		snap, err = ParseTableMetadata(resp.Metadata, resp.MetadataLocation, opts.SnapshotID)
		if err != nil {
			return nil, err
		}
	} else if resp.MetadataLocation != "" {
		if c.cfg.StoreFactory == nil {
			return nil, fmt.Errorf("catalog: rest table %s.%s omitted inline metadata and StoreFactory is nil",
				strings.Join(ident.Namespace, "."), ident.Name)
		}
		bucket, _, perr := storeKeyFromURI(resp.MetadataLocation, "", "")
		if perr != nil {
			return nil, perr
		}
		store, serr := c.cfg.StoreFactory(ctx, bucket, vended)
		if serr != nil {
			return nil, serr
		}
		defer func() { _ = store.Close() }()
		direct := &DirectS3Catalog{Store: store, Bucket: bucket, Cache: c.cfg.Cache}
		snap, err = direct.LoadTable(ctx, TableIdent{Location: resp.MetadataLocation}, opts)
		if err != nil {
			return nil, err
		}
	} else {
		return nil, fmt.Errorf("catalog: rest load table response missing both metadata and metadata-location")
	}

	snap.VendedCredentials = vended
	if snap.TableConfig == nil {
		snap.TableConfig = mergedCfg
	} else {
		for k, v := range mergedCfg {
			if _, exists := snap.TableConfig[k]; !exists {
				snap.TableConfig[k] = v
			}
		}
	}

	return snap, nil
}

func (c *RESTCatalog) bearerToken(ctx context.Context) (string, error) {
	if c.cfg.OAuth2ClientID == "" && c.cfg.OAuth2ClientSecret == "" {
		return c.cfg.BearerToken, nil
	}
	c.tokMu.Lock()
	if c.accessToken != "" && time.Now().Before(c.tokenExpiry) {
		tok := c.accessToken
		c.tokMu.Unlock()

		return tok, nil
	}
	c.tokMu.Unlock()

	return c.refreshOAuth2Token(ctx)
}

func (c *RESTCatalog) refreshOAuth2Token(ctx context.Context) (string, error) {
	c.tokMu.Lock()
	defer c.tokMu.Unlock()
	if c.accessToken != "" && time.Now().Before(c.tokenExpiry) {
		return c.accessToken, nil
	}

	tokURL := c.cfg.OAuth2TokenURL
	if tokURL == "" {
		tokURL = c.baseURL + "/v1/oauth/tokens"
	}
	form := url.Values{}
	form.Set("grant_type", "client_credentials")
	form.Set("client_id", c.cfg.OAuth2ClientID)
	form.Set("client_secret", c.cfg.OAuth2ClientSecret)
	if c.cfg.OAuth2Scope != "" {
		form.Set("scope", c.cfg.OAuth2Scope)
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, tokURL, strings.NewReader(form.Encode()))
	if err != nil {
		return "", err
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	req.Header.Set("Accept", "application/json")
	for k, v := range c.cfg.ExtraHeaders {
		req.Header.Set(k, v)
	}

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return "", fmt.Errorf("catalog: oauth2 token request: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return "", err
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return "", fmt.Errorf("catalog: oauth2 token endpoint returned HTTP %d: %s", resp.StatusCode, truncateErrBody(raw))
	}
	var tr restOAuthTokenResponse
	if err := json.Unmarshal(raw, &tr); err != nil {
		return "", fmt.Errorf("catalog: parse oauth2 token response: %w", err)
	}
	if tr.AccessToken == "" {
		return "", errors.New("catalog: oauth2 token response missing access_token")
	}
	ttl := time.Duration(tr.ExpiresIn) * time.Second
	if ttl <= 0 {
		ttl = 15 * time.Minute
	}
	if ttl > defaultOAuth2RefreshSkew {
		ttl -= defaultOAuth2RefreshSkew
	}
	c.accessToken = tr.AccessToken
	c.tokenExpiry = time.Now().Add(ttl)

	return c.accessToken, nil
}

func (c *RESTCatalog) doGET(ctx context.Context, endpoint string) ([]byte, int, error) {
	body, status, err := c.doGETOnce(ctx, endpoint)
	if err != nil {
		return nil, 0, err
	}
	// If OAuth2 token was rejected with 401, invalidate and retry once.
	if status == http.StatusUnauthorized && (c.cfg.OAuth2ClientID != "" || c.cfg.OAuth2ClientSecret != "") {
		c.tokMu.Lock()
		c.accessToken = ""
		c.tokenExpiry = time.Time{}
		c.tokMu.Unlock()

		return c.doGETOnce(ctx, endpoint)
	}

	return body, status, nil
}

func (c *RESTCatalog) doGETOnce(ctx context.Context, endpoint string) ([]byte, int, error) {
	tok, err := c.bearerToken(ctx)
	if err != nil {
		return nil, 0, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return nil, 0, err
	}
	req.Header.Set("Accept", "application/json")
	if tok != "" {
		req.Header.Set("Authorization", "Bearer "+tok)
	}
	for k, v := range c.cfg.ExtraHeaders {
		req.Header.Set(k, v)
	}
	resp, err := c.httpClient.Do(req)
	if err != nil {
		return nil, 0, err
	}
	defer func() { _ = resp.Body.Close() }()
	body, err := io.ReadAll(io.LimitReader(resp.Body, maxRESTResponseBytes))
	if err != nil {
		return nil, resp.StatusCode, err
	}

	return body, resp.StatusCode, nil
}

func extractVendedS3Credentials(cfg map[string]string) *S3Credentials {
	if len(cfg) == 0 {
		return nil
	}
	ak := cfg["s3.access-key-id"]
	sk := cfg["s3.secret-access-key"]
	st := cfg["s3.session-token"]
	ep := cfg["s3.endpoint"]
	rg := cfg["client.region"]
	if rg == "" {
		rg = cfg["s3.region"]
	}
	fps := strings.EqualFold(cfg["s3.path-style-access"], "true")
	if ak == "" && sk == "" && st == "" && ep == "" && rg == "" && !fps {
		return nil
	}

	return &S3Credentials{
		AccessKeyID:     ak,
		SecretAccessKey: sk,
		SessionToken:    st,
		Endpoint:        ep,
		Region:          rg,
		ForcePathStyle:  fps,
	}
}

func truncateErrBody(b []byte) string {
	s := strings.TrimSpace(string(b))
	if len(s) > 256 {
		return s[:256] + "..."
	}

	return s
}
