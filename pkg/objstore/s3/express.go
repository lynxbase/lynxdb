package s3

import (
	"context"
	"encoding/xml"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/lynxbase/lynxdb/pkg/objstore"
)

const expressSessionRefreshSkew = 60 * time.Second

// parseExpressBucketAZ extracts the Availability Zone ID (e.g. "eun1-az1")
// from an AWS S3 Express One Zone directory bucket name ("<base>--<az>--x-s3").
func parseExpressBucketAZ(bucket string) (string, bool) {
	b := strings.ToLower(strings.TrimSpace(bucket))
	base, ok := strings.CutSuffix(b, "--x-s3")
	if !ok {
		return "", false
	}
	idx := strings.LastIndex(base, "--")
	if idx <= 0 || idx+2 >= len(base) {
		return "", false
	}
	return base[idx+2:], true
}

func isExpressEndpoint(endpoint string) bool {
	return strings.Contains(strings.ToLower(endpoint), "s3express-")
}

type createSessionXML struct {
	XMLName     xml.Name `xml:"CreateSessionResult"`
	Credentials struct {
		AccessKeyID     string `xml:"AccessKeyId"`
		SecretAccessKey string `xml:"SecretAccessKey"`
		SessionToken    string `xml:"SessionToken"`
		Expiration      string `xml:"Expiration"`
	} `xml:"Credentials"`
}

// expressSessionProvider exchanges base IAM credentials for 5-minute scoped
// S3 Express One Zone session credentials via GET /?session and caches them
// until 60 seconds before expiry.
type expressSessionProvider struct {
	base       objstore.CredentialsProvider
	signer     *Signer // service="s3express", standard X-Amz-Security-Token header
	scheme     string
	hostHeader string
	basePath   string
	pathStyle  bool
	bucket     string
	pool       *dnsPool
	transport  *http.Transport
	nowFn      func() time.Time

	mu     sync.Mutex
	cached objstore.Credentials
}

func newExpressSessionProvider(
	base objstore.CredentialsProvider,
	region string,
	addr endpointAddressing,
	bucket string,
	pool *dnsPool,
	transport *http.Transport,
	nowFn func() time.Time,
) *expressSessionProvider {
	return &expressSessionProvider{
		base: base,
		signer: NewSigner(SignerOptions{
			Service:          "s3express",
			Region:           region,
			DoubleEncodePath: false,
			NormalizePath:    false,
		}),
		scheme:     addr.scheme,
		hostHeader: addr.hostHeader,
		basePath:   addr.basePath,
		pathStyle:  addr.pathStyle,
		bucket:     bucket,
		pool:       pool,
		transport:  transport,
		nowFn:      nowFn,
	}
}

func (p *expressSessionProvider) Retrieve(ctx context.Context) (objstore.Credentials, error) {
	now := p.nowFn()
	p.mu.Lock()
	if p.cached.AccessKeyID != "" && !p.cached.Expired(now.Add(expressSessionRefreshSkew)) {
		creds := p.cached
		p.mu.Unlock()
		return creds, nil
	}
	p.mu.Unlock()

	p.mu.Lock()
	defer p.mu.Unlock()
	now = p.nowFn()
	if p.cached.AccessKeyID != "" && !p.cached.Expired(now.Add(expressSessionRefreshSkew)) {
		return p.cached, nil
	}

	baseCreds, err := p.base.Retrieve(ctx)
	if err != nil {
		return objstore.Credentials{}, fmt.Errorf("s3express base creds: %w", err)
	}

	reqCtx := ctx
	if reqCtx == nil {
		reqCtx = context.Background()
	}
	slot := p.pool.pick("")
	path := p.basePath + "/"
	if p.pathStyle {
		path = p.basePath + "/" + p.bucket
	}
	escaped := EscapeS3Path(path)

	req := &http.Request{
		Method:     http.MethodGet,
		Proto:      "HTTP/1.1",
		ProtoMajor: 1,
		ProtoMinor: 1,
		Host:       p.hostHeader,
		URL: &url.URL{
			Scheme:   p.scheme,
			Host:     slot.addr,
			Path:     path,
			RawPath:  escaped,
			RawQuery: "session=",
		},
		Header: http.Header{
			"X-Amz-Create-Session-Mode": []string{"ReadWrite"},
		},
	}
	req = req.WithContext(reqCtx)
	if err := p.signer.SignRequest(req, baseCreds, EmptyPayloadSHA256, now); err != nil {
		return objstore.Credentials{}, fmt.Errorf("s3express sign CreateSession: %w", err)
	}

	resp, err := p.transport.RoundTrip(req)
	if err != nil {
		return objstore.Credentials{}, fmt.Errorf("s3express CreateSession: %w", err)
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return objstore.Credentials{}, fmt.Errorf("s3express CreateSession read: %w", err)
	}
	if resp.StatusCode != http.StatusOK {
		return objstore.Credentials{}, fmt.Errorf("s3express CreateSession: %w",
			parseS3ErrorResponse(resp.StatusCode, body, resp.Header.Get("X-Amz-Request-Id")))
	}

	var parsed createSessionXML
	if err := xml.Unmarshal(body, &parsed); err != nil {
		return objstore.Credentials{}, fmt.Errorf("s3express CreateSession parse xml: %w", err)
	}
	if parsed.Credentials.AccessKeyID == "" || parsed.Credentials.SessionToken == "" {
		return objstore.Credentials{}, fmt.Errorf("s3express CreateSession returned empty credentials")
	}
	exp, err := time.Parse(time.RFC3339, parsed.Credentials.Expiration)
	if err != nil {
		exp = now.Add(5 * time.Minute)
	}
	creds := objstore.Credentials{
		AccessKeyID:     parsed.Credentials.AccessKeyID,
		SecretAccessKey: parsed.Credentials.SecretAccessKey,
		SessionToken:    parsed.Credentials.SessionToken,
		ExpiresAt:       exp,
	}
	p.cached = creds
	return creds, nil
}
