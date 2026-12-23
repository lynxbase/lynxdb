package s3

import (
	"context"
	"encoding/xml"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/lynxbase/lynxdb/pkg/objstore"
)

type irsaProvider struct {
	getenv      func(string) string
	region      string
	stsEndpoint string
	httpClient  *http.Client
	nowFn       func() time.Time
}

func newIRSAProvider(opts ChainOptions) *irsaProvider {
	hc := opts.HTTPClient
	if hc == nil {
		hc = &http.Client{Timeout: 10 * time.Second}
	}

	return &irsaProvider{
		getenv:      opts.getenv,
		region:      opts.Region,
		stsEndpoint: opts.STSEndpoint,
		httpClient:  hc,
		nowFn:       opts.now,
	}
}

func (p *irsaProvider) Retrieve(ctx context.Context) (objstore.Credentials, error) {
	tokenFile := strings.TrimSpace(p.getenv("AWS_WEB_IDENTITY_TOKEN_FILE"))
	roleARN := strings.TrimSpace(p.getenv("AWS_ROLE_ARN"))
	if tokenFile == "" && roleARN == "" {
		return objstore.Credentials{}, errProviderNotConfigured
	}
	if tokenFile == "" || roleARN == "" {
		return objstore.Credentials{}, fmt.Errorf("%w: AWS_WEB_IDENTITY_TOKEN_FILE and AWS_ROLE_ARN must both be set", errFatalCredConfig)
	}

	// Re-read the projected OIDC token on every refresh so rotated Kubernetes
	// service-account tokens are picked up automatically.
	rawJWT, err := os.ReadFile(tokenFile)
	if err != nil {
		return objstore.Credentials{}, fmt.Errorf("%w: read AWS_WEB_IDENTITY_TOKEN_FILE %s: %v", errFatalCredConfig, tokenFile, err)
	}
	jwt := strings.TrimSpace(string(rawJWT))
	if jwt == "" {
		return objstore.Credentials{}, fmt.Errorf("%w: AWS_WEB_IDENTITY_TOKEN_FILE %s is empty", errFatalCredConfig, tokenFile)
	}

	sessionName := strings.TrimSpace(p.getenv("AWS_ROLE_SESSION_NAME"))
	if sessionName == "" {
		sessionName = "lynxdb-" + strconv.FormatInt(p.nowFn().UnixMilli(), 10)
	}

	endpoint := p.stsEndpoint
	if endpoint == "" {
		endpoint = strings.TrimSpace(p.getenv("AWS_ENDPOINT_URL_STS"))
	}
	if endpoint == "" {
		region := p.region
		if region == "" {
			region = strings.TrimSpace(p.getenv("AWS_REGION"))
		}
		if region == "" {
			region = strings.TrimSpace(p.getenv("AWS_DEFAULT_REGION"))
		}
		if region != "" && region != "auto" {
			endpoint = "https://sts." + region + ".amazonaws.com"
		} else {
			endpoint = "https://sts.amazonaws.com"
		}
	}

	form := url.Values{}
	form.Set("Action", "AssumeRoleWithWebIdentity")
	form.Set("Version", "2011-06-15")
	form.Set("RoleArn", roleARN)
	form.Set("RoleSessionName", sessionName)
	form.Set("WebIdentityToken", jwt)
	encodedForm := form.Encode()

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, strings.NewReader(encodedForm))
	if err != nil {
		return objstore.Credentials{}, fmt.Errorf("build STS AssumeRoleWithWebIdentity request: %w", err)
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")

	resp, err := p.httpClient.Do(req)
	if err != nil {
		return objstore.Credentials{}, fmt.Errorf("call STS AssumeRoleWithWebIdentity: %w", err)
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(io.LimitReader(resp.Body, 128<<10))
	if err != nil {
		return objstore.Credentials{}, fmt.Errorf("read STS response: %w", err)
	}
	if resp.StatusCode != http.StatusOK {
		var stsErr struct {
			Error struct {
				Code    string `xml:"Code"`
				Message string `xml:"Message"`
			} `xml:"Error"`
		}
		if xml.Unmarshal(body, &stsErr) == nil && stsErr.Error.Code != "" {
			return objstore.Credentials{}, fmt.Errorf("STS AssumeRoleWithWebIdentity HTTP %d (%s): %s",
				resp.StatusCode, stsErr.Error.Code, stsErr.Error.Message)
		}

		return objstore.Credentials{}, fmt.Errorf("STS AssumeRoleWithWebIdentity HTTP %d: %s",
			resp.StatusCode, strings.TrimSpace(string(body)))
	}

	var parsed struct {
		Credentials struct {
			AccessKeyID     string `xml:"AccessKeyId"`
			SecretAccessKey string `xml:"SecretAccessKey"`
			SessionToken    string `xml:"SessionToken"`
			Expiration      string `xml:"Expiration"`
		} `xml:"AssumeRoleWithWebIdentityResult>Credentials"`
	}
	if err := xml.Unmarshal(body, &parsed); err != nil {
		return objstore.Credentials{}, fmt.Errorf("decode STS XML response: %w", err)
	}
	c := parsed.Credentials
	if c.AccessKeyID == "" || c.SecretAccessKey == "" {
		return objstore.Credentials{}, fmt.Errorf("STS response missing AccessKeyId or SecretAccessKey")
	}

	var exp time.Time
	if c.Expiration != "" {
		exp, err = time.Parse(time.RFC3339, strings.TrimSpace(c.Expiration))
		if err != nil {
			exp, err = time.Parse(time.RFC3339Nano, strings.TrimSpace(c.Expiration))
			if err != nil {
				return objstore.Credentials{}, fmt.Errorf("parse STS Expiration %q: %w", c.Expiration, err)
			}
		}
	}

	return objstore.Credentials{
		AccessKeyID:     strings.TrimSpace(c.AccessKeyID),
		SecretAccessKey: strings.TrimSpace(c.SecretAccessKey),
		SessionToken:    strings.TrimSpace(c.SessionToken),
		ExpiresAt:       exp,
	}, nil
}
