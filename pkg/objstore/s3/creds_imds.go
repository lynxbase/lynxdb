package s3

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/lynxbase/lynxdb/pkg/objstore"
)

const (
	defaultIMDSEndpoint = "http://169.254.169.254"
	imdsTokenTTLSeconds = "21600"
	imdsTokenSafety     = 60 * time.Second
)

type imdsProvider struct {
	getenv           func(string) string
	endpoint         string
	httpClient       *http.Client
	containerCheckFn func() bool
	nowFn            func() time.Time

	mu          sync.Mutex // guards token and tokenExpiry
	token       string
	tokenExpiry time.Time
}

func newIMDSv2Provider(opts ChainOptions) *imdsProvider {
	hc := opts.HTTPClient
	if hc == nil {
		var protocols http.Protocols
		protocols.SetHTTP1(true)
		hc = &http.Client{
			Timeout: 2 * time.Second,
			Transport: &http.Transport{
				Protocols: &protocols,
				DialContext: (&net.Dialer{
					Timeout:   1 * time.Second,
					KeepAlive: 30 * time.Second,
				}).DialContext,
				ResponseHeaderTimeout: 2 * time.Second,
				MaxIdleConns:          2,
				MaxIdleConnsPerHost:   2,
				IdleConnTimeout:       30 * time.Second,
			},
		}
	}
	checkContainer := opts.ContainerCheckFn
	if checkContainer == nil {
		checkContainer = detectContainerEnvironment
	}

	return &imdsProvider{
		getenv:           opts.getenv,
		endpoint:         opts.IMDSEndpoint,
		httpClient:       hc,
		containerCheckFn: checkContainer,
		nowFn:            opts.now,
	}
}

func (p *imdsProvider) baseEndpoint() string {
	if p.endpoint != "" {
		return strings.TrimRight(p.endpoint, "/")
	}
	if envEP := strings.TrimSpace(p.getenv("AWS_EC2_METADATA_SERVICE_ENDPOINT")); envEP != "" {
		return strings.TrimRight(envEP, "/")
	}

	return defaultIMDSEndpoint
}

func (p *imdsProvider) Retrieve(ctx context.Context) (objstore.Credentials, error) {
	disabled := strings.TrimSpace(p.getenv("AWS_EC2_METADATA_DISABLED"))
	if strings.EqualFold(disabled, "true") || disabled == "1" {
		return objstore.Credentials{}, errProviderNotConfigured
	}

	base := p.baseEndpoint()
	tok, err := p.getToken(ctx, base, false)
	if err != nil {
		return objstore.Credentials{}, err
	}

	role, status, err := p.imdsGet(ctx, base+"/latest/meta-data/iam/security-credentials/", tok)
	if err == nil && status == http.StatusUnauthorized {
		tok, err = p.getToken(ctx, base, true)
		if err != nil {
			return objstore.Credentials{}, err
		}
		role, status, err = p.imdsGet(ctx, base+"/latest/meta-data/iam/security-credentials/", tok)
	}
	if err != nil {
		return objstore.Credentials{}, fmt.Errorf("IMDSv2 list IAM role: %w", err)
	}
	if status != http.StatusOK {
		return objstore.Credentials{}, fmt.Errorf("IMDSv2 list IAM role HTTP %d", status)
	}

	roleName := ""
	for line := range strings.SplitSeq(role, "\n") {
		if trimmed := strings.TrimSpace(line); trimmed != "" {
			roleName = trimmed

			break
		}
	}
	if roleName == "" {
		return objstore.Credentials{}, fmt.Errorf("IMDSv2 returned no IAM role attached to instance")
	}

	credsJSON, status, err := p.imdsGet(ctx, base+"/latest/meta-data/iam/security-credentials/"+roleName, tok)
	if err != nil {
		return objstore.Credentials{}, fmt.Errorf("IMDSv2 fetch role %s credentials: %w", roleName, err)
	}
	if status != http.StatusOK {
		return objstore.Credentials{}, fmt.Errorf("IMDSv2 role %s HTTP %d", roleName, status)
	}

	var payload struct {
		Code            string `json:"Code"`
		AccessKeyID     string `json:"AccessKeyId"`
		SecretAccessKey string `json:"SecretAccessKey"`
		Token           string `json:"Token"`
		Expiration      string `json:"Expiration"`
	}
	if err := json.Unmarshal([]byte(credsJSON), &payload); err != nil {
		return objstore.Credentials{}, fmt.Errorf("decode IMDSv2 credentials JSON: %w", err)
	}
	if payload.AccessKeyID == "" || payload.SecretAccessKey == "" {
		return objstore.Credentials{}, fmt.Errorf("IMDSv2 credentials response missing keys (code=%s)", payload.Code)
	}

	var exp time.Time
	if payload.Expiration != "" {
		exp, err = time.Parse(time.RFC3339, payload.Expiration)
		if err != nil {
			exp, err = time.Parse(time.RFC3339Nano, payload.Expiration)
			if err != nil {
				return objstore.Credentials{}, fmt.Errorf("parse IMDSv2 Expiration %q: %w", payload.Expiration, err)
			}
		}
	}

	return objstore.Credentials{
		AccessKeyID:     payload.AccessKeyID,
		SecretAccessKey: payload.SecretAccessKey,
		SessionToken:    payload.Token,
		ExpiresAt:       exp,
	}, nil
}

func (p *imdsProvider) getToken(ctx context.Context, base string, forceRefresh bool) (string, error) {
	now := p.nowFn()
	p.mu.Lock()
	if !forceRefresh && p.token != "" && now.Add(imdsTokenSafety).Before(p.tokenExpiry) {
		tok := p.token
		p.mu.Unlock()

		return tok, nil
	}
	p.mu.Unlock()

	reqCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()

	req, err := http.NewRequestWithContext(reqCtx, http.MethodPut, base+"/latest/api/token", nil)
	if err != nil {
		return "", fmt.Errorf("build IMDSv2 token request: %w", err)
	}
	req.Header.Set("X-aws-ec2-metadata-token-ttl-seconds", imdsTokenTTLSeconds)

	resp, err := p.httpClient.Do(req)
	if err != nil {
		if ctx.Err() == nil && isTimeoutErr(err) && p.containerCheckFn() {
			return "", fmt.Errorf(
				"%w: EC2 IMDSv2 token PUT timed out from a container environment; set instance metadata option HttpPutResponseHopLimit=2 (or use EKS Pod Identity / IRSA): %v",
				errFatalCredConfig,
				err,
			)
		}

		return "", fmt.Errorf("acquire IMDSv2 token: %w", err)
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(io.LimitReader(resp.Body, 4<<10))
	if err != nil {
		return "", fmt.Errorf("read IMDSv2 token: %w", err)
	}
	if resp.StatusCode != http.StatusOK {
		return "", fmt.Errorf("acquire IMDSv2 token HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
	}

	tok := strings.TrimSpace(string(body))
	if tok == "" {
		return "", fmt.Errorf("IMDSv2 returned empty session token")
	}

	p.mu.Lock()
	p.token = tok
	p.tokenExpiry = p.nowFn().Add(21600 * time.Second)
	p.mu.Unlock()

	return tok, nil
}

func (p *imdsProvider) imdsGet(ctx context.Context, targetURL, token string) (string, int, error) {
	reqCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()

	req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, targetURL, nil)
	if err != nil {
		return "", 0, err
	}
	req.Header.Set("X-aws-ec2-metadata-token", token)

	resp, err := p.httpClient.Do(req)
	if err != nil {
		return "", 0, err
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(io.LimitReader(resp.Body, 64<<10))
	if err != nil {
		return "", resp.StatusCode, err
	}

	return string(body), resp.StatusCode, nil
}

func isTimeoutErr(err error) bool {
	if errors.Is(err, context.DeadlineExceeded) {
		return true
	}
	var ne net.Error
	if errors.As(err, &ne) && ne.Timeout() {
		return true
	}

	return false
}

func detectContainerEnvironment() bool {
	if os.Getenv("KUBERNETES_SERVICE_HOST") != "" {
		return true
	}
	if _, err := os.Stat("/.dockerenv"); err == nil {
		return true
	}
	if _, err := os.Stat("/run/.containerenv"); err == nil {
		return true
	}
	if data, err := os.ReadFile("/proc/1/cgroup"); err == nil {
		s := string(data)
		if strings.Contains(s, "docker") || strings.Contains(s, "kubepods") || strings.Contains(s, "containerd") {
			return true
		}
	}

	return false
}
