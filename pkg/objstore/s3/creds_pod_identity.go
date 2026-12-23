package s3

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/netip"
	"net/url"
	"os"
	"strings"
	"time"

	"github.com/lynxbase/lynxdb/pkg/objstore"
)

const (
	ecsMetadataBaseURL = "http://169.254.170.2"
)

var (
	ecsLinkLocalIPv4 = netip.MustParseAddr("169.254.170.2")
	eksLinkLocalIPv4 = netip.MustParseAddr("169.254.170.23")
	eksLinkLocalIPv6 = netip.MustParseAddr("fd00:ec2::23")
)

type podIdentityProvider struct {
	getenv     func(string) string
	httpClient *http.Client
}

func newPodIdentityProvider(opts ChainOptions) *podIdentityProvider {
	hc := opts.HTTPClient
	if hc == nil {
		hc = &http.Client{Timeout: 5 * time.Second}
	}

	return &podIdentityProvider{
		getenv:     opts.getenv,
		httpClient: hc,
	}
}

func (p *podIdentityProvider) Retrieve(ctx context.Context) (objstore.Credentials, error) {
	fullURI := strings.TrimSpace(p.getenv("AWS_CONTAINER_CREDENTIALS_FULL_URI"))
	relURI := strings.TrimSpace(p.getenv("AWS_CONTAINER_CREDENTIALS_RELATIVE_URI"))
	if fullURI == "" && relURI == "" {
		return objstore.Credentials{}, errProviderNotConfigured
	}

	var targetURL string
	if fullURI != "" {
		if err := validateContainerCredentialsURI(fullURI); err != nil {
			return objstore.Credentials{}, fmt.Errorf("%w: %v", errFatalCredConfig, err)
		}
		targetURL = fullURI
	} else {
		if !strings.HasPrefix(relURI, "/") {
			relURI = "/" + relURI
		}
		targetURL = ecsMetadataBaseURL + relURI
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, targetURL, nil)
	if err != nil {
		return objstore.Credentials{}, fmt.Errorf("build container credentials request: %w", err)
	}
	req.Header.Set("Accept", "application/json")

	// Re-read the authorization token file on every fetch because EKS Pod Identity
	// rotates projected service-account JWTs on disk over the pod's lifetime.
	if tokenFile := strings.TrimSpace(p.getenv("AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE")); tokenFile != "" {
		rawTok, err := os.ReadFile(tokenFile)
		if err != nil {
			return objstore.Credentials{}, fmt.Errorf("%w: read AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE %s: %v", errFatalCredConfig, tokenFile, err)
		}
		tok := strings.TrimRight(string(rawTok), "\r\n")
		if strings.ContainsAny(tok, "\r\n") || tok == "" {
			return objstore.Credentials{}, fmt.Errorf("%w: invalid token in AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE", errFatalCredConfig)
		}
		req.Header.Set("Authorization", tok)
	} else if envTok := strings.TrimSpace(p.getenv("AWS_CONTAINER_AUTHORIZATION_TOKEN")); envTok != "" {
		req.Header.Set("Authorization", envTok)
	}

	resp, err := p.httpClient.Do(req)
	if err != nil {
		return objstore.Credentials{}, fmt.Errorf("fetch container credentials: %w", err)
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(io.LimitReader(resp.Body, 64<<10))
	if err != nil {
		return objstore.Credentials{}, fmt.Errorf("read container credentials body: %w", err)
	}
	if resp.StatusCode != http.StatusOK {
		return objstore.Credentials{}, fmt.Errorf("container credentials HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
	}

	var payload struct {
		AccessKeyID     string `json:"AccessKeyId"`
		SecretAccessKey string `json:"SecretAccessKey"`
		Token           string `json:"Token"`
		Expiration      string `json:"Expiration"`
		Code            string `json:"Code"`
		Message         string `json:"Message"`
	}
	if err := json.Unmarshal(body, &payload); err != nil {
		return objstore.Credentials{}, fmt.Errorf("decode container credentials JSON: %w", err)
	}
	if payload.AccessKeyID == "" || payload.SecretAccessKey == "" {
		return objstore.Credentials{}, fmt.Errorf("container credentials response missing keys (code=%s msg=%s)", payload.Code, payload.Message)
	}

	var exp time.Time
	if payload.Expiration != "" {
		exp, err = time.Parse(time.RFC3339, payload.Expiration)
		if err != nil {
			exp, err = time.Parse(time.RFC3339Nano, payload.Expiration)
			if err != nil {
				return objstore.Credentials{}, fmt.Errorf("parse container credentials Expiration %q: %w", payload.Expiration, err)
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

// validateContainerCredentialsURI prevents SSRF via AWS_CONTAINER_CREDENTIALS_FULL_URI
// by restricting plaintext HTTP targets to loopback or the dedicated ECS/EKS
// link-local credential agent addresses (169.254.170.2, 169.254.170.23, fd00:ec2::23).
func validateContainerCredentialsURI(rawURI string) error {
	u, err := url.Parse(rawURI)
	if err != nil {
		return fmt.Errorf("parse AWS_CONTAINER_CREDENTIALS_FULL_URI: %w", err)
	}
	if u.Scheme != "http" && u.Scheme != "https" {
		return fmt.Errorf("AWS_CONTAINER_CREDENTIALS_FULL_URI must use http or https scheme, got %q", u.Scheme)
	}
	host := u.Hostname()
	if host == "" {
		return fmt.Errorf("AWS_CONTAINER_CREDENTIALS_FULL_URI has empty host")
	}
	if strings.EqualFold(host, "localhost") {
		return nil
	}
	addr, err := netip.ParseAddr(host)
	if err != nil {
		return fmt.Errorf("AWS_CONTAINER_CREDENTIALS_FULL_URI host %q is not loopback or EKS/ECS link-local", host)
	}
	addr = addr.Unmap()
	if addr.IsLoopback() || addr == ecsLinkLocalIPv4 || addr == eksLinkLocalIPv4 || addr == eksLinkLocalIPv6 {
		return nil
	}

	return fmt.Errorf("AWS_CONTAINER_CREDENTIALS_FULL_URI host %q rejected (must be loopback or 169.254.170.23 / 169.254.170.2 / fd00:ec2::23)", host)
}
