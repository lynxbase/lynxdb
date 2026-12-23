package s3

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestCredentialChainPrecedence(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	tmpDir := t.TempDir()
	credsFile := filepath.Join(tmpDir, "credentials")
	cfgFile := filepath.Join(tmpDir, "config")
	err := os.WriteFile(credsFile, []byte(`
# shared credentials
[default]
aws_access_key_id = FILE_DEFAULT_AKID
aws_secret_access_key = FILE_DEFAULT_SECRET

[analytics]
aws_access_key_id = "FILE_ANALYTICS_AKID"
aws_secret_access_key = 'FILE_ANALYTICS_SECRET'
aws_session_token = FILE_ANALYTICS_TOKEN ; inline comment
`), 0o600)
	if err != nil {
		t.Fatal(err)
	}
	err = os.WriteFile(cfgFile, []byte(`
[profile configonly]
aws_access_key_id = CFG_ONLY_AKID
aws_secret_access_key = CFG_ONLY_SECRET
`), 0o600)
	if err != nil {
		t.Fatal(err)
	}

	env := map[string]string{
		"AWS_ACCESS_KEY_ID":           "ENV_AKID",
		"AWS_SECRET_ACCESS_KEY":       "ENV_SECRET",
		"AWS_SESSION_TOKEN":           "ENV_TOKEN",
		"AWS_SHARED_CREDENTIALS_FILE": credsFile,
		"AWS_CONFIG_FILE":             cfgFile,
		"AWS_PROFILE":                 "analytics",
		"AWS_EC2_METADATA_DISABLED":   "true",
	}
	getenv := func(k string) string { return env[k] }

	// 1. Static beats env & file.
	pStatic, anon, err := ResolveCredentialsProvider(ChainOptions{
		AccessKeyID:     "STATIC_AKID",
		SecretAccessKey: "STATIC_SECRET",
		Getenv:          getenv,
	})
	if err != nil || anon {
		t.Fatalf("Resolve static: anon=%v err=%v", anon, err)
	}
	c, err := pStatic.Retrieve(ctx)
	if err != nil || c.AccessKeyID != "STATIC_AKID" {
		t.Fatalf("static precedence failed: creds=%+v err=%v", c, err)
	}

	// 2. Env beats shared file.
	pEnv, _, err := ResolveCredentialsProvider(ChainOptions{Getenv: getenv})
	if err != nil {
		t.Fatal(err)
	}
	c, err = pEnv.Retrieve(ctx)
	if err != nil || c.AccessKeyID != "ENV_AKID" || c.SessionToken != "ENV_TOKEN" {
		t.Fatalf("env precedence failed: creds=%+v err=%v", c, err)
	}

	// 3. Shared credentials file profile beats config file.
	delete(env, "AWS_ACCESS_KEY_ID")
	delete(env, "AWS_SECRET_ACCESS_KEY")
	delete(env, "AWS_SESSION_TOKEN")

	pFile, _, err := ResolveCredentialsProvider(ChainOptions{Getenv: getenv})
	if err != nil {
		t.Fatal(err)
	}
	c, err = pFile.Retrieve(ctx)
	if err != nil || c.AccessKeyID != "FILE_ANALYTICS_AKID" || c.SessionToken != "FILE_ANALYTICS_TOKEN" {
		t.Fatalf("shared credentials file failed: creds=%+v err=%v", c, err)
	}

	// 4. Shared ~/.aws/config [profile <name>] fallback.
	env["AWS_PROFILE"] = "configonly"
	pCfg, _, err := ResolveCredentialsProvider(ChainOptions{Getenv: getenv})
	if err != nil {
		t.Fatal(err)
	}
	c, err = pCfg.Retrieve(ctx)
	if err != nil || c.AccessKeyID != "CFG_ONLY_AKID" {
		t.Fatalf("shared config file failed: creds=%+v err=%v", c, err)
	}

	// 5. Anonymous explicit and AllowAnonymous fallback.
	_, anon, err = ResolveCredentialsProvider(ChainOptions{Anonymous: true})
	if err != nil || !anon {
		t.Fatalf("expected anonymous=true, got anon=%v err=%v", anon, err)
	}
}

func TestPodIdentityTokenRotationAndSSRFRejection(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	// 1. Verify SSRF host rejection for non-loopback / non-container-agent hosts
	// (including EC2 IMDS 169.254.169.254, private VPC 10.0.0.5, and public domains).
	ssrfHome := t.TempDir()
	for _, badURI := range []string{
		"http://169.254.169.254/latest/meta-data/",
		"http://10.24.0.5:8080/v1/credentials",
		"https://attacker.example.com/creds",
		"ftp://127.0.0.1/creds",
	} {
		p, _, err := ResolveCredentialsProvider(ChainOptions{
			Getenv: func(k string) string {
				switch k {
				case "HOME":
					return ssrfHome
				case "AWS_CONTAINER_CREDENTIALS_FULL_URI":
					return badURI
				case "AWS_EC2_METADATA_DISABLED":
					return "true"
				default:
					return ""
				}
			},
		})
		if err != nil {
			t.Fatalf("Resolve(%s): %v", badURI, err)
		}
		if _, err := p.Retrieve(ctx); err == nil {
			t.Fatalf("expected SSRF rejection for %s, got nil", badURI)
		}
	}

	// Allowed EKS Pod Identity link-local hosts pass validation.
	for _, goodURI := range []string{
		"http://169.254.170.23/v1/credentials",
		"http://169.254.170.2/v2/credentials/uuid",
		"http://[fd00:ec2::23]/v1/credentials",
		"http://127.0.0.1:51679/v1/credentials",
		"http://localhost:51679/v1/credentials",
	} {
		if err := validateContainerCredentialsURI(goodURI); err != nil {
			t.Fatalf("expected %s to be allowed, got: %v", goodURI, err)
		}
	}

	// 2. Verify live token-file rotation on EKS Pod Identity refresh.
	tmpDir := t.TempDir()
	tokPath := filepath.Join(tmpDir, "pod-token")
	if err := os.WriteFile(tokPath, []byte("jwt-v1\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	var (
		mu      sync.Mutex
		now     = time.Date(2026, 12, 23, 12, 0, 0, 0, time.UTC)
		wantTok = "jwt-v1"
		calls   int
	)
	nowFn := func() time.Time {
		mu.Lock()
		defer mu.Unlock()

		return now
	}

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		calls++
		curCall := calls
		expected := wantTok
		exp := now.Add(15 * time.Minute).Format(time.RFC3339)
		mu.Unlock()

		if got := r.Header.Get("Authorization"); got != expected {
			http.Error(w, fmt.Sprintf("auth=%q want=%q", got, expected), http.StatusForbidden)

			return
		}
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprintf(w, `{"AccessKeyId":"POD_AKID_%d","SecretAccessKey":"POD_SECRET_%d","Token":"POD_SESS_%d","Expiration":%q}`,
			curCall, curCall, curCall, exp)
	}))
	defer srv.Close()

	provider, _, err := ResolveCredentialsProvider(ChainOptions{
		NowFn:      nowFn,
		HTTPClient: srv.Client(),
		Getenv: func(k string) string {
			switch k {
			case "HOME":
				return tmpDir
			case "AWS_CONTAINER_CREDENTIALS_FULL_URI":
				return srv.URL + "/v1/credentials"
			case "AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE":
				return tokPath
			case "AWS_EC2_METADATA_DISABLED":
				return "true"
			default:
				return ""
			}
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	c1, err := provider.Retrieve(ctx)
	if err != nil || c1.AccessKeyID != "POD_AKID_1" {
		t.Fatalf("initial Pod Identity fetch: creds=%+v err=%v", c1, err)
	}

	// Rotate projected JWT file on disk and advance clock into the 5-minute refresh window.
	if err := os.WriteFile(tokPath, []byte("jwt-v2\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	mu.Lock()
	wantTok = "jwt-v2"
	now = now.Add(12 * time.Minute) // 3m left (< 5m window)
	mu.Unlock()

	c2, err := provider.Retrieve(ctx)
	if err != nil || c2.AccessKeyID != "POD_AKID_2" {
		t.Fatalf("rotated Pod Identity fetch: creds=%+v err=%v", c2, err)
	}
}

func TestIRSAConcurrentSingleflightRefresh(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	tmpDir := t.TempDir()
	jwtPath := filepath.Join(tmpDir, "web-identity-token")
	if err := os.WriteFile(jwtPath, []byte("oidc-jwt-1"), 0o600); err != nil {
		t.Fatal(err)
	}

	var (
		mu       sync.Mutex
		now      = time.Date(2026, 12, 23, 14, 0, 0, 0, time.UTC)
		stsCalls atomic.Int64
	)
	nowFn := func() time.Time {
		mu.Lock()
		defer mu.Unlock()

		return now
	}

	stsSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := stsCalls.Add(1)
		// Hold the STS call briefly so all 64 concurrent workers coalesce into singleflight.
		time.Sleep(15 * time.Millisecond)
		if err := r.ParseForm(); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)

			return
		}
		if r.Form.Get("Action") != "AssumeRoleWithWebIdentity" || r.Form.Get("RoleArn") != "arn:aws:iam::123456789012:role/lynxdb" {
			http.Error(w, "bad form params", http.StatusBadRequest)

			return
		}
		exp := nowFn().Add(30 * time.Minute).Format(time.RFC3339)
		w.Header().Set("Content-Type", "text/xml")
		fmt.Fprintf(w, `<AssumeRoleWithWebIdentityResponse>
  <AssumeRoleWithWebIdentityResult>
    <Credentials>
      <AccessKeyId>ASIA_IRSA_%d</AccessKeyId>
      <SecretAccessKey>IRSA_SECRET_%d</SecretAccessKey>
      <SessionToken>IRSA_TOKEN_%d</SessionToken>
      <Expiration>%s</Expiration>
    </Credentials>
  </AssumeRoleWithWebIdentityResult>
</AssumeRoleWithWebIdentityResponse>`, n, n, n, exp)
	}))
	defer stsSrv.Close()

	provider, _, err := ResolveCredentialsProvider(ChainOptions{
		Region:      "eu-north-1",
		STSEndpoint: stsSrv.URL,
		HTTPClient:  stsSrv.Client(),
		NowFn:       nowFn,
		Getenv: func(k string) string {
			switch k {
			case "HOME":
				return tmpDir
			case "AWS_WEB_IDENTITY_TOKEN_FILE":
				return jwtPath
			case "AWS_ROLE_ARN":
				return "arn:aws:iam::123456789012:role/lynxdb"
			case "AWS_EC2_METADATA_DISABLED":
				return "true"
			default:
				return ""
			}
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	const workers = 64
	runBurst := func(wantAKID string) {
		var wg sync.WaitGroup
		startGate := make(chan struct{})
		wg.Add(workers)
		for range workers {
			go func() {
				defer wg.Done()
				<-startGate
				c, rerr := provider.Retrieve(ctx)
				if rerr != nil {
					t.Errorf("Retrieve: %v", rerr)

					return
				}
				if c.AccessKeyID != wantAKID {
					t.Errorf("got akid %q, want %q", c.AccessKeyID, wantAKID)
				}
			}()
		}
		close(startGate)
		wg.Wait()
	}

	// Initial cold burst across 64 concurrent workers -> exactly 1 STS call.
	runBurst("ASIA_IRSA_1")
	if got := stsCalls.Load(); got != 1 {
		t.Fatalf("expected 1 singleflighted STS call on cold burst, got %d", got)
	}

	// Advance clock into 5-minute expiry refresh window and run another 64-worker burst.
	mu.Lock()
	now = now.Add(26 * time.Minute)
	mu.Unlock()

	runBurst("ASIA_IRSA_2")
	if got := stsCalls.Load(); got != 2 {
		t.Fatalf("expected 2 total STS calls after expiry refresh burst, got %d", got)
	}
}

func TestIMDSv2TokenCachingAndHopLimitDiagnostic(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	// 1. Token caching + IAM role credential fetch.
	var (
		mu          sync.Mutex
		now         = time.Date(2026, 12, 23, 15, 0, 0, 0, time.UTC)
		tokenPuts   atomic.Int64
		roleFetches atomic.Int64
	)
	nowFn := func() time.Time {
		mu.Lock()
		defer mu.Unlock()

		return now
	}

	imdsSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodPut && r.URL.Path == "/latest/api/token":
			if r.Header.Get("X-aws-ec2-metadata-token-ttl-seconds") != "21600" {
				http.Error(w, "missing ttl", http.StatusBadRequest)

				return
			}
			n := tokenPuts.Add(1)
			fmt.Fprintf(w, "imds-token-%d", n)
		case r.Method == http.MethodGet && r.URL.Path == "/latest/meta-data/iam/security-credentials/":
			if !strings.HasPrefix(r.Header.Get("X-aws-ec2-metadata-token"), "imds-token-") {
				http.Error(w, "unauthorized", http.StatusUnauthorized)

				return
			}
			fmt.Fprintln(w, "lynxdb-ec2-role")
		case r.Method == http.MethodGet && r.URL.Path == "/latest/meta-data/iam/security-credentials/lynxdb-ec2-role":
			if !strings.HasPrefix(r.Header.Get("X-aws-ec2-metadata-token"), "imds-token-") {
				http.Error(w, "unauthorized", http.StatusUnauthorized)

				return
			}
			n := roleFetches.Add(1)
			exp := nowFn().Add(20 * time.Minute).Format(time.RFC3339)
			fmt.Fprintf(w, `{"Code":"Success","AccessKeyId":"ASIA_IMDS_%d","SecretAccessKey":"IMDS_SEC_%d","Token":"IMDS_TOK_%d","Expiration":%q}`,
				n, n, n, exp)
		default:
			http.NotFound(w, r)
		}
	}))
	defer imdsSrv.Close()

	emptyHome := t.TempDir()
	homeOnlyEnv := func(k string) string {
		if k == "HOME" {
			return emptyHome
		}

		return ""
	}

	provider, _, err := ResolveCredentialsProvider(ChainOptions{
		IMDSEndpoint: imdsSrv.URL,
		HTTPClient:   imdsSrv.Client(),
		NowFn:        nowFn,
		Getenv:       homeOnlyEnv,
	})
	if err != nil {
		t.Fatal(err)
	}

	c1, err := provider.Retrieve(ctx)
	if err != nil || c1.AccessKeyID != "ASIA_IMDS_1" {
		t.Fatalf("first IMDSv2 retrieve: creds=%+v err=%v", c1, err)
	}

	// Advance 16m: credentials enter 5m refresh window, while the 6h IMDSv2 session
	// token remains cached (zero extra PUT /latest/api/token calls).
	mu.Lock()
	now = now.Add(16 * time.Minute)
	mu.Unlock()

	c2, err := provider.Retrieve(ctx)
	if err != nil || c2.AccessKeyID != "ASIA_IMDS_2" {
		t.Fatalf("second IMDSv2 retrieve: creds=%+v err=%v", c2, err)
	}
	if tokenPuts.Load() != 1 {
		t.Fatalf("expected IMDSv2 session token to remain cached (1 PUT), got %d PUTs", tokenPuts.Load())
	}

	// 2. Hop-limit-1 timeout diagnostic inside a container environment.
	stallDone := make(chan struct{})
	defer close(stallDone)
	stallSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-stallDone:
		case <-r.Context().Done():
		}
	}))
	defer stallSrv.Close()

	fastTimeoutClient := &http.Client{Timeout: 40 * time.Millisecond}
	hopProvider, _, err := ResolveCredentialsProvider(ChainOptions{
		IMDSEndpoint:     stallSrv.URL,
		HTTPClient:       fastTimeoutClient,
		ContainerCheckFn: func() bool { return true },
		Getenv:           homeOnlyEnv,
	})
	if err != nil {
		t.Fatal(err)
	}
	_, err = hopProvider.Retrieve(ctx)
	if err == nil || !strings.Contains(err.Error(), "HttpPutResponseHopLimit=2") {
		t.Fatalf("expected actionable HttpPutResponseHopLimit=2 diagnostic error, got: %v", err)
	}
}
