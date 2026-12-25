package load

import (
	"context"
	"errors"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/auth"
	"github.com/lynxbase/lynxdb/pkg/config"
)

func TestPolicyGuardIcebergURIs(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	cfg := config.DefaultConfig().Ingest.Load
	cfg.AllowedS3Buckets = []string{"warehouse-bkt", "scoped-bkt/team-a/*"}
	cfg.AllowedLocalPaths = []string{dir}
	cfg.AllowedHTTPPrefixes = []string{
		"https://catalog.prod.internal:8181",
		"http://catalog.dev.internal:8181",
	}
	g := NewDefaultPolicyGuard(cfg)
	ctx := context.Background()

	// Allowed direct S3 Iceberg URIs (with and without @snapshot=).
	res, err := g.AuthorizeSource(ctx, auth.KeyInfo{}, "iceberg://warehouse-bkt/otel/logs")
	if err != nil || res.Scheme != SchemeS3 || res.Bucket != "warehouse-bkt" || res.Key != "otel/logs" {
		t.Fatalf("direct S3 iceberg failed: res=%+v err=%v", res, err)
	}
	res, err = g.AuthorizeSource(ctx, auth.KeyInfo{}, "iceberg://scoped-bkt/team-a/logs@snapshot=4829104")
	if err != nil || res.Scheme != SchemeS3 || res.Key != "team-a/logs" {
		t.Fatalf("scoped S3 iceberg with @snapshot failed: res=%+v err=%v", res, err)
	}

	// Allowed local Iceberg URI.
	res, err = g.AuthorizeSource(ctx, auth.KeyInfo{}, "iceberg://"+dir+"/tbl@snapshot=12")
	if err != nil || res.Scheme != SchemeLocal {
		t.Fatalf("local iceberg failed: res=%+v err=%v", res, err)
	}

	// Allowed REST Catalog URIs (auto-matching https or http allowlist).
	res, err = g.AuthorizeSource(ctx, auth.KeyInfo{}, "iceberg:rest://catalog.prod.internal:8181/otel.logs@snapshot=99")
	if err != nil || res.Scheme != SchemeHTTPS {
		t.Fatalf("REST https iceberg failed: res=%+v err=%v", res, err)
	}
	res, err = g.AuthorizeSource(ctx, auth.KeyInfo{}, "iceberg:rest://catalog.dev.internal:8181/otel.logs")
	if err != nil || res.Scheme != SchemeHTTP {
		t.Fatalf("REST http iceberg failed: res=%+v err=%v", res, err)
	}

	// Rejections: disallowed bucket, prefix escape, path traversal, disallowed host,
	// embedded credentials, and invalid @snapshot=.
	forbidden := []string{
		"iceberg://other-bkt/otel/logs",
		"iceberg://scoped-bkt/team-b/logs",
		"iceberg://warehouse-bkt/otel/../secret",
		"iceberg:rest://evil.example.com:8181/otel.logs",
		"iceberg:rest://user:pass@catalog.prod.internal:8181/otel.logs",
		"iceberg:rest+http://catalog.prod.internal:8181/otel.logs", // only https allowed
	}
	for _, u := range forbidden {
		if _, err := g.AuthorizeSource(ctx, auth.KeyInfo{}, u); !errors.Is(err, ErrForbidden) {
			t.Fatalf("expected ErrForbidden for %q, got %v", u, err)
		}
	}

	invalid := []string{
		"iceberg://warehouse-bkt/otel/logs@snapshot=abc",
		"iceberg://warehouse-bkt/otel/logs@snapshot=0",
		"iceberg:rest://catalog.prod.internal:8181/notable",
	}
	for _, u := range invalid {
		if _, err := g.AuthorizeSource(ctx, auth.KeyInfo{}, u); !errors.Is(err, ErrInvalidSpec) {
			t.Fatalf("expected ErrInvalidSpec for %q, got %v", u, err)
		}
	}
}
