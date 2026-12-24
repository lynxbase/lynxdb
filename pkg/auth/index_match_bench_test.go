package auth

import (
	"testing"
)

func BenchmarkMatchIndex(b *testing.B) {
	cases := []struct {
		name     string
		patterns []string
		index    string
	}{
		{"empty_unrestricted", nil, "app-prod-01"},
		{"exact_hit", []string{"metrics", "logs", "app-prod-01"}, "app-prod-01"},
		{"prefix_hit", []string{"web-*", "api-*", "app-*"}, "app-prod-01"},
		{"suffix_hit", []string{"*-dev", "*-staging", "*-prod"}, "payments-prod"},
		{"multi_star_hit", []string{"*prod*us-east*"}, "svc-payments-prod-us-east-1"},
		{"miss_5_patterns", []string{"web-*", "api-*", "metrics-*", "*-staging", "audit"}, "secrets-prod"},
	}

	for _, tc := range cases {
		b.Run(tc.name, func(b *testing.B) {
			b.ReportAllocs()
			var sink bool
			for b.Loop() {
				sink = MatchIndex(tc.patterns, tc.index)
			}
			_ = sink
		})
	}
}

func BenchmarkPrincipalCanReadIndex(b *testing.B) {
	patterns := []string{"web-*", "api-*", "app-*-prod", "metrics"}
	p := &Principal{
		ID:      "ak_bench",
		Scopes:  []Scope{ScopeQuery},
		Indexes: IndexAccess{Read: patterns},
		matcher: compileIndexAccess(IndexAccess{Read: patterns}),
	}
	b.ReportAllocs()
	var sink bool
	for b.Loop() {
		sink = p.CanReadIndex("app-checkout-prod")
	}
	_ = sink
}

func BenchmarkKeyStoreVerifyPrincipal(b *testing.B) {
	ks, err := OpenKeyStore(b.TempDir())
	if err != nil {
		b.Fatal(err)
	}
	defer ks.Close()
	created, err := ks.CreateKeyWithOpts(CreateKeyOpts{
		Name:    "bench",
		Scope:   ScopeQuery,
		Indexes: IndexAccess{Read: []string{"app-*", "metrics"}},
	})
	if err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	var sink *Principal
	for b.Loop() {
		sink = ks.VerifyPrincipal(created.Token)
	}
	_ = sink
}
