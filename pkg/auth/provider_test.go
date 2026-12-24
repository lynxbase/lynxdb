package auth

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"testing"
)

func TestMatchIndex(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name     string
		patterns []string
		index    string
		want     bool
	}{
		{"empty patterns allows all", nil, "secrets", true},
		{"wildcard star allows all", []string{"*"}, "anything", true},
		{"exact match", []string{"main", "metrics"}, "metrics", true},
		{"exact miss", []string{"main", "metrics"}, "secrets", false},
		{"prefix match", []string{"app-*"}, "app-api-01", true},
		{"prefix empty suffix", []string{"app-*"}, "app-", true},
		{"prefix miss", []string{"app-*"}, "web-01", false},
		{"suffix match", []string{"*-prod"}, "payments-prod", true},
		{"suffix miss", []string{"*-prod"}, "payments-dev", false},
		{"prefix and suffix match", []string{"app-*-prod"}, "app-checkout-prod", true},
		{"prefix and suffix empty middle", []string{"app-*-prod"}, "app--prod", true},
		{"prefix and suffix overlap rejected", []string{"ab*bc"}, "abc", false},
		{"multi star match", []string{"*api*v2*"}, "svc-api-edge-v2-east", true},
		{"multi star miss", []string{"*api*v2*"}, "svc-api-edge-v1-east", false},
		{"consecutive stars", []string{"app-**"}, "app-logs", true},
		{"dots in index name", []string{"logs.2026.*"}, "logs.2026.12", true},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := MatchIndex(tc.patterns, tc.index); got != tc.want {
				t.Errorf("MatchIndex(%v, %q) = %v, want %v", tc.patterns, tc.index, got, tc.want)
			}
			compiled := compileIndexAccess(IndexAccess{Read: tc.patterns})
			if got := compiled.matchRead(tc.index); got != tc.want {
				t.Errorf("compiled.matchRead(%q) = %v, want %v", tc.index, got, tc.want)
			}
		})
	}
}

func TestValidateIndexAccess(t *testing.T) {
	t.Parallel()

	if err := ValidateIndexAccess(IndexAccess{
		Read:  []string{"app-*", "system.tables", "metrics_v1"},
		Write: []string{"app-*", "logs.2026-*"},
	}); err != nil {
		t.Fatalf("valid IndexAccess failed: %v", err)
	}

	for _, bad := range []string{"", ".hidden", "a..b", "a/b", "a\\b", "bad space", "bad!char"} {
		if err := ValidateIndexPattern(bad); !errors.Is(err, ErrInvalidIndexPattern) {
			t.Errorf("ValidateIndexPattern(%q) = %v, want ErrInvalidIndexPattern", bad, err)
		}
	}

	for _, sysPat := range []string{"system.*", "system.query_log", "system.settings"} {
		err := ValidateIndexAccess(IndexAccess{Write: []string{sysPat}})
		if !errors.Is(err, ErrSystemIndexWrite) {
			t.Errorf("ValidateIndexAccess(Write:[%q]) = %v, want ErrSystemIndexWrite", sysPat, err)
		}
	}
}

func TestSystemNamespaceIsolation(t *testing.T) {
	t.Parallel()

	root := &Principal{ID: "rk_1", Scopes: []Scope{ScopeFull}, IsRoot: true}
	admin := &Principal{ID: "ak_1", Scopes: []Scope{ScopeAdmin}}
	full := &Principal{ID: "ak_2", Scopes: []Scope{ScopeFull}}
	queryOnly := &Principal{ID: "ak_3", Scopes: []Scope{ScopeQuery}}
	scopedQuery := &Principal{
		ID:      "ak_4",
		Scopes:  []Scope{ScopeQuery},
		Indexes: IndexAccess{Read: []string{"app-*"}},
		matcher: compileIndexAccess(IndexAccess{Read: []string{"app-*"}}),
	}
	scopedAdminWithSys := &Principal{
		ID:      "ak_5",
		Scopes:  []Scope{ScopeAdmin},
		Indexes: IndexAccess{Read: []string{"app-*", "system.*"}},
		matcher: compileIndexAccess(IndexAccess{Read: []string{"app-*", "system.*"}}),
	}
	scopedAdminNoSys := &Principal{
		ID:      "ak_6",
		Scopes:  []Scope{ScopeAdmin},
		Indexes: IndexAccess{Read: []string{"app-*"}},
		matcher: compileIndexAccess(IndexAccess{Read: []string{"app-*"}}),
	}

	for _, p := range []*Principal{root, admin, full, queryOnly, scopedAdminWithSys} {
		if p.CanWriteIndex("system.query_log") {
			t.Errorf("principal %s CanWriteIndex(system.query_log) = true, want false", p.ID)
		}
		if p.CanWriteIndex("system.settings") {
			t.Errorf("principal %s CanWriteIndex(system.settings) = true, want false", p.ID)
		}
	}

	if queryOnly.CanReadSystemTable("system.settings", ScopeAdmin) {
		t.Error("query key with empty Read should not pass CanReadSystemTable(system.settings, ScopeAdmin)")
	}
	if !queryOnly.CanReadSystemTable("system.tables", ScopeQuery) {
		t.Error("query key with empty Read should pass CanReadSystemTable(system.tables, ScopeQuery)")
	}
	if !admin.CanReadSystemTable("system.settings", ScopeAdmin) {
		t.Error("admin key with empty Read should pass CanReadSystemTable(system.settings, ScopeAdmin)")
	}
	if !root.CanReadSystemTable("system.settings", ScopeAdmin) {
		t.Error("root key should pass CanReadSystemTable(system.settings, ScopeAdmin)")
	}
	if !scopedAdminWithSys.CanReadSystemTable("system.settings", ScopeAdmin) {
		t.Error("admin key with read_indexes including system.* should read system.settings")
	}
	if scopedAdminNoSys.CanReadSystemTable("system.settings", ScopeAdmin) {
		t.Error("admin key with read_indexes [app-*] should not read system.settings")
	}

	// Per-table row filtering for system.tables / system.columns / system.parts.
	if !scopedQuery.CanReadIndex("app-web") {
		t.Error("scopedQuery should read app-web")
	}
	if scopedQuery.CanReadIndex("secrets") {
		t.Error("scopedQuery must not read secrets")
	}
}

func TestKeyStore_IndexAccessPersistenceAndLegacyCompat(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()

	ks, err := OpenKeyStore(dir)
	if err != nil {
		t.Fatal(err)
	}
	created, err := ks.CreateKeyWithOpts(CreateKeyOpts{
		Name:    "scoped",
		Scope:   ScopeFull,
		Indexes: IndexAccess{Read: []string{"app-*"}, Write: []string{"logs-*"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := ks.Close(); err != nil {
		t.Fatal(err)
	}

	// Reopen and verify pre-compiled matcher and persisted allowlists.
	ks2, err := OpenKeyStore(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer ks2.Close()

	authN := NewKeyStoreAuthenticator(ks2)
	p, err := authN.Authenticate(context.Background(), Credentials{Scheme: "Bearer", Secret: created.Token})
	if err != nil {
		t.Fatalf("Authenticate: %v", err)
	}
	if !p.CanReadIndex("app-1") || p.CanReadIndex("secrets") {
		t.Fatalf("unexpected read access: app-1=%v secrets=%v", p.CanReadIndex("app-1"), p.CanReadIndex("secrets"))
	}
	if !p.CanWriteIndex("logs-1") || p.CanWriteIndex("app-1") || p.CanWriteIndex("system.query_log") {
		t.Fatalf("unexpected write access: logs-1=%v app-1=%v system=%v",
			p.CanWriteIndex("logs-1"), p.CanWriteIndex("app-1"), p.CanWriteIndex("system.query_log"))
	}

	// Legacy keys.json without "indexes" field deserializes cleanly as unrestricted.
	legacyDir := t.TempDir()
	ksLegacy, err := OpenKeyStore(legacyDir)
	if err != nil {
		t.Fatal(err)
	}
	unrestricted, err := ksLegacy.CreateKey("legacy", true)
	if err != nil {
		t.Fatal(err)
	}
	_ = ksLegacy.Close()

	raw, err := os.ReadFile(filepath.Join(legacyDir, "keys.json"))
	if err != nil {
		t.Fatal(err)
	}
	var doc map[string]any
	if err := json.Unmarshal(raw, &doc); err != nil {
		t.Fatal(err)
	}
	keysSlice := doc["keys"].([]any)
	delete(keysSlice[0].(map[string]any), "indexes")
	rewritten, _ := json.Marshal(doc)
	if err := os.WriteFile(filepath.Join(legacyDir, "keys.json"), rewritten, 0o600); err != nil {
		t.Fatal(err)
	}

	ksReloaded, err := OpenKeyStore(legacyDir)
	if err != nil {
		t.Fatalf("legacy reopen failed: %v", err)
	}
	defer ksReloaded.Close()
	pLegacy := ksReloaded.VerifyPrincipal(unrestricted.Token)
	if pLegacy == nil || !pLegacy.CanReadIndex("any") || !pLegacy.CanWriteIndex("any") {
		t.Fatalf("legacy key should be unrestricted: %+v", pLegacy)
	}
}

func TestContextBidirectionalCompat(t *testing.T) {
	t.Parallel()

	p := &Principal{ID: "rk_1", Subject: "root", Scopes: []Scope{ScopeFull}, IsRoot: true}
	ctx := WithPrincipal(context.Background(), p)
	if got := PrincipalFromContext(ctx); got != p {
		t.Fatalf("PrincipalFromContext mismatch")
	}
	if !IsRoot(ctx) {
		t.Fatal("IsRoot should be true for root Principal")
	}
	if ki := KeyInfoFromContext(ctx); ki == nil || ki.ID != "rk_1" || !ki.IsRoot {
		t.Fatalf("KeyInfoFromContext fallback = %+v", ki)
	}

	legacyCtx := WithKeyInfo(context.Background(), &KeyInfo{
		ID:      "ak_1",
		Name:    "legacy",
		Scope:   ScopeQuery,
		Indexes: IndexAccess{Read: []string{"app-*"}},
	})
	if p2 := PrincipalFromContext(legacyCtx); p2 == nil || p2.ID != "ak_1" || !p2.CanReadIndex("app-1") || p2.CanReadIndex("other") {
		t.Fatalf("PrincipalFromContext legacy fallback = %+v", p2)
	}
}

func TestImportRootKeyAndValidateRootToken(t *testing.T) {
	t.Parallel()

	_, validRoot, err := GenerateKey(KeyTypeRoot)
	if err != nil {
		t.Fatal(err)
	}
	_, validRegular, err := GenerateKey(KeyTypeRegular)
	if err != nil {
		t.Fatal(err)
	}

	if _, ok := ValidateRootToken(validRoot); !ok {
		t.Fatalf("ValidateRootToken(%q) = false, want true", validRoot)
	}
	for _, bad := range []string{
		"",
		"not-a-key",
		validRegular,
		validRoot[:len(validRoot)-1],
		validRoot + "x",
		"lynx_rk_123456789012_1234567890123456789012345678901!",
	} {
		if _, ok := ValidateRootToken(bad); ok {
			t.Errorf("ValidateRootToken(%q) = true, want false", bad)
		}
	}

	dir := t.TempDir()
	ks, err := OpenKeyStore(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer ks.Close()

	info, err := ks.ImportRootKey("root", validRoot)
	if err != nil {
		t.Fatalf("ImportRootKey: %v", err)
	}
	if !info.IsRoot || info.Scope != ScopeFull {
		t.Fatalf("unexpected imported KeyInfo: %+v", info)
	}
	if p := ks.VerifyPrincipal(validRoot); p == nil || !p.IsRoot {
		t.Fatalf("imported root key did not verify")
	}

	// Idempotent re-import of identical key succeeds.
	if _, err := ks.ImportRootKey("root", validRoot); err != nil {
		t.Fatalf("idempotent ImportRootKey failed: %v", err)
	}
	if ks.Len() != 1 {
		t.Fatalf("Len = %d, want 1", ks.Len())
	}

	// Same ID with different secret fails with ErrKeyIDConflict.
	sameIDDiffSecret := validRoot[:len(validRoot)-1] + "Z"
	if sameIDDiffSecret == validRoot {
		sameIDDiffSecret = validRoot[:len(validRoot)-1] + "A"
	}
	if _, err := ks.ImportRootKey("root", sameIDDiffSecret); !errors.Is(err, ErrKeyIDConflict) {
		t.Fatalf("ImportRootKey(sameIDDiffSecret) = %v, want ErrKeyIDConflict", err)
	}
	if matched, conflict := ks.MatchesToken(sameIDDiffSecret); matched || !conflict {
		t.Fatalf("MatchesToken(sameIDDiffSecret) = (%v, %v), want (false, true)", matched, conflict)
	}
	if matched, conflict := ks.MatchesToken(validRoot); !matched || conflict {
		t.Fatalf("MatchesToken(validRoot) = (%v, %v), want (true, false)", matched, conflict)
	}
}
