package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/auth"
)

func TestAuthRootKeyConfigAndRedaction(t *testing.T) {
	_, rootToken, err := auth.GenerateKey(auth.KeyTypeRoot)
	if err != nil {
		t.Fatal(err)
	}

	t.Run("redacts auth.root_key and preserves auth.root_key_file", func(t *testing.T) {
		cfg := DefaultConfig()
		cfg.Auth.Enabled = true
		cfg.Auth.RootKey = rootToken
		cfg.Auth.RootKeyFile = "/run/secrets/lynxdb_root_key"

		red := cfg.Redacted()
		if red.Auth.RootKey != RedactedSecret {
			t.Fatalf("Redacted().Auth.RootKey = %q, want %q", red.Auth.RootKey, RedactedSecret)
		}
		if red.Auth.RootKeyFile != "/run/secrets/lynxdb_root_key" {
			t.Fatalf("Redacted().Auth.RootKeyFile = %q", red.Auth.RootKeyFile)
		}
		if cfg.Auth.RootKey != rootToken {
			t.Fatal("Redacted() mutated original config")
		}
	})

	t.Run("env var aliases and redaction in overrides and entries", func(t *testing.T) {
		t.Setenv(LYNXDB_ROOT_KEY, rootToken)
		t.Setenv(LYNXDB_AUTH_ENABLED, "true")

		cfg, _, overrides, _, err := LoadWithOverrides("")
		if err != nil {
			t.Fatalf("LoadWithOverrides: %v", err)
		}
		if cfg.Auth.RootKey != rootToken {
			t.Fatal("LYNXDB_ROOT_KEY did not populate cfg.Auth.RootKey")
		}
		for _, ov := range overrides {
			if strings.Contains(ov.Value, rootToken) {
				t.Fatalf("override leaked raw root key: %+v", ov)
			}
		}

		entries := EntriesWithCLI("", nil)
		found := false
		for _, e := range entries {
			if strings.Contains(e.Value, rootToken) {
				t.Fatalf("entry %s leaked raw root key", e.Key)
			}
			if e.Key == "auth.root_key" {
				found = true
				if e.Value != RedactedSecret || e.Source != "env var" {
					t.Fatalf("auth.root_key entry = %+v, want Value=%q Source=%q", e, RedactedSecret, "env var")
				}
			}
		}
		if !found {
			t.Fatal("auth.root_key missing from EntriesWithCLI")
		}
	})

	t.Run("root_key_file env var alias", func(t *testing.T) {
		secretFile := filepath.Join(t.TempDir(), "root-key")
		if err := os.WriteFile(secretFile, []byte(rootToken+"\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		t.Setenv(LYNXDB_ROOT_KEY_FILE, secretFile)

		cfg, _, _, _, err := LoadWithOverrides("")
		if err != nil {
			t.Fatalf("LoadWithOverrides: %v", err)
		}
		if cfg.Auth.RootKeyFile != secretFile {
			t.Fatalf("Auth.RootKeyFile = %q, want %q", cfg.Auth.RootKeyFile, secretFile)
		}
	})

	t.Run("validation rejects invalid key without printing secret", func(t *testing.T) {
		secretVal := "super-secret-invalid-value-99999"
		cfg := DefaultConfig()
		cfg.Auth.Enabled = true
		cfg.Auth.RootKey = secretVal
		err := cfg.Validate()
		if err == nil {
			t.Fatal("expected validation error for invalid auth.root_key")
		}
		if !strings.Contains(err.Error(), "auth.root_key") {
			t.Fatalf("error %q does not name auth.root_key", err.Error())
		}
		if strings.Contains(err.Error(), secretVal) {
			t.Fatalf("error leaked secret value: %q", err.Error())
		}
	})

	t.Run("validation rejects both root_key and root_key_file", func(t *testing.T) {
		cfg := DefaultConfig()
		cfg.Auth.Enabled = true
		cfg.Auth.RootKey = rootToken
		cfg.Auth.RootKeyFile = "/run/secrets/root-key"
		err := cfg.Validate()
		if err == nil {
			t.Fatal("expected mutual exclusion error")
		}
		if strings.Contains(err.Error(), rootToken) {
			t.Fatalf("error leaked root key: %q", err.Error())
		}
	})
}
