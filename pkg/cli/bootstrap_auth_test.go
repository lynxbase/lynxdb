package cli

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/auth"
	"github.com/lynxbase/lynxdb/pkg/config"
)

func TestBootstrapAuth_FromRootKeyFileAndConfig(t *testing.T) {
	_, rootToken, err := auth.GenerateKey(auth.KeyTypeRoot)
	if err != nil {
		t.Fatal(err)
	}

	t.Run("root_key_file imports key with trailing newline and prints no key", func(t *testing.T) {
		dataDir := t.TempDir()
		keyFile := filepath.Join(t.TempDir(), "root-key")
		if err := os.WriteFile(keyFile, []byte(rootToken+"\r\n"), 0o600); err != nil {
			t.Fatal(err)
		}

		// Capture stderr to guarantee the key is never printed.
		origStderr := os.Stderr
		rPipe, wPipe, err := os.Pipe()
		if err != nil {
			t.Fatal(err)
		}
		os.Stderr = wPipe
		ks, bootErr := bootstrapAuth(dataDir, config.AuthConfig{
			Enabled:     true,
			RootKeyFile: keyFile,
		})
		_ = wPipe.Close()
		os.Stderr = origStderr

		var stderrBuf [4096]byte
		n, _ := rPipe.Read(stderrBuf[:])
		_ = rPipe.Close()
		stderrText := string(stderrBuf[:n])

		if bootErr != nil {
			t.Fatalf("bootstrapAuth: %v", bootErr)
		}
		defer ks.Close()

		if strings.Contains(stderrText, rootToken) {
			t.Fatalf("bootstrapAuth printed configured root key to stderr: %q", stderrText)
		}
		if p := ks.VerifyPrincipal(rootToken); p == nil || !p.IsRoot {
			t.Fatal("configured root key did not authenticate as root")
		}
		if ks.Len() != 1 {
			t.Fatalf("ks.Len() = %d, want 1", ks.Len())
		}

		// Restart with the same root_key_file is idempotent.
		ks2, err := bootstrapAuth(dataDir, config.AuthConfig{
			Enabled:     true,
			RootKeyFile: keyFile,
		})
		if err != nil {
			t.Fatalf("second bootstrapAuth: %v", err)
		}
		defer ks2.Close()
		if ks2.Len() != 1 {
			t.Fatalf("second ks.Len() = %d, want 1", ks2.Len())
		}
	})

	t.Run("existing keys ignore different bootstrap key after rotation", func(t *testing.T) {
		dataDir := t.TempDir()
		ks, err := bootstrapAuth(dataDir, config.AuthConfig{
			Enabled: true,
			RootKey: rootToken,
		})
		if err != nil {
			t.Fatal(err)
		}
		info := ks.Verify(rootToken)
		rotated, err := ks.RotateRoot(info.ID)
		if err != nil {
			t.Fatal(err)
		}
		_ = ks.Close()

		// Restart still mounting the old bootstrap root key must NOT resurrect the revoked key.
		ks2, err := bootstrapAuth(dataDir, config.AuthConfig{
			Enabled: true,
			RootKey: rootToken,
		})
		if err != nil {
			t.Fatalf("restart after rotation: %v", err)
		}
		defer ks2.Close()

		if ks2.VerifyPrincipal(rootToken) != nil {
			t.Fatal("revoked bootstrap key was resurrected on restart")
		}
		if p := ks2.VerifyPrincipal(rotated.Token); p == nil || !p.IsRoot {
			t.Fatal("rotated root key should remain active")
		}
	})

	t.Run("invalid key in file fails with setting name and without leaking value", func(t *testing.T) {
		dataDir := t.TempDir()
		badVal := "secret-invalid-token-do-not-print"
		keyFile := filepath.Join(t.TempDir(), "bad-key")
		if err := os.WriteFile(keyFile, []byte(badVal+"\n"), 0o600); err != nil {
			t.Fatal(err)
		}

		_, err := bootstrapAuth(dataDir, config.AuthConfig{
			Enabled:     true,
			RootKeyFile: keyFile,
		})
		if err == nil {
			t.Fatal("expected error for invalid root key file")
		}
		if !strings.Contains(err.Error(), "auth.root_key_file") {
			t.Fatalf("error %q does not name auth.root_key_file", err.Error())
		}
		if strings.Contains(err.Error(), badVal) {
			t.Fatalf("error leaked secret value: %q", err.Error())
		}
	})
}
