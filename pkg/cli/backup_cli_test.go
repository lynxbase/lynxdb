package cli

import (
	"encoding/json"
	"path/filepath"
	"strings"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/colstore/backup"
)

func TestBackupVerifyRestoreCLI(t *testing.T) {
	baseURL := setupServerWithData(t)
	bkpDir := filepath.Join(t.TempDir(), "bkp")

	// 1. Online backup via CLI.
	out, _, err := runCmd(t, "--server", baseURL, "backup", bkpDir, "--format", "json")
	if err != nil {
		t.Fatalf("lynxdb backup: %v", err)
	}
	var sum backup.Summary
	if err := json.Unmarshal([]byte(out), &sum); err != nil {
		t.Fatalf("parse backup JSON: %v\n%s", err, out)
	}
	if sum.BackupID == "" || sum.PartsCopied == 0 {
		t.Fatalf("unexpected backup summary: %+v", sum)
	}

	// 2. Offline verify (no --server required!).
	vout, _, err := runCmd(t, "backup", "verify", bkpDir, "--format", "json")
	if err != nil {
		t.Fatalf("lynxdb backup verify: %v", err)
	}
	var ver backup.VerifyResult
	if err := json.Unmarshal([]byte(vout), &ver); err != nil {
		t.Fatalf("parse verify JSON: %v\n%s", err, vout)
	}
	if !ver.Verified || ver.BackupID != sum.BackupID {
		t.Fatalf("unexpected verify result: %+v", ver)
	}

	// 3. List backups via CLI.
	lout, _, err := runCmd(t, "--server", baseURL, "backup", "list", bkpDir, "--format", "json")
	if err != nil {
		t.Fatalf("lynxdb backup list: %v", err)
	}
	if !strings.Contains(lout, sum.BackupID) {
		t.Fatalf("backup list missing %s: %s", sum.BackupID, lout)
	}

	// 4. Restore into live server under --as main_restored.
	rout, _, err := runCmd(t, "--server", baseURL, "restore", bkpDir, "--index", "main", "--as", "main_restored", "--format", "json")
	if err != nil {
		t.Fatalf("lynxdb restore: %v", err)
	}
	var rsum backup.RestoreSummary
	if err := json.Unmarshal([]byte(rout), &rsum); err != nil {
		t.Fatalf("parse restore JSON: %v\n%s", err, rout)
	}
	if len(rsum.Indexes) != 1 || rsum.Indexes[0].Name != "main_restored" || rsum.Indexes[0].Events != 1000 {
		t.Fatalf("unexpected restore summary: %+v", rsum)
	}

	// 5. Query restored index and verify full row parity.
	qout, _, err := runCmd(t, "--server", baseURL, "query", "source=main_restored | stats count() as n", "--format", "json")
	if err != nil {
		t.Fatalf("query main_restored: %v", err)
	}
	if !strings.Contains(qout, `"n":1000`) {
		t.Fatalf("expected 1000 rows in main_restored, got: %s", qout)
	}
}
