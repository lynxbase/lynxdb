package database

import (
	"context"
	"path/filepath"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/colstore"
	"github.com/lynxbase/lynxdb/pkg/colstore/manifest"
	"github.com/lynxbase/lynxdb/pkg/objstore"
	"github.com/lynxbase/lynxdb/pkg/objstore/cache"
	"github.com/lynxbase/lynxdb/pkg/query"
)

func execSQLRows(t *testing.T, db *DB, sql string) []map[string]any {
	t.Helper()
	c, err := query.CompileWith(sql, query.Options{Dialect: query.DialectSQL})
	if err != nil {
		t.Fatalf("CompileWith(%q): %v", sql, err)
	}
	res, err := db.Query(context.Background(), c, QueryOptions{})
	if err != nil {
		t.Fatalf("Query(%q): %v", sql, err)
	}
	maps := res.Maps()
	out := make([]map[string]any, len(maps))
	for idx, m := range maps {
		row := make(map[string]any, len(m))
		for k, v := range m {
			row[k] = v.Interface()
		}
		out[idx] = row
	}

	return out
}

func TestSystemLogTablesS3PrimaryFlushSelectAndReopen(t *testing.T) {
	t.Parallel()
	ms := objstore.NewMemStore()
	l1, err := cache.NewL1(cache.L1Config{MaxBytes: 16 << 20})
	if err != nil {
		t.Fatalf("NewL1: %v", err)
	}
	defer l1.Close()

	openS3PrimaryDB := func(dataRoot string, forceTakeover bool) (*DB, *manifest.S3Catalog) {
		cat := manifest.NewS3Catalog(manifest.S3CatalogOptions{
			Store:         ms,
			ForceTakeover: forceTakeover,
		})
		db, oerr := Open(Config{
			Dir:          filepath.Join(dataRoot, "indexes"),
			DataDir:      dataRoot,
			Catalog:      cat,
			StorageMode:  colstore.StorageModeS3Primary,
			ObjStore:     ms,
			L1Cache:      l1,
			WriteThrough: true,
		})
		if oerr != nil {
			_ = cat.Close()
			t.Fatalf("Open(%s): %v", dataRoot, oerr)
		}

		return db, cat
	}

	db1, cat1 := openS3PrimaryDB(t.TempDir(), false)
	payload := []byte(`{"_time":"2026-12-25T10:00:00Z","service":"checkout","status":200}` + "\n" +
		`{"_time":"2026-12-25T10:00:01Z","service":"checkout","status":500}` + "\n")
	if _, err := db1.AppendObjects("app_logs", payload); err != nil {
		t.Fatalf("AppendObjects: %v", err)
	}
	if err := db1.Sync(); err != nil {
		t.Fatalf("Sync: %v", err)
	}

	// Run a user query so system.query_log records a finish row, while Sync
	// above recorded a flush row in system.part_log.
	userRows := execSQLRows(t, db1, "SELECT count(*) AS cnt FROM app_logs WHERE service = 'checkout'")
	if len(userRows) != 1 || userRows[0]["cnt"] != int64(2) {
		t.Fatalf("user SELECT got %+v, want cnt=2", userRows)
	}

	// Flush persisted system.* logs to S3 and verify SELECTs succeed immediately
	// over remote lazy Handles (regression for 503 ErrS3Unavailable).
	_ = execSQLRows(t, db1, "SYSTEM FLUSH LOGS")

	qRows := execSQLRows(t, db1, "SELECT query, rows_returned FROM system.query_log WHERE event_type = 'finish' AND query LIKE '%app_logs%'")
	if len(qRows) == 0 || qRows[0]["rows_returned"] != int64(1) {
		t.Fatalf("system.query_log after SYSTEM FLUSH LOGS = %+v, want finish row", qRows)
	}
	pRows := execSQLRows(t, db1, "SELECT event_type, rows FROM system.part_log WHERE \"table\" = 'app_logs' AND event_type = 'flush'")
	if len(pRows) == 0 || pRows[0]["rows"] != int64(2) {
		t.Fatalf("system.part_log after SYSTEM FLUSH LOGS = %+v, want flush row with rows=2", pRows)
	}

	if err := db1.Close(); err != nil {
		t.Fatalf("db1.Close: %v", err)
	}
	if err := cat1.Close(); err != nil {
		t.Fatalf("cat1.Close: %v", err)
	}

	// Reopen immediately (< 30s lease TTL, without ForceTakeover!) on a fresh
	// stateless DataDir and confirm both user and system.* tables read from S3.
	db2, cat2 := openS3PrimaryDB(t.TempDir(), false)
	defer func() {
		_ = db2.Close()
		_ = cat2.Close()
	}()

	qRowsAfter := execSQLRows(t, db2, "SELECT query, rows_returned FROM system.query_log WHERE event_type = 'finish' AND query LIKE '%app_logs%'")
	if len(qRowsAfter) == 0 || qRowsAfter[0]["rows_returned"] != int64(1) {
		t.Fatalf("system.query_log after reopen = %+v, want persisted finish row", qRowsAfter)
	}
	pRowsAfter := execSQLRows(t, db2, "SELECT event_type, rows FROM system.part_log WHERE \"table\" = 'app_logs' AND event_type = 'flush'")
	if len(pRowsAfter) == 0 || pRowsAfter[0]["rows"] != int64(2) {
		t.Fatalf("system.part_log after reopen = %+v, want persisted flush row", pRowsAfter)
	}
}
