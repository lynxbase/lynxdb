package database

import (
	"context"
	"fmt"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/lynxbase/lynxdb/pkg/colstore"
	"github.com/lynxbase/lynxdb/pkg/colstore/manifest"
	"github.com/lynxbase/lynxdb/pkg/objstore"
	"github.com/lynxbase/lynxdb/pkg/query"
)

type recordedTierObs struct {
	mu    sync.Mutex
	moves []int64
}

func (r *recordedTierObs) ObserveTierMove(_ string, _ time.Duration, bytes int64, err error) {
	if err != nil {
		return
	}
	r.mu.Lock()
	r.moves = append(r.moves, bytes)
	r.mu.Unlock()
}

func queryPartLogRows(t *testing.T, db *DB, sql string) []map[string]any {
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

func TestPartLogTierMoveDurationAndStragglerAccounting(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	ms := objstore.NewMemStore()
	fault := objstore.NewFaultStore(ms)
	// Inject a 6ms upload delay on S3 PUT so tier_move duration_ms is strictly > 0.
	fault.SetHook(func(op objstore.Op, _ string, _ int64) objstore.FaultAction {
		if op == objstore.OpPut {
			return objstore.FaultAction{Delay: 6 * time.Millisecond}
		}

		return objstore.FaultAction{}
	})

	obs := &recordedTierObs{}
	dataRoot := t.TempDir()
	db, err := Open(Config{
		Dir:           filepath.Join(dataRoot, "indexes"),
		DataDir:       dataRoot,
		Partition:     24 * time.Hour,
		FlushInterval: -1,
		StorageMode:   colstore.StorageModeHybrid,
		ObjStore:      fault,
		TierObserver:  obs,
	})
	if err != nil {
		t.Fatalf("Open hybrid DB: %v", err)
	}
	defer db.Close()

	day1 := time.Date(2026, 12, 20, 0, 0, 0, 0, time.UTC)
	var batch1 []byte
	for idx := range 10 {
		ts := day1.Add(time.Duration(idx) * time.Second).Format(time.RFC3339)
		batch1 = fmt.Appendf(batch1, `{"_time":%q,"seq":%d,"msg":"base-%d"}`+"\n", ts, idx, idx)
	}
	if _, err := db.AppendObjects("events", batch1); err != nil {
		t.Fatalf("AppendObjects batch1: %v", err)
	}
	if err := db.Sync(); err != nil {
		t.Fatalf("Sync batch1: %v", err)
	}

	// 1. Initial offload of 10-row partition to S3.
	st1, err := db.MovePartition(ctx, "events", day1, manifest.LocationS3)
	if err != nil {
		t.Fatalf("MovePartition 1: %v", err)
	}
	if st1.Events != 10 || st1.S3Bytes <= 0 || st1.LocalHotBytes != 0 || st1.Tier != "s3" {
		t.Fatalf("st1 = %+v, want 10 events on s3", st1)
	}
	baseBytes := st1.S3Bytes

	// 2. Append 3 late-arriving straggler rows into the same cold partition and offload them.
	var batch2 []byte
	for idx := range 3 {
		ts := day1.Add(time.Hour + time.Duration(idx)*time.Second).Format(time.RFC3339)
		batch2 = fmt.Appendf(batch2, `{"_time":%q,"seq":%d,"msg":"late-%d"}`+"\n", ts, 100+idx, idx)
	}
	if _, err := db.AppendObjects("events", batch2); err != nil {
		t.Fatalf("AppendObjects batch2: %v", err)
	}
	if err := db.Sync(); err != nil {
		t.Fatalf("Sync batch2: %v", err)
	}

	st2, err := db.MovePartition(ctx, "events", day1, manifest.LocationS3)
	if err != nil {
		t.Fatalf("MovePartition 2 (stragglers): %v", err)
	}
	// MovePartition still returns full partition stats (10 + 3 = 13 rows).
	if st2.Events != 13 || st2.S3Bytes <= baseBytes || st2.LocalHotBytes != 0 || st2.Tier != "s3" {
		t.Fatalf("st2 = %+v, want 13 total events on s3", st2)
	}
	stragglerBytes := st2.S3Bytes - baseBytes

	// 3. Idempotent MovePartition with 0 local parts left moves 0 bytes.
	st3, err := db.MovePartition(ctx, "events", day1, manifest.LocationS3)
	if err != nil || st3.Events != 13 {
		t.Fatalf("MovePartition 3 (no-op): st=%+v err=%v", st3, err)
	}

	if err := db.FlushSystemLogs(ctx); err != nil {
		t.Fatalf("FlushSystemLogs: %v", err)
	}

	rows := queryPartLogRows(t, db, "SELECT rows, bytes_on_disk, duration_ms FROM system.part_log WHERE \"table\" = 'events' AND event_type = 'tier_move' ORDER BY _time ASC")
	if len(rows) != 2 {
		t.Fatalf("tier_move rows = %+v, want 2 events", rows)
	}
	if rows[0]["rows"] != int64(10) || rows[0]["bytes_on_disk"] != baseBytes || rows[0]["duration_ms"].(int64) < 5 {
		t.Fatalf("tier_move[0] = %+v, want rows=10 bytes=%d duration_ms>=5", rows[0], baseBytes)
	}
	if rows[1]["rows"] != int64(3) || rows[1]["bytes_on_disk"] != stragglerBytes || rows[1]["duration_ms"].(int64) < 5 {
		t.Fatalf("tier_move[1] = %+v, want straggler-only rows=3 bytes=%d duration_ms>=5", rows[1], stragglerBytes)
	}

	obs.mu.Lock()
	gotObs := append([]int64(nil), obs.moves...)
	obs.mu.Unlock()
	if len(gotObs) != 3 || gotObs[0] != baseBytes || gotObs[1] != stragglerBytes || gotObs[2] != 0 {
		t.Fatalf("TierObserver movedBytes = %v, want [%d %d 0]", gotObs, baseBytes, stragglerBytes)
	}
}
