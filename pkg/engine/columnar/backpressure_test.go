package columnar

import (
	"errors"
	"testing"
	"time"

	"github.com/lynxbase/lynxdb/pkg/colstore"
	"github.com/lynxbase/lynxdb/pkg/colstore/shred"
)

func TestBackpressureAcrossIndexes(t *testing.T) {
	cfg := Config{Dir: t.TempDir(), Store: colstore.StoreOptions{FlushInterval: -1}, Backpressure: colstore.BackpressureConfig{MaxParts: 2}}
	db, err := Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	lines := []byte("{\"a\":1}\n")
	for _, name := range []string{"a", "b"} {
		if _, err := db.AppendRows(name, lines, colstore.Intake{}); err != nil {
			t.Fatal(err)
		}
		if err := db.SyncIndex(name); err != nil {
			t.Fatal(err)
		}
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db, err = Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	done, err := db.AppendRows("missing", lines, colstore.Intake{})
	e, ok := errors.AsType[*colstore.BackpressureError](err)
	if !ok || e.Count != 2 || done.Unprocessed != 1 {
		t.Fatalf("append: %+v %v", done, err)
	}
	if _, ok := db.Index("missing"); ok {
		t.Fatal("created refused index")
	}
	done, err = db.AppendBatchContext(t.Context(), "b", &shred.Batch{Rows: 3})
	if !errors.As(err, &e) || done.Unprocessed != 3 {
		t.Fatalf("batch: %+v %v", done, err)
	}
	err = db.Load(t.Context(), "b", 0, 1, func(*colstore.Loader) error { t.Fatal("consumed input"); return nil })
	if !errors.As(err, &e) {
		t.Fatal(err)
	}
	if ok, err := db.Drop("a"); !ok || err != nil {
		t.Fatal(err)
	}
	if _, err := db.AppendRows("b", lines, colstore.Intake{}); err != nil {
		t.Fatal(err)
	}
}

func TestMergeBackpressureWorkerHandoff(t *testing.T) {
	for _, fixed := range []int{0, 1} {
		db, err := Open(Config{MergeWorkers: fixed, Store: colstore.StoreOptions{Partition: 24 * time.Hour, TimeField: "_time", FlushInterval: -1}, Backpressure: colstore.BackpressureConfig{MaxRunsToMerge: 1}})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := db.AppendRows("logs", []byte("{\"_time\":1700000000}\n"), colstore.Intake{}); err != nil {
			t.Fatal(err)
		}
		if err := db.Sync(); err != nil {
			t.Fatal(err)
		}
		if db.MergeRunsBacklog() != 1 || db.MergeWorkersLimit() != db.mergeWorkers.MaxCap() {
			t.Fatalf("runs=%d workers=%d", db.MergeRunsBacklog(), db.MergeWorkersLimit())
		}
		if err := db.AdmitIngest(t.Context()); err == nil {
			t.Fatal("closed partition debt omitted")
		}
		if _, _, err := db.Compact("logs"); err != nil {
			t.Fatal(err)
		}
		if db.MergeRunsBacklog() != 0 || db.AdmitIngest(t.Context()) != nil {
			t.Fatal("debt retained after commit")
		}
		if err := db.Close(); err != nil {
			t.Fatal(err)
		}
	}
}

func TestMergeBackpressureBoostUnderActiveQueries(t *testing.T) {
	db, err := Open(Config{
		Store:        colstore.StoreOptions{Partition: 24 * time.Hour, TimeField: "_time", FlushInterval: -1},
		Backpressure: colstore.BackpressureConfig{MaxRunsToMerge: 1},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	db.SetQueryBusyProbe(func() bool { return true })
	// Raise boost ceiling to MaxCap so the test verifies the boost path even on
	// 4-vCPU runners where default base (2) and default boost (cpus/2 = 2) match.
	db.SetMergePolicy(colstore.MergePolicy{BoostWorkers: db.mergeWorkers.MaxCap()}, 0)
	baseLimit := db.MergeWorkersLimit()

	if _, err := db.AppendRows("logs", []byte("{\"_time\":1700000000}\n"), colstore.Intake{}); err != nil {
		t.Fatal(err)
	}
	if err := db.Sync(); err != nil {
		t.Fatal(err)
	}
	if !db.cfg.Store.Admission.Active() {
		t.Fatal("expected active admission pressure")
	}
	if db.mergePressure() != 1 {
		t.Fatalf("expected mergePressure() == 1 while admission pressure is active, got %v", db.mergePressure())
	}
	if boost := db.MergeWorkersLimit(); db.mergeWorkers.MaxCap() > baseLimit && boost <= baseLimit {
		t.Fatalf("MergeWorkersLimit under query+backpressure = %d, want > base %d", boost, baseLimit)
	}
}
