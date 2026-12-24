package columnar

import (
	"errors"
	"fmt"
	"runtime"
	"sync"
	"testing"
	"time"

	"github.com/lynxbase/lynxdb/pkg/colstore"
	"github.com/lynxbase/lynxdb/pkg/mem"
	"github.com/lynxbase/lynxdb/pkg/query"
)

func TestQueryWorkersCapAdaptsToIngestPressureAndConfig(t *testing.T) {
	root := mem.NewRootPool(32 << 20) // Ingest = 4.8 MiB
	ingestBudget := colstore.NewIngestBudget(colstore.IngestBudgetConfig{
		Pool: root.Ingest,
	})
	db, err := Open(Config{
		Store: colstore.StoreOptions{
			IngestBudget: ingestBudget,
			MergeBudget:  colstore.NewMergeBudgetWithPool(root.Merge),
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	cpus := max(1, runtime.GOMAXPROCS(0))

	// Idle server: zero regression fast-path uses all GOMAXPROCS.
	if db.IngestPressure() {
		t.Fatal("idle DB should not report ingest pressure")
	}
	if got := db.QueryWorkersCap(); got != cpus {
		t.Fatalf("idle QueryWorkersCap = %d, want %d", got, cpus)
	}
	if got := db.QueryWorkersCapForBackground(); got != cpus {
		t.Fatalf("idle QueryWorkersCapForBackground = %d, want %d", got, cpus)
	}

	// Reserve >25% of IngestPool: triggers dynamic query worker cap.
	need := root.Ingest.Limit()/4 + 1024
	if err := root.Ingest.Reserve(need); err != nil {
		t.Fatal(err)
	}
	if !db.IngestPressure() {
		t.Fatal("expected IngestPressure when IngestPool.Used() > 25%")
	}
	wantPressure := colstore.DefaultQueryWorkersUnderPressure(cpus)
	if got := db.QueryWorkersCap(); got != wantPressure {
		t.Fatalf("pressure QueryWorkersCap = %d, want %d", got, wantPressure)
	}
	wantBG := colstore.DefaultBackgroundQueryWorkersUnderPressure(cpus)
	if got := db.QueryWorkersCapForBackground(); got != wantBG {
		t.Fatalf("pressure QueryWorkersCapForBackground = %d, want %d", got, wantBG)
	}
	root.Ingest.Release(need)
	if db.IngestPressure() {
		t.Fatal("IngestPressure should clear once IngestPool drops below 25% with no recent flush")
	}

	// Explicit query.max_workers overrides dynamic cap and supports hot reload.
	db.SetMaxQueryWorkers(2)
	wantExplicit := min(cpus, 2)
	if got := db.QueryWorkersCap(); got != wantExplicit {
		t.Fatalf("explicit QueryWorkersCap = %d, want %d", got, wantExplicit)
	}
	db.SetMaxQueryWorkers(0)
	if got := db.QueryWorkersCap(); got != cpus {
		t.Fatalf("restored auto QueryWorkersCap = %d, want %d", got, cpus)
	}

	// A flush triggers the trailing 2s ingest pressure window.
	if _, err := db.AppendRows("main", []byte(`{"_time":1700000000000000000,"msg":"hello"}`+"\n"), colstore.Intake{}); err != nil {
		t.Fatal(err)
	}
	if err := db.Sync(); err != nil {
		t.Fatal(err)
	}
	if !db.IngestPressure() {
		t.Fatal("expected IngestPressure immediately after flush")
	}
	if got := db.QueryWorkersCap(); got != wantPressure {
		t.Fatalf("post-flush QueryWorkersCap = %d, want %d", got, wantPressure)
	}
}

func TestConcurrentIngestCompactionQueryAndDropRace(t *testing.T) {
	root := mem.NewRootPool(64 << 20)
	ingestBudget := colstore.NewIngestBudget(colstore.IngestBudgetConfig{Pool: root.Ingest})
	db, err := Open(Config{
		MergeWorkers: 2,
		Store: colstore.StoreOptions{
			Partition:     time.Hour,
			MergeFanIn:    2,
			FlushInterval: 20 * time.Millisecond,
			IngestBudget:  ingestBudget,
			MergeBudget:   colstore.NewMergeBudgetWithPool(root.Merge),
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	compiled, err := query.Compile("source=idx0 | stats count()")
	if err != nil {
		t.Fatal(err)
	}

	baseNS := int64(1_700_000_000) * int64(time.Second)
	var wg sync.WaitGroup
	errCh := make(chan error, 16)

	// 4 concurrent ingest + compact workers across 4 indexes.
	for i := range 4 {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			name := fmt.Sprintf("idx%d", idx)
			for round := range 5 {
				var lines []byte
				for r := range 64 {
					ts := baseNS + int64(round)*int64(time.Hour) + int64(r)*int64(time.Second)
					lines = fmt.Appendf(lines, `{"_time":%d,"host":"h%d","v":%d}`+"\n", ts, idx, r)
				}
				if _, err := db.AppendRows(name, lines, colstore.Intake{}); err != nil {
					errCh <- err
					return
				}
				if err := db.SyncIndex(name); err != nil {
					errCh <- err
					return
				}
			}
			if _, _, err := db.Compact(name); err != nil {
				errCh <- err
			}
		}(i)
	}

	// Concurrent query worker.
	wg.Add(1)
	go func() {
		defer wg.Done()
		for range 10 {
			res, err := db.Query(t.Context(), compiled.Plan, Options{DefaultSource: "idx0"})
			if err != nil && !errors.Is(err, ErrNoIndex) {
				errCh <- err
				return
			}
			_ = res
			time.Sleep(5 * time.Millisecond)
		}
	}()

	// Concurrent partition drop on idx1.
	wg.Add(1)
	go func() {
		defer wg.Done()
		time.Sleep(15 * time.Millisecond)
		if _, err := db.DropIndexBefore("idx1", time.Unix(0, baseNS+int64(time.Hour))); err != nil {
			errCh <- err
		}
	}()

	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatalf("concurrent race error: %v", err)
	}
	if db.MergeWorkersActive() != 0 {
		t.Fatalf("MergeWorkersActive = %d after completion, want 0", db.MergeWorkersActive())
	}
	if root.Merge.Used() != 0 {
		t.Fatalf("RootPool.Merge.Used = %d after completion, want 0", root.Merge.Used())
	}
}
