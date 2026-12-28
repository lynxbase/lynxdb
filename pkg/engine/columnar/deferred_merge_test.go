package columnar

import (
	"strings"
	"testing"
	"time"

	"github.com/lynxbase/lynxdb/pkg/colstore"
	"github.com/lynxbase/lynxdb/pkg/mem"
)

func TestDeferredMergeQueryParity(t *testing.T) {
	openDB := func(dir string, tier int) *DB {
		t.Helper()
		cfg := testConfig(dir)
		cfg.Store.MergeBudget = colstore.NewMergeBudget(1 << 30)
		cfg.Store.MergeBudget.SetPolicy(colstore.MergePolicy{FanIn: 2, DeferWordIndexTier: tier})
		db, err := Open(cfg)
		if err != nil {
			t.Fatal(err)
		}
		return db
	}
	populate := func(dir string, tier int) *DB {
		t.Helper()
		db := openDB(dir, tier)
		on := true
		if _, _, err := db.Create("logs", Settings{
			SortKey:        []string{"host"},
			WordIndex:      &on,
			NgramFilter:    &on,
			PartDictionary: &on,
		}); err != nil {
			t.Fatal(err)
		}
		for range 2 {
			if rejected, err := appendTo(db, "logs", wordLines(0, 16384)); err != nil || rejected != 0 {
				t.Fatalf("append: rejected=%d err=%v", rejected, err)
			}
			if err := db.Sync(); err != nil {
				t.Fatal(err)
			}
		}
		if err := db.stores["logs"].Settle(); err != nil {
			t.Fatal(err)
		}
		return db
	}
	checkParts := func(db *DB, wantDeferred bool) {
		t.Helper()
		snap := db.stores["logs"].Table().Snapshot()
		defer snap.Release()
		if len(snap.Parts()) == 0 {
			t.Fatal("empty table")
		}
		for _, h := range snap.Parts() {
			if h.Tier == 0 || h.Part.DeferredIndexes() != wantDeferred || h.MetaDeferredIndexes() != wantDeferred || h.Part.NoWordIndex() != wantDeferred {
				t.Fatalf("tier=%d deferred=%v meta=%v noWordIndex=%v, want deferred=%v",
					h.Tier, h.Part.DeferredIndexes(), h.MetaDeferredIndexes(), h.Part.NoWordIndex(), wantDeferred)
			}
		}
	}
	queries := []string{
		"stats count() as n",
		"where match(msg,'error') | stats count() as n",
		"where match_phrase(msg,'error error') | stats count() as n",
		"where match_phrase(msg,'error request', slop=2) | stats count() as n",
		"where ilike(msg,'%ERR%') | stats count() as n",
		"where like(msg,'%request%') | stats count() as n",
		"where regexp_match(msg,'error.*request') | stats count() as n",
		"where query_string(['msg'],'eror~1') | stats count() as n",
		"where match(msg,'error') | stats count() as n by host | sort host",
		"where host IN [ source=logs | where match(msg,'error') and host='h1' | fields host ] | stats count() as n",
	}
	assertParity := func(stage string, got, ref *DB) {
		t.Helper()
		for _, suffix := range queries {
			q := "source=logs | " + suffix
			if actual, want := ask(t, got, q), ask(t, ref, q); actual != want {
				t.Fatalf("%s %s: got %s, want %s", stage, q, actual, want)
			}
		}
	}

	refDir := t.TempDir()
	gotDir := t.TempDir()
	ref := populate(refDir, 0)
	defer ref.Close()
	got := populate(gotDir, 2)

	checkParts(ref, false)
	checkParts(got, true)
	assertParity("deferred", got, ref)

	// Reopen with deferred parts on disk and verify identical query results.
	if err := got.Close(); err != nil {
		t.Fatal(err)
	}
	got = openDB(gotDir, 2)
	defer got.Close()
	checkParts(got, true)
	assertParity("reopened-deferred", got, ref)

	// Explicit Compact() rewrites deferred parts with full indexes.
	if _, _, err := got.Compact("logs"); err != nil {
		t.Fatal(err)
	}
	checkParts(got, false)
	assertParity("compacted", got, ref)
}

func TestLivePolicyReloadDuringHistoricalIngest(t *testing.T) {
	cfg := testConfig(t.TempDir())
	root := mem.NewRootPool(2 << 30)
	cfg.Store.MergeBudget = colstore.NewMergeBudgetWithPool(root.Merge)
	db, err := Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	done := make(chan error, 1)
	go func() {
		for range 12 {
			if _, e := appendTo(db, "logs", wordLines(0, 512)); e != nil {
				done <- e
				return
			}
			if e := db.Sync(); e != nil {
				done <- e
				return
			}
		}
		done <- nil
	}()
	for i := 0; ; i++ {
		select {
		case err := <-done:
			if err != nil {
				t.Fatal(err)
			}
			root.ConfigureMergeLimit(0)
			cfg.Store.MergeBudget.NotifyLimitChanged()
			db.SetMergePolicy(colstore.MergePolicy{}, 0)
			if _, _, err := db.Compact("logs"); err != nil {
				t.Fatal(err)
			}
			if got := ask(t, db, "source=logs | stats count() as n"); !strings.Contains(got, "6144") {
				t.Fatalf("count after live reload = %s, want 6144", got)
			}
			return
		case <-time.After(time.Millisecond):
			root.ConfigureMergeLimit(int64(i%2) << 29)
			cfg.Store.MergeBudget.NotifyLimitChanged()
			db.SetMergePolicy(colstore.MergePolicy{
				FanIn:              2 + i%2,
				MaxConcurrent:      1 + i%3,
				Backlog:            4,
				BoostWorkers:       6,
				LoneRewriteWorkers: 1,
				DeferWordIndexTier: 2,
			}, i%4)
		}
	}
}
