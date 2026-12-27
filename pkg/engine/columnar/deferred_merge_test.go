package columnar

import (
	"strings"
	"testing"
	"time"

	"github.com/lynxbase/lynxdb/pkg/colstore"
	"github.com/lynxbase/lynxdb/pkg/mem"
)

func TestDeferredMergeQueryParity(t *testing.T) {
	build := func(tier int) *DB {
		cfg := testConfig(t.TempDir())
		cfg.Store.MergeBudget = colstore.NewMergeBudget(1 << 30)
		cfg.Store.MergeBudget.SetPolicy(colstore.MergePolicy{FanIn: 2, DeferWordIndexTier: tier})
		db, err := Open(cfg)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { db.Close() })
		on := true
		if _, _, err := db.Create("logs", Settings{WordIndex: &on, PartDictionary: &on}); err != nil {
			t.Fatal(err)
		}
		for range 2 {
			if rejected, e := appendTo(db, "logs", wordLines(0, 16384)); e != nil || rejected != 0 {
				t.Fatalf("append: %d %v", rejected, e)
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
	check := func(db *DB, deferred bool) {
		snap := db.stores["logs"].Table().Snapshot()
		defer snap.Release()
		if len(snap.Parts()) == 0 {
			t.Fatal("empty table")
		}
		for _, h := range snap.Parts() {
			if h.Tier == 0 || h.Part.DeferredIndexes() != deferred || h.Part.NoWordIndex() != deferred {
				t.Fatalf("tier %d deferred %v no index %v", h.Tier, h.Part.DeferredIndexes(), h.Part.NoWordIndex())
			}
		}
	}
	ref, got := build(0), build(2)
	check(ref, false)
	for _, before := range []bool{true, false} {
		if !before {
			if _, _, err := got.Compact("logs"); err != nil {
				t.Fatal(err)
			}
		}
		check(got, before)
		for _, suffix := range []string{
			"stats count() as n",
			"where match(msg,'error') | stats count() as n",
			"where match_phrase(msg,'error error') | stats count() as n",
			"where regexp_match(msg,'error.*request') | stats count() as n",
			"where query_string(['msg'],'eror~1') | stats count() as n",
			"where match(msg,'error') | stats count() as n by host | sort host",
			"where host IN [ source=logs | where match(msg,'error') and host='h1' | fields host ] | stats count() as n",
		} {
			q := "source=logs | " + suffix
			if actual, want := ask(t, got, q), ask(t, ref, q); actual != want {
				t.Fatalf("%s: %s want %s", q, actual, want)
			}
		}
	}
}

func TestLivePolicyDuringHistoricalIngest(t *testing.T) {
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
			if _, _, err := db.Compact("logs"); err != nil {
				t.Fatal(err)
			}
			if got := ask(t, db, "source=logs | stats count() as n"); !strings.Contains(got, "6144") {
				t.Fatalf("count after reload: %s", got)
			}
			return
		case <-time.After(time.Millisecond):
			root.ConfigureMergeLimit(int64(i%2) << 29)
			db.SetMergePolicy(colstore.MergePolicy{FanIn: 2 + i%2, MaxConcurrent: 1 + i%3, Backlog: 4, BoostWorkers: 6, LoneRewriteWorkers: 1, DeferWordIndexTier: 2}, i%4)
		}
	}
}
