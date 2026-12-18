package columnar

import (
	"fmt"
	"testing"
	"time"

	"github.com/lynxbase/lynxdb/pkg/colstore"
)

func TestRetentionUsesCommittedBytesAndKeepsBufferedRows(t *testing.T) {
	cfg := testConfig(t.TempDir())
	db, err := Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	start := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	appendHour := func(index string, h int) {
		t.Helper()
		line := fmt.Sprintf(`{"ts":%q,"host":"app"}`, start.Add(time.Duration(h)*time.Hour).Format(time.RFC3339))
		if done, err := db.AppendRows(index, []byte(line), colstore.Intake{}); err != nil || done.Rows != 1 {
			t.Fatalf("append %s: %+v %v", index, done, err)
		}
	}
	// Measure the part a one-hour partition occupies on this build.
	appendHour("web", 4)
	if err := db.Sync(); err != nil {
		t.Fatal(err)
	}
	web, _ := db.Index("web")
	limit := web.Bytes
	if limit <= 0 {
		t.Fatal("missing part bytes")
	}
	if _, _, err := db.Create("jobs", Settings{RetentionSize: &limit}); err != nil {
		t.Fatal(err)
	}
	for _, h := range []int{0, 2, 4} {
		appendHour("jobs", h)
	}
	appendHour("web", 1)
	appendHour("api", 3)
	if err := db.Sync(); err != nil {
		t.Fatal(err)
	}
	jobs, err := db.ListPartitions(t.Context(), "jobs")
	if err != nil || len(jobs) != 3 || jobs[2].Bytes != limit {
		t.Fatalf("jobs: %+v %v", jobs, err)
	}
	appendHour("jobs", 5)
	// Age removes jobs/0, its own limit removes jobs/2, and the shared
	// limit removes web/1. The remaining three parts fit exactly.
	api, _ := db.Index("api")
	maxBytes := limit + web.Bytes + api.Bytes
	removed, err := db.ApplyRetention(start.Add(time.Hour), maxBytes)
	if err != nil || len(removed) != 3 {
		t.Fatalf("removed: %+v %v", removed, err)
	}
	want := map[string]string{"jobs/0": "age", "jobs/2": "retention_size", "web/1": "max_bytes"}
	for _, p := range removed {
		key := fmt.Sprintf("%s/%d", p.Index, p.Start.Hour())
		if p.Reason != want[key] || p.Bytes <= 0 || p.Events != 1 {
			t.Fatalf("unexpected removal: %+v", p)
		}
		delete(want, key)
	}
	if len(want) != 0 {
		t.Fatalf("missing deletions: %v", want)
	}
	if got, _ := db.Index("jobs"); got.Parts != 1 || got.Rows != 2 || got.Bytes != limit {
		t.Fatalf("retention flushed or lost buffered events: %+v", got)
	}
	if again, err := db.ApplyRetention(time.Time{}, maxBytes); err != nil || len(again) != 0 {
		t.Fatalf("at limit: %+v %v", again, err)
	}
	// Even a single oversized partition can be removed, leaving the index.
	removed, err = db.ApplyRetention(time.Time{}, 1)
	if err != nil || len(removed) != 3 {
		t.Fatalf("oversized: %+v %v", removed, err)
	}
	if got, ok := db.Index("web"); !ok || got.Rows != 0 {
		t.Fatalf("emptied index: %+v %v", got, ok)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	if got, ok := reopened.Index("jobs"); !ok || got.Rows != 1 || got.Settings.SizeLimit() != limit || got.First.Hour() != 5 {
		t.Fatalf("after restart: %+v %v", got, ok)
	}
}

func TestGlobalRetentionBreaksTiesByIndexName(t *testing.T) {
	db, err := Open(testConfig(t.TempDir()))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	for _, name := range []string{"z", "a"} {
		if _, err := db.AppendRows(name, []byte(`{"ts":"2026-01-01T10:00:00Z"}`), colstore.Intake{}); err != nil {
			t.Fatal(err)
		}
	}
	if err := db.Sync(); err != nil {
		t.Fatal(err)
	}
	z, _ := db.Index("z")
	removed, err := db.ApplyRetention(time.Time{}, z.Bytes)
	if err != nil || len(removed) != 1 || removed[0].Index != "a" {
		t.Fatalf("tie: %+v %v", removed, err)
	}
}
