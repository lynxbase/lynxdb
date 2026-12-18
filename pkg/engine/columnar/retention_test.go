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

func TestRetentionUsesIndexPolicyAtPartitionEnd(t *testing.T) {
	db, err := Open(testConfig(t.TempDir()))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	start := time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)
	lines := []byte("{\"ts\":\"2024-01-01T00:59:59Z\"}\n{\"ts\":\"2024-01-01T01:00:00Z\"}")
	for _, name := range []string{"short", "inherited", "unlimited"} {
		if done, err := db.AppendRows(name, lines, colstore.Intake{}); err != nil || done.Rows != 2 {
			t.Fatalf("append %s: %+v %v", name, done, err)
		}
	}
	if err := db.Sync(); err != nil {
		t.Fatal(err)
	}
	zero, hour := time.Duration(0), time.Hour
	for name, span := range map[string]*time.Duration{"short": &hour, "unlimited": &zero} {
		if ok, err := db.SetRetention(name, span); !ok || err != nil {
			t.Fatalf("set %s: %v %v", name, ok, err)
		}
	}
	if done, err := db.AppendRows("short", lines, colstore.Intake{}); err != nil || done.Expired != 2 {
		t.Fatalf("append after shortening: %+v %v", done, err)
	}
	now := start.Add(2 * time.Hour)
	if got, err := db.ApplyRetentionAt(now.Add(-time.Nanosecond), 0); err != nil || len(got) != 0 {
		t.Fatalf("premature deletion: %+v %v", got, err)
	}
	got, err := db.ApplyRetentionAt(now, 0)
	if err != nil || len(got) != 1 || got[0].Index != "short" || got[0].Reason != "age" ||
		!got[0].Cutoff.Equal(start.Add(time.Hour)) || got[0].Events != 1 {
		t.Fatalf("boundary: %+v %v", got, err)
	}
	for name, rows := range map[string]uint64{"short": 1, "inherited": 2, "unlimited": 2} {
		if st, ok := db.Index(name); !ok || st.Rows != rows {
			t.Fatalf("%s: %+v", name, st)
		}
	}
}

func TestIndexAgeOverrideAndSizeLimitUseIndependentCutoffs(t *testing.T) {
	cfg := testConfig(t.TempDir())
	cfg.Retention = time.Hour
	db, err := Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	start := time.Now().UTC().Truncate(time.Hour)
	line := fmt.Appendf(nil, `{"ts":%q,"host":"app"}`, start.Format(time.RFC3339))
	for name, settings := range map[string]Settings{
		"inherited": {},
		"archive":   {Retention: new(24 * time.Hour)},
		"unlimited": {Retention: new(time.Duration(0))},
		"limited":   {Retention: new(time.Duration(0)), RetentionSize: new(int64(1))},
	} {
		if _, _, err := db.Create(name, settings); err != nil {
			t.Fatal(err)
		}
		if done, err := db.AppendRows(name, line, colstore.Intake{}); err != nil || done.Rows != 1 {
			t.Fatalf("%s: %+v %v", name, done, err)
		}
	}
	if err := db.Sync(); err != nil {
		t.Fatal(err)
	}
	removed, err := db.ApplyRetentionAt(start.Add(2*time.Hour), 0)
	if err != nil || len(removed) != 2 {
		t.Fatalf("removed: %+v %v", removed, err)
	}
	want := map[string]string{"inherited": "age", "limited": "retention_size"}
	for _, p := range removed {
		if p.Reason != want[p.Index] {
			t.Fatalf("unexpected removal: %+v", p)
		}
		delete(want, p.Index)
	}
}
