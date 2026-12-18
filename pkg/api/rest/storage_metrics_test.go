package rest

import (
	"fmt"
	"math"
	"net/http"
	"os"
	"strings"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/auth"
	"github.com/lynxbase/lynxdb/pkg/engine/columnar"
)

func TestIndexMetricsAccess(t *testing.T) {
	t.Parallel()
	srv, ks, root, stop := startAuthServerWithConfig(t, untimed)
	defer stop()
	ingest, query := scopedKeys(t, ks)
	admin, err := ks.CreateKeyWithOpts(auth.CreateKeyOpts{Name: "operators", Scope: auth.ScopeAdmin})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := srv.db.AppendLines("private-index", []byte("one")); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name, header string
		status       int
		named        bool
	}{
		{"query", "Bearer " + query.Token, http.StatusOK, true},
		{"anonymous", "", http.StatusOK, false},
		{"ingest", "Bearer " + ingest.Token, http.StatusForbidden, false},
		{"invalid", "Bearer invalid", http.StatusUnauthorized, false},
		{"admin", "Bearer " + admin.Token, http.StatusOK, true},
		{"root", "Bearer " + root, http.StatusOK, true},
	} {
		status, headers, body := send(t, "GET", "http://"+srv.Addr()+"/metrics", tc.header, "")
		if status != tc.status || strings.Contains(body, "private-index") != tc.named {
			t.Errorf("%s: status %d, index visible %t", tc.name, status, strings.Contains(body, "private-index"))
		}
		if status == http.StatusOK {
			for _, want := range []string{"lynxdb_build_info{", "lynxdb_ingest_events_total ", "lynxdb_storage_pending_write_bytes 3\n"} {
				if !strings.Contains(body, want) {
					t.Errorf("%s: missing %q", tc.name, want)
				}
			}
		}
		if tc.named && headers.Get("Cache-Control") != "no-store" {
			t.Errorf("%s: index names may be cached", tc.name)
		}
	}
}

func TestIndexMetricsFollowWritesAndDrops(t *testing.T) {
	t.Parallel()
	srv, stop := startTestServerWithConfig(t, untimed)
	defer stop()
	const doc = `{"msg":"one"}`
	ingestNDJSON(t, srv.Addr(), "web", doc+"\n")
	m := gatherMetrics(t, srv.promMetrics)
	assertGaugeVecValue(t, m, "lynxdb_storage_events", "index", "web", 1)
	assertGaugeVecValue(t, m, "lynxdb_storage_buffered_bytes", "index", "web", float64(len(doc)))
	for _, name := range []string{"bytes", "parts", "merges_running", "runs_to_merge"} {
		assertGaugeVecValue(t, m, "lynxdb_storage_"+name, "index", "web", 0)
	}
	if err := srv.db.Sync(); err != nil {
		t.Fatal(err)
	}
	st, _ := srv.db.Index("web")
	m = gatherMetrics(t, srv.promMetrics)
	assertGaugeVecValue(t, m, "lynxdb_storage_parts", "index", "web", 1)
	assertGaugeVecValue(t, m, "lynxdb_storage_bytes", "index", "web", float64(st.Bytes))
	assertGaugeVecValue(t, m, "lynxdb_storage_buffered_bytes", "index", "web", 0)
	if _, err := srv.db.Drop("web"); err != nil {
		t.Fatal(err)
	}
	if _, ok := gatherMetrics(t, srv.promMetrics)["lynxdb_storage_events"]; ok {
		t.Fatal("dropped index still exposed")
	}
}

func TestIndexMetricsLimit(t *testing.T) {
	t.Parallel()
	srv, stop := startTestServerWithConfig(t, untimed)
	defer stop()
	for i := range maxMetricIndexes {
		if _, _, err := srv.db.CreateIndex(fmt.Sprintf("index-%03d", i), columnar.Settings{}); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := srv.db.AppendLines("large", []byte("one")); err != nil {
		t.Fatal(err)
	}
	if err := srv.db.SyncIndex("large"); err != nil {
		t.Fatal(err)
	}
	st, _ := srv.db.Index("large")
	if _, err := srv.db.AppendLines("pending", []byte("two")); err != nil {
		t.Fatal(err)
	}
	m := gatherMetrics(t, srv.promMetrics)
	if n := m["lynxdb_storage_pending_write_bytes"].GetMetric()[0].GetGauge().GetValue(); n != 3 {
		t.Fatalf("pending bytes %v, want 3 from the omitted index", n)
	}
	if n := len(m["lynxdb_ingest_index_events_total"].GetMetric()); n != maxMetricIndexes {
		t.Fatalf("reported ingest for %d indexes", n)
	}
	if n := len(m["lynxdb_storage_bytes"].GetMetric()); n != maxMetricIndexes {
		t.Fatalf("reported %d indexes", n)
	}
	if n := m["lynxdb_storage_indexes_omitted"].GetMetric()[0].GetGauge().GetValue(); n != 2 {
		t.Fatalf("omitted %v indexes", n)
	}
	assertGaugeVecValue(t, m, "lynxdb_storage_bytes", "index", "large", float64(st.Bytes))
	for i := range maxMetricIndexes - 1 {
		assertGaugeVecValue(t, m, "lynxdb_storage_bytes", "index", fmt.Sprintf("index-%03d", i), 0)
	}
}

func TestMetricsFreeSpace(t *testing.T) {
	t.Parallel()
	srv, stop := startTestServerWithConfig(t, Config{DataDir: t.TempDir()})
	defer stop()
	free := func() float64 {
		return gatherMetrics(t, srv.promMetrics)["lynxdb_storage_free_bytes"].GetMetric()[0].GetGauge().GetValue()
	}
	if got := free(); !(got > 0) {
		t.Fatalf("free bytes %v", got)
	}
	dir := srv.dbCfg.Dir
	if err := os.Rename(dir, dir+".offline"); err != nil {
		t.Fatal(err)
	}
	got := free()
	if err := os.Rename(dir+".offline", dir); err != nil {
		t.Fatal(err)
	}
	if !math.IsNaN(got) || srv.db.Health().LowSpace {
		t.Fatalf("missing volume: free %v, health %+v", got, srv.db.Health())
	}
}
