package rest

import (
	"bytes"
	"fmt"
	"testing"
	"time"

	"github.com/lynxbase/lynxdb/pkg/database"
	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
)

func TestRestSpilledPrometheusMetric(t *testing.T) {
	db, err := database.Open(database.Config{Dir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	var payload bytes.Buffer
	baseMS := time.Now().Add(-time.Minute).UnixMilli()
	for i := 0; i < 8300; i++ {
		fmt.Fprintf(&payload, `{"ts":%d,"attrs":{"k%d":"v%d"}}`+"\n", baseMS+int64(i), i, i)
	}
	fmt.Fprintf(&payload, `{"ts":%d,"level":"ERROR"}`+"\n", baseMS+9000)

	if _, err := db.AppendObjects("hikeys", payload.Bytes()); err != nil {
		t.Fatal(err)
	}
	if err := db.Sync(); err != nil {
		t.Fatal(err)
	}

	reg := prometheus.NewRegistry()
	reg.MustRegister(indexCollector{db: db})
	mfs, err := reg.Gather()
	if err != nil {
		t.Fatal(err)
	}
	var gotVal float64
	found := false
	for _, mf := range mfs {
		if mf.GetName() != "lynxdb_ingest_rest_spilled_fields_total" {
			continue
		}
		for _, m := range mf.GetMetric() {
			if hasLabel(m, "index", "hikeys") {
				gotVal = m.GetCounter().GetValue()
				found = true
			}
		}
	}
	if !found || gotVal <= 0 {
		t.Fatalf("expected lynxdb_ingest_rest_spilled_fields_total{index=\"hikeys\"} > 0; found=%v val=%v", found, gotVal)
	}
}

func hasLabel(m *dto.Metric, name, val string) bool {
	for _, lp := range m.GetLabel() {
		if lp.GetName() == name && lp.GetValue() == val {
			return true
		}
	}

	return false
}
