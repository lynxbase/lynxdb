//go:build e2e

package e2e

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/client"
)

func TestE2E_RequestRestriction(t *testing.T) {
	h := NewHarness(t)
	for _, index := range []string{"leftlogs", "rightlogs"} {
		_, err := h.Client().Ingest(t.Context(), index, strings.NewReader(`{"team":"payments","card":"pinsecret","k":"x"}
{"team":"other","card":"denied","k":"z"}
`))
		if err != nil {
			t.Fatal(err)
		}
	}
	policy := client.Restriction{Filter: "team='payments'", Hide: []string{"card", "team"}}
	outer := client.Restriction{Filter: policy.Filter, Hide: []string{"card", "team"}}
	proxy := client.NewClient(client.WithBaseURL(h.BaseURL()), client.WithRestriction(outer))
	outer.Hide[0] = "k" // An option must not retain caller-owned policy storage.
	for _, tc := range []struct {
		src  string
		want int
	}{
		{"source=leftlogs | append [source=rightlogs]", 2},
		{"source=leftlogs | where k in [source=rightlogs | fields k]", 1},
		{"source=leftlogs | join left=l right=r on l.k=r.k rightlogs", 1},
		{"source=* pinsecret", 0},
		{"source=* | where team='payments'", 0},
	} {
		got, err := proxy.QueryGet(t.Context(), tc.src, "", "", 10)
		if err != nil {
			t.Fatal(err)
		}
		if got.Events == nil || got.Events.Total != tc.want {
			t.Fatalf("%s: %+v", tc.src, got)
		}
		for _, row := range got.Events.Events {
			if _, ok := row["card"]; ok || row["team"] != nil || row["k"] == "z" {
				t.Fatal(row)
			}
		}
	}
	req := client.QueryRequest{Q: "source=leftlogs", Restrict: &policy}
	meta, err := h.Client().QueryStream(t.Context(), req, func(row json.RawMessage) error {
		if strings.Contains(string(row), "card") || strings.Contains(string(row), "team") {
			t.Fatal(string(row))
		}
		return nil
	})
	if err != nil || meta == nil || meta.Total != 1 {
		t.Fatalf("%+v %v", meta, err)
	}
	meta, err = proxy.QueryStream(t.Context(), client.QueryRequest{Q: "explain source=leftlogs"}, func(row json.RawMessage) error {
		var result struct{ Plan string }
		if err := json.Unmarshal(row, &result); err != nil || !strings.Contains(result.Plan, "Hide(") {
			t.Fatal(string(row), err)
		}
		return nil
	})
	if err != nil || meta == nil || meta.Total != 1 {
		t.Fatalf("%+v %v", meta, err)
	}
	wait := 0.0
	req.Wait = &wait
	result, err := h.Client().Query(t.Context(), req)
	if err != nil {
		t.Fatal(err)
	}
	got, err := proxy.PollJob(t.Context(), result.Job.JobID, nil)
	if err != nil || got.Events.Total != 1 {
		t.Fatalf("%+v %v", got, err)
	}
}
