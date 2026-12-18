package rest

import (
	"fmt"
	"net/http"
	"reflect"
	"testing"
	"time"

	"github.com/lynxbase/lynxdb/pkg/auth"
)

func TestDeleteIndex(t *testing.T) {
	t.Parallel()
	cfg := untimed
	cfg.DataDir = t.TempDir()
	srv, stop := startTestServerWithConfig(t, cfg)
	defer stop()
	base := "http://" + srv.Addr() + "/api/v1/"
	url := base + "indexes/staging"
	if code, reply := call(t, http.MethodPut, url, `{"sort_key":["host"],"retention":"1d"}`); code != 201 {
		t.Fatalf("create: %d %v", code, reply)
	}
	ingestNDJSON(t, srv.Addr(), "staging", `{"host":"one"}`)
	if err := srv.db.SyncIndex("staging"); err != nil {
		t.Fatal(err)
	}
	ingestNDJSON(t, srv.Addr(), "staging", `{"host":"two"}`)
	before := getData(t, url)
	if before["bytes"].(float64) <= 0 || before["events"] != float64(2) {
		t.Fatalf("before delete: %v", before)
	}
	code, reply := call(t, http.MethodDelete, url, "")
	want := map[string]any{"index": "staging", "events": float64(2), "bytes": before["bytes"]}
	if code != 200 || !reflect.DeepEqual(reply["data"], want) {
		t.Fatalf("delete: %d %v, want %v", code, reply, want)
	}
	for _, req := range []struct{ method, url, body string }{
		{"DELETE", url, ""},
		{"GET", url, ""},
		{"PATCH", url, `{"retention":"1d"}`},
		{"POST", base + "query", `{"q":"source=staging"}`},
	} {
		code, reply := call(t, req.method, req.url, req.body)
		if e, _ := reply["error"].(map[string]any); code != 404 || e["code"] != "NOT_FOUND" {
			t.Fatalf("%s %s after delete: %d %v", req.method, req.url, code, reply)
		}
	}
	if indexes := getData(t, base+"indexes")["indexes"].([]any); len(indexes) != 0 {
		t.Fatalf("after delete: %v", indexes)
	}
	stop()
	srv, stop = startTestServerWithConfig(t, cfg)
	defer stop()
	url = "http://" + srv.Addr() + "/api/v1/indexes/staging"
	if code, reply := call(t, http.MethodGet, url, ""); code != 404 {
		t.Fatalf("reopened deleted index: %d %v", code, reply)
	}
	ingestNDJSON(t, srv.Addr(), "staging", `{"host":"new"}`)
	if got := getData(t, url); got["events"] != float64(1) || got["retention_override"] != nil || len(got["sort_key"].([]any)) != 0 {
		t.Fatalf("recreated: %v", got)
	}
}

func TestIndexRetentionOverride(t *testing.T) {
	t.Parallel()
	cfg := Config{Retention: 7 * 24 * time.Hour, DataDir: t.TempDir()}
	srv, stop := startTestServerWithConfig(t, cfg)
	defer stop()
	base := "http://" + srv.Addr() + "/api/v1/"
	request := func(method, path, body string, want int) map[string]any {
		t.Helper()
		code, reply := call(t, method, base+path, body)
		if code != want {
			t.Fatalf("%s %s %s: %d %v, want %d", method, path, body, code, reply, want)
		}
		data, _ := reply["data"].(map[string]any)
		return data
	}
	check := func(data map[string]any, want string, override any) {
		t.Helper()
		if data["retention"] != want || data["retention_override"] != override {
			t.Fatalf("retention: %v, want %s, override %v", data, want, override)
		}
	}
	const audit = "indexes/audit"
	check(request("PUT", audit, `{"retention":"365d","sort_key":["user"],"retention_size":"1gb"}`, 201), "365d", "365d")
	check(request("PUT", audit, `{"retention":"8760h"}`, 200), "365d", "365d")
	request("PUT", audit, `{"retention":"2d"}`, 409)
	check(request("PUT", audit, "", 200), "365d", "365d")
	check(request("PUT", "indexes/web", `{}`, 201), "7d", nil)
	list := getData(t, base+"indexes")["indexes"].([]any)
	if len(list) != 2 {
		t.Fatalf("list: %v", list)
	}
	check(list[0].(map[string]any), "365d", "365d")
	check(list[1].(map[string]any), "7d", nil)
	old := fmt.Sprintf(`{"_time":%q,"user":"one"}`, time.Now().UTC().Add(-30*24*time.Hour).Format(time.RFC3339))
	ingest := func(index string, accepted float64) {
		t.Helper()
		data := request("POST", "ingest?index="+index, old, 200)
		if data["accepted"] != accepted || data["expired"] != 1-accepted {
			t.Fatalf("ingest %s: %v", index, data)
		}
	}
	ingest("audit", 1)
	ingest("web", 0)
	check(request("PATCH", audit, `{"retention":"1d"}`, 200), "1d", "1d")
	ingest("audit", 0)
	check(request("PATCH", audit, `{"retention":0}`, 200), "0s", "0s")
	ingest("audit", 1)
	stop()

	cfg.Retention = 3 * 24 * time.Hour
	srv, stop = startTestServerWithConfig(t, cfg)
	defer stop()
	base = "http://" + srv.Addr() + "/api/v1/"
	got := getData(t, base+audit)
	check(got, "0s", "0s")
	if got["retention_size"] != "1gb" || !reflect.DeepEqual(got["sort_key"], []any{"user"}) {
		t.Fatalf("settings lost: %v", got)
	}
	check(getData(t, base+"indexes/web"), "3d", nil)
	check(request("PATCH", audit, `{"retention":null}`, 200), "3d", nil)
	ingest("audit", 0)
	check(request("PUT", "indexes/permanent", `{"retention":"0"}`, 201), "0s", "0s")
}

func TestIndexRetentionInvalidRequestsLeaveSettingsIntact(t *testing.T) {
	t.Parallel()
	srv, stop := startTestServer(t)
	defer stop()
	url := "http://" + srv.Addr() + "/api/v1/indexes/web"
	for _, body := range []string{
		`{"retention":"-1d"}`, `{"retention":"bad"}`, `{"retention":"1e20d"}`, `{"retention":"NaNd"}`,
		`{"retention":7}`, `{"retention":false}`, `{"retention":"1d","retention":null}`, `{"retention":"1d"} {}`,
	} {
		if code, reply := call(t, http.MethodPut, url, body); code != 400 {
			t.Fatalf("PUT %s: %d %v", body, code, reply)
		}
	}
	if code, reply := call(t, http.MethodPut, url, `{"retention":"10d"}`); code != 201 {
		t.Fatalf("create: %d %v", code, reply)
	}
	for _, body := range []string{
		"", `{}`, `null`, `{"retention":"-1d"}`, `{"retention":true}`,
		`{"retention":"2d","partition":"1h"}`, `{"retention":"1d","retention":"3d"}`, `{"retention":null} {}`,
	} {
		if code, reply := call(t, http.MethodPatch, url, body); code != 400 {
			t.Fatalf("PATCH %s: %d %v", body, code, reply)
		}
	}
	if got := getData(t, url); got["retention"] != "10d" {
		t.Fatalf("retention changed: %v", got)
	}
}

func TestIndexMutationScopes(t *testing.T) {
	t.Parallel()
	srv, ks, _, stop := startAuthServer(t)
	defer stop()
	ingest, query := scopedKeys(t, ks)
	admin, err := ks.CreateKeyWithOpts(auth.CreateKeyOpts{Name: "operators", Scope: auth.ScopeAdmin})
	if err != nil {
		t.Fatal(err)
	}
	url := "http://" + srv.Addr() + "/api/v1/indexes/web"
	for _, req := range []struct {
		method, token, body string
		status              int
	}{
		{"PUT", ingest.Token, `{"retention":"30d"}`, 201},
		{"PUT", ingest.Token, `{"retention":"2d"}`, 409},
		{"PATCH", ingest.Token, `{"retention":"2d"}`, 403},
		{"PATCH", query.Token, `{"retention":"2d"}`, 403},
		{"PATCH", admin.Token, `{"retention":"2d"}`, 200},
		{"DELETE", query.Token, "", 403},
		{"DELETE", ingest.Token, "", 403},
		{"DELETE", admin.Token, "", 200},
	} {
		if status, _, body := send(t, req.method, url, "Bearer "+req.token, req.body); status != req.status {
			t.Fatalf("%s: %d %s, want %d", req.method, status, body, req.status)
		}
	}
}
