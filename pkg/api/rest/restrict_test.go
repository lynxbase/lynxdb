package rest

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"testing"
	"time"
)

const payments = `{"filter":"team='payments'","hide":["team","card","user.*"]}`

func restrictedServer(t *testing.T) string {
	t.Helper()
	srv, stop := startTestServer(t)
	t.Cleanup(stop)
	ingestNDJSON(t, srv.Addr(), "main", `{"team":"payments","card":"pinsecret","user":{"email":"sensitive"},"msg":"visible"}
{"team":"other","msg":"denied","private":true}
{"msg":"unassigned"}
`)
	return "http://" + srv.Addr() + "/api/v1"
}

func TestRestrictedRoutes(t *testing.T) {
	t.Parallel()
	base := restrictedServer(t)
	param := "restrict=" + url.QueryEscape(payments)
	for _, tc := range []struct{ path, body, want string }{
		{"/query?q=source%3Dmain&" + param, "", "visible"},
		{"/query?" + param, `{"query":"source=main","earliest":"-1h","latest":"now","wait":2}`, "visible"},
		{"/query", `{"q":"source=main","restrict":` + payments + `}`, "visible"},
		{"/query?" + param, `{"q":"source=main","restrict":{"filter":"team='payments'"}}`, `"total":0`},
		{"/query?" + param, `{"q":"source=main","restrict":{"filter":"true","hide":["msg"]}}`, `"total":1`},
		{"/query?" + param, `{"q":"source=main 4111"}`, `"total":0`},
		{"/query?" + param, `{"q":"describe main"}`, "msg"},
		{"/fields?" + param, "", "msg"},
		{"/fields/card/values?" + param, "", `"values":[]`},
		{"/fields/msg/values?" + param, "", "visible"},
		{"/histogram?" + param, "", `"total":1`},
	} {
		method := "GET"
		if tc.body != "" {
			method = "POST"
		}
		code, obj := call(t, method, base+tc.path, tc.body)
		b, err := json.Marshal(obj)
		if err != nil {
			t.Fatal(err)
		}
		reply := string(b)
		if code != 200 || !strings.Contains(reply, tc.want) {
			t.Errorf("%s %s: %d %s", tc.path, tc.body, code, reply)
		}
		for _, secret := range []string{"private", "pinsecret", "sensitive", "denied", "unassigned", "payments", "user.email", `"stats":`, `"warnings":`} {
			if strings.Contains(reply, secret) {
				t.Errorf("%s leaks %s: %s", tc.path, secret, reply)
			}
		}
	}
	for _, route := range []string{"/indexes", "/indexes/main", "/indexes/main/columns", "/indexes/main/partitions", "/stats", "/status"} {
		code, obj := call(t, "GET", base+route+"?"+param, "")
		if code != 400 || !strings.Contains(fmt.Sprint(obj), "VALIDATION_ERROR") {
			t.Errorf("%s: %d %v", route, code, obj)
		}
	}
	for _, src := range []string{"source=main | stats count() by msg", "source=main | fields msg"} {
		code, obj := call(t, "GET", base+"/query/explain?analyze=true&q="+url.QueryEscape(src)+"&"+param, "")
		if code != 200 {
			t.Fatal(obj)
		}
		data := obj["data"].(map[string]any)
		parsed := data["parsed"].(map[string]any)
		for _, name := range []string{"logical_plan", "optimized_plan", "fields_read"} {
			if !strings.Contains(fmt.Sprint(parsed[name]), "team") {
				t.Errorf("%s: %v", name, parsed)
			}
		}
		if data["execution"].(map[string]any)["rows"] != float64(1) {
			t.Fatal(data)
		}
	}
	code, obj := call(t, "POST", base+"/query?"+param, `{"q":"explain source=main"}`)
	if code != 200 || !strings.Contains(fmt.Sprint(obj), "Hide(") {
		t.Fatal(obj)
	}
}

func TestRestrictedStream(t *testing.T) {
	t.Parallel()
	base := restrictedServer(t)
	for _, body := range []string{`{"q":"source=main","restrict":` + payments + `}`, `{"query":"source=main","restrict":{"hide":["msg"]}}`} {
		resp, err := http.Post(base+"/query/stream?restrict="+url.QueryEscape(payments), "application/json", strings.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		raw, err := io.ReadAll(resp.Body)
		resp.Body.Close()
		if err != nil {
			t.Fatal(err)
		}
		got := string(raw)
		if resp.StatusCode != 200 || strings.Contains(got, "pinsecret") || strings.Contains(got, "visible") || strings.Contains(got, "denied") {
			t.Fatal(got)
		}
		if strings.Contains(body, "payments") != strings.Contains(got, `"total":0`) {
			t.Fatal(got)
		}
	}
}

func TestRestrictionValidation(t *testing.T) {
	t.Parallel()
	srv, stop := startTestServer(t)
	defer stop()
	base := "http://" + srv.Addr() + "/api/v1/query"
	for _, route := range []string{base, base + "/stream"} {
		for _, field := range []string{
			`"restrict":{"filtr":"true"}`,
			`"restrict":{"filter":"a ="}`,
			`"restrict":{"filter":"oops(x)=1"}`,
			`"restrict":{"filter":"x"}`,
			`"restrict":{"filter":"exists [source=x]"}`,
			`"restrict":{"hide":["a*b"]}`,
			`"restrict":null`,
			`"restrict":{}`,
			`"restrict":{"filter":null,"hide":["x"]}`,
			`"restrict":{"hide":["x"],"hide":[]}`,
			`"restrict":{"hide":["x"]},"restrict":{"filter":"true"}`,
			`"restrict":{"hide":["x"]},"reſtrict":{"filter":"true"}`,
			`"restric":{}`,
			`"extra_filters":"true"`,
		} {
			code, obj := call(t, "POST", route, `{"q":"source=main",`+field+`}`)
			if code != 400 || !strings.Contains(fmt.Sprint(obj), "VALIDATION_ERROR") || strings.Contains(field, "filtr") && !strings.Contains(fmt.Sprint(obj), "filtr") {
				t.Errorf("%s: %d %v", field, code, obj)
			}
		}
	}
	for _, raw := range []string{"", "%zz", url.QueryEscape(`{"filtr":"true"}`), url.QueryEscape(payments) + "&restrict=" + url.QueryEscape(payments)} {
		code, obj := call(t, "GET", base+"?q=source%3Dmain&restrict="+raw, "")
		if code != 400 || !strings.Contains(fmt.Sprint(obj), "VALIDATION_ERROR") {
			t.Errorf("%s: %d %v", raw, code, obj)
		}
	}
}

func TestRestrictedExecutionError(t *testing.T) {
	t.Parallel()
	base := restrictedServer(t)
	const body = `{"q":"source=main | where msg = [source=main | fields msg]","restrict":{"hide":["card"]}}`
	code, obj := call(t, "POST", base+"/query", body)
	if code != http.StatusInternalServerError || !strings.Contains(fmt.Sprint(obj), "restricted query execution failed") {
		t.Fatal(code, obj)
	}
}

func TestRestrictedJobIdentity(t *testing.T) {
	t.Parallel()
	base := restrictedServer(t) + "/query"
	outer := "?restrict=" + url.QueryEscape(payments)
	inner := `{"hide":["msg"]}`
	for _, tc := range []struct{ post, body, poll string }{
		{"", `{"q":"source=main","wait":0}`, ""},
		{"", `{"q":"source=main | stats count() as n","wait":0,"restrict":` + payments + `}`, outer},
		{outer, `{"q":"source=main | stats count() as n","wait":0,"restrict":` + inner + `}`, outer + "&restrict=" + url.QueryEscape(inner)},
	} {
		code, obj := call(t, "POST", base+tc.post, tc.body)
		if code != 202 {
			t.Fatal(obj)
		}
		id := obj["data"].(map[string]any)["job_id"].(string)
		for _, policy := range []string{"", outer, outer + "&restrict=" + url.QueryEscape(inner), "?restrict=" + url.QueryEscape(inner)} {
			match := policy == tc.poll
			code, obj = call(t, "GET", base+"/jobs"+policy, "")
			if code != 200 || strings.Contains(fmt.Sprint(obj), id) != match {
				t.Fatal(policy, obj)
			}
			for deadline := time.Now().Add(5 * time.Second); ; {
				code, obj = call(t, "GET", base+"/jobs/"+id+policy, "")
				if !match {
					if code != 404 {
						t.Fatal(policy, obj)
					}
					break
				}
				if code != 200 {
					t.Fatal(obj)
				}
				data := obj["data"].(map[string]any)
				if data["status"] == "running" && time.Now().Before(deadline) {
					time.Sleep(time.Millisecond)
					continue
				}
				if data["status"] != "done" {
					t.Fatal(data)
				}
				if policy != "" {
					result := data["results"].(map[string]any)
					if result["type"] != "aggregate" || fmt.Sprint(result["rows"]) != "[[1]]" {
						t.Fatal(data)
					}
				}
				break
			}
		}
	}
}
