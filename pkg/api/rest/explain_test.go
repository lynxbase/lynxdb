package rest

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"testing"
)

// getExplain calls the explain endpoint and returns the data object.
func getExplain(t *testing.T, srv *Server, query string) map[string]interface{} {
	t.Helper()

	u := fmt.Sprintf("http://%s/api/v1/query/explain?q=%s", srv.Addr(), url.QueryEscape(query))
	resp, err := http.Get(u)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != 200 {
		body, _ := io.ReadAll(resp.Body)
		t.Fatalf("status: %d, body: %s", resp.StatusCode, body)
	}

	var envelope map[string]interface{}
	if err := json.NewDecoder(resp.Body).Decode(&envelope); err != nil {
		t.Fatalf("decode: %v", err)
	}
	data, ok := envelope["data"].(map[string]interface{})
	if !ok {
		t.Fatalf("missing data: %#v", envelope)
	}

	return data
}

func explainParsed(t *testing.T, data map[string]interface{}) map[string]interface{} {
	t.Helper()
	if data["is_valid"] != true {
		t.Fatalf("expected is_valid=true, got: %#v", data)
	}
	parsed, ok := data["parsed"].(map[string]interface{})
	if !ok {
		t.Fatalf("missing parsed: %#v", data)
	}

	return parsed
}

func TestQueryExplain_Valid(t *testing.T) {
	srv, cleanup := startTestServer(t)
	defer cleanup()

	parsed := explainParsed(t, getExplain(t, srv, `search source=main error | head 10`))

	for key, limit := range map[string]string{"logical_plan": "Limit(10)", "optimized_plan": "TopN(10, _time DESC NULLS LAST)"} {
		plan, _ := parsed[key].(string)
		if !strings.Contains(plan, "Scan(main)") {
			t.Fatalf("%s missing Scan(main): %s", key, plan)
		}
		if !strings.Contains(plan, limit) {
			t.Fatalf("%s missing %s: %s", key, limit, plan)
		}
	}
	terms, _ := parsed["search_terms"].([]interface{})
	if !slices.Contains(terms, interface{}("error")) {
		t.Fatalf("search_terms = %v, want error", terms)
	}
	if _, ok := parsed["optimizer_rules"].([]interface{}); !ok {
		t.Fatalf("missing optimizer_rules: %#v", parsed)
	}
	if parsed["result_type"] != "events" {
		t.Fatalf("result_type = %v, want events", parsed["result_type"])
	}
}

func TestQueryExplain_MissingSource(t *testing.T) {
	srv, cleanup := startTestServer(t)
	defer cleanup()

	data := getExplain(t, srv, "stats count()")
	if data["is_valid"] != false {
		t.Fatalf("expected is_valid=false, got: %#v", data)
	}
	errs, _ := data["errors"].([]interface{})
	if len(errs) != 1 {
		t.Fatalf("errors = %#v, want one", data["errors"])
	}
	first, _ := errs[0].(map[string]interface{})
	if first["kind"] != "syntax" {
		t.Fatalf("kind = %v, want syntax", first["kind"])
	}
	if msg, _ := first["message"].(string); msg == "" {
		t.Fatalf("missing message: %#v", first)
	}
	pos, _ := first["position"].(map[string]interface{})
	if pos["line"] != float64(1) {
		t.Fatalf("position = %v, want line 1", pos)
	}
}

func TestQueryExplain_InvalidQuery(t *testing.T) {
	srv, cleanup := startTestServer(t)
	defer cleanup()

	data := getExplain(t, srv, "INVALID @@@")
	if data["is_valid"] != false {
		t.Fatal("expected is_valid=false")
	}
	errs := data["errors"].([]interface{})
	if len(errs) == 0 {
		t.Fatal("expected errors array")
	}
}

func TestQueryExplain_MissingQuery(t *testing.T) {
	srv, cleanup := startTestServer(t)
	defer cleanup()

	resp, err := http.Get(fmt.Sprintf("http://%s/api/v1/query/explain", srv.Addr()))
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != 400 {
		t.Fatalf("status: %d, want 400", resp.StatusCode)
	}
}

func TestQueryExplain_Analyze(t *testing.T) {
	srv, cleanup := startTestServer(t)
	defer cleanup()

	ingestTestEvents(t, srv.Addr(), 5, 1)

	data := getExplain(t, srv, "source=main | head 3")
	explainParsed(t, data)
	if _, ok := data["execution"]; ok {
		t.Fatalf("explain without analyze ran the query: %v", data["execution"])
	}

	resp, err := http.Get(fmt.Sprintf("http://%s/api/v1/query/explain?analyze=true&q=%s",
		srv.Addr(), url.QueryEscape("source=main | head 3")))
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var envelope struct {
		Data struct {
			Execution struct {
				TookMS *float64 `json:"took_ms"`
				Rows   int      `json:"rows"`
			} `json:"execution"`
		} `json:"data"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&envelope); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if envelope.Data.Execution.Rows != 3 || envelope.Data.Execution.TookMS == nil {
		t.Fatalf("execution = %+v, want 3 rows and took_ms", envelope.Data.Execution)
	}
}

func TestQueryExplain_StatsQuery(t *testing.T) {
	srv, cleanup := startTestServer(t)
	defer cleanup()

	parsed := explainParsed(t, getExplain(t, srv, "source=main | stats count() by host"))

	plan, _ := parsed["optimized_plan"].(string)
	if !strings.Contains(plan, "Aggregate") {
		t.Fatalf("plan missing Aggregate node: %s", plan)
	}
	if parsed["result_type"] != "aggregate" {
		t.Fatalf("result_type = %v, want aggregate", parsed["result_type"])
	}
	fieldsRead, _ := parsed["fields_read"].([]interface{})
	if !slices.Contains(fieldsRead, interface{}("host")) {
		t.Fatalf("fields_read = %v, want host", fieldsRead)
	}
}

// A comparison of the search command runs, and is explained, as the text
// fields of the index it reads say.
func TestSearchAndExplainReadTheTextFieldsOfTheIndex(t *testing.T) {
	srv, cleanup := startTestServer(t)
	defer cleanup()
	base := "http://" + srv.Addr() + "/api/v1/indexes/"
	if code, reply := call(t, http.MethodPut, base+"words", `{"text_fields":["msg"]}`); code != http.StatusCreated {
		t.Fatalf("create: %d %v", code, reply)
	}
	events := `{"ts":1700000000,"host":"db-1","msg":"Payment failed: connection timeout"}` + "\n" +
		`{"ts":1700000001,"host":"db-1","msg":"payment"}` + "\n" +
		`{"ts":1700000002,"host":"web-1","msg":"cache warmed"}`
	for _, index := range []string{"words", "plain"} {
		ingestNDJSON(t, srv.Addr(), index, events)
	}
	count := func(q string) interface{} {
		t.Helper()
		data := postQueryData(t, srv.Addr(), map[string]interface{}{"q": q + " | stats count() as n"})
		rows, _ := data["rows"].([]interface{})
		if len(rows) != 1 {
			t.Fatalf("%s: %v", q, data)
		}

		return rows[0].([]interface{})[0]
	}
	for q, want := range map[string]float64{
		`search source=words msg=payment`:               2,
		`search source=plain msg=payment`:               1,
		`search source=words msg="connection timeout"`:  1,
		`search source=words msg=pay* host=db-1`:        2,
		`search source=words msg!=payment`:              1,
		`search source=words,plain msg=payment`:         3,
		`source=words | where msg = "payment"`:          1,
		`search source=words msg=payment host="web-1"`:  0,
		`search source=words msg=PAYMENT earliest=-50y`: 2,
	} {
		if got := count(q); got != want {
			t.Errorf("%s: %v events, want %v", q, got, want)
		}
	}

	plans := func(q string) (logical, optimized string, fields []interface{}) {
		parsed := explainParsed(t, getExplain(t, srv, q))
		logical, _ = parsed["logical_plan"].(string)
		optimized, _ = parsed["optimized_plan"].(string)
		fields, _ = parsed["fields_read"].([]interface{})

		return logical, optimized, fields
	}
	logical, optimized, _ := plans(`search source=words msg=payment host=db-1 | stats count()`)
	if !strings.Contains(logical, `IF_TEXT(msg, SEARCH_WORD(msg, "payment"), msg = "payment")`) {
		t.Errorf("the logical plan holds both readings: %s", logical)
	}
	if !strings.Contains(optimized, `Filter(SEARCH_WORD(msg, "payment") AND (host = "db-1"))`) || !strings.Contains(optimized, `prune=host = "db-1"`) ||
		strings.Contains(optimized, "IF_TEXT") {
		t.Errorf("the plan of a text field: %s", optimized)
	}
	_, optimized, _ = plans(`search source=plain msg=payment | stats count()`)
	if !strings.Contains(optimized, `Filter(msg = "payment")`) || !strings.Contains(optimized, `prune=msg = "payment"`) {
		t.Errorf("the plan of a field that is no text field: %s", optimized)
	}
	_, optimized, _ = plans(`search source=* msg=payment | stats count()`)
	if !strings.Contains(optimized, "Union(2 inputs)") || !strings.Contains(optimized, "Scan(words)") || !strings.Contains(optimized, "Scan(plain)") ||
		!strings.Contains(optimized, "= sum(") {
		t.Errorf("the plan of indexes that read the field in both ways: %s", optimized)
	}
	// The explain command of a query gives the same plan.
	data := postQueryData(t, srv.Addr(), map[string]interface{}{"q": `explain search source=words msg=payment`})
	rows, _ := data["rows"].([]interface{})
	if text := fmt.Sprint(rows...); !strings.Contains(text, `Filter(SEARCH_WORD(msg, "payment"))`) {
		t.Errorf("the explain command: %v", data)
	}
}
