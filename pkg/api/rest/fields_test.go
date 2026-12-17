package rest

import (
	"fmt"
	"net/http"
	"testing"
)

func TestFieldValues_Basic(t *testing.T) {
	t.Parallel()
	srv, cleanup := startTestServer(t)
	defer cleanup()

	ingestTestEvents(t, srv.Addr(), 30, 3)

	data := getData(t, fmt.Sprintf("http://%s/api/v1/fields/host/values", srv.Addr()))

	if data["field"] != "host" {
		t.Fatalf("field: %v", data["field"])
	}
	values := data["values"].([]interface{})
	if len(values) != 3 {
		t.Fatalf("values = %v, want 3 hosts", values)
	}
	for _, v := range values {
		entry := v.(map[string]interface{})
		if entry["count"] != float64(10) {
			t.Errorf("value %v count = %v, want 10", entry["value"], entry["count"])
		}
	}
}

func TestFieldValues_Limit(t *testing.T) {
	t.Parallel()
	srv, cleanup := startTestServer(t)
	defer cleanup()

	ingestTestEvents(t, srv.Addr(), 50, 10)

	data := getData(t, fmt.Sprintf("http://%s/api/v1/fields/host/values?limit=3", srv.Addr()))
	values := data["values"].([]interface{})
	if len(values) != 3 {
		t.Fatalf("values: got %d, want 3", len(values))
	}
}

func TestFieldValues_NonExistent(t *testing.T) {
	t.Parallel()
	srv, cleanup := startTestServer(t)
	defer cleanup()

	ingestTestEvents(t, srv.Addr(), 10, 2)

	data := getData(t, fmt.Sprintf("http://%s/api/v1/fields/nonexistent/values", srv.Addr()))
	if values := data["values"].([]interface{}); len(values) != 0 {
		t.Fatalf("values = %v, want none", values)
	}
}

func TestFieldValues_InvalidFrom(t *testing.T) {
	t.Parallel()
	srv, cleanup := startTestServer(t)
	defer cleanup()

	resp, err := http.Get(fmt.Sprintf("http://%s/api/v1/fields/host/values?from=banana", srv.Addr()))
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("status: got %d, want 400", resp.StatusCode)
	}
	code, msg := decodeErrorResponse(t, resp)
	if code != "VALIDATION_ERROR" || msg != invalidFromBanana {
		t.Errorf("error = %s %q, want VALIDATION_ERROR %q", code, msg, invalidFromBanana)
	}
}

func TestFields_List(t *testing.T) {
	t.Parallel()
	srv, cleanup := startTestServer(t)
	defer cleanup()

	ingestNDJSON(t, srv.Addr(), "main", "{\"host\":\"a\",\"level\":\"info\"}\n")
	ingestNDJSON(t, srv.Addr(), "web", "{\"host\":\"b\",\"path\":\"/\"}\n")

	indexesOf := func(query string) map[string][]interface{} {
		t.Helper()
		data := getData(t, fmt.Sprintf("http://%s/api/v1/fields%s", srv.Addr(), query))
		out := map[string][]interface{}{}
		for _, f := range data["fields"].([]interface{}) {
			entry := f.(map[string]interface{})
			out[entry["name"].(string)] = entry["indexes"].([]interface{})
		}

		return out
	}

	all := indexesOf("")
	if got := fmt.Sprint(all["host"]); got != "[main web]" {
		t.Errorf("host indexes = %s, want [main web]", got)
	}
	if got := fmt.Sprint(all["level"]); got != "[main]" {
		t.Errorf("level indexes = %s, want [main]", got)
	}
	if got := fmt.Sprint(all["path"]); got != "[web]" {
		t.Errorf("path indexes = %s, want [web]", got)
	}

	web := indexesOf("?index=web")
	if _, ok := web["level"]; ok {
		t.Errorf("index=web lists level: %v", web)
	}
	if _, ok := web["path"]; !ok {
		t.Errorf("index=web misses path: %v", web)
	}

	prefixed := indexesOf("?prefix=pa")
	if len(prefixed) != 1 || prefixed["path"] == nil {
		t.Errorf("prefix=pa = %v, want only path", prefixed)
	}
}

func TestFieldValues_NestedObject(t *testing.T) {
	t.Parallel()
	srv, cleanup := startTestServer(t)
	defer cleanup()

	ingestNDJSON(t, srv.Addr(), "main",
		"{\"id\":1,\"reply\":{\"parent\":{\"uri\":\"at://1\"}}}\n"+
			"{\"id\":2,\"reply\":{\"parent\":{\"uri\":\"at://1\"}}}\n"+
			"{\"id\":3,\"reply\":{}}\n"+
			"{\"id\":4,\"reply\":null}\n"+
			"{\"id\":5}\n")

	data := getData(t, fmt.Sprintf("http://%s/api/v1/fields/reply/values", srv.Addr()))
	values := data["values"].([]interface{})
	if len(values) != 2 {
		t.Fatalf("values = %v, want 2 non-null object groups", values)
	}
	top := values[0].(map[string]interface{})
	if top["count"] != float64(2) {
		t.Fatalf("top entry = %v, want count=2", top)
	}
	second := values[1].(map[string]interface{})
	if second["count"] != float64(1) {
		t.Fatalf("second entry = %v, want count=1", second)
	}
}
