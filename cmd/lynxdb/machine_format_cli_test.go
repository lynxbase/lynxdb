package main

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

// TestQueryServerMachineFormatsKeepDigits pins the exact stdout of a server
// query written as CSV, TSV and raw. The server decodes to json.Number for
// these formats, so 2^60 and 2^53+1 keep every digit and the fractions print
// as the server sent them. Events and an aggregate job are both covered.
func TestQueryServerMachineFormatsKeepDigits(t *testing.T) {
	const aggregate = `{"type":"aggregate","columns":["host","id","avg"],"rows":[` +
		`["web-01",1152921504606846976,1.4671858486291203],` +
		`["web-02",9007199254740993,2.999976229474902]]}`
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/v1/query/jobs/qry_1" {
			_, _ = w.Write([]byte(`{"data":{"type":"job","job_id":"qry_1","status":"done","results":` + aggregate + `}}`))
			return
		}
		body, _ := io.ReadAll(r.Body)
		if strings.Contains(string(body), "stats") {
			w.WriteHeader(http.StatusAccepted)
			_, _ = w.Write([]byte(`{"data":{"type":"job","job_id":"qry_1","status":"running"}}`))
			return
		}
		_, _ = w.Write([]byte(`{"data":{"type":"events","events":[` +
			`{"id":1152921504606846976,"latency":1.4671858486291203,"n":9007199254740993},` +
			`{"id":2,"latency":2.999976229474902,"n":123456.789012}],"total":2}}`))
	}))
	t.Cleanup(srv.Close)

	cases := []struct {
		name  string
		query string
		fmt   string
		want  string
	}{
		{"events csv", "source=main", "csv",
			"id,latency,n\n" +
				"1152921504606846976,1.4671858486291203,9007199254740993\n" +
				"2,2.999976229474902,123456.789012\n"},
		{"events tsv", "source=main", "tsv",
			"id\tlatency\tn\n" +
				"1152921504606846976\t1.4671858486291203\t9007199254740993\n" +
				"2\t2.999976229474902\t123456.789012\n"},
		{"events raw", "source=main", "raw",
			"id=1152921504606846976\tlatency=1.4671858486291203\tn=9007199254740993\n" +
				"id=2\tlatency=2.999976229474902\tn=123456.789012\n"},
		// Column order is not the subject of this test, so the columns are
		// printed in the order the CLI already uses (alphabetical).
		{"aggregate csv", "source=main | stats avg(latency) as avg by host, id", "csv",
			"host,avg,id\n" +
				"web-01,1.4671858486291203,1152921504606846976\n" +
				"web-02,2.999976229474902,9007199254740993\n"},
		{"aggregate tsv", "source=main | stats avg(latency) as avg by host, id", "tsv",
			"host\tavg\tid\n" +
				"web-01\t1.4671858486291203\t1152921504606846976\n" +
				"web-02\t2.999976229474902\t9007199254740993\n"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			stdout, _, err := runCmd(t, "--server", srv.URL, "--quiet", "query", "--format", c.fmt, c.query)
			if err != nil {
				t.Fatalf("query: %v", err)
			}
			if stdout != c.want {
				t.Errorf("stdout = %q, want %q", stdout, c.want)
			}
		})
	}
}
