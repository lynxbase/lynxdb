package cli

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/lynxbase/lynxdb/pkg/client"
)

// runCmdError runs args as the binary does and returns what it wrote, its
// error included, and its exit code.
func runCmdError(t *testing.T, args ...string) (stdout, stderr string, code int) {
	t.Helper()
	resetAllFlags(t)
	t.Setenv("LYNXDB_CONFIG", "")
	t.Setenv("LYNXDB_SERVER", "")
	t.Setenv("LYNXDB_TOKEN", "")
	osArgs := os.Args
	t.Cleanup(func() { os.Args = osArgs })
	os.Args = append([]string{"lynxdb"}, args...)

	stdout, stderr, err := captureOutput(t, func() error {
		cmd := NewRootCmd()
		if err := cmd.Execute(); err != nil {
			code = HandleError(cmd, err)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return stdout, stderr, code
}

// decodeJSONError fails the test unless stderr is one line that holds one
// error object.
func decodeJSONError(t *testing.T, stderr string) jsonError {
	t.Helper()
	line, rest, ok := strings.Cut(stderr, "\n")
	if !ok || rest != "" {
		t.Fatalf("stderr is not one line: %q", stderr)
	}
	var got struct {
		Error jsonError `json:"error"`
	}
	dec := json.NewDecoder(strings.NewReader(line))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&got); err != nil {
		t.Fatalf("decode stderr %q: %v", line, err)
	}
	return got.Error
}

func TestJSONError(t *testing.T) {
	file := filepath.Join(t.TempDir(), "events.ndjson")
	if err := os.WriteFile(file, []byte(`{"n":1}`+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	badConfig := filepath.Join(t.TempDir(), "config.yaml")
	if err := os.WriteFile(badConfig, []byte("listen: 1\n  x: [\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	server := newTestServer(t)
	denied := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusUnauthorized)
		_, _ = w.Write([]byte(`{"error":{"code":"AUTH_REQUIRED","message":"API key required","suggestion":"Run 'lynxdb login'"}}`))
	}))
	t.Cleanup(denied.Close)
	proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, "<h1>bad gateway</h1>", http.StatusBadGateway)
	}))
	t.Cleanup(proxy.Close)
	slow := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		// The server sees the client leave once the body is read.
		_, _ = io.Copy(io.Discard, r.Body)
		select {
		case <-r.Context().Done():
		case <-time.After(10 * time.Second):
		}
	}))
	t.Cleanup(slow.Close)
	closed := httptest.NewServer(http.NotFoundHandler())
	closed.Close()

	at := func(line, column int) *client.ErrorPosition {
		return &client.ErrorPosition{Line: line, Column: column}
	}
	unknownCommand := jsonError{
		Code:     "SYNTAX_ERROR",
		Message:  `syntax error at line 1, column 15: unknown command "wher"`,
		Position: at(1, 15),
	}
	missingExpression := jsonError{
		Code:     "SYNTAX_ERROR",
		Message:  "syntax error at line 2, column 12: expected an expression",
		Position: at(2, 12),
		Expected: []string{"expression"},
	}
	unknownField := jsonError{
		Code:       "SEMANTIC_ERROR",
		Message:    "semantic error at line 1, column 42: field zz not found (available fields: n)",
		Position:   at(1, 42),
		Suggestion: "available fields: n",
	}
	sqlSyntax := jsonError{
		Code:       "SYNTAX_ERROR",
		Message:    `syntax error at line 1, column 10: unexpected "form" (did you mean FROM?)`,
		Position:   at(1, 10),
		Expected:   []string{"end of query"},
		Suggestion: "did you mean FROM?",
	}

	// A message that ends in "..." stands for any message with that prefix.
	cases := []struct {
		name string
		args []string
		code int
		want jsonError
	}{
		{"server syntax error", []string{"--server", server, "query", "--format", "json", "source=main | wher a=1"}, exitQueryParse, unknownCommand},
		{"local syntax error", []string{"query", "--format", "json", "--file", file, "source=main | wher a=1"}, exitQueryParse, unknownCommand},
		{"server expected tokens", []string{"--server", server, "query", "--format", "ndjson", "source=main\n| where a >"}, exitQueryParse, missingExpression},
		{"local expected tokens", []string{"query", "--format", "ndjson", "--file", file, "source=main\n| where a >"}, exitQueryParse, missingExpression},
		{"server suggestion", []string{"--server", server, "query", "--format", "json", "source=main | stats count() as n | where zz=1"}, exitQueryParse, unknownField},
		{"local suggestion", []string{"query", "--format", "json", "--file", file, "source=main | stats count() as n | where zz=1"}, exitQueryParse, unknownField},
		{"server sql", []string{"--server", server, "sql", "--format", "json", "select * form main"}, exitQueryParse, sqlSyntax},
		{"local sql", []string{"sql", "--format", "json", "--file", file, "select * form main"}, exitQueryParse, sqlSyntax},
		{"other server error", []string{"--server", server, "jobs", "--format", "json", "nope"}, exitGeneral, jsonError{Code: "NOT_FOUND", Message: "job not found"}},
		{"authentication", []string{"--server", denied.URL, "indexes", "--format", "json"}, exitAuth,
			jsonError{Code: "AUTH_REQUIRED", Message: "API key required", Suggestion: "Run 'lynxdb login'"}},
		{"reply without a code", []string{"--server", proxy.URL, "status", "--format", "json"}, exitGeneral, jsonError{Code: "HTTP_502", Message: "<h1>bad gateway</h1>\n"}},
		{"connection", []string{"--server", closed.URL, "status", "--format", "json"}, exitConnection, jsonError{Code: "CONNECTION", Message: "lynxdb: GET /stats: ..."}},
		{"timeout", []string{"--server", slow.URL, "query", "--format", "json", "--timeout", "50ms", "source=main"}, exitQueryTimeout,
			jsonError{Code: "QUERY_TIMEOUT", Message: "query timed out after 50ms..."}},
		{"usage", []string{"query", "--format", "json", "--since", "bogus", "source=main"}, exitUsage, jsonError{Code: "USAGE", Message: `invalid --since "bogus"...`}},
		{"missing flag", []string{"auth", "create", "--format", "json"}, exitUsage, jsonError{Code: "USAGE", Message: `required flag(s) "name" not set`}},
		{"missing argument", []string{"explain", "--format", "JSON"}, exitGeneral, jsonError{Code: "ERROR", Message: "requires at least 1 arg(s), only received 0"}},
		{"no files", []string{"query", "--format", "json", "--file", file + ".missing", "head 1"}, exitGeneral, jsonError{Code: "ERROR", Message: "no files matching: ..."}},
		{"config file", []string{"config", "validate", "--format", "json", "--config", badConfig}, exitGeneral, jsonError{Code: "ERROR", Message: "parse config ..."}},
		{"bad flag after --format", []string{"query", "--format", "json", "--bogus", "head 1"}, exitGeneral, jsonError{Code: "ERROR", Message: "unknown flag: --bogus"}},
		{"bad flag before --format", []string{"query", "--bogus", "--format=json", "head 1"}, exitGeneral, jsonError{Code: "ERROR", Message: "unknown flag: --bogus"}},
		{"bad flag before -F", []string{"status", "--bogus", "-Fndjson"}, exitGeneral, jsonError{Code: "ERROR", Message: "unknown flag: --bogus"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			stdout, stderr, code := runCmdError(t, tc.args...)
			if code != tc.code {
				t.Errorf("exit code = %d, want %d", code, tc.code)
			}
			if stdout != "" {
				t.Errorf("stdout = %q, want none", stdout)
			}
			got := decodeJSONError(t, stderr)
			if prefix, ok := strings.CutSuffix(tc.want.Message, "..."); ok && strings.HasPrefix(got.Message, prefix) {
				tc.want.Message = got.Message
			}
			if !reflect.DeepEqual(got, tc.want) {
				t.Errorf("error = %+v, want %+v", got, tc.want)
			}
		})
	}
}

// Without a JSON output format, and for commands whose --format names the
// input, an error stays text; --quiet drops it.
func TestJSONErrorNotAskedFor(t *testing.T) {
	const query = "source=main | wher a=1"
	server := newTestServer(t)
	for _, args := range [][]string{
		{"--server", server, "query", query},
		{"--server", server, "query", "--format", "csv", query},
		{"--server", server, "query", "--format", "yaml", query},
		{"query", "--bogus", "--format", "table", query},
		{"ingest", "--format", "json", filepath.Join(t.TempDir(), "missing.json")},
		{"ingest", "--bogus", "--format", "json"},
	} {
		_, stderr, code := runCmdError(t, args...)
		if code == 0 || stderr == "" || strings.Contains(stderr, `{"error"`) {
			t.Errorf("%v: exit code %d, stderr %q; want an error as text", args, code, stderr)
		}
	}
	_, stderr, code := runCmdError(t, "--server", server, "query", "--quiet", "--format", "json", query)
	if code != exitQueryParse || stderr != "" {
		t.Errorf("--quiet: exit code %d, stderr %q; want %d and nothing", code, stderr, exitQueryParse)
	}
}
