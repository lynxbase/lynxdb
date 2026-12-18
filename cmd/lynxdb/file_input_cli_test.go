package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestQueryAndIngestMixedFiles(t *testing.T) {
	dir := t.TempDir()
	for name, body := range map[string]string{
		"people.csv": "\xef\xbb\xbf\"name\",\"age\"\n\"Ali, Jr.\",25\nBea,30\n",
		"people.tsv": "name\tage\nCal\t33\n",
		"array.json": `[{"name":"Dan","age":17},{"name":"Eve","age":19}]`,
		"events.log": `{
  "name": "Flo",
  "age": 20
}
{
  "name": "Gus",
  "age": 21
}`,
	} {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
	}

	checkFileQuery(t, filepath.Join(dir, "*"), "fields name, age | sort name", `{"age":25,"name":"Ali, Jr."}
{"age":30,"name":"Bea"}
{"age":33,"name":"Cal"}
{"age":17,"name":"Dan"}
{"age":19,"name":"Eve"}
{"age":20,"name":"Flo"}
{"age":21,"name":"Gus"}`, "")
}

func TestQueryAndIngestSyslogWithoutPriority(t *testing.T) {
	path := writeTemp(t, "auth.log", "Dec 10 06:55:46 LabSZ sshd[24200]: Invalid user webmaster\n")
	checkFileQuery(t, path, "fields host, app_name, level, procid",
		`{"app_name":"sshd","host":"LabSZ","level":"notice","procid":"24200"}`, "")
}

func TestQueryAndIngestSkipLongLines(t *testing.T) {
	long := strings.Repeat("x", (1<<20)+1)
	for name, body := range map[string]string{
		"events.csv":    "id,msg\n1,ok\n9,\"" + long + "\ncontinued\"\n2,ok",
		"array.json":    "[\n{\"id\":1},\n{\"id\":9,\"msg\":\"" + long + "\"},\n{\"id\":2}]",
		"events.log":    "\nid=1\n" + long + "\nid=2",
		"events.ndjson": "\n{\"id\":1}\n{\"id\":9,\"msg\":\"" + long + "\"}\n{\"id\":2}",
	} {
		t.Run(name, func(t *testing.T) {
			path := writeTemp(t, name, body)
			checkFileQuery(t, path, "fields id | sort id", "{\"id\":1}\n{\"id\":2}", "line 3")
		})
	}
}

// checkFileQuery runs the same query locally and after a server ingest.
func checkFileQuery(t *testing.T, path, pipeline, want, warning string) {
	t.Helper()
	query := "source=main | " + pipeline
	local, localStderr, err := runCmd(t, "query", "--file", path, "--format", "json", query)
	if err != nil {
		t.Errorf("query --file: %v\n%s", err, localStderr)
	} else if got := strings.TrimSpace(local); got != want {
		t.Errorf("query --file: got %s\nwant %s", got, want)
	}

	url := newTestServer(t)
	_, ingestStderr, err := runCmd(t, "--server", url, "ingest", path, "--batch-size", "1")
	if err != nil {
		t.Fatalf("ingest: %v\n%s", err, ingestStderr)
	}
	if warning != "" {
		for cmd, stderr := range map[string]string{"query --file": localStderr, "ingest": ingestStderr} {
			if !strings.Contains(stderr, path) || !strings.Contains(stderr, warning) {
				t.Errorf("%s: expected warning naming %s and %s, got %q", cmd, path, warning, stderr)
			}
		}
	}
	remote, stderr, err := runCmd(t, "--server", url, "query", "--format", "json", query)
	if err != nil {
		t.Fatalf("server query: %v\n%s", err, stderr)
	}
	if got := strings.TrimSpace(remote); got != want {
		t.Errorf("after ingest: got %s\nwant %s", got, want)
	}
}
