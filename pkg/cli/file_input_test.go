package cli

import (
	"errors"
	"io"
	"strings"
	"testing"
	"testing/iotest"
)

func TestFileLineLimit(t *testing.T) {
	full := strings.Repeat("x", maxIngestLine)
	huge := strings.Repeat("z", 3*(maxIngestLine+2))
	for _, ending := range []string{"\n", "\r\n", ""} {
		input := full + "\r\n" + full + "x\n" + huge + "\nlast\n" + full + ending
		sc := scanFile(strings.NewReader(input), "events.log")
		for i, want := range []string{full, "", "", "last", full} {
			if !sc.Scan() || sc.Text() != want || sc.skipped != (want == "") {
				t.Fatalf("line %d, ending %q: got %d bytes, skipped %v, error %v", i+1, ending, len(sc.Bytes()), sc.skipped, sc.Err())
			}
		}
		if sc.Scan() || sc.Err() != nil {
			t.Fatalf("end of input: %v", sc.Err())
		}
	}
	sc := scanFile(io.MultiReader(strings.NewReader(huge), iotest.ErrReader(io.ErrUnexpectedEOF)), "events.log")
	for sc.Scan() {
	}
	if !errors.Is(sc.Err(), io.ErrUnexpectedEOF) {
		t.Fatalf("read error lost: %v", sc.Err())
	}
}

func TestIngestSkipLongBulkDocument(t *testing.T) {
	url := newTestServer(t)
	const action = "{\"index\":{}}\n"
	const doc = `{"id":2,"msg":""}`
	full := strings.Replace(doc, `""`, `"`+strings.Repeat("x", maxIngestLine-len(doc))+`"`, 1)
	path := writeTemp(t, "bulk.json", action+strings.Repeat("x", maxIngestLine+1)+"\n"+action+full+"\n")
	_, stderr, err := runCmd(t, "--server", url, "ingest", path, "--batch-size", "1")
	if err != nil || !strings.Contains(stderr, "line 2") {
		t.Fatalf("ingest: %v, %s", err, stderr)
	}
	out, _, err := runCmd(t, "--server", url, "query", "--format", "json", "source=main | fields id")
	if err != nil || strings.TrimSpace(out) != `{"id":2}` {
		t.Fatalf("query: %v, %s", err, out)
	}
}

func TestJSONRecords(t *testing.T) {
	for input, want := range map[string]string{
		"[]": "",
		" [\n42, null, [1,2], {\"id\":9007199254740993}\n]": "{\"value\":42}\n{\"value\":null}\n{\"value\":[1,2]}\n{\"id\":9007199254740993}\n",
		"{\n\"x\":\"a\\nb\"\n}\n{\"y\": 3}":                 "{\"x\":\"a\\nb\"}\n{\"y\":3}\n",
	} {
		var out strings.Builder
		in := fileInput{format: ingestFormatJSON}
		err := in.readBatches(strings.NewReader(input), "", 1, func(b []byte, n int) error {
			out.Write(b)
			return nil
		})
		if err != nil || out.String() != want {
			t.Errorf("%q: got %q, %v, want %q", input, out.String(), err, want)
		}
	}
}

func TestMalformedJSON(t *testing.T) {
	for _, input := range []string{"[{}", "[{},]", "[{}] true", "{\n\"a\": 1"} {
		path := writeTemp(t, "events.json", input)
		if _, _, err := runCmd(t, "query", "--file", path, "stats count()"); err == nil || !strings.Contains(err.Error(), "JSON") {
			t.Errorf("input %q: got %v, want JSON error", input, err)
		}
	}
}

func TestCSVRejectsDuplicateHeadersAndRaggedRows(t *testing.T) {
	for name, content := range map[string]string{
		"dupe.csv":  "id,k,k\n1,red,blue\n",
		"wide.csv":  "id,s\na,1,extra\n",
		"short.csv": "id,s\nb\n",
	} {
		path := writeTemp(t, name, content)
		if _, _, err := runCmd(t, "query", "--file", path, "stats count()"); err == nil {
			t.Errorf("%s: expected error for malformed CSV, got nil", name)
		}
	}
}

func TestQueryInputFormat(t *testing.T) {
	path := writeTemp(t, "events.txt", "name\tage\nJane\t25\nJohn\t30\n")
	out, _, err := runCmd(t, "query", "--file", path, "--input-format", "tsv", "--format", "json", "stats avg(age) as average")
	if err != nil || strings.TrimSpace(out) != `{"average":27.5}` {
		t.Fatalf("query: %v, %s", err, out)
	}
	for _, args := range [][]string{
		{"--input-format", "csv"},
		{"--file", path, "--input-format", "xml"},
		{"--file", path, "--input-format", "tsv", "--raw"},
	} {
		_, _, err := runCmd(t, append([]string{"query", "stats count()"}, args...)...)
		var usage usageError
		if !errors.As(err, &usage) {
			t.Errorf("%v: got %v, want usage error", args, err)
		}
	}
}

func TestJSONArrayLimitAppliesPerElement(t *testing.T) {
	small := `{"s":"` + strings.Repeat("x", maxIngestLine/2) + `"}`
	large := `{"s":"` + strings.Repeat("x", maxIngestLine) + `"}`
	body := "[" + small + "," + small + "," + large + ",{}]"
	in := fileInput{format: ingestFormatJSON}
	var count int
	err := in.readBatches(strings.NewReader(body), "events.json", 10, func(b []byte, n int) error {
		count += n
		return nil
	})
	if err != nil || count != 3 {
		t.Fatalf("got %d elements, want 3, error %v", count, err)
	}
}
