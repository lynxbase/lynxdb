package main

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
