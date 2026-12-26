package rest

import (
	"bytes"
	"compress/gzip"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/klauspost/compress/zstd"
)

func TestResponseCompression(t *testing.T) {
	for _, tc := range []struct {
		header     string
		size       int
		mime, want string
	}{
		{"gzip, zstd", 1024, "text/csv", "zstd"},
		{"gzip", 1024, "application/json", "gzip"},
		{"zstd;q=0, gzip", 1024, "text/csv", "gzip"},
		{"gzip;q=.8,zstd;q=.5", 1024, "text/csv", "gzip"},
		{"zstd;q=0, *", 1024, "text/csv", "gzip"},
		{"identity", 2048, "text/csv", ""},
		{"gzip, zstd", 1023, "text/csv", ""},
		{"gzip, zstd", 2048, "application/vnd.apache.parquet", ""},
		{"", 2048, "application/json", ""},
	} {
		t.Run(tc.header+tc.mime, func(t *testing.T) {
			rec := httptest.NewRecorder()
			req := httptest.NewRequest("GET", "/", nil)
			req.Header.Set("Accept-Encoding", tc.header)
			data := bytes.Repeat([]byte("x"), tc.size)
			compressMiddleware(func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Content-Type", tc.mime)
				w.WriteHeader(http.StatusAccepted)
				first := bytes.Clone(data[:256])
				_, _ = w.Write(first)
				clear(first)
				_, _ = w.Write(data[256:])
			})(rec, req)
			resp := rec.Result()
			defer resp.Body.Close()
			if resp.StatusCode != 202 || resp.Header.Get("Content-Encoding") != tc.want || resp.Header.Get("Vary") != "Accept-Encoding" {
				t.Fatalf("%d: %v", resp.StatusCode, resp.Header)
			}
			var src io.Reader = resp.Body
			switch tc.want {
			case "gzip":
				dec, err := gzip.NewReader(src)
				if err != nil {
					t.Fatal(err)
				}
				defer dec.Close()
				src = dec
			case "zstd":
				dec, err := zstd.NewReader(src)
				if err != nil {
					t.Fatal(err)
				}
				defer dec.Close()
				src = dec
			}
			got, err := io.ReadAll(src)
			if err != nil || !bytes.Equal(got, data) {
				t.Fatalf("round trip: %v, %d bytes", err, len(got))
			}
		})
	}
}

func TestCompressedFlush(t *testing.T) {
	for _, coding := range []string{"gzip", "zstd"} {
		t.Run(coding, func(t *testing.T) {
			rec := httptest.NewRecorder()
			req := httptest.NewRequest("GET", "/", nil)
			req.Header.Set("Accept-Encoding", coding)
			compressMiddleware(func(w http.ResponseWriter, _ *http.Request) {
				line := strings.Repeat("a", 2048) + "\n"
				_, _ = io.WriteString(w, line)
				if err := http.NewResponseController(w).Flush(); err != nil || !rec.Flushed {
					t.Fatalf("flush: %v", err)
				}
				var src io.Reader = bytes.NewReader(rec.Body.Bytes())
				if coding == "gzip" {
					dec, err := gzip.NewReader(src)
					if err != nil {
						t.Fatal(err)
					}
					defer dec.Close()
					src = dec
				} else {
					dec, err := zstd.NewReader(src)
					if err != nil {
						t.Fatal(err)
					}
					defer dec.Close()
					src = dec
				}
				got := make([]byte, len(line))
				if _, err := io.ReadFull(src, got); err != nil || string(got) != line {
					t.Fatalf("prefix not visible: %v", err)
				}
				_, _ = io.WriteString(w, "done\n")
			})(rec, req)
		})
	}
}

func TestQueryCompressionBypass(t *testing.T) {
	endpoint := exportServer(t)
	for _, tc := range []struct{ format, option, want string }{
		{"parquet", "", ""}, {"arrow", `,"arrow_compression":"zstd"`, ""}, {"arrow", "", "zstd"},
	} {
		body := `{"q":"source=main","format":"` + tc.format + `"` + tc.option + "}"
		req, _ := http.NewRequest("POST", endpoint+"/stream", strings.NewReader(body))
		req.Header.Set("Accept-Encoding", "zstd, gzip")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		_, err = io.Copy(io.Discard, resp.Body)
		resp.Body.Close()
		if err != nil || resp.StatusCode != 200 || resp.Header.Get("Content-Encoding") != tc.want {
			t.Errorf("%s: %v %v", body, resp.Header, err)
		}
	}
}
