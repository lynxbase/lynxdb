package client

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
)

const (
	ndjsonInitBufSize = 64 << 10 // 64 KiB initial scanner buffer
	ndjsonScanBufSize = 16 << 20 // 16 MiB max single NDJSON line
)

type streamQueryRequest struct {
	Restrict *Restriction `json:"restrict,omitempty"`
	Q        string       `json:"q,omitempty"`
	Lang     string       `json:"lang,omitempty"`
	From     string       `json:"from,omitempty"`
	Timeout  string       `json:"timeout,omitempty"`
	To       string       `json:"to,omitempty"`
}

// QueryStream executes a streaming query via POST /query/stream.
// Each NDJSON row is delivered to fn. Success requires terminal metadata;
// on error, any rows already delivered are a partial result.
func (c *Client) QueryStream(ctx context.Context, req QueryRequest, fn func(json.RawMessage) error) (*StreamMeta, error) {
	body, err := marshalReader(c, streamQueryRequest{
		Restrict: req.Restrict,
		Q:        req.Q,
		Lang:     req.Lang,
		From:     req.From,
		To:       req.To,
		Timeout:  req.Timeout,
	})
	if err != nil {
		return nil, err
	}
	resp, err := c.doRaw(ctx, http.MethodPost, "/query/stream", body, "application/json")
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	return readNDJSON(resp.Body, fn)
}

// Histogram returns event count histogram buckets.
func (c *Client) Histogram(ctx context.Context, from, to string, buckets int, index string) (*HistogramResult, error) {
	params := url.Values{}
	if from != "" {
		params.Set("from", from)
	}
	if to != "" {
		params.Set("to", to)
	}
	if buckets > 0 {
		params.Set("buckets", fmt.Sprintf("%d", buckets))
	}
	if index != "" {
		params.Set("index", index)
	}

	path := "/histogram"
	if len(params) > 0 {
		path += "?" + params.Encode()
	}

	var result HistogramResult
	meta, err := c.doJSON(ctx, http.MethodGet, path, nil, &result)
	if err != nil {
		return nil, err
	}

	result.Meta = meta

	return &result, nil
}

// readNDJSON reads newline-delimited JSON from r, calling fn for each line
// except the final __meta line. Returns the parsed StreamMeta.
func readNDJSON(r io.Reader, fn func(json.RawMessage) error) (*StreamMeta, error) {
	scanner := bufio.NewScanner(r)
	scanner.Buffer(make([]byte, 0, ndjsonInitBufSize), ndjsonScanBufSize)

	var (
		meta *StreamMeta
		rows int
	)

	for scanner.Scan() {
		line := scanner.Bytes()
		if len(line) == 0 {
			continue
		}

		if meta != nil {
			return meta, fmt.Errorf("lynxdb: unexpected data after terminal __meta")
		}

		// Fast-path: check for __meta prefix.
		if bytes.HasPrefix(line, []byte(`{"__meta":`)) {
			var wrapper struct {
				Meta *StreamMeta `json:"__meta"`
			}
			if err := json.Unmarshal(line, &wrapper); err != nil {
				return nil, fmt.Errorf("lynxdb: decode stream metadata: %w", err)
			}
			meta = wrapper.Meta
			if meta == nil {
				return nil, fmt.Errorf("lynxdb: missing stream metadata")
			}
			if meta.Error != nil {
				return meta, fmt.Errorf("lynxdb: stream error: %s: %s", meta.Error.Code, meta.Error.Message)
			}
			if meta.Total != rows {
				return meta, fmt.Errorf("lynxdb: stream row count mismatch: received %d, expected %d", rows, meta.Total)
			}

			continue
		}

		// Check for __error prefix.
		if bytes.HasPrefix(line, []byte(`{"__error":`)) {
			var wrapper struct {
				Error struct {
					Code    string `json:"code"`
					Message string `json:"message"`
				} `json:"__error"`
			}
			if err := json.Unmarshal(line, &wrapper); err != nil {
				return meta, fmt.Errorf("lynxdb: decode stream error: %w", err)
			}
			return meta, fmt.Errorf("lynxdb: stream error: %s: %s", wrapper.Error.Code, wrapper.Error.Message)
		}

		// Copy line bytes before callback (scanner reuses buffer).
		lineCopy := make(json.RawMessage, len(line))
		copy(lineCopy, line)

		if err := fn(lineCopy); err != nil {
			return meta, err
		}
		rows++
	}

	if err := scanner.Err(); err != nil {
		return meta, fmt.Errorf("lynxdb: read NDJSON stream: %w", err)
	}

	if meta == nil {
		return nil, fmt.Errorf("lynxdb: incomplete stream: missing terminal __meta: %w", io.ErrUnexpectedEOF)
	}
	return meta, nil
}

// marshalReader encodes v as JSON into a buffer from the pool and returns a reader.
// Returns an error if JSON encoding fails.
func marshalReader(c *Client, v interface{}) (io.Reader, error) {
	buf := c.getBuf()
	if err := json.NewEncoder(buf).Encode(v); err != nil {
		return nil, fmt.Errorf("marshalReader: %w", err)
	}

	return buf, nil
}
