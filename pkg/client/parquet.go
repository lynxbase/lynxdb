package client

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strconv"
)

// QueryParquet negotiates a native file and calls consume once to read it.
// Older servers ignoring Accept and asynchronous jobs return their ordinary
// result instead, without retrying a potentially expensive query.
func (c *Client) QueryParquet(ctx context.Context, req QueryRequest, stream bool, consume func(io.Reader) error) (*QueryResult, error) {
	path := "/query"
	req.Format = ""
	if stream {
		path += "/stream"
		req.Limit, req.Offset, req.Wait = 0, 0, nil
		req.ExactTotal = false
	}
	buf := c.getBuf()
	defer c.putBuf(buf)
	if err := json.NewEncoder(buf).Encode(req); err != nil {
		return nil, err
	}
	r, err := c.newRequest(ctx, http.MethodPost, c.url(path), buf)
	if err != nil {
		return nil, err
	}
	const mime = "application/vnd.apache.parquet"
	r.Header.Set("Accept", mime)
	r.Header.Set("Content-Type", "application/json")
	resp, err := c.httpClient.Do(r)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 400 {
		return nil, c.parseAPIError(resp)
	}
	if resp.Header.Get("Content-Type") == mime {
		if err := consume(resp.Body); err != nil {
			return nil, err
		}
		if code := resp.Trailer.Get("X-LynxDB-Error"); code != "" {
			return nil, fmt.Errorf("lynxdb: parquet export failed: %s", code)
		}
		count := resp.Header.Get("X-LynxDB-Rows")
		if count == "" {
			count = resp.Trailer.Get("X-LynxDB-Rows")
		}
		n, err := strconv.Atoi(count)
		if err != nil {
			return nil, fmt.Errorf("lynxdb: missing or invalid parquet row count: %w", err)
		}
		return &QueryResult{Type: ResultTypeParquet, Meta: Meta{Rows: n, QueryID: resp.Header.Get("X-Query-ID")}}, nil
	}
	if stream {
		events := &EventsResult{}
		meta, err := readNDJSON(resp.Body, func(raw json.RawMessage) error {
			var row map[string]any
			if err := c.decodeResult(raw, &row); err != nil {
				return err
			}
			events.Events = append(events.Events, row)
			return nil
		})
		if err != nil {
			return nil, err
		}
		result := &QueryResult{Type: ResultTypeEvents, Events: events}
		if meta != nil {
			result.Meta = Meta{Rows: meta.Total, TookMS: float64(meta.TookMS), Warnings: meta.Warnings, IO: meta.IO}
		}
		return result, nil
	}
	var env envelope
	if err := json.NewDecoder(resp.Body).Decode(&env); err != nil {
		return nil, err
	}
	return c.parseQueryResult(resp.StatusCode, env.Data, env.Meta)
}
