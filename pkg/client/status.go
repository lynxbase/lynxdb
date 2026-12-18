package client

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
)

// Status returns the unified server status.
func (c *Client) Status(ctx context.Context) (*ServerStatus, error) {
	var s ServerStatus
	if _, err := c.doJSON(ctx, http.MethodGet, "/status", nil, &s); err != nil {
		return nil, err
	}

	return &s, nil
}

// Health returns the server health check result.
// The probe lives outside /api/v1 and does not require credentials.
func (c *Client) Health(ctx context.Context) (*HealthResult, error) {
	result := HealthResult{Reasons: []string{}}
	if _, err := c.probe(ctx, "/health", &result); err != nil {
		return nil, err
	}

	return &result, nil
}

// Ready returns the server's readiness, including the reasons from a 503.
func (c *Client) Ready(ctx context.Context) (*ReadyResult, error) {
	var result ReadyResult
	status, err := c.probe(ctx, "/ready", &result)
	if err != nil {
		return nil, err
	}
	if result.Ready != (status == http.StatusOK) {
		return nil, fmt.Errorf("readiness %t conflicts with HTTP %d", result.Ready, status)
	}

	return &result, nil
}

func (c *Client) probe(ctx context.Context, path string, result any) (int, error) {
	req, err := c.newRequest(ctx, http.MethodGet, c.baseURL+path, nil)
	if err != nil {
		return 0, err
	}
	resp, err := c.httpClient.Do(req)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK && !(path == "/ready" && resp.StatusCode == http.StatusServiceUnavailable) {
		return 0, c.parseAPIError(resp)
	}

	var env envelope
	if err := json.NewDecoder(resp.Body).Decode(&env); err != nil {
		return 0, err
	}

	return resp.StatusCode, json.Unmarshal(env.Data, result)
}

// Stats returns detailed server statistics.
func (c *Client) Stats(ctx context.Context) (*StatsResult, error) {
	var s StatsResult
	if _, err := c.doJSON(ctx, http.MethodGet, "/stats", nil, &s); err != nil {
		return nil, err
	}

	return &s, nil
}

// indexesResponse wraps the indexes list from the server.
type indexesResponse struct {
	Indexes []IndexInfo `json:"indexes"`
}

// Indexes returns all configured indexes.
func (c *Client) Indexes(ctx context.Context) ([]IndexInfo, error) {
	var resp indexesResponse
	if _, err := c.doJSON(ctx, http.MethodGet, "/indexes", nil, &resp); err != nil {
		return nil, err
	}

	return resp.Indexes, nil
}

// DeleteIndex permanently removes an index, its events and its settings.
func (c *Client) DeleteIndex(ctx context.Context, index string) (*DeleteIndexResult, error) {
	var result DeleteIndexResult
	if _, err := c.doJSON(ctx, http.MethodDelete, "/indexes/"+url.PathEscape(index), nil, &result); err != nil {
		return nil, err
	}

	return &result, nil
}
