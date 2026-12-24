package client

import (
	"context"
	"net/http"
	"net/url"

	"github.com/lynxbase/lynxdb/pkg/load"
)

// StartLoad submits an asynchronous server-side load job via POST /api/v1/load
// and returns the initial job snapshot (HTTP 202 Accepted).
func (c *Client) StartLoad(ctx context.Context, spec load.SourceSpec) (*load.JobSnapshot, error) {
	var snap load.JobSnapshot
	if _, err := c.doJSON(ctx, http.MethodPost, "/load", spec, &snap); err != nil {
		return nil, err
	}
	return &snap, nil
}

// GetLoad fetches the live status of load job id via GET /api/v1/load/{id}.
func (c *Client) GetLoad(ctx context.Context, id string) (*load.JobSnapshot, error) {
	var snap load.JobSnapshot
	if _, err := c.doJSON(ctx, http.MethodGet, "/load/"+url.PathEscape(id), nil, &snap); err != nil {
		return nil, err
	}
	return &snap, nil
}

// CancelLoad cancels load job id via DELETE /api/v1/load/{id}.
func (c *Client) CancelLoad(ctx context.Context, id string) (*load.JobSnapshot, error) {
	var snap load.JobSnapshot
	if _, err := c.doJSON(ctx, http.MethodDelete, "/load/"+url.PathEscape(id), nil, &snap); err != nil {
		return nil, err
	}
	return &snap, nil
}

// ListLoads lists active and recent server-side load jobs via GET /api/v1/loads.
func (c *Client) ListLoads(ctx context.Context, status string) ([]*load.JobSnapshot, error) {
	path := "/loads"
	if status != "" {
		path += "?status=" + url.QueryEscape(status)
	}
	var resp struct {
		Jobs []*load.JobSnapshot `json:"jobs"`
	}
	if _, err := c.doJSON(ctx, http.MethodGet, path, nil, &resp); err != nil {
		return nil, err
	}
	return resp.Jobs, nil
}
