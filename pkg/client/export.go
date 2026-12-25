package client

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"time"
)

// ExportRequest submits an async streaming export job via POST /api/v1/export.
type ExportRequest struct {
	Query                string   `json:"query"`
	Lang                 string   `json:"lang,omitempty"`
	From                 string   `json:"from,omitempty"`
	To                   string   `json:"to,omitempty"`
	Destination          string   `json:"destination"`
	Format               string   `json:"format,omitempty"`
	Compression          string   `json:"compression,omitempty"`
	PartitionBy          []string `json:"partition_by,omitempty"`
	MaxFileSize          string   `json:"max_file_size,omitempty"`
	RowGroupRows         int64    `json:"row_group_rows,omitempty"`
	BloomColumns         []string `json:"bloom_columns,omitempty"`
	MaxOpenWriters       int      `json:"max_open_writers,omitempty"`
	WriteSuccessManifest *bool    `json:"write_success_manifest,omitempty"`
}

// ExportPart describes a committed shard in an export job snapshot.
type ExportPart struct {
	Path  string `json:"path"`
	Bytes int64  `json:"bytes"`
	Rows  int64  `json:"rows,omitempty"`
	ETag  string `json:"etag,omitempty"`
}

// ExportJob describes the state and result of a server-side export job.
type ExportJob struct {
	JobID        string       `json:"job_id"`
	Status       string       `json:"status"`
	Destination  string       `json:"destination"`
	Format       string       `json:"format"`
	Compression  string       `json:"compression"`
	Rows         int64        `json:"rows"`
	Bytes        int64        `json:"bytes"`
	Files        int          `json:"files"`
	Parts        []ExportPart `json:"parts,omitempty"`
	ManifestPath string       `json:"manifest_path,omitempty"`
	StringFields []string     `json:"string_fields,omitempty"`
	Warnings     []string     `json:"warnings,omitempty"`
	Error        string       `json:"error,omitempty"`
}

// CreateExport starts a server-side streaming export job (POST /api/v1/export).
func (c *Client) CreateExport(ctx context.Context, req ExportRequest) (*ExportJob, error) {
	_, data, _, err := c.doJSONWithStatus(ctx, http.MethodPost, "/export", req)
	if err != nil {
		return nil, err
	}
	var job ExportJob
	if err := json.Unmarshal(data, &job); err != nil {
		return nil, fmt.Errorf("lynxdb: decode export job: %w", err)
	}
	return &job, nil
}

// GetExport fetches the status of an export job (GET /api/v1/export/{id}).
func (c *Client) GetExport(ctx context.Context, jobID string) (*ExportJob, error) {
	_, data, _, err := c.doJSONWithStatus(ctx, http.MethodGet, "/export/"+urlEncode(jobID), nil)
	if err != nil {
		return nil, err
	}
	var job ExportJob
	if err := json.Unmarshal(data, &job); err != nil {
		return nil, fmt.Errorf("lynxdb: decode export job: %w", err)
	}
	return &job, nil
}

// CancelExport cancels an active export job (DELETE /api/v1/export/{id}).
func (c *Client) CancelExport(ctx context.Context, jobID string) (*ExportJob, error) {
	_, data, _, err := c.doJSONWithStatus(ctx, http.MethodDelete, "/export/"+urlEncode(jobID), nil)
	if err != nil {
		return nil, err
	}
	var job ExportJob
	if err := json.Unmarshal(data, &job); err != nil {
		return nil, fmt.Errorf("lynxdb: decode export job: %w", err)
	}
	return &job, nil
}

// PollExport polls GET /api/v1/export/{id} until the export job finishes or ctx ends.
func (c *Client) PollExport(ctx context.Context, jobID string) (*ExportJob, error) {
	delay := 50 * time.Millisecond
	for {
		job, err := c.GetExport(ctx, jobID)
		if err != nil {
			return nil, err
		}
		switch job.Status {
		case "done", "error", "canceled":
			return job, nil
		}
		timer := time.NewTimer(delay)
		select {
		case <-timer.C:
		case <-ctx.Done():
			timer.Stop()
			return nil, ctx.Err()
		}
		if delay < 500*time.Millisecond {
			delay *= 2
		}
	}
}
