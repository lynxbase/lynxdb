package client

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"time"

	"github.com/lynxbase/lynxdb/pkg/lake/indexer"
)

// LakeIndexRequest configures an asynchronous POST /api/v1/lake/index job.
type LakeIndexRequest struct {
	SourceURI      string   `json:"source_uri"`
	IndexPrefix    string   `json:"index_prefix,omitempty"`
	IndexDir       string   `json:"index_dir,omitempty"`
	Endpoint       string   `json:"endpoint,omitempty"`
	Region         string   `json:"region,omitempty"`
	IndexEndpoint  string   `json:"index_endpoint,omitempty"`
	IndexRegion    string   `json:"index_region,omitempty"`
	ForcePathStyle bool     `json:"force_path_style,omitempty"`
	Anonymous      bool     `json:"anonymous,omitempty"`
	Workers        int      `json:"workers,omitempty"`
	MaxMemory      string   `json:"max_memory,omitempty"`
	MaxOverhead    float64  `json:"max_overhead,omitempty"`
	VBlockRows     uint32   `json:"vblock_rows,omitempty"`
	Puffin         bool     `json:"puffin,omitempty"`
	DryRun         bool     `json:"dry_run,omitempty"`
	BinaryAsString bool     `json:"binary_as_string,omitempty"`
	TimeFields     []string `json:"time_fields,omitempty"`
}

// LakeIndexJobResponse is returned by POST /api/v1/lake/index (HTTP 202).
type LakeIndexJobResponse struct {
	Type        string    `json:"type"`
	JobID       string    `json:"job_id"`
	Status      string    `json:"status"`
	Query       string    `json:"query"`
	SourceURI   string    `json:"source_uri"`
	IndexPrefix string    `json:"index_prefix,omitempty"`
	IndexDir    string    `json:"index_dir,omitempty"`
	CreatedAt   time.Time `json:"created_at"`
}

// StartLakeIndex submits an asynchronous lake indexing job to POST /api/v1/lake/index.
func (c *Client) StartLakeIndex(ctx context.Context, req LakeIndexRequest) (*LakeIndexJobResponse, error) {
	var out LakeIndexJobResponse
	if _, err := c.doJSON(ctx, http.MethodPost, "/lake/index", req, &out); err != nil {
		return nil, err
	}

	return &out, nil
}

// PollLakeIndexJob polls GET /api/v1/query/jobs/{id} until the lake indexing
// job reaches a terminal state and returns its decoded indexer.Summary.
func (c *Client) PollLakeIndexJob(ctx context.Context, jobID string) (*indexer.Summary, error) {
	interval := 100 * time.Millisecond
	const maxInterval = time.Second

	for {
		job, err := c.GetJob(ctx, jobID)
		if err != nil {
			return nil, err
		}
		switch job.Status {
		case "done":
			if job.Results == nil {
				return &indexer.Summary{}, nil
			}
			var sum indexer.Summary
			if err := json.Unmarshal(*job.Results, &sum); err != nil {
				return nil, fmt.Errorf("lynxdb: decode lake index job summary: %w", err)
			}

			return &sum, nil
		case "error":
			msg := "lake index job failed"
			if job.Error != nil && job.Error.Message != "" {
				msg = job.Error.Message
			}

			return nil, fmt.Errorf("lynxdb: job %s failed: %s", jobID, msg)
		case "canceled":
			return nil, fmt.Errorf("lynxdb: job %s was canceled", jobID)
		}

		select {
		case <-ctx.Done():
			if errors.Is(ctx.Err(), context.DeadlineExceeded) {
				return nil, fmt.Errorf("lynxdb: job %s did not complete before deadline", jobID)
			}

			return nil, ctx.Err()
		case <-time.After(interval):
		}
		interval = min(interval*2, maxInterval)
	}
}
