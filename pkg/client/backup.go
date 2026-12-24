package client

import (
	"context"
	"net/http"
	"net/url"

	"github.com/lynxbase/lynxdb/pkg/colstore/backup"
)

// BackupRequest configures POST /api/v1/backups.
type BackupRequest struct {
	Target         string   `json:"target"`
	Indexes        []string `json:"indexes,omitempty"`
	BackupID       string   `json:"backup_id,omitempty"`
	SyncBeforePin  *bool    `json:"sync_before_pin,omitempty"`
	Concurrency    int      `json:"concurrency,omitempty"`
	BandwidthLimit string   `json:"bandwidth_limit,omitempty"`
	IncludeConfig  bool     `json:"include_config,omitempty"`
	Async          bool     `json:"async,omitempty"`
	Endpoint       string   `json:"endpoint,omitempty"`
	Region         string   `json:"region,omitempty"`
	ForcePathStyle bool     `json:"force_path_style,omitempty"`
}

// RestoreRequest configures POST /api/v1/restore.
type RestoreRequest struct {
	Source         string            `json:"source"`
	BackupID       string            `json:"backup_id,omitempty"`
	Indexes        []string          `json:"indexes,omitempty"`
	Rename         map[string]string `json:"rename,omitempty"`
	As             string            `json:"as,omitempty"`
	Concurrency    int               `json:"concurrency,omitempty"`
	BandwidthLimit string            `json:"bandwidth_limit,omitempty"`
	Async          bool              `json:"async,omitempty"`
	Endpoint       string            `json:"endpoint,omitempty"`
	Region         string            `json:"region,omitempty"`
	ForcePathStyle bool              `json:"force_path_style,omitempty"`
}

// StorageJobInfo describes an async backup or restore job.
type StorageJobInfo struct {
	JobID       string                  `json:"job_id"`
	Kind        string                  `json:"kind"`
	Status      string                  `json:"status"`
	CreatedAt   string                  `json:"created_at"`
	CompletedAt string                  `json:"completed_at,omitempty"`
	Progress    backup.ProgressSnapshot `json:"progress"`
	Backup      *backup.Summary         `json:"backup,omitempty"`
	Restore     *backup.RestoreSummary  `json:"restore,omitempty"`
	Error       *APIError               `json:"error,omitempty"`
}

// ListBackupsResponse is returned by GET /api/v1/backups.
type ListBackupsResponse struct {
	Backups []backup.Manifest `json:"backups,omitempty"`
	Jobs    []StorageJobInfo  `json:"jobs,omitempty"`
}

// CreateBackup runs a synchronous online backup via POST /api/v1/backups.
func (c *Client) CreateBackup(ctx context.Context, req BackupRequest) (*backup.Summary, error) {
	req.Async = false
	var sum backup.Summary
	if _, err := c.doJSON(ctx, http.MethodPost, "/backups", req, &sum); err != nil {
		return nil, err
	}
	return &sum, nil
}

// StartBackupJob starts an asynchronous online backup via POST /api/v1/backups.
func (c *Client) StartBackupJob(ctx context.Context, req BackupRequest) (*StorageJobInfo, error) {
	req.Async = true
	var info StorageJobInfo
	if _, err := c.doJSON(ctx, http.MethodPost, "/backups", req, &info); err != nil {
		return nil, err
	}
	return &info, nil
}

// ListBackups lists backups at target (when non-empty) and active/recent backup jobs.
func (c *Client) ListBackups(ctx context.Context, target, endpoint, region string, forcePathStyle bool) (*ListBackupsResponse, error) {
	q := url.Values{}
	if target != "" {
		q.Set("target", target)
	}
	if endpoint != "" {
		q.Set("endpoint", endpoint)
	}
	if region != "" {
		q.Set("region", region)
	}
	if forcePathStyle {
		q.Set("force_path_style", "true")
	}
	path := "/backups"
	if len(q) > 0 {
		path += "?" + q.Encode()
	}
	var resp ListBackupsResponse
	if _, err := c.doJSON(ctx, http.MethodGet, path, nil, &resp); err != nil {
		return nil, err
	}
	return &resp, nil
}

// GetBackupJob fetches status for an async backup or restore job.
func (c *Client) GetBackupJob(ctx context.Context, jobID string) (*StorageJobInfo, error) {
	var info StorageJobInfo
	if _, err := c.doJSON(ctx, http.MethodGet, "/backups/jobs/"+url.PathEscape(jobID), nil, &info); err != nil {
		return nil, err
	}
	return &info, nil
}

// Restore runs a synchronous live restore via POST /api/v1/restore.
func (c *Client) Restore(ctx context.Context, req RestoreRequest) (*backup.RestoreSummary, error) {
	req.Async = false
	var sum backup.RestoreSummary
	if _, err := c.doJSON(ctx, http.MethodPost, "/restore", req, &sum); err != nil {
		return nil, err
	}
	return &sum, nil
}

// StartRestoreJob starts an asynchronous live restore via POST /api/v1/restore.
func (c *Client) StartRestoreJob(ctx context.Context, req RestoreRequest) (*StorageJobInfo, error) {
	req.Async = true
	var info StorageJobInfo
	if _, err := c.doJSON(ctx, http.MethodPost, "/restore", req, &info); err != nil {
		return nil, err
	}
	return &info, nil
}
