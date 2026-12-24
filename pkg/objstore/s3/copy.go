package s3

import (
	"context"
	"fmt"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/lynxbase/lynxdb/pkg/objstore"
)

const (
	// singleCopyMaxBytes uses single-request CopyObject up to 512 MiB and
	// switches to parallel multipart UploadPartCopy above that (well below
	// S3's 5 GiB single-copy limit while saturating S3 server-side copy bandwidth).
	singleCopyMaxBytes = 512 << 20
	// copyPartBytes is the per-part byte span for multipart UploadPartCopy.
	copyPartBytes = 64 << 20
)

var (
	_ objstore.ObjectCopier = (*Client)(nil)
	_ objstore.BucketInfo   = (*Client)(nil)
)

// BucketName returns the configured bucket name.
func (c *Client) BucketName() string { return c.bucket }

// FullKey resolves key against the client's configured prefix.
func (c *Client) FullKey(key string) string { return c.objectFullKey(key) }

// EndpointURL returns the normalized endpoint identifier for same-provider checks.
func (c *Client) EndpointURL() string {
	if c.isCustomEndpoint {
		return c.scheme + "://" + c.endpointHost + ":" + c.endpointPort + c.basePathPrefix
	}
	return "aws-s3"
}

// RegionName returns the active signing region.
func (c *Client) RegionName() string { return c.Region() }

func encodeCopySource(bucket, fullKey string) string {
	var b strings.Builder
	b.Grow(len(bucket) + len(fullKey) + 8)
	b.WriteByte('/')
	b.WriteString(url.PathEscape(bucket))
	for _, seg := range strings.Split(strings.TrimLeft(fullKey, "/"), "/") {
		b.WriteByte('/')
		b.WriteString(url.PathEscape(seg))
	}
	return b.String()
}

// CopyObject performs a zero-egress server-side S3 CopyObject (or parallel
// multipart UploadPartCopy for objects exceeding 512 MiB) from srcBucket/srcFullKey
// to dstKey under this client's bucket and prefix.
func (c *Client) CopyObject(
	ctx context.Context,
	srcBucket, srcFullKey, dstKey string,
	opts objstore.CopyOptions,
) (objstore.ObjectMeta, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return objstore.ObjectMeta{}, err
	}
	if c.closed.Load() {
		return objstore.ObjectMeta{}, objstore.ErrClosed
	}
	if srcBucket == "" {
		srcBucket = c.bucket
	}
	dstFullKey := c.objectFullKey(dstKey)
	copySource := encodeCopySource(srcBucket, srcFullKey)

	if opts.SourceSize > singleCopyMaxBytes {
		return c.copyMultipart(ctx, dstKey, dstFullKey, copySource, opts)
	}
	return c.copySingle(ctx, dstKey, dstFullKey, copySource, opts)
}

func (c *Client) copySingle(
	ctx context.Context,
	userKey, dstFullKey, copySource string,
	opts objstore.CopyOptions,
) (objstore.ObjectMeta, error) {
	waitStart := c.now()
	c.metrics.BeginOp(objstore.StoreOpPut)
	defer c.endOp(objstore.StoreOpPut, objstore.SizeClassForBytes(opts.SourceSize), waitStart)

	hdrs := make(http.Header, 4)
	hdrs.Set("X-Amz-Copy-Source", copySource)
	if opts.SourceETag != "" {
		hdrs.Set("X-Amz-Copy-Source-If-Match", objstore.FormatETagHeader(opts.SourceETag))
	}
	if opts.ContentType != "" {
		hdrs.Set("Content-Type", opts.ContentType)
		hdrs.Set("X-Amz-Metadata-Directive", "REPLACE")
	}

	respBody, respHdr, err := c.doBufferedRequest(ctx, http.MethodPut, dstFullKey, "", hdrs, nil, c.emptyPayloadHash())
	if err != nil {
		return objstore.ObjectMeta{}, fmt.Errorf("s3 copy %s: %w", userKey, err)
	}
	etag, err := parseCompleteMultipartXML(respBody, respHdr.Get("X-Amz-Request-Id"))
	if err != nil {
		return objstore.ObjectMeta{}, fmt.Errorf("s3 copy %s: %w", userKey, err)
	}
	lastMod := parseS3Time(respHdr.Get("Last-Modified"))
	if lastMod.IsZero() {
		lastMod = c.now().UTC()
	}
	return objstore.ObjectMeta{
		Key:          userKey,
		Size:         opts.SourceSize,
		ETag:         etag,
		LastModified: lastMod,
	}, nil
}

func (c *Client) copyMultipart(
	ctx context.Context,
	userKey, dstFullKey, copySource string,
	opts objstore.CopyOptions,
) (objstore.ObjectMeta, error) {
	waitStart := c.now()
	c.metrics.BeginOp(objstore.StoreOpMultipartPut)
	defer c.endOp(objstore.StoreOpMultipartPut, objstore.SizeClassForBytes(opts.SourceSize), waitStart)

	uploadID, _, err := c.createMultipartUpload(ctx, dstFullKey, opts.ContentType)
	if err != nil {
		return objstore.ObjectMeta{}, fmt.Errorf("s3 multipart copy create %s: %w", userKey, err)
	}
	completed := false
	defer func() {
		if !completed {
			abortCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
			_ = c.abortMultipartUpload(abortCtx, dstFullKey, uploadID)
			cancel()
		}
	}()

	partSize := int64(copyPartBytes)
	// Ensure part count stays within S3's 10,000 part limit even for multi-TB objects.
	if minPart := (opts.SourceSize + maxMultipartParts - 1) / maxMultipartParts; minPart > partSize {
		partSize = minPart
	}
	type copyPartJob struct {
		partNum    int
		start, end int64
	}
	var jobs []copyPartJob
	for off, num := int64(0), 1; off < opts.SourceSize; off, num = off+partSize, num+1 {
		end := min(off+partSize, opts.SourceSize) - 1
		jobs = append(jobs, copyPartJob{partNum: num, start: off, end: end})
	}

	copyCtx, cancelCopy := context.WithCancel(ctx)
	defer cancelCopy()

	workers := min(c.multipartWorkers, len(jobs))
	if workers < 1 {
		workers = 1
	}
	jobCh := make(chan copyPartJob, len(jobs))
	for _, j := range jobs {
		jobCh <- j
	}
	close(jobCh)

	var (
		mu       sync.Mutex
		parts    = make([]completedPartInfo, 0, len(jobs))
		firstErr error
		errOnce  sync.Once
		wg       sync.WaitGroup
	)
	for range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := range jobCh {
				if copyCtx.Err() != nil {
					return
				}
				hdrs := make(http.Header, 3)
				hdrs.Set("X-Amz-Copy-Source", copySource)
				hdrs.Set("X-Amz-Copy-Source-Range", fmt.Sprintf("bytes=%d-%d", j.start, j.end))
				if opts.SourceETag != "" {
					hdrs.Set("X-Amz-Copy-Source-If-Match", objstore.FormatETagHeader(opts.SourceETag))
				}
				rawQuery := fmt.Sprintf("partNumber=%d&uploadId=%s", j.partNum, url.QueryEscape(uploadID))
				respBody, respHdr, perr := c.doBufferedRequest(copyCtx, http.MethodPut, dstFullKey, rawQuery, hdrs, nil, c.emptyPayloadHash())
				if perr != nil {
					errOnce.Do(func() {
						firstErr = fmt.Errorf("s3 copy part %d of %s: %w", j.partNum, userKey, perr)
						cancelCopy()
					})
					return
				}
				etag, perr := parseCompleteMultipartXML(respBody, respHdr.Get("X-Amz-Request-Id"))
				if perr != nil {
					errOnce.Do(func() {
						firstErr = fmt.Errorf("s3 copy part %d of %s: %w", j.partNum, userKey, perr)
						cancelCopy()
					})
					return
				}
				mu.Lock()
				parts = append(parts, completedPartInfo{PartNumber: j.partNum, ETag: etag})
				mu.Unlock()
			}
		}()
	}
	wg.Wait()
	if firstErr != nil {
		return objstore.ObjectMeta{}, firstErr
	}

	slices.SortFunc(parts, func(a, b completedPartInfo) int { return a.PartNumber - b.PartNumber })
	etag, lastMod, err := c.completeMultipartUpload(ctx, dstFullKey, uploadID, parts, false, objstore.PutOptions{})
	if err != nil {
		return objstore.ObjectMeta{}, fmt.Errorf("s3 multipart copy complete %s: %w", userKey, err)
	}
	completed = true
	return objstore.ObjectMeta{
		Key:          userKey,
		Size:         opts.SourceSize,
		ETag:         etag,
		LastModified: lastMod,
	}, nil
}
