package s3

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/lynxbase/lynxdb/pkg/mem"
	"github.com/lynxbase/lynxdb/pkg/objstore"
)

const (
	defaultSinglePutMaxBytes  = 64 << 20 // 64 MiB threshold for single-shot PUT
	defaultMultipartPartBytes = 16 << 20 // 16 MiB multipart chunk size
	defaultMultipartWorkers   = 4
	maxMultipartParts         = 10000
)

type uploadPartJob struct {
	partNumber int
	data       []byte
	releaseMem func()
}

func (c *Client) putMultipart(
	ctx context.Context,
	userKey string,
	fullKey string,
	initialChunks [][]byte,
	rem io.Reader,
	opts objstore.PutOptions,
) (objstore.ObjectMeta, error) {
	waitStart := c.now()
	var totalSize int64
	c.metrics.BeginOp(objstore.StoreOpMultipartPut)
	defer func() {
		sz := max(opts.ContentLength, totalSize)
		c.endOp(objstore.StoreOpMultipartPut, objstore.SizeClassForBytes(sz), waitStart)
	}()

	uploadID, useCRC32C, err := c.createMultipartUpload(ctx, fullKey, opts.ContentType)
	if err != nil {
		return objstore.ObjectMeta{}, fmt.Errorf("s3 create multipart upload %s: %w", userKey, err)
	}

	completed := false
	defer func() {
		if !completed {
			abortCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
			_ = c.abortMultipartUpload(abortCtx, fullKey, uploadID)
			cancel()
		}
	}()

	partSize := c.multipartPartBytes
	budget := mem.BudgetFrom(ctx)
	workers := c.multipartWorkers
	if budget != nil && budget.Limit() > 0 {
		// Fit concurrent part buffers inside the active query/export memory budget
		// when possible while guaranteeing at least 1 worker (which Reserve enforces).
		maxFit := int(budget.Limit() / partSize)
		if maxFit < 1 {
			maxFit = 1
		}
		if maxFit < workers {
			workers = maxFit
		}
	}

	uploadCtx, cancelUpload := context.WithCancel(ctx)
	defer cancelUpload()

	var (
		mu       sync.Mutex
		parts    []completedPartInfo
		firstErr error
		failed   atomic.Bool
		errOnce  sync.Once
		wg       sync.WaitGroup
	)
	setErr := func(e error) {
		errOnce.Do(func() {
			firstErr = e
			failed.Store(true)
			cancelUpload()
		})
	}

	// partSlots bounds total live part buffers (uploading + queued + reading)
	// to exactly workers so peak multipart heap never exceeds workers * partSize.
	partSlots := make(chan struct{}, workers)
	acquireSlot := func() bool {
		select {
		case partSlots <- struct{}{}:
			return true
		case <-uploadCtx.Done():
			if err := uploadCtx.Err(); err != nil && !failed.Load() {
				setErr(err)
			}

			return false
		}
	}

	jobCh := make(chan uploadPartJob, workers)
	wg.Add(workers)
	for range workers {
		go func() {
			defer wg.Done()
			for job := range jobCh {
				if uploadCtx.Err() != nil {
					job.releaseMem()

					continue
				}
				partInfo, uerr := c.uploadSinglePart(uploadCtx, fullKey, uploadID, job.partNumber, job.data, useCRC32C)
				job.releaseMem()
				if uerr != nil {
					setErr(uerr)

					continue
				}
				mu.Lock()
				parts = append(parts, partInfo)
				mu.Unlock()
			}
		}()
	}

	partNum := 0
	enqueue := func(chunk []byte, releaseFn func()) bool {
		partNum++
		if partNum > maxMultipartParts {
			releaseFn()
			setErr(fmt.Errorf("s3 multipart upload %s exceeds %d parts", userKey, maxMultipartParts))

			return false
		}
		totalSize += int64(len(chunk))
		select {
		case jobCh <- uploadPartJob{partNumber: partNum, data: chunk, releaseMem: releaseFn}:
			return true
		case <-uploadCtx.Done():
			releaseFn()
			if err := uploadCtx.Err(); err != nil && !failed.Load() {
				setErr(err)
			}

			return false
		}
	}

	for _, initChunk := range initialChunks {
		if failed.Load() {
			break
		}
		if !acquireSlot() {
			break
		}
		sz := int64(len(initChunk))
		if budget != nil && sz > 0 {
			if rerr := budget.Reserve(sz, "objstore.multipart"); rerr != nil {
				<-partSlots
				setErr(rerr)

				break
			}
		}
		rel := func() {
			if budget != nil && sz > 0 {
				budget.Release(sz)
			}
			<-partSlots
		}
		if !enqueue(initChunk, rel) {
			break
		}
	}

	for !failed.Load() && rem != nil {
		if err := uploadCtx.Err(); err != nil {
			setErr(err)

			break
		}
		if !acquireSlot() {
			break
		}
		if budget != nil {
			if rerr := budget.Reserve(partSize, "objstore.multipart"); rerr != nil {
				<-partSlots
				setErr(rerr)

				break
			}
		}
		bufPtr := c.uploadBufPool.Get().(*[]byte)
		buf := *bufPtr
		if int64(len(buf)) != partSize {
			buf = make([]byte, partSize)
			bufPtr = &buf
		}
		n, rerr := readFullOrEOF(rem, buf)
		if rerr != nil && !errors.Is(rerr, io.EOF) {
			c.uploadBufPool.Put(bufPtr)
			if budget != nil {
				budget.Release(partSize)
			}
			<-partSlots
			setErr(fmt.Errorf("read multipart body: %w", rerr))

			break
		}
		if n == 0 {
			c.uploadBufPool.Put(bufPtr)
			if budget != nil {
				budget.Release(partSize)
			}
			<-partSlots

			break
		}
		rel := func() {
			c.uploadBufPool.Put(bufPtr)
			if budget != nil {
				budget.Release(partSize)
			}
			<-partSlots
		}
		if !enqueue(buf[:n], rel) {
			break
		}
		if errors.Is(rerr, io.EOF) {
			break
		}
	}

	close(jobCh)
	wg.Wait()

	if firstErr != nil {
		if budget != nil {
			return objstore.ObjectMeta{}, fmt.Errorf("s3 multipart upload %s: %w", userKey, budget.Check(firstErr))
		}

		return objstore.ObjectMeta{}, fmt.Errorf("s3 multipart upload %s: %w", userKey, firstErr)
	}

	etag, lastMod, err := c.completeMultipartUpload(ctx, fullKey, uploadID, parts, useCRC32C, opts)
	if err != nil {
		return objstore.ObjectMeta{}, fmt.Errorf("s3 complete multipart upload %s: %w", userKey, err)
	}
	completed = true

	return objstore.ObjectMeta{
		Key:          userKey,
		Size:         totalSize,
		ETag:         etag,
		LastModified: lastMod,
	}, nil
}

func (c *Client) createMultipartUpload(ctx context.Context, fullKey, contentType string) (uploadID string, useCRC32C bool, err error) {
	tryCreate := func(withChecksumAlgo bool) (string, error) {
		extraHdrs := make(http.Header, 2)
		if contentType != "" {
			extraHdrs.Set("Content-Type", contentType)
		}
		if withChecksumAlgo {
			extraHdrs.Set("X-Amz-Checksum-Algorithm", "CRC32C")
		}
		respBody, _, err := c.doBufferedRequest(ctx, http.MethodPost, fullKey, "uploads=", extraHdrs, nil, c.emptyPayloadHash())
		if err != nil {
			return "", err
		}

		return parseInitiateMultipartXML(respBody)
	}

	id, err := tryCreate(true)
	if err == nil {
		return id, true, nil
	}

	// Custom S3-compatible stores that do not yet implement x-amz-checksum-algorithm
	// on InitiateMultipartUpload return HTTP 400 or 501; fall back cleanly once.
	var apiErr *APIError
	if c.isCustomEndpoint && errors.As(err, &apiErr) &&
		(apiErr.StatusCode == http.StatusBadRequest || apiErr.StatusCode == http.StatusNotImplemented) {
		id, err2 := tryCreate(false)
		if err2 == nil {
			return id, false, nil
		}
	}

	return "", false, err
}

func (c *Client) uploadSinglePart(
	ctx context.Context,
	fullKey string,
	uploadID string,
	partNumber int,
	data []byte,
	useCRC32C bool,
) (completedPartInfo, error) {
	crcB64 := FormatCRC32CBase64(ChecksumCRC32C(data))
	hdrs := make(http.Header, 1)
	if useCRC32C {
		hdrs.Set("X-Amz-Checksum-Crc32c", crcB64)
	}

	payloadHash := UnsignedPayload
	if !c.useUnsignedPayload() {
		sum := sha256.Sum256(data)
		payloadHash = hex.EncodeToString(sum[:])
	}

	rawQuery := "partNumber=" + strconv.Itoa(partNumber) + "&uploadId=" + url.QueryEscape(uploadID)
	_, respHdr, err := c.doBufferedRequest(ctx, http.MethodPut, fullKey, rawQuery, hdrs, data, payloadHash)
	if err != nil {
		return completedPartInfo{}, fmt.Errorf("upload part %d: %w", partNumber, err)
	}

	if echoed := respHdr.Get("X-Amz-Checksum-Crc32c"); echoed != "" && echoed != crcB64 {
		return completedPartInfo{}, fmt.Errorf("upload part %d echoed crc32c %q != %q: %w",
			partNumber, echoed, crcB64, objstore.ErrChecksumMismatch)
	}

	return completedPartInfo{
		PartNumber:     partNumber,
		ETag:           objstore.NormalizeETag(respHdr.Get("ETag")),
		ChecksumCRC32C: crcB64,
	}, nil
}

func (c *Client) completeMultipartUpload(
	ctx context.Context,
	fullKey string,
	uploadID string,
	parts []completedPartInfo,
	useCRC32C bool,
	opts objstore.PutOptions,
) (string, time.Time, error) {
	xmlPayload := encodeCompleteMultipartXML(parts, useCRC32C)
	hdrs := make(http.Header, 3)
	hdrs.Set("Content-Type", "application/xml")
	if opts.IfNoneMatch {
		hdrs.Set("If-None-Match", "*")
	}
	if opts.IfMatchETag != "" {
		hdrs.Set("If-Match", objstore.FormatETagHeader(opts.IfMatchETag))
	}

	payloadHash := UnsignedPayload
	if !c.useUnsignedPayload() {
		sum := sha256.Sum256(xmlPayload)
		payloadHash = hex.EncodeToString(sum[:])
	}

	rawQuery := "uploadId=" + url.QueryEscape(uploadID)
	respBody, respHdr, err := c.doBufferedRequest(ctx, http.MethodPost, fullKey, rawQuery, hdrs, xmlPayload, payloadHash)
	if err != nil {
		return "", time.Time{}, err
	}

	reqID := respHdr.Get("X-Amz-Request-Id")
	etag, err := parseCompleteMultipartXML(respBody, reqID)
	if err != nil {
		return "", time.Time{}, err
	}
	lastMod := parseS3Time(respHdr.Get("Last-Modified"))
	if lastMod.IsZero() {
		lastMod = c.now().UTC()
	}

	return etag, lastMod, nil
}

func (c *Client) abortMultipartUpload(ctx context.Context, fullKey, uploadID string) error {
	rawQuery := "uploadId=" + url.QueryEscape(uploadID)
	_, _, err := c.doBufferedRequest(ctx, http.MethodDelete, fullKey, rawQuery, nil, nil, c.emptyPayloadHash())
	if errors.Is(err, objstore.ErrNotFound) {
		return nil
	}

	return err
}

var _ objstore.MultipartUploader = (*Client)(nil)

// CreateMultipartUpload initiates an S3 multipart upload for key.
func (c *Client) CreateMultipartUpload(ctx context.Context, key string, opts objstore.PutOptions) (objstore.MultipartUpload, error) {
	if c.closed.Load() {
		return objstore.MultipartUpload{}, objstore.ErrClosed
	}
	fullKey := c.FullKey(key)
	uploadID, useCRC32C, err := c.createMultipartUpload(ctx, fullKey, opts.ContentType)
	if err != nil {
		return objstore.MultipartUpload{}, fmt.Errorf("s3 create multipart upload %s: %w", key, err)
	}
	return objstore.MultipartUpload{
		Key:       key,
		UploadID:  uploadID,
		UseCRC32C: useCRC32C,
	}, nil
}

// UploadPart uploads one part of an active S3 multipart upload.
func (c *Client) UploadPart(ctx context.Context, upload objstore.MultipartUpload, partNumber int, data []byte) (objstore.CompletedPart, error) {
	if c.closed.Load() {
		return objstore.CompletedPart{}, objstore.ErrClosed
	}
	waitStart := c.now()
	c.metrics.BeginOp(objstore.StoreOpMultipartPut)
	defer func() {
		c.endOp(objstore.StoreOpMultipartPut, objstore.SizeClassForBytes(int64(len(data))), waitStart)
	}()

	fullKey := c.FullKey(upload.Key)
	info, err := c.uploadSinglePart(ctx, fullKey, upload.UploadID, partNumber, data, upload.UseCRC32C)
	if err != nil {
		return objstore.CompletedPart{}, err
	}
	return objstore.CompletedPart{
		PartNumber: info.PartNumber,
		ETag:       info.ETag,
		CRC32C:     info.ChecksumCRC32C,
	}, nil
}

// CompleteMultipartUpload finalizes an S3 multipart upload.
func (c *Client) CompleteMultipartUpload(ctx context.Context, upload objstore.MultipartUpload, parts []objstore.CompletedPart, opts objstore.PutOptions) (objstore.ObjectMeta, error) {
	if c.closed.Load() {
		return objstore.ObjectMeta{}, objstore.ErrClosed
	}
	completed := make([]completedPartInfo, len(parts))
	for i, p := range parts {
		completed[i] = completedPartInfo{
			PartNumber:     p.PartNumber,
			ETag:           p.ETag,
			ChecksumCRC32C: p.CRC32C,
		}
	}
	fullKey := c.FullKey(upload.Key)
	etag, lastMod, err := c.completeMultipartUpload(ctx, fullKey, upload.UploadID, completed, upload.UseCRC32C, opts)
	if err != nil {
		return objstore.ObjectMeta{}, fmt.Errorf("s3 complete multipart upload %s: %w", upload.Key, err)
	}
	return objstore.ObjectMeta{
		Key:          upload.Key,
		ETag:         etag,
		LastModified: lastMod,
	}, nil
}

// AbortMultipartUpload aborts an in-progress S3 multipart upload.
func (c *Client) AbortMultipartUpload(ctx context.Context, upload objstore.MultipartUpload) error {
	if c.closed.Load() {
		return objstore.ErrClosed
	}
	return c.abortMultipartUpload(ctx, c.FullKey(upload.Key), upload.UploadID)
}

func readFullOrEOF(r io.Reader, dst []byte) (int, error) {
	total := 0
	for total < len(dst) {
		n, err := r.Read(dst[total:])
		total += n
		if err != nil {
			return total, err
		}
	}

	return total, nil
}

func readUpToThreshold(ctx context.Context, r io.Reader, threshold int64, partSize int64) (single []byte, chunks [][]byte, atEOF bool, err error) {
	if r == nil {
		return nil, nil, true, nil
	}
	// Fast path for in-memory readers whose remaining length is already known <= threshold.
	switch br := r.(type) {
	case *bytes.Reader:
		n := int64(br.Len())
		if n <= threshold {
			buf := make([]byte, n)
			_, err := io.ReadFull(br, buf)

			return buf, nil, true, err
		}
	case *bytes.Buffer:
		n := int64(br.Len())
		if n <= threshold {
			buf := bytes.Clone(br.Bytes())
			br.Reset()

			return buf, nil, true, nil
		}
	}

	var total int64
	for total <= threshold {
		if err := ctx.Err(); err != nil {
			return nil, nil, false, err
		}
		chunkCap := partSize
		if rem := (threshold + 1) - total; rem < chunkCap {
			chunkCap = rem
		}
		buf := make([]byte, chunkCap)
		n, rerr := readFullOrEOF(r, buf)
		if n > 0 {
			chunks = append(chunks, buf[:n])
			total += int64(n)
		}
		if errors.Is(rerr, io.EOF) {
			if total <= threshold {
				if len(chunks) == 0 {
					return nil, nil, true, nil
				}
				if len(chunks) == 1 {
					return chunks[0], nil, true, nil
				}
				merged := make([]byte, 0, total)
				for _, ch := range chunks {
					merged = append(merged, ch...)
				}

				return merged, nil, true, nil
			}

			return nil, chunks, true, nil
		}
		if rerr != nil {
			return nil, nil, false, rerr
		}
	}

	return nil, chunks, false, nil
}
