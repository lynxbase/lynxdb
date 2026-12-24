package s3

import (
	"bytes"
	"encoding/xml"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strings"
	"time"

	"github.com/lynxbase/lynxdb/pkg/objstore"
)

// APIError carries an S3 / R2 / MinIO XML error response and HTTP status code.
type APIError struct {
	StatusCode int
	Code       string
	Message    string
	RequestID  string
}

// HTTPStatusCode returns the underlying S3 HTTP response status code.
func (e *APIError) HTTPStatusCode() int { return e.StatusCode }

func (e *APIError) Error() string {
	if e.Code != "" {
		if e.Message != "" {
			return fmt.Sprintf("s3 http %d (%s): %s", e.StatusCode, e.Code, e.Message)
		}

		return fmt.Sprintf("s3 http %d (%s)", e.StatusCode, e.Code)
	}
	if e.Message != "" {
		return fmt.Sprintf("s3 http %d: %s", e.StatusCode, e.Message)
	}

	return fmt.Sprintf("s3 http %d", e.StatusCode)
}

// Unwrap maps S3 HTTP status and error codes to pkg/objstore sentinel errors.
func (e *APIError) Unwrap() error {
	switch e.StatusCode {
	case http.StatusNotFound:
		return objstore.ErrNotFound
	case http.StatusPreconditionFailed, http.StatusConflict:
		return objstore.ErrPreconditionFailed
	case http.StatusForbidden:
		return objstore.ErrAccessDenied
	case http.StatusServiceUnavailable, http.StatusTooManyRequests:
		return objstore.ErrThrottled
	case http.StatusRequestedRangeNotSatisfiable:
		return objstore.ErrShortRead
	}

	switch e.Code {
	case "NoSuchKey", "NoSuchBucket", "NoSuchUpload", "NotFound":
		return objstore.ErrNotFound
	case "PreconditionFailed", "ConditionalRequestConflict":
		// Note: S3 returns 409 ConditionalRequestConflict when two concurrent
		// conditional PUTs race on the exact key; map to ErrPreconditionFailed for CAS callers.
		return objstore.ErrPreconditionFailed
	case "AccessDenied", "InvalidAccessKeyId", "SignatureDoesNotMatch":
		return objstore.ErrAccessDenied
	case "SlowDown", "ServiceUnavailable", "RequestLimitExceeded", "Throttling", "ThrottlingException":
		return objstore.ErrThrottled
	case "BadDigest", "InvalidDigest":
		return objstore.ErrChecksumMismatch
	}

	return nil
}

func parseS3ErrorResponse(status int, body []byte, reqID string) *APIError {
	apiErr := &APIError{
		StatusCode: status,
		RequestID:  reqID,
	}
	if len(bytes.TrimSpace(body)) > 0 {
		var parsed struct {
			XMLName   xml.Name
			Code      string `xml:"Code"`
			Message   string `xml:"Message"`
			RequestID string `xml:"RequestId"`
		}
		if xml.Unmarshal(body, &parsed) == nil && (parsed.Code != "" || parsed.Message != "") {
			apiErr.Code = strings.TrimSpace(parsed.Code)
			apiErr.Message = strings.TrimSpace(parsed.Message)
			if parsed.RequestID != "" {
				apiErr.RequestID = strings.TrimSpace(parsed.RequestID)
			}

			return apiErr
		}
		apiErr.Message = strings.TrimSpace(string(body))
	}

	return apiErr
}

type listBucketResultXML struct {
	IsTruncated           bool            `xml:"IsTruncated"`
	NextContinuationToken string          `xml:"NextContinuationToken"`
	Contents              []listObjectXML `xml:"Contents"`
}

type listObjectXML struct {
	Key          string `xml:"Key"`
	LastModified string `xml:"LastModified"`
	ETag         string `xml:"ETag"`
	Size         int64  `xml:"Size"`
}

func parseListObjectsV2XML(body []byte) (listBucketResultXML, error) {
	var out listBucketResultXML
	if err := xml.Unmarshal(body, &out); err != nil {
		return listBucketResultXML{}, fmt.Errorf("decode ListObjectsV2 XML: %w", err)
	}

	return out, nil
}

func parseInitiateMultipartXML(body []byte) (string, error) {
	var out struct {
		UploadID string `xml:"UploadId"`
	}
	if err := xml.Unmarshal(body, &out); err != nil {
		return "", fmt.Errorf("decode InitiateMultipartUpload XML: %w", err)
	}
	id := strings.TrimSpace(out.UploadID)
	if id == "" {
		return "", fmt.Errorf("InitiateMultipartUpload response missing UploadId")
	}

	return id, nil
}

type completedPartInfo struct {
	PartNumber     int
	ETag           string
	ChecksumCRC32C string
}

func encodeCompleteMultipartXML(parts []completedPartInfo, includeChecksum bool) []byte {
	sorted := slices.Clone(parts)
	slices.SortFunc(sorted, func(a, b completedPartInfo) int {
		return a.PartNumber - b.PartNumber
	})

	var b bytes.Buffer
	b.Grow(128 + len(sorted)*128)
	b.WriteString(`<CompleteMultipartUpload>`)
	for _, p := range sorted {
		b.WriteString(`<Part><PartNumber>`)
		fmt.Fprintf(&b, "%d", p.PartNumber)
		b.WriteString(`</PartNumber><ETag>`)
		_ = xml.EscapeText(&b, []byte(objstore.FormatETagHeader(p.ETag)))
		b.WriteString(`</ETag>`)
		if includeChecksum && p.ChecksumCRC32C != "" {
			b.WriteString(`<ChecksumCRC32C>`)
			_ = xml.EscapeText(&b, []byte(p.ChecksumCRC32C))
			b.WriteString(`</ChecksumCRC32C>`)
		}
		b.WriteString(`</Part>`)
	}
	b.WriteString(`</CompleteMultipartUpload>`)

	return b.Bytes()
}

// parseCompleteMultipartXML handles both successful <CompleteMultipartUploadResult>
// and asynchronous S3 <Error> payloads returned inside an HTTP 200 OK body.
func parseCompleteMultipartXML(body []byte, reqID string) (etag string, err error) {
	var root struct {
		XMLName   xml.Name
		ETag      string `xml:"ETag"`
		Code      string `xml:"Code"`
		Message   string `xml:"Message"`
		RequestID string `xml:"RequestId"`
	}
	if err := xml.Unmarshal(body, &root); err != nil {
		return "", fmt.Errorf("decode CompleteMultipartUpload XML: %w", err)
	}
	if root.XMLName.Local == "Error" || root.Code != "" {
		rid := reqID
		if root.RequestID != "" {
			rid = strings.TrimSpace(root.RequestID)
		}
		status := http.StatusInternalServerError
		switch strings.TrimSpace(root.Code) {
		case "PreconditionFailed", "ConditionalRequestConflict":
			status = http.StatusPreconditionFailed
		case "SlowDown", "ServiceUnavailable":
			status = http.StatusServiceUnavailable
		case "NoSuchUpload":
			status = http.StatusNotFound
		}

		return "", &APIError{
			StatusCode: status,
			Code:       strings.TrimSpace(root.Code),
			Message:    strings.TrimSpace(root.Message),
			RequestID:  rid,
		}
	}

	return objstore.NormalizeETag(root.ETag), nil
}

func encodeDeleteObjectsXML(keys []string) []byte {
	var b bytes.Buffer
	b.Grow(64 + len(keys)*64)
	b.WriteString(`<Delete><Quiet>true</Quiet>`)
	for _, k := range keys {
		b.WriteString(`<Object><Key>`)
		_ = xml.EscapeText(&b, []byte(k))
		b.WriteString(`</Key></Object>`)
	}
	b.WriteString(`</Delete>`)

	return b.Bytes()
}

func parseDeleteObjectsXML(body []byte) error {
	if len(bytes.TrimSpace(body)) == 0 {
		return nil
	}
	var out struct {
		Errors []struct {
			Key     string `xml:"Key"`
			Code    string `xml:"Code"`
			Message string `xml:"Message"`
		} `xml:"Error"`
	}
	if err := xml.Unmarshal(body, &out); err != nil {
		return fmt.Errorf("decode DeleteObjects XML: %w", err)
	}
	for _, e := range out.Errors {
		code := strings.TrimSpace(e.Code)
		if code == "NoSuchKey" || code == "NotFound" {
			continue
		}

		return &APIError{
			StatusCode: http.StatusInternalServerError,
			Code:       code,
			Message:    fmt.Sprintf("key %s: %s", strings.TrimSpace(e.Key), strings.TrimSpace(e.Message)),
		}
	}

	return nil
}

func parseS3Time(raw string) time.Time {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return time.Time{}
	}
	if t, err := time.Parse(time.RFC3339Nano, raw); err == nil {
		return t.UTC()
	}
	if t, err := time.Parse(time.RFC3339, raw); err == nil {
		return t.UTC()
	}
	if t, err := http.ParseTime(raw); err == nil {
		return t.UTC()
	}

	return time.Time{}
}

func drainAndClose(body io.ReadCloser) {
	if body == nil {
		return
	}
	_, _ = io.Copy(io.Discard, io.LimitReader(body, 64<<10))
	_ = body.Close()
}
