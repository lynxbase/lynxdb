package objstore

import "context"

// MultipartUpload identifies an in-progress S3-compatible multipart upload.
type MultipartUpload struct {
	Key       string
	UploadID  string
	UseCRC32C bool
}

// CompletedPart records one uploaded part of a multipart upload.
type CompletedPart struct {
	PartNumber int
	ETag       string
	CRC32C     string // base64-encoded CRC32C when MultipartUpload.UseCRC32C is true
}

// MultipartUploader is an optional Store extension for streaming multipart
// uploads with caller-controlled part buffers, concurrency, and abort cleanup.
type MultipartUploader interface {
	CreateMultipartUpload(ctx context.Context, key string, opts PutOptions) (MultipartUpload, error)
	UploadPart(ctx context.Context, upload MultipartUpload, partNumber int, data []byte) (CompletedPart, error)
	CompleteMultipartUpload(ctx context.Context, upload MultipartUpload, parts []CompletedPart, opts PutOptions) (ObjectMeta, error)
	AbortMultipartUpload(ctx context.Context, upload MultipartUpload) error
}

// LookupMultipartUploader unwraps store wrappers to locate a MultipartUploader.
func LookupMultipartUploader(s Store) (MultipartUploader, bool) {
	if s == nil {
		return nil, false
	}
	if mp, ok := s.(MultipartUploader); ok {
		return mp, true
	}
	if mp, ok := UnwrapStore(s).(MultipartUploader); ok {
		return mp, true
	}
	return nil, false
}
