package indexer

import (
	"context"
	"io"
	"path"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/lynxbase/lynxdb/pkg/objstore"
)

const defaultScannerBuffer = 256

// S3PrefixScannerOptions configures S3PrefixScanner.
type S3PrefixScannerOptions struct {
	Store       objstore.Store
	Bucket      string
	Prefix      string // prefix passed to Store.List (relative to Store)
	URIPrefix   string // optional prefix prepended to keys when forming SourceURI (when Store already strips a prefix)
	StartAfter  string
	BufferSize  int
	IcebergMeta func(sourceURI string) *IcebergFileMeta // optional Iceberg metadata lookup hook
	OnAck       func(task Task, err error)
}

// S3PrefixScanner is the OSS WorkQueue implementation that discovers immutable
// .parquet objects under an S3 prefix via paginated ListObjectsV2 without
// mutating the source bucket.
type S3PrefixScanner struct {
	opts     S3PrefixScannerOptions
	tasks    chan Task
	done     chan struct{}
	cancel   context.CancelFunc
	start    sync.Once
	close    sync.Once
	mu       sync.Mutex
	listErr  error
	scanned  atomic.Int64
	ackedOK  atomic.Int64
	ackedErr atomic.Int64
}

var _ WorkQueue = (*S3PrefixScanner)(nil)

// NewS3PrefixScanner creates a lazy S3 prefix scanner implementing WorkQueue.
func NewS3PrefixScanner(opts S3PrefixScannerOptions) *S3PrefixScanner {
	buf := opts.BufferSize
	if buf <= 0 {
		buf = defaultScannerBuffer
	}

	return &S3PrefixScanner{
		opts:  opts,
		tasks: make(chan Task, buf),
		done:  make(chan struct{}),
	}
}

func (s *S3PrefixScanner) ensureStarted(ctx context.Context) {
	s.start.Do(func() {
		scanCtx, cancel := context.WithCancel(context.WithoutCancel(ctx))
		s.cancel = cancel
		go s.run(scanCtx)
	})
}

func (s *S3PrefixScanner) run(ctx context.Context) {
	defer close(s.tasks)
	defer close(s.done)

	listErr := objstore.ListAfter(ctx, s.opts.Store, s.opts.Prefix, s.opts.StartAfter, func(meta objstore.ObjectMeta) error {
		if !isIndexableParquetKey(meta.Key, meta.Size) {
			return nil
		}
		fullKey := meta.Key
		if s.opts.URIPrefix != "" {
			fullKey = normalizeKeyPrefix(s.opts.URIPrefix) + strings.TrimPrefix(meta.Key, "/")
		}
		uri := CanonicalS3URI(s.opts.Bucket, fullKey)
		if s.opts.Bucket == "" {
			uri = CanonicalURI(fullKey)
		}
		task := Task{
			SourceURI:  uri,
			SourceSize: meta.Size,
			SourceETag: objstore.NormalizeETag(meta.ETag),
		}
		if s.opts.IcebergMeta != nil {
			task.IcebergMeta = s.opts.IcebergMeta(uri)
		}
		s.scanned.Add(1)

		select {
		case s.tasks <- task:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	})
	if listErr != nil && ctx.Err() == nil {
		s.mu.Lock()
		s.listErr = listErr
		s.mu.Unlock()
	}
}

func isIndexableParquetKey(key string, size int64) bool {
	if size <= 0 {
		return false
	}
	base := path.Base(key)
	if base == "" || base == "." || base == "/" || strings.HasPrefix(base, "_") || strings.HasPrefix(base, ".") {
		return false
	}

	return strings.HasSuffix(strings.ToLower(base), ".parquet")
}

// Next returns the next discovered Parquet Task or io.EOF when listing completes.
func (s *S3PrefixScanner) Next(ctx context.Context) (Task, AckFunc, error) {
	if err := ctx.Err(); err != nil {
		return Task{}, nil, err
	}
	s.ensureStarted(ctx)

	select {
	case <-ctx.Done():
		s.Close()

		return Task{}, nil, ctx.Err()
	case task, ok := <-s.tasks:
		if !ok {
			s.mu.Lock()
			err := s.listErr
			s.mu.Unlock()
			if err != nil {
				return Task{}, nil, err
			}

			return Task{}, nil, io.EOF
		}

		ack := func(_ context.Context, err error) {
			if err != nil {
				s.ackedErr.Add(1)
			} else {
				s.ackedOK.Add(1)
			}
			if s.opts.OnAck != nil {
				s.opts.OnAck(task, err)
			}
		}

		return task, ack, nil
	}
}

// Close stops background listing and waits for the scanner goroutine to exit.
func (s *S3PrefixScanner) Close() {
	s.close.Do(func() {
		if s.cancel != nil {
			s.cancel()
			<-s.done
		}
	})
}

// Scanned returns the number of Parquet objects emitted by the scanner.
func (s *S3PrefixScanner) Scanned() int64 { return s.scanned.Load() }

// SliceWorkQueue is a thread-safe WorkQueue backed by an explicit slice of Tasks
// (useful for Iceberg snapshot diffs, single-file indexing, and deterministic tests).
type SliceWorkQueue struct {
	tasks []Task
	next  atomic.Int64
	onAck func(task Task, err error)
}

var _ WorkQueue = (*SliceWorkQueue)(nil)

// NewSliceWorkQueue creates a WorkQueue serving tasks in order.
func NewSliceWorkQueue(tasks []Task, onAck func(task Task, err error)) *SliceWorkQueue {
	cp := make([]Task, len(tasks))
	copy(cp, tasks)

	return &SliceWorkQueue{tasks: cp, onAck: onAck}
}

// Next pops the next Task from q or returns io.EOF when all tasks are dispensed.
func (q *SliceWorkQueue) Next(ctx context.Context) (Task, AckFunc, error) {
	if err := ctx.Err(); err != nil {
		return Task{}, nil, err
	}
	idx := int(q.next.Add(1) - 1)
	if idx >= len(q.tasks) {
		return Task{}, nil, io.EOF
	}
	task := q.tasks[idx]
	ack := func(_ context.Context, err error) {
		if q.onAck != nil {
			q.onAck(task, err)
		}
	}

	return task, ack, nil
}
