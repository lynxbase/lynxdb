package export

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
)

const localWriteBufSize = 256 << 10 // 256 KiB direct buffered write

var localBufPool = sync.Pool{
	New: func() any {
		return bufio.NewWriterSize(io.Discard, localWriteBufSize)
	},
}

// LocalFileSink writes export shards directly to local filesystem files with
// pooled 256 KiB buffers and zero temporary copy amplification.
type LocalFileSink struct {
	baseDir    string
	singleFile string
}

// NewLocalDirSink creates a Sink writing sharded or Hive-partitioned files
// rooted at baseDir.
func NewLocalDirSink(baseDir string) (*LocalFileSink, error) {
	if strings.TrimSpace(baseDir) == "" {
		return nil, fmt.Errorf("%w: empty local directory", ErrInvalidSpec)
	}
	abs, err := filepath.Abs(baseDir)
	if err != nil {
		return nil, fmt.Errorf("resolve export directory: %w", err)
	}
	if err := os.MkdirAll(abs, 0o750); err != nil {
		return nil, fmt.Errorf("create export directory %s: %w", abs, err)
	}
	return &LocalFileSink{baseDir: abs}, nil
}

// NewLocalFileSink creates a single-file Sink writing directly to filePath.
func NewLocalFileSink(filePath string) (*LocalFileSink, error) {
	if strings.TrimSpace(filePath) == "" {
		return nil, fmt.Errorf("%w: empty local file path", ErrInvalidSpec)
	}
	abs, err := filepath.Abs(filePath)
	if err != nil {
		return nil, fmt.Errorf("resolve export file: %w", err)
	}
	if dir := filepath.Dir(abs); dir != "" && dir != "." {
		if err := os.MkdirAll(dir, 0o750); err != nil {
			return nil, fmt.Errorf("create parent directory %s: %w", dir, err)
		}
	}
	return &LocalFileSink{singleFile: abs}, nil
}

func (s *LocalFileSink) resolveRel(relPath string) (string, error) {
	if s.singleFile != "" {
		return s.singleFile, nil
	}
	if hasPathTraversal(relPath) {
		return "", fmt.Errorf("%w: invalid relative export path %q", ErrInvalidSpec, relPath)
	}
	clean := filepath.Clean(filepath.FromSlash(strings.TrimLeft(relPath, "/")))
	if clean == "." || clean == "" || filepath.IsAbs(clean) {
		return "", fmt.Errorf("%w: invalid relative export path %q", ErrInvalidSpec, relPath)
	}
	full := filepath.Join(s.baseDir, clean)
	if !strings.HasPrefix(full, s.baseDir+string(filepath.Separator)) {
		return "", fmt.Errorf("%w: relative path %q escapes export root", ErrForbidden, relPath)
	}
	return full, nil
}

// OpenPart opens a direct buffered local file for relPath.
func (s *LocalFileSink) OpenPart(ctx context.Context, relPath string) (PartWriter, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	full, err := s.resolveRel(relPath)
	if err != nil {
		return nil, err
	}
	if dir := filepath.Dir(full); dir != "" && dir != "." {
		if err := os.MkdirAll(dir, 0o750); err != nil {
			return nil, fmt.Errorf("create export subdir %s: %w", dir, err)
		}
	}
	f, err := os.OpenFile(full, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o600)
	if err != nil {
		return nil, fmt.Errorf("open export file %s: %w", full, err)
	}
	bw := localBufPool.Get().(*bufio.Writer)
	bw.Reset(f)
	return &localPartWriter{
		path: full,
		file: f,
		bw:   bw,
	}, nil
}

// WriteManifest writes relPath (e.g. _SUCCESS) inside the export directory.
// In single-file mode, manifest emission is a no-op.
func (s *LocalFileSink) WriteManifest(ctx context.Context, relPath string, data []byte) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if s.singleFile != "" {
		return nil
	}
	full, err := s.resolveRel(relPath)
	if err != nil {
		return err
	}
	return os.WriteFile(full, data, 0o600)
}

type localPartWriter struct {
	path    string
	file    *os.File
	bw      *bufio.Writer
	written int64
	done    bool
}

func (w *localPartWriter) Write(p []byte) (int, error) {
	if w.done {
		return 0, io.ErrClosedPipe
	}
	n, err := w.bw.Write(p)
	w.written += int64(n)
	return n, err
}

func (w *localPartWriter) Commit(ctx context.Context) (CommittedPart, error) {
	if w.done {
		return CommittedPart{}, io.ErrClosedPipe
	}
	w.done = true
	if err := ctx.Err(); err != nil {
		w.releaseBuf()
		_ = w.file.Close()
		_ = os.Remove(w.path)
		return CommittedPart{}, err
	}
	flushErr := w.bw.Flush()
	w.releaseBuf()
	closeErr := w.file.Close()
	if flushErr != nil {
		_ = os.Remove(w.path)
		return CommittedPart{}, flushErr
	}
	if closeErr != nil {
		_ = os.Remove(w.path)
		return CommittedPart{}, closeErr
	}
	return CommittedPart{
		Path:  w.path,
		Bytes: w.written,
	}, nil
}

func (w *localPartWriter) Abort(_ context.Context) error {
	if w.done {
		return nil
	}
	w.done = true
	w.releaseBuf()
	closeErr := w.file.Close()
	rmErr := os.Remove(w.path)
	if closeErr != nil {
		return closeErr
	}
	if rmErr != nil && !os.IsNotExist(rmErr) {
		return rmErr
	}
	return nil
}

func (w *localPartWriter) releaseBuf() {
	if w.bw != nil {
		w.bw.Reset(io.Discard)
		localBufPool.Put(w.bw)
		w.bw = nil
	}
}

// WriterSink adapts a single io.Writer (such as os.Stdout or bytes.Buffer) to
// the Sink interface for single-stream exports.
type WriterSink struct {
	w    io.Writer
	name string
}

// NewWriterSink creates a single-part Sink backed by w.
func NewWriterSink(w io.Writer, name string) *WriterSink {
	return &WriterSink{w: w, name: name}
}

func (s *WriterSink) OpenPart(ctx context.Context, relPath string) (PartWriter, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	name := s.name
	if name == "" {
		name = relPath
	}
	return &writerPart{w: s.w, name: name}, nil
}

func (*WriterSink) WriteManifest(context.Context, string, []byte) error { return nil }

type writerPart struct {
	w       io.Writer
	name    string
	written int64
	done    bool
}

func (p *writerPart) Write(b []byte) (int, error) {
	if p.done {
		return 0, io.ErrClosedPipe
	}
	n, err := p.w.Write(b)
	p.written += int64(n)
	return n, err
}

func (p *writerPart) Commit(ctx context.Context) (CommittedPart, error) {
	if p.done {
		return CommittedPart{}, io.ErrClosedPipe
	}
	p.done = true
	if err := ctx.Err(); err != nil {
		return CommittedPart{}, err
	}
	return CommittedPart{Path: p.name, Bytes: p.written}, nil
}

func (p *writerPart) Abort(context.Context) error {
	p.done = true
	return nil
}
