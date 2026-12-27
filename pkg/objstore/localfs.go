package objstore

import (
	"context"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/cespare/xxhash/v2"

	"github.com/lynxbase/lynxdb/pkg/mem"
)

const (
	localFSTmpPrefix  = ".lxtmp-"
	localFSLockPrefix = ".lxlock."
	localFSLockShards = 64
)

// LocalFSStore implements Store over a local filesystem directory with atomic
// hard-link create-if-absent (PutIfNoneMatch), cross-goroutine and cross-process
// compare-and-swap updates (PutIfMatch), and zero-copy mmap path resolution
// (LocalPathStore).
type LocalFSStore struct {
	root         string
	closed       atomic.Bool
	casLocks     [localFSLockShards]sync.Mutex
	alignedPool  mem.AlignedPool
	coalescePool mem.Pool[CoalesceScratch]
}

var (
	_ Store          = (*LocalFSStore)(nil)
	_ ObjectGetter   = (*LocalFSStore)(nil)
	_ PrefixLister   = (*LocalFSStore)(nil)
	_ BatchDeleter   = (*LocalFSStore)(nil)
	_ TailGetter     = (*LocalFSStore)(nil)
	_ LocalPathStore = (*LocalFSStore)(nil)
)

// NewLocalFSStore creates or opens a LocalFSStore rooted at dir.
func NewLocalFSStore(dir string) (*LocalFSStore, error) {
	trimmed := strings.TrimSpace(dir)
	if trimmed == "" {
		return nil, errors.New("localfs: directory path is empty")
	}
	abs, err := filepath.Abs(trimmed)
	if err != nil {
		return nil, fmt.Errorf("localfs: resolve path %q: %w", trimmed, err)
	}
	if err := os.MkdirAll(abs, 0o750); err != nil {
		return nil, fmt.Errorf("localfs: mkdir %q: %w", abs, err)
	}
	resolved, err := filepath.EvalSymlinks(abs)
	if err != nil {
		resolved = filepath.Clean(abs)
	}
	fi, err := os.Stat(resolved)
	if err != nil {
		return nil, fmt.Errorf("localfs: stat %q: %w", resolved, err)
	}
	if !fi.IsDir() {
		return nil, fmt.Errorf("localfs: %q is not a directory", resolved)
	}

	return &LocalFSStore{root: filepath.Clean(resolved)}, nil
}

// RootDir returns the canonicalized root directory of s.
func (s *LocalFSStore) RootDir() string {
	if s == nil {
		return ""
	}

	return s.root
}

// LocalPath validates key and returns its absolute filesystem path inside s.root.
func (s *LocalFSStore) LocalPath(key string) (string, error) {
	if s.closed.Load() {
		return "", ErrClosed
	}
	_, full, err := s.resolveKey(key)
	if err != nil {
		return "", err
	}
	if fi, lerr := os.Lstat(full); lerr == nil && fi.Mode()&os.ModeSymlink != 0 {
		return "", fmt.Errorf("localfs: symlink rejected for key %q: %w", key, ErrAccessDenied)
	}

	return full, nil
}

//go:noinline
func errInvalidLocalFSKey(msg, raw string) error {
	return fmt.Errorf("localfs: %s %q", msg, raw)
}

func (s *LocalFSStore) resolveKey(raw string) (cleanKey, fullPath string, err error) {
	if raw == "" {
		return "", "", errInvalidLocalFSKey("invalid object key", raw)
	}
	if raw[0] == '/' {
		return "", "", errInvalidLocalFSKey("key must not start with '/'", raw)
	}
	segStart := 0
	for i := 0; i <= len(raw); i++ {
		if i < len(raw) {
			c := raw[i]
			if c == 0 || c == '\\' {
				return "", "", errInvalidLocalFSKey("invalid object key", raw)
			}
			if c != '/' {
				continue
			}
		}
		seg := raw[segStart:i]
		if seg == "" || seg == "." || seg == ".." {
			return "", "", errInvalidLocalFSKey("invalid path segment in key", raw)
		}
		if isInternalLocalFSName(seg) {
			return "", "", errInvalidLocalFSKey("reserved internal filename in key", raw)
		}
		segStart = i + 1
	}
	// Every segment in raw is non-empty, neither "." nor "..", and free of NUL
	// and backslashes, so raw is already normalized and strictly within s.root.
	if filepath.Separator == '/' {
		return raw, s.root + "/" + raw, nil
	}

	return raw, s.root + string(filepath.Separator) + filepath.FromSlash(raw), nil
}

func isInternalLocalFSName(base string) bool {
	return strings.HasPrefix(base, localFSTmpPrefix) || strings.HasPrefix(base, localFSLockPrefix)
}

func fileInfoETag(fi os.FileInfo) string {
	ino := fileInode(fi)
	mtime := uint64(fi.ModTime().UnixNano())
	sz := uint64(max(fi.Size(), int64(0)))

	var buf [64]byte
	b := buf[:0]
	b = strconv.AppendUint(b, ino, 16)
	b = append(b, '-')
	b = strconv.AppendUint(b, mtime, 16)
	b = append(b, '-')
	b = strconv.AppendUint(b, sz, 16)

	return string(b)
}

func metaFromFileInfo(key string, fi os.FileInfo) ObjectMeta {
	return ObjectMeta{
		Key:          key,
		Size:         fi.Size(),
		ETag:         fileInfoETag(fi),
		LastModified: fi.ModTime().UTC(),
	}
}

func (s *LocalFSStore) shardLock(key string) *sync.Mutex {
	idx := xxhash.Sum64String(key) & (localFSLockShards - 1)

	return &s.casLocks[idx]
}

func (s *LocalFSStore) openForRead(key string, ifMatchETag string) (*os.File, os.FileInfo, string, error) {
	if s.closed.Load() {
		return nil, nil, "", ErrClosed
	}
	cleanKey, fullPath, err := s.resolveKey(key)
	if err != nil {
		return nil, nil, "", err
	}
	lfi, err := os.Lstat(fullPath)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, nil, "", fmt.Errorf("localfs open %s: %w", key, ErrNotFound)
		}

		return nil, nil, "", fmt.Errorf("localfs lstat %s: %w", key, err)
	}
	if lfi.Mode()&os.ModeSymlink != 0 {
		return nil, nil, "", fmt.Errorf("localfs open %s: symlink not permitted: %w", key, ErrAccessDenied)
	}
	if lfi.IsDir() {
		return nil, nil, "", fmt.Errorf("localfs open %s: is directory: %w", key, ErrNotFound)
	}

	f, err := os.Open(fullPath)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, nil, "", fmt.Errorf("localfs open %s: %w", key, ErrNotFound)
		}

		return nil, nil, "", fmt.Errorf("localfs open %s: %w", key, err)
	}
	fi, err := f.Stat()
	if err != nil {
		_ = f.Close()

		return nil, nil, "", fmt.Errorf("localfs stat %s: %w", key, err)
	}
	if fi.IsDir() {
		_ = f.Close()

		return nil, nil, "", fmt.Errorf("localfs open %s: is directory: %w", key, ErrNotFound)
	}
	if ifMatchETag != "" && NormalizeETag(ifMatchETag) != fileInfoETag(fi) {
		_ = f.Close()

		return nil, nil, "", fmt.Errorf("localfs get %s: etag mismatch: %w", key, ErrPreconditionFailed)
	}

	return f, fi, cleanKey, nil
}

// Get reads the full payload and metadata for key in a single file descriptor open.
func (s *LocalFSStore) Get(ctx context.Context, key string, opts GetOptions) ([]byte, ObjectMeta, error) {
	if err := ctx.Err(); err != nil {
		return nil, ObjectMeta{}, err
	}
	if ql := QueryLimiterFrom(ctx); ql != nil {
		if err := ql.Acquire(ctx); err != nil {
			return nil, ObjectMeta{}, err
		}
		defer ql.Release()
	}

	start := time.Now()
	f, fi, cleanKey, err := s.openForRead(key, opts.IfMatchETag)
	if err != nil {
		return nil, ObjectMeta{}, err
	}
	defer func() { _ = f.Close() }()

	sz := fi.Size()
	if opts.MaxBytes > 0 && sz > opts.MaxBytes {
		return nil, ObjectMeta{}, fmt.Errorf("%w: %d bytes exceeds limit %d", ErrObjectTooLarge, sz, opts.MaxBytes)
	}
	out := make([]byte, sz)
	if sz > 0 {
		if _, err := io.ReadFull(f, out); err != nil {
			if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
				return nil, ObjectMeta{}, fmt.Errorf("localfs get %s: %w", key, ErrShortRead)
			}

			return nil, ObjectMeta{}, fmt.Errorf("localfs get %s: %w", key, err)
		}
	}

	IOStatsFrom(ctx).RecordGet(int64(len(out)), time.Since(start).Nanoseconds())

	return out, metaFromFileInfo(cleanKey, fi), nil
}

// GetTail reads up to maxBytes from the end of key without a separate Head call.
func (s *LocalFSStore) GetTail(ctx context.Context, key string, maxBytes int64, opts GetOptions) ([]byte, ObjectMeta, error) {
	if err := ctx.Err(); err != nil {
		return nil, ObjectMeta{}, err
	}
	if maxBytes <= 0 {
		return nil, ObjectMeta{}, ErrInvalidRange
	}
	if ql := QueryLimiterFrom(ctx); ql != nil {
		if err := ql.Acquire(ctx); err != nil {
			return nil, ObjectMeta{}, err
		}
		defer ql.Release()
	}

	start := time.Now()
	f, fi, cleanKey, err := s.openForRead(key, opts.IfMatchETag)
	if err != nil {
		return nil, ObjectMeta{}, err
	}
	defer func() { _ = f.Close() }()

	size := fi.Size()
	tailLen := min(size, maxBytes)
	out := make([]byte, tailLen)
	if tailLen > 0 {
		if _, err := f.ReadAt(out, size-tailLen); err != nil {
			if errors.Is(err, io.EOF) {
				return nil, ObjectMeta{}, fmt.Errorf("localfs get tail %s: %w", key, ErrShortRead)
			}

			return nil, ObjectMeta{}, fmt.Errorf("localfs get tail %s: %w", key, err)
		}
	}

	IOStatsFrom(ctx).RecordGet(int64(len(out)), time.Since(start).Nanoseconds())

	return out, metaFromFileInfo(cleanKey, fi), nil
}

// GetRange reads [r.Offset, r.Offset+r.Length) of key into dst.
func (s *LocalFSStore) GetRange(ctx context.Context, key string, r ByteRange, dst []byte, opts GetOptions) (int, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	if r.Offset < 0 || r.Length <= 0 {
		return 0, ErrInvalidRange
	}
	if int64(len(dst)) < r.Length {
		return 0, ErrBufferTooSmall
	}
	if ql := QueryLimiterFrom(ctx); ql != nil {
		if err := ql.Acquire(ctx); err != nil {
			return 0, err
		}
		defer ql.Release()
	}

	start := time.Now()
	f, fi, _, err := s.openForRead(key, opts.IfMatchETag)
	if err != nil {
		return 0, err
	}
	defer func() { _ = f.Close() }()

	size := fi.Size()
	if r.Offset >= size {
		return 0, fmt.Errorf("localfs get %s: offset %d >= size %d: %w", key, r.Offset, size, ErrShortRead)
	}
	n, rerr := f.ReadAt(dst[:r.Length], r.Offset)
	if int64(n) < r.Length {
		if rerr == nil || errors.Is(rerr, io.EOF) {
			return n, fmt.Errorf("localfs get %s: read %d of %d bytes: %w", key, n, r.Length, ErrShortRead)
		}

		return n, fmt.Errorf("localfs get %s: %w", key, rerr)
	}

	IOStatsFrom(ctx).RecordGet(int64(n), time.Since(start).Nanoseconds())

	return n, nil
}

// GetRangesCoalesced merges nearby ranges and invokes onRange for each slice.
func (s *LocalFSStore) GetRangesCoalesced(
	ctx context.Context,
	key string,
	ranges []ByteRange,
	opts GetOptions,
	onRange func(idx int, data []byte) error,
) error {
	return executeCoalescedRanges(ctx, s, &s.alignedPool, &s.coalescePool, key, ranges, opts, DefaultCoalescePolicy(opts.Class), 16, onRange)
}

func (s *LocalFSStore) writeTempFile(dir string, key string, body io.Reader, opts PutOptions, minMtimeNs int64) (string, error) {
	if err := os.MkdirAll(dir, 0o750); err != nil {
		return "", fmt.Errorf("localfs mkdir %s: %w", key, err)
	}
	tmp, err := os.CreateTemp(dir, localFSTmpPrefix+"*")
	if err != nil {
		return "", fmt.Errorf("localfs create temp %s: %w", key, err)
	}
	tmpPath := tmp.Name()
	keep := false
	defer func() {
		if !keep {
			_ = tmp.Close()
			_ = os.Remove(tmpPath)
		}
	}()

	crc := crc32.New(castagnoliTable)
	if body != nil {
		if opts.ContentLength > 0 {
			if _, cerr := io.CopyN(io.MultiWriter(tmp, crc), body, opts.ContentLength); cerr != nil {
				if errors.Is(cerr, io.EOF) || errors.Is(cerr, io.ErrUnexpectedEOF) {
					return "", fmt.Errorf("localfs put %s: %w", key, ErrShortRead)
				}

				return "", fmt.Errorf("localfs put %s: %w", key, cerr)
			}
		} else {
			if _, cerr := io.Copy(io.MultiWriter(tmp, crc), body); cerr != nil {
				return "", fmt.Errorf("localfs put %s: %w", key, cerr)
			}
		}
	} else if opts.ContentLength > 0 {
		return "", fmt.Errorf("localfs put %s: nil body with content length %d: %w", key, opts.ContentLength, ErrShortRead)
	}

	sum := crc.Sum32()
	if opts.HasCRC32C && sum != opts.CRC32C {
		return "", fmt.Errorf("localfs put %s: got crc32c %08x, want %08x: %w", key, sum, opts.CRC32C, ErrChecksumMismatch)
	}

	if minMtimeNs > 0 {
		if fi, serr := tmp.Stat(); serr == nil && fi.ModTime().UnixNano() <= minMtimeNs {
			bumped := time.Unix(0, minMtimeNs+1000)
			_ = os.Chtimes(tmpPath, bumped, bumped)
		}
	}

	if err := tmp.Sync(); err != nil {
		return "", fmt.Errorf("localfs fsync %s: %w", key, err)
	}
	if err := tmp.Close(); err != nil {
		return "", fmt.Errorf("localfs close %s: %w", key, err)
	}

	keep = true

	return tmpPath, nil
}

// Put writes key unconditionally unless opts specifies conditional flags.
func (s *LocalFSStore) Put(ctx context.Context, key string, body io.Reader, opts PutOptions) (ObjectMeta, error) {
	if err := ctx.Err(); err != nil {
		return ObjectMeta{}, err
	}
	if opts.IfNoneMatch && opts.IfMatchETag != "" {
		return ObjectMeta{}, fmt.Errorf("localfs put %s: cannot combine IfNoneMatch and IfMatchETag", key)
	}
	if opts.IfNoneMatch {
		return s.PutIfNoneMatch(ctx, key, body, opts)
	}
	if opts.IfMatchETag != "" {
		return s.PutIfMatch(ctx, key, opts.IfMatchETag, body, opts)
	}
	if s.closed.Load() {
		return ObjectMeta{}, ErrClosed
	}

	cleanKey, dstPath, err := s.resolveKey(key)
	if err != nil {
		return ObjectMeta{}, err
	}
	dir := filepath.Dir(dstPath)

	mu := s.shardLock(cleanKey)
	mu.Lock()
	defer mu.Unlock()

	var prevMtime int64
	if prevFi, serr := os.Lstat(dstPath); serr == nil {
		if prevFi.Mode()&os.ModeSymlink != 0 {
			return ObjectMeta{}, fmt.Errorf("localfs put %s: symlink not permitted: %w", key, ErrAccessDenied)
		}
		prevMtime = prevFi.ModTime().UnixNano()
	}

	tmpPath, err := s.writeTempFile(dir, cleanKey, body, opts, prevMtime)
	if err != nil {
		return ObjectMeta{}, err
	}
	defer func() { _ = os.Remove(tmpPath) }()

	if err := os.Rename(tmpPath, dstPath); err != nil {
		return ObjectMeta{}, fmt.Errorf("localfs rename %s: %w", cleanKey, err)
	}
	fsyncDir(dir)

	fi, err := os.Lstat(dstPath)
	if err != nil {
		return ObjectMeta{}, fmt.Errorf("localfs stat %s: %w", cleanKey, err)
	}

	return metaFromFileInfo(cleanKey, fi), nil
}

// PutIfNoneMatch atomically writes key only if it does not exist, writing to a
// temp file in the target directory, calling fsync, and linking into place via
// os.Link (returning ErrPreconditionFailed on EEXIST) followed by directory fsync.
func (s *LocalFSStore) PutIfNoneMatch(ctx context.Context, key string, body io.Reader, opts PutOptions) (ObjectMeta, error) {
	if err := ctx.Err(); err != nil {
		return ObjectMeta{}, err
	}
	if s.closed.Load() {
		return ObjectMeta{}, ErrClosed
	}
	cleanKey, dstPath, err := s.resolveKey(key)
	if err != nil {
		return ObjectMeta{}, err
	}
	if _, lerr := os.Lstat(dstPath); lerr == nil {
		return ObjectMeta{}, fmt.Errorf("localfs put %s: key already exists: %w", cleanKey, ErrPreconditionFailed)
	}

	dir := filepath.Dir(dstPath)
	opts.IfNoneMatch = true
	opts.IfMatchETag = ""
	tmpPath, err := s.writeTempFile(dir, cleanKey, body, opts, 0)
	if err != nil {
		return ObjectMeta{}, err
	}
	defer func() { _ = os.Remove(tmpPath) }()

	// Stat temp file before hard-linking so we hold the exact metadata of the
	// version we created even if a racing PutIfMatch immediately replaces dstPath.
	tmpFi, err := os.Lstat(tmpPath)
	if err != nil {
		return ObjectMeta{}, fmt.Errorf("localfs stat temp %s: %w", cleanKey, err)
	}

	if err := os.Link(tmpPath, dstPath); err != nil {
		if errors.Is(err, os.ErrExist) {
			return ObjectMeta{}, fmt.Errorf("localfs put %s: key already exists: %w", cleanKey, ErrPreconditionFailed)
		}

		return ObjectMeta{}, fmt.Errorf("localfs link %s: %w", cleanKey, err)
	}
	fsyncDir(dir)

	return metaFromFileInfo(cleanKey, tmpFi), nil
}

// PutIfMatch atomically replaces key only if its current ETag matches etag,
// acquiring both an in-process mutex and a cross-process advisory file lock
// before verifying ETag, fsyncing a temp file, and executing atomic os.Rename.
func (s *LocalFSStore) PutIfMatch(ctx context.Context, key string, etag string, body io.Reader, opts PutOptions) (ObjectMeta, error) {
	if err := ctx.Err(); err != nil {
		return ObjectMeta{}, err
	}
	if s.closed.Load() {
		return ObjectMeta{}, ErrClosed
	}
	wantETag := NormalizeETag(etag)
	if wantETag == "" {
		return ObjectMeta{}, fmt.Errorf("localfs put %s: empty if-match etag: %w", key, ErrPreconditionFailed)
	}
	cleanKey, dstPath, err := s.resolveKey(key)
	if err != nil {
		return ObjectMeta{}, err
	}

	dir := filepath.Dir(dstPath)
	if err := os.MkdirAll(dir, 0o750); err != nil {
		return ObjectMeta{}, fmt.Errorf("localfs mkdir %s: %w", cleanKey, err)
	}

	mu := s.shardLock(cleanKey)
	mu.Lock()
	defer mu.Unlock()

	lockPath := filepath.Join(dir, localFSLockPrefix+filepath.Base(dstPath))
	unlockFile, err := acquireFileCASLock(ctx, lockPath)
	if err != nil {
		return ObjectMeta{}, err
	}
	defer unlockFile()

	curFi, err := os.Lstat(dstPath)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return ObjectMeta{}, fmt.Errorf("localfs put %s: target missing: %w", cleanKey, ErrPreconditionFailed)
		}

		return ObjectMeta{}, fmt.Errorf("localfs stat %s: %w", cleanKey, err)
	}
	if curFi.Mode()&os.ModeSymlink != 0 {
		return ObjectMeta{}, fmt.Errorf("localfs put %s: symlink not permitted: %w", cleanKey, ErrAccessDenied)
	}
	if curFi.IsDir() || fileInfoETag(curFi) != wantETag {
		return ObjectMeta{}, fmt.Errorf("localfs put %s: etag mismatch: %w", cleanKey, ErrPreconditionFailed)
	}

	opts.IfNoneMatch = false
	opts.IfMatchETag = wantETag
	tmpPath, err := s.writeTempFile(dir, cleanKey, body, opts, curFi.ModTime().UnixNano())
	if err != nil {
		return ObjectMeta{}, err
	}
	defer func() { _ = os.Remove(tmpPath) }()

	tmpFi, err := os.Lstat(tmpPath)
	if err != nil {
		return ObjectMeta{}, fmt.Errorf("localfs stat temp %s: %w", cleanKey, err)
	}

	if err := os.Rename(tmpPath, dstPath); err != nil {
		return ObjectMeta{}, fmt.Errorf("localfs rename %s: %w", cleanKey, err)
	}
	fsyncDir(dir)

	return metaFromFileInfo(cleanKey, tmpFi), nil
}

// Head returns metadata for key without reading its payload.
func (s *LocalFSStore) Head(ctx context.Context, key string) (ObjectMeta, error) {
	if err := ctx.Err(); err != nil {
		return ObjectMeta{}, err
	}
	if s.closed.Load() {
		return ObjectMeta{}, ErrClosed
	}
	cleanKey, fullPath, err := s.resolveKey(key)
	if err != nil {
		return ObjectMeta{}, err
	}
	fi, err := os.Lstat(fullPath)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return ObjectMeta{}, fmt.Errorf("localfs head %s: %w", key, ErrNotFound)
		}

		return ObjectMeta{}, fmt.Errorf("localfs head %s: %w", key, err)
	}
	if fi.Mode()&os.ModeSymlink != 0 {
		return ObjectMeta{}, fmt.Errorf("localfs head %s: symlink not permitted: %w", key, ErrAccessDenied)
	}
	if fi.IsDir() {
		return ObjectMeta{}, fmt.Errorf("localfs head %s: is directory: %w", key, ErrNotFound)
	}

	return metaFromFileInfo(cleanKey, fi), nil
}

// List invokes fn in lexicographical key order for every object matching prefix.
func (s *LocalFSStore) List(ctx context.Context, prefix string, fn func(ObjectMeta) error) error {
	return s.ListAfter(ctx, prefix, "", fn)
}

// ListAfter invokes fn in lexicographical key order for every object matching
// prefix with key > startAfter.
func (s *LocalFSStore) ListAfter(ctx context.Context, prefix, startAfter string, fn func(ObjectMeta) error) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if s.closed.Load() {
		return ErrClosed
	}
	if strings.HasPrefix(prefix, "/") || strings.Contains(prefix, "..") || strings.IndexByte(prefix, '\\') >= 0 {
		return nil
	}

	// Narrow directory walk to the deepest static directory prefix of prefix.
	walkRoot := s.root
	if slash := strings.LastIndexByte(prefix, '/'); slash > 0 {
		subDir := prefix[:slash]
		if _, fullDir, err := s.resolveKey(subDir); err == nil {
			if fi, serr := os.Lstat(fullDir); serr != nil {
				if errors.Is(serr, os.ErrNotExist) {
					return nil
				}
			} else if fi.IsDir() {
				walkRoot = fullDir
			}
		}
	}

	var metas []ObjectMeta
	walkErr := filepath.WalkDir(walkRoot, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			if errors.Is(err, os.ErrNotExist) {
				return nil
			}

			return err
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		name := d.Name()
		if isInternalLocalFSName(name) {
			if d.IsDir() {
				return filepath.SkipDir
			}

			return nil
		}
		if d.Type()&os.ModeSymlink != 0 {
			return nil
		}
		if d.IsDir() {
			if p != s.root {
				rel, rerr := filepath.Rel(s.root, p)
				if rerr == nil {
					dirPrefix := filepath.ToSlash(rel) + "/"
					if prefix != "" && !strings.HasPrefix(dirPrefix, prefix) && !strings.HasPrefix(prefix, dirPrefix) {
						return filepath.SkipDir
					}
				}
			}

			return nil
		}
		rel, rerr := filepath.Rel(s.root, p)
		if rerr != nil {
			return nil
		}
		key := filepath.ToSlash(rel)
		if !strings.HasPrefix(key, prefix) || (startAfter != "" && key <= startAfter) {
			return nil
		}
		fi, ierr := d.Info()
		if ierr != nil {
			if errors.Is(ierr, os.ErrNotExist) {
				return nil
			}

			return ierr
		}
		metas = append(metas, metaFromFileInfo(key, fi))

		return nil
	})
	if walkErr != nil {
		return walkErr
	}

	slices.SortFunc(metas, func(a, b ObjectMeta) int {
		return strings.Compare(a.Key, b.Key)
	})
	for _, meta := range metas {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := fn(meta); err != nil {
			return err
		}
	}

	return nil
}

// Delete removes key idempotently.
func (s *LocalFSStore) Delete(ctx context.Context, key string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if s.closed.Load() {
		return ErrClosed
	}
	_, fullPath, err := s.resolveKey(key)
	if err != nil {
		return err
	}
	if err := os.Remove(fullPath); err != nil && !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("localfs delete %s: %w", key, err)
	}

	return nil
}

// DeleteBatch removes keys idempotently.
func (s *LocalFSStore) DeleteBatch(ctx context.Context, keys []string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if s.closed.Load() {
		return ErrClosed
	}
	for _, k := range keys {
		if err := s.Delete(ctx, k); err != nil {
			return err
		}
	}

	return nil
}

// Close marks s closed; subsequent operations return ErrClosed.
func (s *LocalFSStore) Close() error {
	s.closed.Store(true)

	return nil
}
