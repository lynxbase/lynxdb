package backup

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"hash"
	"io"
	"os"
	"path"
	"slices"
	"strings"

	"github.com/lynxbase/lynxdb/pkg/colstore/part"
	"github.com/lynxbase/lynxdb/pkg/colstore/tier"
	"github.com/lynxbase/lynxdb/pkg/mem"
	"github.com/lynxbase/lynxdb/pkg/objstore"
	"github.com/lynxbase/lynxdb/pkg/objstore/s3"
)

// s3Target stores backups inside an S3-compatible bucket/prefix via pkg/objstore.
type s3Target struct {
	store     objstore.Store
	prefix    string // normalized without leading/trailing slash
	owned     bool
}

func openS3Target(ctx context.Context, t Target) (*s3Target, error) {
	if t.ObjStore != nil {
		prefix := ""
		if strings.HasPrefix(t.S3Prefix, "s3://") {
			_, p, err := s3.ParseURI(t.S3Prefix)
			if err != nil {
				return nil, fmt.Errorf("%w: %v", ErrInvalidTarget, err)
			}
			prefix = strings.Trim(p, "/")
		} else {
			prefix = strings.Trim(t.S3Prefix, "/")
		}
		return &s3Target{store: t.ObjStore, prefix: prefix, owned: false}, nil
	}

	var cfg s3.Config
	if t.S3Config != nil {
		cfg = *t.S3Config
	}
	cfg.URI = t.S3Prefix
	client, err := s3.New(ctx, cfg)
	if err != nil {
		return nil, fmt.Errorf("backup: open s3 target %s: %w", t.S3Prefix, err)
	}
	return &s3Target{store: client, prefix: "", owned: true}, nil
}

func (s *s3Target) Close() error {
	if s.owned && s.store != nil {
		return s.store.Close()
	}
	return nil
}

func (s *s3Target) key(rel string) string {
	rel = strings.TrimLeft(rel, "/")
	if s.prefix == "" {
		return rel
	}
	return s.prefix + "/" + rel
}

func (s *s3Target) EnsureLayout(_ context.Context) error { return nil }

func (s *s3Target) SyncPartsDir(_ context.Context) error { return nil }

func (s *s3Target) ListExistingParts(ctx context.Context) (map[string]partObjectInfo, error) {
	out := make(map[string]partObjectInfo)
	pfx := s.key("parts/")
	err := s.store.List(ctx, pfx, func(meta objstore.ObjectMeta) error {
		rel := strings.TrimPrefix(meta.Key, pfx)
		if !validPartName(rel) {
			return nil
		}
		out[rel] = partObjectInfo{
			Size: meta.Size,
			ETag: objstore.NormalizeETag(meta.ETag),
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

// singlePassPartReader wraps an open local *os.File so S3 Put computes SHA-256
// in a single pass while reading, paces bandwidth, and drops page cache every
// CopyBufferSize bytes (Linux FADV_DONTNEED).
type singlePassPartReader struct {
	ctx     context.Context
	f       *os.File
	size    int64
	off     int64
	dropped int64
	shaH    hash.Hash
	budget  *tier.StorageIOBudget
}

func (r *singlePassPartReader) Read(p []byte) (int, error) {
	if r.off >= r.size {
		return 0, io.EOF
	}
	if err := r.ctx.Err(); err != nil {
		return 0, err
	}
	rem := r.size - r.off
	if int64(len(p)) > rem {
		p = p[:rem]
	}
	n, err := r.f.ReadAt(p, r.off)
	if n > 0 {
		_, _ = r.shaH.Write(p[:n])
		r.off += int64(n)
		if r.off-r.dropped >= tier.CopyBufferSize {
			tier.DropFileCacheRange(r.f, r.dropped, r.off-r.dropped)
			r.dropped = r.off
		}
		if perr := r.budget.Pace(r.ctx, int64(n)); perr != nil {
			return n, perr
		}
	}
	if r.off >= r.size && err == nil {
		if r.off > r.dropped {
			tier.DropFileCacheRange(r.f, r.dropped, r.off-r.dropped)
			r.dropped = r.off
		}
		return n, io.EOF
	}
	return n, err
}

// uploadLocalFileSinglePass streams srcPath to store under key in a single read
// pass, computing SHA-256 while streaming and dropping kernel page cache as
// chunks are read.
func uploadLocalFileSinglePass(
	ctx context.Context,
	store objstore.Store,
	key, srcPath string,
	expectedSize int64,
	budget *tier.StorageIOBudget,
) (objstore.ObjectMeta, [32]byte, error) {
	src, err := os.Open(srcPath)
	if err != nil {
		return objstore.ObjectMeta{}, [32]byte{}, err
	}
	defer src.Close()
	tier.AdviseFileSequential(src)

	fi, err := src.Stat()
	if err != nil {
		return objstore.ObjectMeta{}, [32]byte{}, err
	}
	size := fi.Size()
	if expectedSize > 0 && size != expectedSize {
		return objstore.ObjectMeta{}, [32]byte{}, fmt.Errorf("backup: size mismatch for %s: file=%d want=%d", srcPath, size, expectedSize)
	}

	putCtx := ctx
	if budget != nil && budget.Pool() != nil && mem.BudgetFrom(ctx) == nil {
		putCtx = mem.WithBudget(ctx, mem.NewBudgetWithPool(0, budget.Pool(), nil))
	}

	r := &singlePassPartReader{
		ctx:    ctx,
		f:      src,
		size:   size,
		shaH:   sha256.New(),
		budget: budget,
	}
	meta, err := store.Put(putCtx, key, r, objstore.PutOptions{
		ContentType:   "application/octet-stream",
		ContentLength: size,
	})
	if err != nil {
		return objstore.ObjectMeta{}, [32]byte{}, err
	}
	if r.off != size {
		return objstore.ObjectMeta{}, [32]byte{}, fmt.Errorf("backup: short upload read for %s: read %d want %d", srcPath, r.off, size)
	}
	if meta.Size == 0 {
		meta.Size = size
	}
	var sum [32]byte
	r.shaH.Sum(sum[:0])
	return meta, sum, nil
}

func (s *s3Target) WritePartFromLocal(
	ctx context.Context,
	poolName, srcPath string,
	expectedSize int64,
	budget *tier.StorageIOBudget,
) (partWriteResult, error) {
	if !validPartName(poolName) {
		return partWriteResult{}, fmt.Errorf("%w: %q", ErrInvalidName, poolName)
	}
	meta, sum, err := uploadLocalFileSinglePass(ctx, s.store, s.key(partRelPath(poolName)), srcPath, expectedSize, budget)
	if err != nil {
		return partWriteResult{}, err
	}
	return partWriteResult{
		Size:   meta.Size,
		SHA256: sum,
		ETag:   objstore.NormalizeETag(meta.ETag),
	}, nil
}

func (s *s3Target) WritePartFromS3(
	ctx context.Context,
	poolName string,
	srcStore objstore.Store,
	srcKey string,
	expectedSize int64,
	expectedETag string,
	expectedSHA256 [32]byte,
	budget *tier.StorageIOBudget,
) (partWriteResult, error) {
	if !validPartName(poolName) {
		return partWriteResult{}, fmt.Errorf("%w: %q", ErrInvalidName, poolName)
	}
	if srcStore == nil {
		return partWriteResult{}, fmt.Errorf("backup: nil source object store for %s", srcKey)
	}
	dstKey := s.key(partRelPath(poolName))

	// Fast path: server-side S3 CopyObject / UploadPartCopy (0 bytes egress).
	if objstore.SameProvider(srcStore, s.store) {
		if copier, ok := s.store.(objstore.ObjectCopier); ok {
			srcBucket := ""
			srcFullKey := srcKey
			if bi, ok := objstore.UnwrapStore(srcStore).(objstore.BucketInfo); ok {
				srcBucket = bi.BucketName()
				srcFullKey = bi.FullKey(srcKey)
			}
			meta, err := copier.CopyObject(ctx, srcBucket, srcFullKey, dstKey, objstore.CopyOptions{
				SourceSize:  expectedSize,
				SourceETag:  expectedETag,
				ContentType: "application/octet-stream",
			})
			if err == nil {
				return partWriteResult{
					Size:   max(meta.Size, expectedSize),
					SHA256: expectedSHA256,
					ETag:   objstore.NormalizeETag(meta.ETag),
				}, nil
			}
		}
	}

	// Cross-provider / cross-region fallback: stream ranged GET -> PUT.
	size := expectedSize
	if size <= 0 {
		meta, err := srcStore.Head(ctx, srcKey)
		if err != nil {
			return partWriteResult{}, err
		}
		size = meta.Size
		if expectedETag == "" {
			expectedETag = meta.ETag
		}
	}

	pr, pw := io.Pipe()
	shaH := sha256.New()
	copyErrCh := make(chan error, 1)
	go func() {
		bufPtr, berr := budget.AcquireBuf(ctx)
		if berr != nil {
			_ = pw.CloseWithError(berr)
			copyErrCh <- berr
			return
		}
		defer budget.ReleaseBuf(bufPtr)
		buf := *bufPtr
		var off int64
		for off < size {
			if err := ctx.Err(); err != nil {
				_ = pw.CloseWithError(err)
				copyErrCh <- err
				return
			}
			chunkLen := min(int64(len(buf)), size-off)
			n, rerr := srcStore.GetRange(ctx, srcKey, objstore.ByteRange{Offset: off, Length: chunkLen}, buf[:chunkLen], objstore.GetOptions{
				IfMatchETag: expectedETag,
				Class:       objstore.ClassColumnar,
			})
			if rerr != nil {
				_ = pw.CloseWithError(rerr)
				copyErrCh <- rerr
				return
			}
			_, _ = shaH.Write(buf[:n])
			if _, werr := pw.Write(buf[:n]); werr != nil {
				copyErrCh <- werr
				return
			}
			off += int64(n)
			if perr := budget.Pace(ctx, int64(n)); perr != nil {
				_ = pw.CloseWithError(perr)
				copyErrCh <- perr
				return
			}
		}
		_ = pw.Close()
		copyErrCh <- nil
	}()

	putCtx := ctx
	if budget != nil && budget.Pool() != nil && mem.BudgetFrom(ctx) == nil {
		putCtx = mem.WithBudget(ctx, mem.NewBudgetWithPool(0, budget.Pool(), nil))
	}
	meta, putErr := s.store.Put(putCtx, dstKey, pr, objstore.PutOptions{
		ContentType:   "application/octet-stream",
		ContentLength: size,
	})
	_ = pr.Close()
	readErr := <-copyErrCh
	if putErr != nil {
		return partWriteResult{}, putErr
	}
	if readErr != nil {
		return partWriteResult{}, readErr
	}
	var sum [32]byte
	shaH.Sum(sum[:0])
	if expectedSHA256 != ([32]byte{}) && sum != expectedSHA256 {
		_ = s.store.Delete(context.WithoutCancel(ctx), dstKey)
		return partWriteResult{}, fmt.Errorf("%w: s3 part %s sha256 mismatch", ErrCorruptBackup, srcKey)
	}
	return partWriteResult{
		Size:   size,
		SHA256: sum,
		ETag:   objstore.NormalizeETag(meta.ETag),
	}, nil
}

func (s *s3Target) ReadPartToLocal(
	ctx context.Context,
	poolName, dstPath string,
	expectedSize int64,
	expectedSHA256 [32]byte,
	budget *tier.StorageIOBudget,
) (int64, error) {
	if !validPartName(poolName) {
		return 0, fmt.Errorf("%w: %q", ErrInvalidName, poolName)
	}
	srcKey := s.key(partRelPath(poolName))
	meta, err := s.store.Head(ctx, srcKey)
	if err != nil {
		return 0, fmt.Errorf("%w: part %s: %v", ErrCorruptBackup, poolName, err)
	}
	if expectedSize > 0 && meta.Size != expectedSize {
		return 0, fmt.Errorf("%w: part %s size=%d want=%d", ErrCorruptBackup, poolName, meta.Size, expectedSize)
	}
	size := meta.Size

	dst, err := os.OpenFile(dstPath, os.O_CREATE|os.O_TRUNC|os.O_RDWR, 0o644)
	if err != nil {
		return 0, err
	}
	cleanup := true
	defer func() {
		if cleanup {
			_ = dst.Close()
			_ = os.Remove(dstPath)
		}
	}()

	bufPtr, err := budget.AcquireBuf(ctx)
	if err != nil {
		return 0, err
	}
	defer budget.ReleaseBuf(bufPtr)
	buf := *bufPtr

	shaH := sha256.New()
	var off int64
	var hdr [lxptHeaderSize]byte
	hdrHave := 0
	for off < size {
		if err := ctx.Err(); err != nil {
			return 0, err
		}
		chunkLen := min(int64(len(buf)), size-off)
		n, rerr := s.store.GetRange(ctx, srcKey, objstore.ByteRange{Offset: off, Length: chunkLen}, buf[:chunkLen], objstore.GetOptions{
			IfMatchETag: meta.ETag,
			Class:       objstore.ClassColumnar,
		})
		if rerr != nil {
			return 0, fmt.Errorf("%w: read part %s: %v", ErrCorruptBackup, poolName, rerr)
		}
		if hdrHave < lxptHeaderSize {
			hdrHave += copy(hdr[hdrHave:], buf[:n])
		}
		_, _ = shaH.Write(buf[:n])
		nw, werr := dst.Write(buf[:n])
		if werr != nil {
			return 0, werr
		}
		if nw != n {
			return 0, io.ErrShortWrite
		}
		tier.StartWriteback(dst, off, int64(nw))
		off += int64(nw)
		if perr := budget.Pace(ctx, int64(nw)); perr != nil {
			return 0, perr
		}
	}
	if hdrHave < lxptHeaderSize {
		return 0, fmt.Errorf("%w: part %s truncated LXPT header", ErrCorruptBackup, poolName)
	}
	if err := verifyLXPTHeader(hdr[:]); err != nil {
		return 0, fmt.Errorf("%s: %w", poolName, err)
	}
	var sum [32]byte
	shaH.Sum(sum[:0])
	if expectedSHA256 != ([32]byte{}) && sum != expectedSHA256 {
		return 0, fmt.Errorf("%w: part %s sha256 mismatch: got %s want %s",
			ErrCorruptBackup, poolName, hex.EncodeToString(sum[:]), hex.EncodeToString(expectedSHA256[:]))
	}
	if err := verifyOpenPartFooterWithBuf(dst, poolName, size, buf); err != nil {
		return 0, err
	}
	if err := dst.Sync(); err != nil {
		return 0, err
	}
	if err := dst.Close(); err != nil {
		return 0, err
	}
	cleanup = false
	return size, nil
}

func (s *s3Target) CopyPartToS3(
	ctx context.Context,
	poolName string,
	dstStore objstore.Store,
	dstKey string,
	expectedSize int64,
	expectedSHA256 [32]byte,
	expectedETag string,
	budget *tier.StorageIOBudget,
) (objstore.ObjectMeta, error) {
	if !validPartName(poolName) {
		return objstore.ObjectMeta{}, fmt.Errorf("%w: %q", ErrInvalidName, poolName)
	}
	// Verify integrity of the source backup part before publishing into the live index.
	if err := s.VerifyPart(ctx, poolName, expectedSize, expectedSHA256, expectedETag, budget); err != nil {
		return objstore.ObjectMeta{}, err
	}
	srcKey := s.key(partRelPath(poolName))
	if objstore.SameProvider(s.store, dstStore) {
		if copier, ok := dstStore.(objstore.ObjectCopier); ok {
			srcBucket := ""
			srcFullKey := srcKey
			if bi, ok := objstore.UnwrapStore(s.store).(objstore.BucketInfo); ok {
				srcBucket = bi.BucketName()
				srcFullKey = bi.FullKey(srcKey)
			}
			meta, err := copier.CopyObject(ctx, srcBucket, srcFullKey, dstKey, objstore.CopyOptions{
				SourceSize:  expectedSize,
				SourceETag:  expectedETag,
				ContentType: "application/octet-stream",
			})
			if err == nil {
				return meta, nil
			}
		}
	}
	// Fallback: stream through dstTarget helper.
	tmpTarget := &s3Target{store: dstStore}
	res, err := tmpTarget.streamCopyFromStore(ctx, s.store, srcKey, dstKey, expectedSize, expectedETag, expectedSHA256, budget)
	if err != nil {
		return objstore.ObjectMeta{}, err
	}
	return objstore.ObjectMeta{Key: dstKey, Size: res.Size, ETag: res.ETag}, nil
}

func (s *s3Target) streamCopyFromStore(
	ctx context.Context,
	srcStore objstore.Store,
	srcKey, dstKey string,
	expectedSize int64,
	expectedETag string,
	expectedSHA256 [32]byte,
	budget *tier.StorageIOBudget,
) (partWriteResult, error) {
	pr, pw := io.Pipe()
	shaH := sha256.New()
	errCh := make(chan error, 1)
	go func() {
		bufPtr, berr := budget.AcquireBuf(ctx)
		if berr != nil {
			_ = pw.CloseWithError(berr)
			errCh <- berr
			return
		}
		defer budget.ReleaseBuf(bufPtr)
		buf := *bufPtr
		var off int64
		for off < expectedSize {
			chunkLen := min(int64(len(buf)), expectedSize-off)
			n, rerr := srcStore.GetRange(ctx, srcKey, objstore.ByteRange{Offset: off, Length: chunkLen}, buf[:chunkLen], objstore.GetOptions{
				IfMatchETag: expectedETag,
				Class:       objstore.ClassColumnar,
			})
			if rerr != nil {
				_ = pw.CloseWithError(rerr)
				errCh <- rerr
				return
			}
			_, _ = shaH.Write(buf[:n])
			if _, werr := pw.Write(buf[:n]); werr != nil {
				errCh <- werr
				return
			}
			off += int64(n)
			if perr := budget.Pace(ctx, int64(n)); perr != nil {
				_ = pw.CloseWithError(perr)
				errCh <- perr
				return
			}
		}
		_ = pw.Close()
		errCh <- nil
	}()
	meta, putErr := s.store.Put(ctx, dstKey, pr, objstore.PutOptions{
		ContentType:   "application/octet-stream",
		ContentLength: expectedSize,
	})
	_ = pr.Close()
	rerr := <-errCh
	if putErr != nil {
		return partWriteResult{}, putErr
	}
	if rerr != nil {
		return partWriteResult{}, rerr
	}
	var sum [32]byte
	shaH.Sum(sum[:0])
	if expectedSHA256 != ([32]byte{}) && sum != expectedSHA256 {
		return partWriteResult{}, fmt.Errorf("%w: sha256 mismatch", ErrCorruptBackup)
	}
	return partWriteResult{Size: expectedSize, SHA256: sum, ETag: objstore.NormalizeETag(meta.ETag)}, nil
}

func (s *s3Target) VerifyPart(
	ctx context.Context,
	poolName string,
	expectedSize int64,
	expectedSHA256 [32]byte,
	expectedETag string,
	budget *tier.StorageIOBudget,
) error {
	if !validPartName(poolName) {
		return fmt.Errorf("%w: %q", ErrInvalidName, poolName)
	}
	key := s.key(partRelPath(poolName))
	meta, err := s.store.Head(ctx, key)
	if err != nil {
		return fmt.Errorf("%w: part %s: %v", ErrCorruptBackup, poolName, err)
	}
	if expectedSize > 0 && meta.Size != expectedSize {
		return fmt.Errorf("%w: part %s size=%d want=%d", ErrCorruptBackup, poolName, meta.Size, expectedSize)
	}
	if expectedETag != "" && isSinglePartETag(expectedETag) && isSinglePartETag(meta.ETag) &&
		objstore.NormalizeETag(meta.ETag) != objstore.NormalizeETag(expectedETag) {
		return fmt.Errorf("%w: part %s etag=%q want=%q", ErrCorruptBackup, poolName, meta.ETag, expectedETag)
	}
	size := meta.Size
	if size < lxptHeaderSize+lxptTrailerSize {
		return fmt.Errorf("%w: part %s too small (%d bytes)", ErrCorruptBackup, poolName, size)
	}

	// Read trailer + footer and verify LXPT v1 CRC32C and section table.
	var tr [lxptTrailerSize]byte
	if _, err := s.store.GetRange(ctx, key, objstore.ByteRange{Offset: size - lxptTrailerSize, Length: lxptTrailerSize}, tr[:], objstore.GetOptions{
		IfMatchETag: meta.ETag,
		Class:       objstore.ClassMetadata,
	}); err != nil {
		return fmt.Errorf("%w: read trailer %s: %v", ErrCorruptBackup, poolName, err)
	}
	hint, err := part.ParseTailHint(tr[:], size)
	if err != nil {
		return fmt.Errorf("%w: invalid trailer %s: %v", ErrCorruptBackup, poolName, err)
	}
	tailLen := size - hint.FooterOff
	if hint.FooterOff < 0 || tailLen <= 0 || tailLen > size {
		return fmt.Errorf("%w: invalid footer range in %s", ErrCorruptBackup, poolName)
	}
	tailBuf := make([]byte, tailLen)
	if _, err := s.store.GetRange(ctx, key, objstore.ByteRange{Offset: hint.FooterOff, Length: tailLen}, tailBuf, objstore.GetOptions{
		IfMatchETag: meta.ETag,
		Class:       objstore.ClassMetadata,
	}); err != nil {
		return fmt.Errorf("%w: read footer %s: %v", ErrCorruptBackup, poolName, err)
	}
	p, err := part.OpenTail(tailBuf, size)
	if err != nil {
		return fmt.Errorf("%w: open footer %s: %v", ErrCorruptBackup, poolName, err)
	}
	_ = p.Close()

	// Stream entire object in pooled chunks to verify LXPT header and SHA-256.
	bufPtr, err := budget.AcquireBuf(ctx)
	if err != nil {
		return err
	}
	defer budget.ReleaseBuf(bufPtr)
	buf := *bufPtr

	shaH := sha256.New()
	var off int64
	for off < size {
		if err := ctx.Err(); err != nil {
			return err
		}
		chunkLen := min(int64(len(buf)), size-off)
		n, rerr := s.store.GetRange(ctx, key, objstore.ByteRange{Offset: off, Length: chunkLen}, buf[:chunkLen], objstore.GetOptions{
			IfMatchETag: meta.ETag,
			Class:       objstore.ClassColumnar,
		})
		if rerr != nil {
			return fmt.Errorf("%w: stream %s: %v", ErrCorruptBackup, poolName, rerr)
		}
		if off == 0 {
			if err := verifyLXPTHeader(buf[:n]); err != nil {
				return fmt.Errorf("%s: %w", poolName, err)
			}
		}
		_, _ = shaH.Write(buf[:n])
		off += int64(n)
	}
	if expectedSHA256 != ([32]byte{}) {
		var got [32]byte
		shaH.Sum(got[:0])
		if got != expectedSHA256 {
			return fmt.Errorf("%w: part %s sha256 mismatch: got %s want %s",
				ErrCorruptBackup, poolName, hex.EncodeToString(got[:]), hex.EncodeToString(expectedSHA256[:]))
		}
	}
	return nil
}

func (s *s3Target) WriteFileAtomic(ctx context.Context, relPath string, data []byte) error {
	if _, err := splitSafeRelPath(relPath); err != nil {
		return err
	}
	ct := "application/octet-stream"
	if strings.HasSuffix(relPath, ".json") {
		ct = "application/json"
	}
	key := s.key(relPath)
	if path.Base(relPath) == "backup.json" {
		_, err := s.store.PutIfNoneMatch(ctx, key, bytes.NewReader(data), objstore.PutOptions{
			ContentType:   ct,
			ContentLength: int64(len(data)),
		})
		return err
	}
	_, err := s.store.Put(ctx, key, bytes.NewReader(data), objstore.PutOptions{
		ContentType:   ct,
		ContentLength: int64(len(data)),
	})
	return err
}

func (s *s3Target) ReadFile(ctx context.Context, relPath string) ([]byte, error) {
	if _, err := splitSafeRelPath(relPath); err != nil {
		return nil, err
	}
	data, _, err := objstore.GetObject(ctx, s.store, s.key(relPath), objstore.GetOptions{
		Class: objstore.ClassMetadata,
	})
	return data, err
}

func (s *s3Target) ListBackupIDs(ctx context.Context) ([]string, error) {
	pfx := s.key("backups/")
	var ids []string
	err := s.store.List(ctx, pfx, func(meta objstore.ObjectMeta) error {
		rel := strings.TrimPrefix(meta.Key, pfx)
		parts := strings.Split(rel, "/")
		if len(parts) == 2 && parts[1] == "backup.json" && validBackupID(parts[0]) {
			ids = append(ids, parts[0])
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	slices.Sort(ids)
	slices.Reverse(ids)
	return ids, nil
}
