package backup

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"github.com/lynxbase/lynxdb/pkg/colstore/manifest"
	"github.com/lynxbase/lynxdb/pkg/colstore/tier"
	"github.com/lynxbase/lynxdb/pkg/objstore"
)

// localTarget stores backups inside a local directory guarded by os.Root so
// path traversal and symlink escapes out of the backup root are impossible.
type localTarget struct {
	dir  string
	root *os.Root
}

func openLocalTarget(dir string, create bool) (*localTarget, error) {
	clean := filepath.Clean(dir)
	if create {
		if err := os.MkdirAll(clean, 0o755); err != nil {
			return nil, fmt.Errorf("backup: create target dir %s: %w", clean, err)
		}
	}
	root, err := os.OpenRoot(clean)
	if err != nil {
		return nil, fmt.Errorf("backup: open target dir %s: %w", clean, err)
	}
	return &localTarget{dir: clean, root: root}, nil
}

func (l *localTarget) Close() error {
	if l.root != nil {
		return l.root.Close()
	}
	return nil
}

func (l *localTarget) EnsureLayout(_ context.Context) error {
	for _, sub := range []string{"backups", "parts"} {
		if err := l.mkdirAll(sub); err != nil {
			return err
		}
	}
	return nil
}

func (l *localTarget) mkdirAll(rel string) error {
	segs, err := splitSafeRelPath(rel)
	if err != nil {
		return err
	}
	cur := ""
	for _, seg := range segs {
		if cur == "" {
			cur = seg
		} else {
			cur = cur + "/" + seg
		}
		if err := l.root.Mkdir(cur, 0o755); err != nil && !errors.Is(err, os.ErrExist) {
			return fmt.Errorf("backup: mkdir %s: %w", cur, err)
		}
	}
	return nil
}

func (l *localTarget) syncRelDir(rel string) error {
	if rel == "" {
		rel = "."
	}
	f, err := l.root.Open(rel)
	if err != nil {
		return err
	}
	serr := f.Sync()
	_ = f.Close()
	return serr
}

func (l *localTarget) ListExistingParts(_ context.Context) (map[string]partObjectInfo, error) {
	out := make(map[string]partObjectInfo)
	f, err := l.root.Open("parts")
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return out, nil
		}
		return nil, err
	}
	defer f.Close()
	entries, err := f.ReadDir(-1)
	if err != nil {
		return nil, err
	}
	for _, e := range entries {
		if e.IsDir() || !validPartName(e.Name()) {
			continue
		}
		info, ierr := e.Info()
		if ierr != nil {
			continue
		}
		out[e.Name()] = partObjectInfo{Size: info.Size()}
	}
	return out, nil
}

func (l *localTarget) WritePartFromLocal(
	ctx context.Context,
	poolName, srcPath string,
	expectedSize int64,
	budget *tier.StorageIOBudget,
) (partWriteResult, error) {
	if !validPartName(poolName) {
		return partWriteResult{}, fmt.Errorf("%w: %q", ErrInvalidName, poolName)
	}
	if err := l.mkdirAll("parts"); err != nil {
		return partWriteResult{}, err
	}
	src, err := os.Open(srcPath)
	if err != nil {
		return partWriteResult{}, err
	}
	defer src.Close()
	tier.AdviseFileSequential(src)

	tmpRel := "parts/." + poolName + "." + manifest.NewULID() + ".tmp"
	dstRel := "parts/" + poolName
	dst, err := l.root.OpenFile(tmpRel, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o644)
	if err != nil {
		return partWriteResult{}, err
	}
	cleanup := true
	defer func() {
		if cleanup {
			_ = dst.Close()
			_ = l.root.Remove(tmpRel)
		}
	}()

	bufPtr, err := budget.AcquireBuf(ctx)
	if err != nil {
		return partWriteResult{}, err
	}
	defer budget.ReleaseBuf(bufPtr)
	buf := *bufPtr

	shaH := sha256.New()
	var written, begun int64
	for {
		if err := ctx.Err(); err != nil {
			return partWriteResult{}, err
		}
		n, rerr := src.Read(buf)
		if n > 0 {
			chunk := buf[:n]
			_, _ = shaH.Write(chunk)
			nw, werr := dst.Write(chunk)
			written += int64(nw)
			if werr != nil {
				return partWriteResult{}, werr
			}
			if nw != n {
				return partWriteResult{}, io.ErrShortWrite
			}
			if written-begun >= tier.CopyBufferSize {
				step := written - begun
				tier.StartWriteback(dst, begun, step)
				tier.DropFileCacheRange(src, begun, step)
				begun = written
			}
			if perr := budget.Pace(ctx, int64(nw)); perr != nil {
				return partWriteResult{}, perr
			}
		}
		if rerr == io.EOF {
			break
		}
		if rerr != nil {
			return partWriteResult{}, rerr
		}
	}
	if expectedSize > 0 && written != expectedSize {
		return partWriteResult{}, fmt.Errorf("backup: short copy for %s: copied %d want %d", srcPath, written, expectedSize)
	}
	if written > begun {
		tier.StartWriteback(dst, begun, written-begun)
		tier.DropFileCacheRange(src, begun, written-begun)
	}
	if err := dst.Sync(); err != nil {
		return partWriteResult{}, err
	}
	tier.DropFileCacheRange(dst, 0, written)
	if err := dst.Close(); err != nil {
		return partWriteResult{}, err
	}
	if err := l.root.Rename(tmpRel, dstRel); err != nil {
		return partWriteResult{}, err
	}
	cleanup = false

	var sum [32]byte
	shaH.Sum(sum[:0])
	return partWriteResult{Size: written, SHA256: sum}, nil
}

func (l *localTarget) SyncPartsDir(_ context.Context) error {
	return l.syncRelDir("parts")
}

func (l *localTarget) WritePartFromS3(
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
	if err := l.mkdirAll("parts"); err != nil {
		return partWriteResult{}, err
	}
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

	tmpRel := "parts/." + poolName + "." + manifest.NewULID() + ".tmp"
	dstRel := "parts/" + poolName
	dst, err := l.root.OpenFile(tmpRel, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o644)
	if err != nil {
		return partWriteResult{}, err
	}
	cleanup := true
	defer func() {
		if cleanup {
			_ = dst.Close()
			_ = l.root.Remove(tmpRel)
		}
	}()

	bufPtr, err := budget.AcquireBuf(ctx)
	if err != nil {
		return partWriteResult{}, err
	}
	defer budget.ReleaseBuf(bufPtr)
	buf := *bufPtr

	shaH := sha256.New()
	var off int64
	for off < size {
		if err := ctx.Err(); err != nil {
			return partWriteResult{}, err
		}
		chunkLen := min(int64(len(buf)), size-off)
		n, rerr := srcStore.GetRange(ctx, srcKey, objstore.ByteRange{Offset: off, Length: chunkLen}, buf[:chunkLen], objstore.GetOptions{
			IfMatchETag: expectedETag,
			Class:       objstore.ClassColumnar,
		})
		if rerr != nil {
			return partWriteResult{}, rerr
		}
		chunk := buf[:n]
		_, _ = shaH.Write(chunk)
		nw, werr := dst.Write(chunk)
		if werr != nil {
			return partWriteResult{}, werr
		}
		if nw != n {
			return partWriteResult{}, io.ErrShortWrite
		}
		tier.StartWriteback(dst, off, int64(nw))
		off += int64(nw)
		if perr := budget.Pace(ctx, int64(nw)); perr != nil {
			return partWriteResult{}, perr
		}
	}

	var sum [32]byte
	shaH.Sum(sum[:0])
	if expectedSHA256 != ([32]byte{}) && sum != expectedSHA256 {
		return partWriteResult{}, fmt.Errorf("%w: s3 part %s sha256 mismatch: got %s want %s",
			ErrCorruptBackup, srcKey, hex.EncodeToString(sum[:]), hex.EncodeToString(expectedSHA256[:]))
	}
	if err := dst.Sync(); err != nil {
		return partWriteResult{}, err
	}
	tier.DropFileCacheRange(dst, 0, off)
	if err := dst.Close(); err != nil {
		return partWriteResult{}, err
	}
	if err := l.root.Rename(tmpRel, dstRel); err != nil {
		return partWriteResult{}, err
	}
	cleanup = false
	return partWriteResult{Size: off, SHA256: sum, ETag: expectedETag}, nil
}

func (l *localTarget) ReadPartToLocal(
	ctx context.Context,
	poolName, dstPath string,
	expectedSize int64,
	expectedSHA256 [32]byte,
	budget *tier.StorageIOBudget,
) (int64, error) {
	if !validPartName(poolName) {
		return 0, fmt.Errorf("%w: %q", ErrInvalidName, poolName)
	}
	src, err := l.root.Open("parts/" + poolName)
	if err != nil {
		return 0, fmt.Errorf("%w: missing part %s: %v", ErrCorruptBackup, poolName, err)
	}
	defer src.Close()
	tier.AdviseFileSequential(src)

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
	var written, begun int64
	var hdr [lxptHeaderSize]byte
	hdrHave := 0
	for {
		if err := ctx.Err(); err != nil {
			return 0, err
		}
		n, rerr := src.Read(buf)
		if n > 0 {
			chunk := buf[:n]
			if hdrHave < lxptHeaderSize {
				cp := copy(hdr[hdrHave:], chunk)
				hdrHave += cp
			}
			_, _ = shaH.Write(chunk)
			nw, werr := dst.Write(chunk)
			written += int64(nw)
			if werr != nil {
				return 0, werr
			}
			if nw != n {
				return 0, io.ErrShortWrite
			}
			if written-begun >= tier.CopyBufferSize {
				step := written - begun
				tier.StartWriteback(dst, begun, step)
				tier.DropFileCacheRange(src, begun, step)
				begun = written
			}
			if perr := budget.Pace(ctx, int64(nw)); perr != nil {
				return 0, perr
			}
		}
		if rerr == io.EOF {
			break
		}
		if rerr != nil {
			return 0, rerr
		}
	}
	if expectedSize > 0 && written != expectedSize {
		return 0, fmt.Errorf("%w: part %s size=%d want=%d", ErrCorruptBackup, poolName, written, expectedSize)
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
	// Verify LXPT v1 trailer & footer CRC32C directly from the open fd using the pooled buf.
	if err := verifyOpenPartFooterWithBuf(dst, poolName, written, buf); err != nil {
		return 0, err
	}
	if err := dst.Sync(); err != nil {
		return 0, err
	}
	if err := dst.Close(); err != nil {
		return 0, err
	}
	cleanup = false
	return written, nil
}

func (l *localTarget) CopyPartToS3(
	ctx context.Context,
	poolName string,
	dstStore objstore.Store,
	dstKey string,
	expectedSize int64,
	expectedSHA256 [32]byte,
	_ string,
	budget *tier.StorageIOBudget,
) (objstore.ObjectMeta, error) {
	if !validPartName(poolName) {
		return objstore.ObjectMeta{}, fmt.Errorf("%w: %q", ErrInvalidName, poolName)
	}
	srcPath := filepath.Join(l.dir, "parts", poolName)
	if err := verifyLocalPartFile(ctx, srcPath, expectedSize, expectedSHA256, budget); err != nil {
		return objstore.ObjectMeta{}, err
	}
	meta, sum, err := uploadLocalFileSinglePass(ctx, dstStore, dstKey, srcPath, expectedSize, budget)
	if err != nil {
		return objstore.ObjectMeta{}, err
	}
	if expectedSHA256 != ([32]byte{}) && sum != expectedSHA256 {
		return objstore.ObjectMeta{}, fmt.Errorf("%w: part %s sha256 mismatch during s3 restore", ErrCorruptBackup, poolName)
	}
	return meta, nil
}

func (l *localTarget) VerifyPart(
	ctx context.Context,
	poolName string,
	expectedSize int64,
	expectedSHA256 [32]byte,
	_ string,
	budget *tier.StorageIOBudget,
) error {
	if !validPartName(poolName) {
		return fmt.Errorf("%w: %q", ErrInvalidName, poolName)
	}
	// Open once through os.Root to guarantee path containment and avoid double open.
	f, err := l.root.Open("parts/" + poolName)
	if err != nil {
		return fmt.Errorf("%w: part %s: %v", ErrCorruptBackup, poolName, err)
	}
	defer f.Close()
	return verifyOpenPartFile(ctx, f, poolName, expectedSize, expectedSHA256, budget)
}

func (l *localTarget) WriteFileAtomic(_ context.Context, relPath string, data []byte) error {
	segs, err := splitSafeRelPath(relPath)
	if err != nil {
		return err
	}
	parent := strings.Join(segs[:len(segs)-1], "/")
	if parent != "" {
		if err := l.mkdirAll(parent); err != nil {
			return err
		}
	}
	base := segs[len(segs)-1]
	tmpRel := "." + base + "." + manifest.NewULID() + ".tmp"
	if parent != "" {
		tmpRel = parent + "/" + tmpRel
	}
	f, err := l.root.OpenFile(tmpRel, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o644)
	if err != nil {
		return err
	}
	cleanup := true
	defer func() {
		if cleanup {
			_ = f.Close()
			_ = l.root.Remove(tmpRel)
		}
	}()
	if _, err := f.Write(data); err != nil {
		return err
	}
	if err := f.Sync(); err != nil {
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	if err := l.root.Rename(tmpRel, relPath); err != nil {
		return err
	}
	cleanup = false
	return l.syncRelDir(parent)
}

func (l *localTarget) ReadFile(_ context.Context, relPath string) ([]byte, error) {
	if _, err := splitSafeRelPath(relPath); err != nil {
		return nil, err
	}
	f, err := l.root.Open(relPath)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	return io.ReadAll(f)
}

func (l *localTarget) ListBackupIDs(_ context.Context) ([]string, error) {
	f, err := l.root.Open("backups")
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, nil
		}
		return nil, err
	}
	defer f.Close()
	entries, err := f.ReadDir(-1)
	if err != nil {
		return nil, err
	}
	var ids []string
	for _, e := range entries {
		if !e.IsDir() || !validBackupID(e.Name()) {
			continue
		}
		// Only complete backups with an atomic backup.json marker are visible.
		mf, merr := l.root.Open(backupManifestRelPath(e.Name()))
		if merr != nil {
			continue
		}
		_ = mf.Close()
		ids = append(ids, e.Name())
	}
	slices.Sort(ids)
	slices.Reverse(ids) // newest ULID first
	return ids, nil
}
