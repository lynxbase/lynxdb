package backup

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path"
	"strings"

	"github.com/lynxbase/lynxdb/pkg/colstore/part"
	"github.com/lynxbase/lynxdb/pkg/colstore/tier"
	"github.com/lynxbase/lynxdb/pkg/objstore"
	"github.com/lynxbase/lynxdb/pkg/objstore/s3"
)

const (
	lxptHeaderSize  = 8
	lxptTrailerSize = 64
	lxptMagicLE     = uint32(0x5450584c) // "LXPT"
	lxptVersionV1   = uint32(1)
	tailInspectMax  = 4 << 20 // 4 MiB max tail window for LXPT v1 footer verification
)

type partObjectInfo struct {
	Size int64
	ETag string
}

type partWriteResult struct {
	Size   int64
	SHA256 [32]byte
	ETag   string
}

type storeTarget interface {
	EnsureLayout(ctx context.Context) error
	ListExistingParts(ctx context.Context) (map[string]partObjectInfo, error)
	WritePartFromLocal(ctx context.Context, poolName, srcPath string, expectedSize int64, budget *tier.StorageIOBudget) (partWriteResult, error)
	WritePartFromS3(ctx context.Context, poolName string, srcStore objstore.Store, srcKey string, expectedSize int64, expectedETag string, expectedSHA256 [32]byte, budget *tier.StorageIOBudget) (partWriteResult, error)
	ReadPartToLocal(ctx context.Context, poolName, dstPath string, expectedSize int64, expectedSHA256 [32]byte, budget *tier.StorageIOBudget) (int64, error)
	CopyPartToS3(ctx context.Context, poolName string, dstStore objstore.Store, dstKey string, expectedSize int64, expectedSHA256 [32]byte, expectedETag string, budget *tier.StorageIOBudget) (objstore.ObjectMeta, error)
	VerifyPart(ctx context.Context, poolName string, expectedSize int64, expectedSHA256 [32]byte, expectedETag string, budget *tier.StorageIOBudget) error
	WriteFileAtomic(ctx context.Context, relPath string, data []byte) error
	ReadFile(ctx context.Context, relPath string) ([]byte, error)
	ListBackupIDs(ctx context.Context) ([]string, error)
	Close() error
}

// ParseTarget builds a Target from a user-supplied local path or s3:// URI.
func ParseTarget(raw string) (Target, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return Target{}, fmt.Errorf("%w: target path or s3:// URI is required", ErrInvalidTarget)
	}
	if strings.HasPrefix(raw, "s3://") {
		if _, _, err := s3.ParseURI(raw); err != nil {
			return Target{}, fmt.Errorf("%w: %v", ErrInvalidTarget, err)
		}
		return Target{S3Prefix: raw}, nil
	}
	return Target{LocalDir: raw}, nil
}

func openTarget(ctx context.Context, t Target, create bool) (storeTarget, error) {
	hasLocal := strings.TrimSpace(t.LocalDir) != ""
	hasS3 := strings.TrimSpace(t.S3Prefix) != "" || t.ObjStore != nil
	if hasLocal == hasS3 {
		return nil, fmt.Errorf("%w: specify exactly one of local_dir or s3_prefix", ErrInvalidTarget)
	}
	if hasLocal {
		return openLocalTarget(t.LocalDir, create)
	}
	return openS3Target(ctx, t)
}

func validSimpleName(s string) bool {
	if s == "" || len(s) > 255 || s[0] == '.' {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		switch {
		case c >= 'a' && c <= 'z', c >= 'A' && c <= 'Z', c >= '0' && c <= '9', c == '.', c == '-', c == '_':
		default:
			return false
		}
	}
	return true
}

func validBackupID(id string) bool { return validSimpleName(id) }
func validIndexName(name string) bool { return validSimpleName(name) }
func validPartName(name string) bool {
	return validSimpleName(name) && strings.HasSuffix(name, ".part")
}

func splitSafeRelPath(rel string) ([]string, error) {
	if rel == "" || strings.HasPrefix(rel, "/") || strings.Contains(rel, "\\") {
		return nil, fmt.Errorf("%w: %q", ErrInvalidName, rel)
	}
	parts := strings.Split(rel, "/")
	for _, p := range parts {
		if p == "" || p == "." || p == ".." || strings.ContainsRune(p, 0) {
			return nil, fmt.Errorf("%w: %q", ErrInvalidName, rel)
		}
	}
	return parts, nil
}

func backupManifestRelPath(backupID string) string {
	return path.Join("backups", backupID, "backup.json")
}

func indexSettingsRelPath(backupID, index string) string {
	return path.Join("backups", backupID, "indexes", index, "settings.json")
}

func indexManifestRelPath(backupID, index string) string {
	return path.Join("backups", backupID, "indexes", index, "manifest.ckpt")
}

func configRelPath(backupID, relName string) string {
	return path.Join("backups", backupID, "config", relName)
}

func partRelPath(poolName string) string {
	return path.Join("parts", poolName)
}

// readLocalLXPTCRCs reads the final 64 bytes of a local LXPT v1 part file
// and returns (footerCRC, trailerCRC) after verifying magic and version.
func readLocalLXPTCRCs(filePath string, expectedSize int64) (footerCRC, trailerCRC uint32, err error) {
	if expectedSize < lxptHeaderSize+lxptTrailerSize {
		return 0, 0, fmt.Errorf("part %s too small (%d bytes)", filePath, expectedSize)
	}
	f, err := os.Open(filePath)
	if err != nil {
		return 0, 0, err
	}
	defer f.Close()

	var tr [lxptTrailerSize]byte
	if _, err := f.ReadAt(tr[:], expectedSize-lxptTrailerSize); err != nil {
		return 0, 0, err
	}
	if _, err := part.ParseTailHint(tr[:], expectedSize); err != nil {
		return 0, 0, err
	}
	footerCRC = binary.LittleEndian.Uint32(tr[40:44])
	trailerCRC = binary.LittleEndian.Uint32(tr[44:48])
	return footerCRC, trailerCRC, nil
}

// verifyLXPTHeader validates the 8-byte LXPT v1 file header magic and version.
func verifyLXPTHeader(hdr []byte) error {
	if len(hdr) < lxptHeaderSize {
		return fmt.Errorf("%w: truncated LXPT header", ErrCorruptBackup)
	}
	magic := binary.LittleEndian.Uint32(hdr[0:4])
	ver := binary.LittleEndian.Uint32(hdr[4:8])
	if magic != lxptMagicLE {
		return fmt.Errorf("%w: invalid LXPT magic 0x%08x", ErrCorruptBackup, magic)
	}
	if ver != lxptVersionV1 {
		return fmt.Errorf("%w: unsupported LXPT version %d", ErrCorruptBackup, ver)
	}
	return nil
}

// verifyLocalPartFile validates exact byte size, LXPT v1 header, full SHA-256
// (if non-zero), and LXPT v1 trailer + footer CRC32C + section table.
func verifyLocalPartFile(
	ctx context.Context,
	filePath string,
	expectedSize int64,
	expectedSHA256 [32]byte,
	budget *tier.StorageIOBudget,
) error {
	f, err := os.Open(filePath)
	if err != nil {
		return fmt.Errorf("%w: open %s: %v", ErrCorruptBackup, filePath, err)
	}
	defer f.Close()
	tier.AdviseFileSequential(f)

	fi, err := f.Stat()
	if err != nil {
		return fmt.Errorf("%w: stat %s: %v", ErrCorruptBackup, filePath, err)
	}
	size := fi.Size()
	if expectedSize > 0 && size != expectedSize {
		return fmt.Errorf("%w: %s size=%d want=%d", ErrCorruptBackup, filePath, size, expectedSize)
	}
	if size < lxptHeaderSize+lxptTrailerSize {
		return fmt.Errorf("%w: %s too small (%d bytes)", ErrCorruptBackup, filePath, size)
	}

	var hdr [lxptHeaderSize]byte
	if _, err := f.ReadAt(hdr[:], 0); err != nil {
		return fmt.Errorf("%w: read header %s: %v", ErrCorruptBackup, filePath, err)
	}
	if err := verifyLXPTHeader(hdr[:]); err != nil {
		return fmt.Errorf("%s: %w", filePath, err)
	}

	// Verify LXPT v1 trailer + footer CRC32C + section table via part.OpenTail.
	var tr [lxptTrailerSize]byte
	if _, err := f.ReadAt(tr[:], size-lxptTrailerSize); err != nil {
		return fmt.Errorf("%w: read trailer %s: %v", ErrCorruptBackup, filePath, err)
	}
	hint, err := part.ParseTailHint(tr[:], size)
	if err != nil {
		return fmt.Errorf("%w: invalid trailer %s: %v", ErrCorruptBackup, filePath, err)
	}
	tailOff := hint.FooterOff
	if tailOff < 0 || tailOff >= size {
		return fmt.Errorf("%w: invalid footer offset %d in %s", ErrCorruptBackup, tailOff, filePath)
	}
	tailLen := size - tailOff
	tailBuf := make([]byte, tailLen)
	if _, err := f.ReadAt(tailBuf, tailOff); err != nil {
		return fmt.Errorf("%w: read footer %s: %v", ErrCorruptBackup, filePath, err)
	}
	p, err := part.OpenTail(tailBuf, size)
	if err != nil {
		return fmt.Errorf("%w: open footer %s: %v", ErrCorruptBackup, filePath, err)
	}
	_ = p.Close()

	// Stream full file for SHA-256 verification using pooled buffer + FADV_DONTNEED.
	if expectedSHA256 != ([32]byte{}) {
		bufPtr, err := budget.AcquireBuf(ctx)
		if err != nil {
			return err
		}
		defer budget.ReleaseBuf(bufPtr)
		buf := *bufPtr

		h := sha256.New()
		var off int64
		for off < size {
			if err := ctx.Err(); err != nil {
				return err
			}
			n, rerr := f.ReadAt(buf[:min(int64(len(buf)), size-off)], off)
			if n > 0 {
				_, _ = h.Write(buf[:n])
				tier.DropFileCacheRange(f, off, int64(n))
				off += int64(n)
			}
			if rerr == io.EOF {
				break
			}
			if rerr != nil {
				return fmt.Errorf("%w: read %s: %v", ErrCorruptBackup, filePath, rerr)
			}
		}
		if off != size {
			return fmt.Errorf("%w: short read %s (%d/%d)", ErrCorruptBackup, filePath, off, size)
		}
		var got [32]byte
		h.Sum(got[:0])
		if got != expectedSHA256 {
			return fmt.Errorf("%w: %s sha256 mismatch: got %s want %s",
				ErrCorruptBackup, filePath, hex.EncodeToString(got[:]), hex.EncodeToString(expectedSHA256[:]))
		}
	}
	return nil
}

// isSinglePartETag reports whether etag looks like an un-multiparted S3 MD5 hex ETag.
func isSinglePartETag(etag string) bool {
	etag = objstore.NormalizeETag(etag)
	return len(etag) == 32 && !strings.Contains(etag, "-")
}

func effectiveBudget(budget *tier.StorageIOBudget, bandwidthBytes int64) *tier.StorageIOBudget {
	if bandwidthBytes > 0 {
		var pool = budget.Pool()
		maxBytes := int64(tier.DefaultIOBudgetBytes)
		if budget != nil && budget.MaxBytes() > 0 {
			maxBytes = budget.MaxBytes()
		}
		return tier.NewStorageIOBudget(maxBytes, pool, bandwidthBytes)
	}
	if budget != nil {
		return budget
	}
	return tier.NewStorageIOBudget(tier.DefaultIOBudgetBytes, nil, 0)
}

func errorsIsNotExist(err error) bool {
	return errors.Is(err, os.ErrNotExist) || errors.Is(err, objstore.ErrNotFound)
}
