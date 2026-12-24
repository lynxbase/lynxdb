package part

import (
	"bytes"
	"context"
	"crypto/sha256"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"

	"github.com/blevesearch/mmap-go"

	"github.com/lynxbase/lynxdb/pkg/objstore"
)

// BlobSidecarSuffix is the immutable sibling object suffix for external
// [COLD REGION] blob sidecars referenced by SEC_BLOB_TIER in LXPT v1 footers.
const BlobSidecarSuffix = ".lxblob"

// BlobSidecarRef identifies an immutable .lxblob sidecar object referenced by
// SEC_BLOB_TIER in an LXPT v1 footer and tracked in LXMF v1 manifests.
type BlobSidecarRef struct {
	Name         string
	Size         uint64
	SHA256Prefix [16]byte
}

// BlobSidecarFileName derives the sibling .lxblob object key or filename for
// partName (replacing a trailing .part suffix when present).
func BlobSidecarFileName(partName string) string {
	if strings.HasSuffix(partName, ".part") {
		return strings.TrimSuffix(partName, ".part") + BlobSidecarSuffix
	}

	return partName + BlobSidecarSuffix
}

// BlobSidecarSink persists an immutable .lxblob sidecar when a Writer's
// [COLD REGION] reaches Options.BlobSidecarBytes. r streams exactly size
// compressed cold-frame bytes whose leading 16 SHA-256 bytes are sha256Prefix.
type BlobSidecarSink interface {
	WriteBlobSidecar(r io.Reader, size uint64, sha256Prefix [16]byte) (BlobSidecarRef, error)
}

// BlobSidecarOpener is an optional extension implemented by a PartSource (or
// attached explicitly via Part.SetBlobSource) to lazily open a part's sibling
// .lxblob sidecar on the first cold blob read.
type BlobSidecarOpener interface {
	OpenBlobSidecar(ctx context.Context, ref BlobSidecarRef) (PartSource, error)
}

// MemoryBlobSidecarSink captures an immutable .lxblob sidecar in memory for
// tests and in-memory pipelines.
type MemoryBlobSidecarSink struct {
	Name string
	Data []byte
	Ref  BlobSidecarRef
}

// WriteBlobSidecar buffers r into m.Data and records the verified BlobSidecarRef.
func (m *MemoryBlobSidecarSink) WriteBlobSidecar(r io.Reader, size uint64, sha256Prefix [16]byte) (BlobSidecarRef, error) {
	var buf bytes.Buffer
	if size <= 1<<30 {
		buf.Grow(int(size))
	}
	n, err := io.Copy(&buf, r)
	if err != nil {
		return BlobSidecarRef{}, err
	}
	if uint64(n) != size {
		return BlobSidecarRef{}, fmt.Errorf("part: blob sidecar size mismatch: got %d want %d", n, size)
	}
	name := m.Name
	if name == "" {
		name = fmt.Sprintf("%x%s", sha256Prefix[:8], BlobSidecarSuffix)
	}
	m.Data = buf.Bytes()
	m.Ref = BlobSidecarRef{
		Name:         name,
		Size:         size,
		SHA256Prefix: sha256Prefix,
	}

	return m.Ref, nil
}

// Source returns a zero-copy DirectPartSource backed by m.Data.
func (m *MemoryBlobSidecarSink) Source() *MemoryBlobSidecarSource {
	return NewMemoryBlobSidecarSource(m.Ref.Name, m.Data)
}

// MemoryBlobSidecarSource serves an immutable .lxblob byte slice as both a
// DirectPartSource and ClassPartSource.
type MemoryBlobSidecarSource struct {
	id   PartID
	data []byte
}

var (
	_ DirectPartSource = (*MemoryBlobSidecarSource)(nil)
	_ ClassPartSource  = (*MemoryBlobSidecarSource)(nil)
)

// NewMemoryBlobSidecarSource wraps data as an immutable in-memory sidecar source.
func NewMemoryBlobSidecarSource(name string, data []byte) *MemoryBlobSidecarSource {
	return &MemoryBlobSidecarSource{
		id:   PartID{Key: name, Size: int64(len(data))},
		data: data,
	}
}

func (s *MemoryBlobSidecarSource) ID() PartID            { return s.id }
func (s *MemoryBlobSidecarSource) Size() int64           { return int64(len(s.data)) }
func (s *MemoryBlobSidecarSource) IOPolicy() IOPolicy    { return LocalIOPolicy() }
func (s *MemoryBlobSidecarSource) DirectData() []byte    { return s.data }
func (s *MemoryBlobSidecarSource) DirectBlocks() []byte  { return s.data }
func (s *MemoryBlobSidecarSource) Advise(off, len int)   {}
func (s *MemoryBlobSidecarSource) Close() error          { return nil }
func (s *MemoryBlobSidecarSource) PrefetchRanges(context.Context, []ByteRange) {
}
func (s *MemoryBlobSidecarSource) PrefetchSectionClass(context.Context, []ByteRange, objstore.PriorityClass) {
}

func (s *MemoryBlobSidecarSource) PinRange(ctx context.Context, off, length int64) (SectionView, error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return SectionView{}, err
		}
	}
	if off < 0 || length < 0 || off+length > int64(len(s.data)) {
		return SectionView{}, ErrCorrupt
	}

	return SectionView{Data: s.data[off : off+length]}, nil
}

func (s *MemoryBlobSidecarSource) PinSectionClass(ctx context.Context, off, length int64, _ objstore.PriorityClass) (SectionView, error) {
	return s.PinRange(ctx, off, length)
}

func (s *MemoryBlobSidecarSource) PinTail(ctx context.Context, _ TailHint) (SectionView, int64, int64, error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return SectionView{}, 0, 0, err
		}
	}

	return SectionView{Data: s.data}, 0, int64(len(s.data)), nil
}

// LocalBlobSidecarSink streams an immutable .lxblob sidecar into a local
// directory via a temporary file. When StageOnly is false (default), it fsyncs
// and atomically renames into <Dir>/<Name>. When StageOnly is true, it leaves
// the file at TmpPath so a higher layer (such as colstore.Dir.Commit) can seal
// or upload it atomically alongside the .part file.
type LocalBlobSidecarSink struct {
	Dir       string
	Name      string
	StageOnly bool

	TmpPath string
	Path    string
	Ref     BlobSidecarRef
}

// WriteBlobSidecar streams r to disk, verifies size and SHA-256 prefix, and
// returns the recorded BlobSidecarRef.
func (s *LocalBlobSidecarSink) WriteBlobSidecar(r io.Reader, size uint64, sha256Prefix [16]byte) (BlobSidecarRef, error) {
	name := s.Name
	if name == "" {
		name = fmt.Sprintf("%x%s", sha256Prefix[:8], BlobSidecarSuffix)
	}
	finalPath := filepath.Join(s.Dir, filepath.Base(name))
	tmpPath := finalPath + ".tmp"
	f, err := os.OpenFile(tmpPath, os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o644)
	if err != nil {
		return BlobSidecarRef{}, err
	}
	cleanup := true
	defer func() {
		if cleanup {
			_ = f.Close()
			_ = os.Remove(tmpPath)
		}
	}()

	h := sha256.New()
	n, err := io.Copy(io.MultiWriter(f, h), r)
	if err != nil {
		return BlobSidecarRef{}, err
	}
	if uint64(n) != size {
		return BlobSidecarRef{}, fmt.Errorf("part: local blob sidecar size mismatch: got %d want %d", n, size)
	}
	var sum [32]byte
	h.Sum(sum[:0])
	var gotPrefix [16]byte
	copy(gotPrefix[:], sum[:16])
	if sha256Prefix != ([16]byte{}) && gotPrefix != sha256Prefix {
		return BlobSidecarRef{}, ErrCorrupt
	}
	if err := f.Sync(); err != nil {
		return BlobSidecarRef{}, err
	}
	if err := f.Close(); err != nil {
		return BlobSidecarRef{}, err
	}
	if !s.StageOnly {
		if err := os.Rename(tmpPath, finalPath); err != nil {
			return BlobSidecarRef{}, err
		}
		s.Path = finalPath
	} else {
		s.TmpPath = tmpPath
		s.Path = finalPath
	}
	cleanup = false
	s.Ref = BlobSidecarRef{
		Name:         name,
		Size:         size,
		SHA256Prefix: gotPrefix,
	}

	return s.Ref, nil
}

// LocalFileBlobSidecarSource memory-maps a local .lxblob sidecar file and
// exposes it as a zero-copy DirectPartSource.
type LocalFileBlobSidecarSource struct {
	id   PartID
	f    *os.File
	data mmap.MMap
	once sync.Once
}

var (
	_ DirectPartSource = (*LocalFileBlobSidecarSource)(nil)
	_ ClassPartSource  = (*LocalFileBlobSidecarSource)(nil)
)

// OpenLocalBlobSidecar memory-maps path as an immutable DirectPartSource.
func OpenLocalBlobSidecar(path, name string) (*LocalFileBlobSidecarSource, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	fi, err := f.Stat()
	if err != nil {
		_ = f.Close()

		return nil, err
	}
	if fi.Size() <= 0 {
		_ = f.Close()

		return nil, ErrCorrupt
	}
	data, err := mmap.Map(f, mmap.RDONLY, 0)
	if err != nil {
		_ = f.Close()

		return nil, err
	}
	if name == "" {
		name = filepath.Base(path)
	}

	return &LocalFileBlobSidecarSource{
		id:   PartID{Key: name, Size: fi.Size()},
		f:    f,
		data: data,
	}, nil
}

func (s *LocalFileBlobSidecarSource) ID() PartID            { return s.id }
func (s *LocalFileBlobSidecarSource) Size() int64           { return int64(len(s.data)) }
func (s *LocalFileBlobSidecarSource) IOPolicy() IOPolicy    { return LocalIOPolicy() }
func (s *LocalFileBlobSidecarSource) DirectData() []byte    { return s.data }
func (s *LocalFileBlobSidecarSource) DirectBlocks() []byte  { return s.data }
func (s *LocalFileBlobSidecarSource) Advise(off, len int)   {}
func (s *LocalFileBlobSidecarSource) PrefetchRanges(context.Context, []ByteRange) {
}
func (s *LocalFileBlobSidecarSource) PrefetchSectionClass(context.Context, []ByteRange, objstore.PriorityClass) {
}

func (s *LocalFileBlobSidecarSource) PinRange(ctx context.Context, off, length int64) (SectionView, error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return SectionView{}, err
		}
	}
	if off < 0 || length < 0 || off+length > int64(len(s.data)) {
		return SectionView{}, ErrCorrupt
	}

	return SectionView{Data: s.data[off : off+length]}, nil
}

func (s *LocalFileBlobSidecarSource) PinSectionClass(ctx context.Context, off, length int64, _ objstore.PriorityClass) (SectionView, error) {
	return s.PinRange(ctx, off, length)
}

func (s *LocalFileBlobSidecarSource) PinTail(ctx context.Context, _ TailHint) (SectionView, int64, int64, error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return SectionView{}, 0, 0, err
		}
	}

	return SectionView{Data: s.data}, 0, int64(len(s.data)), nil
}

// Close unmaps and closes the underlying .lxblob file. It is idempotent.
func (s *LocalFileBlobSidecarSource) Close() error {
	var cerr error
	s.once.Do(func() {
		if s.data != nil {
			cerr = s.data.Unmap()
			s.data = nil
		}
		if s.f != nil {
			if err := s.f.Close(); cerr == nil {
				cerr = err
			}
			s.f = nil
		}
	})

	return cerr
}

// HasBlobTier reports whether p carries SEC_BLOB_TIER metadata (inline
// [COLD REGION] and/or external .lxblob sidecar).
func (p *Part) HasBlobTier() bool {
	return p != nil && p.incompatFlags&IncompatBlobTier != 0
}

// HasBlobSidecar reports whether p references an external .lxblob sidecar.
func (p *Part) HasBlobSidecar() bool {
	return p != nil && p.blobTier.Sidecar != nil
}

// BlobSidecar returns the immutable .lxblob sidecar descriptor referenced by
// p's SEC_BLOB_TIER footer section, if any.
func (p *Part) BlobSidecar() (BlobSidecarRef, bool) {
	if p == nil || p.blobTier.Sidecar == nil {
		return BlobSidecarRef{}, false
	}

	return *p.blobTier.Sidecar, true
}

// ColdBlobRange returns the absolute [off, off+length) byte range of the
// inline [COLD REGION] inside p, or ok == false when p has no inline cold
// blob region.
func (p *Part) ColdBlobRange() (off, length uint64, ok bool) {
	if p == nil || p.blobTier.ColdLen == 0 {
		return 0, 0, false
	}

	return p.blobTier.ColdOff, p.blobTier.ColdLen, true
}

// SetBlobSource attaches an explicit PartSource for reading p's external
// .lxblob sidecar. Ownership remains with the caller unless opened via
// BlobSidecarOpener.
func (p *Part) SetBlobSource(src PartSource) {
	if p == nil {
		return
	}
	p.blobSrcMu.Lock()
	p.blobSource = src
	p.blobSourceOwned = false
	if ds, ok := src.(DirectPartSource); ok {
		p.blobDirect = ds.DirectData()
	} else {
		p.blobDirect = nil
	}
	p.blobSrcMu.Unlock()
}

// resolveBlobSource returns the PartSource (and optional zero-copy direct slice)
// for external .lxblob sidecar reads, opening it lazily on first cold access
// so analytical scans that touch no blob columns incur 0 sidecar I/O.
func (p *Part) resolveBlobSource(ctx context.Context) (PartSource, []byte, error) {
	p.blobSrcMu.Lock()
	if p.blobSource != nil {
		src, direct := p.blobSource, p.blobDirect
		p.blobSrcMu.Unlock()

		return src, direct, nil
	}
	opener := p.blobOpener
	ref := p.blobTier.Sidecar
	p.blobSrcMu.Unlock()

	if opener == nil || ref == nil {
		return nil, nil, ErrCorrupt
	}
	if ctx == nil {
		ctx = context.Background()
	}
	src, err := opener.OpenBlobSidecar(ctx, *ref)
	if err != nil {
		return nil, nil, err
	}
	var direct []byte
	if ds, ok := src.(DirectPartSource); ok {
		direct = ds.DirectData()
	}

	p.blobSrcMu.Lock()
	if p.blobSource != nil {
		existing, exDirect := p.blobSource, p.blobDirect
		p.blobSrcMu.Unlock()
		_ = src.Close()

		return existing, exDirect, nil
	}
	p.blobSource = src
	p.blobDirect = direct
	p.blobSourceOwned = true
	p.blobSrcMu.Unlock()

	return src, direct, nil
}
