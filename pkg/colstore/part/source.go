package part

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"hash/crc32"

	"github.com/lynxbase/lynxdb/pkg/mem"
	"github.com/lynxbase/lynxdb/pkg/objstore"
)

// PartID uniquely identifies an immutable part object for cache keying.
type PartID struct {
	Key  string // stable object key or local relative path
	ETag string // S3 ETag / content hash, or local mtime+size fingerprint
	Size int64  // exact byte length once known (0 before PinTail)
}

// ByteRange is a half-open [Off, Off+Len) byte span inside a part.
type ByteRange struct {
	Off int64
	Len int64
}

// IOPolicy parameterizes read-ahead, range coalescing, and dictionary access
// per storage tier.
type IOPolicy struct {
	CoalesceGap       int64   // 32 KiB local mmap; 256-512 KiB S3
	MinReadSize       int64   // 8 KiB local; 64 KiB S3
	MaxReadSize       int64   // 128 KiB madvise; 4 MiB S3
	PrefetchGroups    int     // 8 local; 4-8 S3 (bounded by pkg/mem.Budget)
	WholeDictRatio    float64 // 0.25 local; 0.40 S3 (or dictSize <= 4 MiB)
	DictMacroPageSize int64   // 4 KiB local; 256 KiB S3
	SkipHeaderCheck   bool    // false local; true S3 (avoid offset-0 GET)
}

// LocalIOPolicy returns the default IOPolicy tuned for local memory-mapped parts.
func LocalIOPolicy() IOPolicy {
	return IOPolicy{
		CoalesceGap:       aheadGap,
		MinReadSize:       minReadAhead,
		MaxReadSize:       dirReadAheadBytes,
		PrefetchGroups:    aheadGroups,
		WholeDictRatio:    1.0 / sharedAhead,
		DictMacroPageSize: dictPage,
		SkipHeaderCheck:   false,
	}
}

func (p IOPolicy) withDefaults() IOPolicy {
	if p.CoalesceGap <= 0 {
		p.CoalesceGap = aheadGap
	}
	if p.MinReadSize <= 0 {
		p.MinReadSize = minReadAhead
	}
	if p.MaxReadSize <= 0 {
		p.MaxReadSize = dirReadAheadBytes
	}
	if p.PrefetchGroups <= 0 {
		p.PrefetchGroups = aheadGroups
	}
	if p.WholeDictRatio <= 0 {
		p.WholeDictRatio = 1.0 / sharedAhead
	}
	if p.DictMacroPageSize <= 0 {
		p.DictMacroPageSize = dictPage
	}

	return p
}

// RangeReleaser unpins a cache buffer by opaque uint64 token without closure
// allocations.
type RangeReleaser interface {
	ReleaseRange(token uint64)
}

// SectionView is a stack-allocated value handle to immutable part bytes.
// For local mmap parts, Releaser is nil and Release inlines to a single branch.
type SectionView struct {
	Data     []byte
	Releaser RangeReleaser
	Token    uint64
}

// Release unpins the underlying range buffer if one is attached.
func (v *SectionView) Release() {
	if v.Releaser != nil {
		v.Releaser.ReleaseRange(v.Token)
		v.Releaser = nil
		v.Data = nil
	}
}

// PartSource abstracts immutable byte-range reads over local mmap, NVMe cache,
// or object storage.
type PartSource interface {
	ID() PartID
	Size() int64
	IOPolicy() IOPolicy
	PinRange(ctx context.Context, off, length int64) (SectionView, error)
	PinTail(ctx context.Context, hint TailHint) (view SectionView, off int64, totalSize int64, err error)
	PrefetchRanges(ctx context.Context, ranges []ByteRange)
	Close() error
}

// RangeInvalidator is an optional hook on PartSource to evict a corrupt cached
// range and retry once from authoritative storage before returning ErrCorrupt.
type RangeInvalidator interface {
	InvalidateRange(off, length int64)
}

// ClassPartSource is an optional extension on PartSource that accepts an
// explicit objstore.PriorityClass so cold blob reads and external .lxblob
// sidecars are tagged objstore.ClassTextBlob independently of section maps.
type ClassPartSource interface {
	PinSectionClass(ctx context.Context, off, length int64, class objstore.PriorityClass) (SectionView, error)
	PrefetchSectionClass(ctx context.Context, ranges []ByteRange, class objstore.PriorityClass)
}

// DirectPartSource is implemented by local mmap and in-memory byte sources.
// When present, Part binds direct slices with zero copies and zero virtual
// dispatch on hot decode and filter paths.
type DirectPartSource interface {
	PartSource
	DirectData() []byte
	DirectBlocks() []byte // optional MADV_RANDOM mapping
	Advise(off, length int)
}

// OpenSource opens a part backed by src using hint to fetch the trailer and
// TLV footer. When src implements DirectPartSource, Part binds the direct
// byte slices directly with zero added allocations or virtual dispatch.
func OpenSource(ctx context.Context, src PartSource, hint TailHint) (*Part, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if src == nil {
		return nil, ErrCorrupt
	}
	policy := src.IOPolicy().withDefaults()
	budget := mem.BudgetFrom(ctx)

	if ds, ok := src.(DirectPartSource); ok {
		data := ds.DirectData()
		p, err := openAt(data, 0, uint64(len(data)), budget)
		if err != nil {
			return nil, err
		}
		p.source = src
		p.policy = policy
		p.size = int64(p.totalSize)
		if blocks := ds.DirectBlocks(); len(blocks) == len(data) {
			p.SetBlockData(blocks)
			p.SetReadAhead(ds.Advise)
		}
		if opener, ok := src.(BlobSidecarOpener); ok && p.HasBlobSidecar() {
			p.blob.opener = opener
		}

		return p, nil
	}

	if !policy.SkipHeaderCheck {
		if err := verifyRemoteHeader(ctx, src); err != nil {
			return nil, err
		}
	}

	p, err := openRemoteTail(ctx, src, hint, policy, budget)
	if err != nil {
		return nil, err
	}

	return p, nil
}

func verifyRemoteHeader(ctx context.Context, src PartSource) error {
	for attempt := range 2 {
		view, err := src.PinRange(ctx, 0, headerSize)
		if err != nil {
			return err
		}
		ok := len(view.Data) == headerSize &&
			binary.LittleEndian.Uint32(view.Data[0:]) == fileMagic &&
			binary.LittleEndian.Uint32(view.Data[4:]) == formatVersion
		view.Release()
		if ok {
			return nil
		}
		if attempt == 0 {
			if inv, hasInv := src.(RangeInvalidator); hasInv {
				inv.InvalidateRange(0, headerSize)

				continue
			}
		}

		return ErrCorrupt
	}

	return ErrCorrupt
}

func openRemoteTail(ctx context.Context, src PartSource, hint TailHint, policy IOPolicy, budget *mem.Budget) (*Part, error) {
	if hint.SpeculativeBytes <= 0 {
		hint.SpeculativeBytes = defaultSpeculativeTailBytes
	}
	retriedCorrupt := false
	curHint := hint
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		view, off, totalSize, err := src.PinTail(ctx, curHint)
		if err != nil {
			return nil, err
		}
		if off < 0 || totalSize < headerSize+trailerSize || off+int64(len(view.Data)) != totalSize {
			viewLen := int64(len(view.Data))
			view.Release()
			if !retriedCorrupt && off >= 0 && viewLen > 0 {
				if inv, ok := src.(RangeInvalidator); ok {
					retriedCorrupt = true
					inv.InvalidateRange(off, viewLen)

					continue
				}
			}

			return nil, ErrCorrupt
		}
		p, err := openAt(view.Data, uint64(off), uint64(totalSize), budget)
		if errors.Is(err, ErrTailTooShort) {
			exactHint, herr := ParseTailHint(view.Data, totalSize)
			view.Release()
			if herr != nil {
				return nil, herr
			}
			// Request the exact footer (or hot tail if <= hotTailMaxBytes) on
			// the second round-trip.
			if exactHint.FooterOff < off {
				exactHint.SpeculativeBytes = totalSize - exactHint.HotTailOff
				curHint = exactHint
				view2, off2, total2, err2 := pinExactTail(ctx, src, exactHint, totalSize)
				if err2 != nil {
					return nil, err2
				}
				p2, err2 := openAt(view2.Data, uint64(off2), uint64(total2), budget)
				if errors.Is(err2, ErrCorrupt) && !retriedCorrupt {
					viewLen := int64(len(view2.Data))
					view2.Release()
					if inv, ok := src.(RangeInvalidator); ok {
						retriedCorrupt = true
						inv.InvalidateRange(off2, viewLen)

						continue
					}

					return nil, err2
				}
				if err2 != nil {
					view2.Release()

					return nil, err2
				}
				finalizeRemotePart(p2, src, policy, total2)
				view2.Release()

				return p2, nil
			}

			return nil, err
		}
		if errors.Is(err, ErrCorrupt) && !retriedCorrupt {
			viewLen := int64(len(view.Data))
			view.Release()
			if inv, ok := src.(RangeInvalidator); ok {
				retriedCorrupt = true
				inv.InvalidateRange(off, viewLen)

				continue
			}

			return nil, err
		}
		if err != nil {
			view.Release()

			return nil, err
		}
		finalizeRemotePart(p, src, policy, totalSize)
		view.Release()

		return p, nil
	}
}

func pinExactTail(ctx context.Context, src PartSource, hint TailHint, totalSize int64) (SectionView, int64, int64, error) {
	view, off, total, err := src.PinTail(ctx, hint)
	if err != nil {
		return SectionView{}, 0, 0, err
	}
	if off <= hint.FooterOff && off+int64(len(view.Data)) == total {
		return view, off, total, nil
	}
	view.Release()
	// Fallback when a source ignores TailHint on PinTail: pin the exact footer
	// to EOF range directly.
	wantOff := hint.HotTailOff
	if wantOff <= 0 || totalSize-wantOff > hotTailMaxBytes {
		wantOff = hint.FooterOff
	}
	length := totalSize - wantOff
	view, err = src.PinRange(ctx, wantOff, length)
	if err != nil {
		return SectionView{}, 0, 0, err
	}
	if int64(len(view.Data)) != length {
		view.Release()

		return SectionView{}, 0, 0, ErrCorrupt
	}

	return view, wantOff, totalSize, nil
}

// finalizeRemotePart detaches every metadata slice from the temporary tail
// SectionView so the view can be released immediately on OpenSource return.
func finalizeRemotePart(p *Part, src PartSource, policy IOPolicy, totalSize int64) {
	p.source = src
	p.policy = policy
	p.size = totalSize
	p.data = nil
	p.blocks = nil
	p.Detach()
	for _, c := range p.counts {
		for i := range c.Values {
			c.Values[i] = bytes.Clone(c.Values[i])
		}
	}
	if p.dirs != nil {
		if len(p.dirs) <= hotTailMaxBytes {
			p.dirs = bytes.Clone(p.dirs)
		} else {
			p.dirs = nil
		}
	}
	if p.recent != nil && p.recent.data != nil {
		p.recent.data = bytes.Clone(p.recent.data)
	}
	for _, d := range p.dicts {
		if d != nil {
			d.data = nil
			d.reader.codes = nil
			d.crcTable = nil
			d.source = src
			d.policy = &p.policy
		}
	}
	if opener, ok := src.(BlobSidecarOpener); ok && p.HasBlobSidecar() {
		p.blob.opener = opener
	}
}

// Source returns the PartSource backing p, or nil when opened via Open/OpenTail.
func (p *Part) Source() PartSource { return p.source }

// IOPolicy returns the active I/O policy for p.
func (p *Part) IOPolicy() IOPolicy { return p.policy.withDefaults() }

func (p *Part) coalesceGap() int64 {
	if p.policy.CoalesceGap > 0 {
		return p.policy.CoalesceGap
	}

	return aheadGap
}

func (p *Part) minReadSize() int64 {
	if p.policy.MinReadSize > 0 {
		return p.policy.MinReadSize
	}

	return minReadAhead
}

func (p *Part) maxReadSize() int64 {
	if p.policy.MaxReadSize > 0 {
		return p.policy.MaxReadSize
	}

	return dirReadAheadBytes
}

func (p *Part) prefetchGroups() int {
	if p.policy.PrefetchGroups > 0 {
		return p.policy.PrefetchGroups
	}

	return aheadGroups
}

// pinRangeChecked pins [off, off+length) from p.source and verifies its CRC32C.
// On mismatch, if p.source implements RangeInvalidator, it invalidates the
// range and retries PinRange once before returning ErrCorrupt.
func (p *Part) pinRangeChecked(ctx context.Context, off, length int64, wantCRC uint32) (SectionView, error) {
	return pinRangeWithRetry(ctx, p.source, off, length, func(data []byte) bool {
		return crc32.Checksum(data, castagnoli) == wantCRC
	})
}

func pinRangeWithRetry(ctx context.Context, src PartSource, off, length int64, check func([]byte) bool) (SectionView, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	for attempt := range 2 {
		view, err := src.PinRange(ctx, off, length)
		if err != nil {
			return SectionView{}, err
		}
		if int64(len(view.Data)) == length && (check == nil || check(view.Data)) {
			return view, nil
		}
		view.Release()
		if attempt == 0 {
			if inv, ok := src.(RangeInvalidator); ok {
				inv.InvalidateRange(off, length)

				continue
			}
		}

		return SectionView{}, ErrCorrupt
	}

	return SectionView{}, ErrCorrupt
}
