package part

import (
	"encoding/binary"
	"errors"
	"hash/crc32"
	"sync"
	"unicode"

	"github.com/lynxbase/lynxdb/pkg/mem"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

var (
	// ErrUnsupportedVersion reports a part with valid LXPT magic and trailer
	// checksum whose format version this reader does not implement.
	ErrUnsupportedVersion = errors.New("part: unsupported format version")
	// ErrUnsupportedFeature reports an LXPT v1 part that requires an unknown
	// incompatible feature flag or an unknown required TLV footer section.
	ErrUnsupportedFeature = errors.New("part: unsupported incompatible feature")
	// ErrTailTooShort reports that the trailing slice passed to OpenTail does
	// not cover the full TLV footer; the caller should fetch from TailHint.FooterOff.
	ErrTailTooShort = errors.New("part: tail slice does not cover footer")
)

// Incompatible feature flags stored in trailer bytes [32..40). Any unknown bit
// causes Open to return ErrUnsupportedFeature.
const (
	// IncompatPartDict marks parts containing encShared chunks referencing
	// SEC_DICTIONARIES.
	IncompatPartDict uint64 = 1 << 0
	// IncompatZstdFooter marks parts where one or more TLV footer sections
	// carry the secZstd flag.
	IncompatZstdFooter uint64 = 1 << 1
	// IncompatFoldRuleV2 is reserved for future tokenization/folding changes.
	IncompatFoldRuleV2 uint64 = 1 << 2
	// IncompatGroupWordIndex marks parts whose flagIndexed WordIndex
	// directories and list sections live in contiguous GroupWordDirs and
	// GroupWordLists runs behind each FilterGroup instead of inside chunks.
	IncompatGroupWordIndex uint64 = 1 << 3
	// IncompatPageFilter marks parts containing flagPageFilter paged columns
	// whose chunk fronts end with an unlisted-token page-mask filter.
	IncompatPageFilter uint64 = 1 << 4
	// IncompatSharedResidual marks parts containing encSharedResidual chunks
	// referencing SEC_DICTIONARIES with per-block singleton residuals.
	IncompatSharedResidual uint64 = 1 << 5
	// IncompatCompactDictExceptions marks parts whose SEC_DICTIONARIES entries
	// with lead == dictLeadCompact store a separate rank-indexed isException
	// bitmap and paged compressed exception payloads instead of inline lead bits.
	IncompatCompactDictExceptions uint64 = 1 << 6
	// IncompatPackedExceptions marks parts containing blobPacked sections with
	// packedExceptions (0x80) outlier trailers.
	IncompatPackedExceptions uint64 = 1 << 7
	// IncompatSharedWordIndex marks parts whose filter groups include a
	// co-located (noPath, 0) small-column WordIndex in GroupWordDirs /
	// GroupWordLists, with per-block locators in SEC_SHARED_WORDS.
	IncompatSharedWordIndex uint64 = 1 << 8
	// IncompatWordSummaryExt marks parts whose incomplete WordIndex
	// directories carry the 40-byte UnlistedSummary extension (lastChar +
	// 256-bit 3-gram bloom, flagIndexSummaryExt).
	IncompatWordSummaryExt uint64 = 1 << 9
	// IncompatBlobTier marks parts containing flagBlob columns whose payload
	// frames live out-of-line in [COLD REGION] or an external .lxblob sidecar,
	// described by SEC_BLOB_TIER.
	IncompatBlobTier uint64 = 1 << 10

	// IncompatZstdDicts requires dictionary-aware decoding of cold frames.
	IncompatZstdDicts uint64 = 1 << 11

	// IncompatWordSummaryV2 marks parts whose incomplete WordIndex directories
	// carry the 1080-byte non-hex UnlistedSummary v2 extension (flagIndexSummaryV2).
	IncompatWordSummaryV2 uint64 = 1 << 12

	// IncompatWordGroupCounts marks parts whose factorized WordIndex directories
	// carry per-group row counts (flagIndexGroupCounts) for zero-code counting.
	IncompatWordGroupCounts uint64 = 1 << 13

	supportedIncompatFlags = IncompatZstdDicts | IncompatPartDict | IncompatZstdFooter | IncompatGroupWordIndex | IncompatPageFilter | IncompatSharedResidual | IncompatCompactDictExceptions | IncompatPackedExceptions | IncompatSharedWordIndex | IncompatWordSummaryExt | IncompatBlobTier | IncompatWordSummaryV2 | IncompatWordGroupCounts
)

// Compatible feature flags stored in trailer bytes [24..32). Older v1 readers
// may safely ignore unknown bits.
const (
	// CompatNgramFilters marks parts carrying per-block 4-gram filters.
	CompatNgramFilters uint64 = 1 << 0
	// CompatDictMetaTail marks parts whose dictionaries include a DictMetaTail
	// fence index and CRC table.
	CompatDictMetaTail uint64 = 1 << 1
	// CompatIndexDirLen marks parts whose flagIndexed directory stats record
	// indexDirLen after indexLen.
	CompatIndexDirLen uint64 = 1 << 2
	// CompatColumnKinds marks parts whose footer includes SEC_COLUMN_KINDS for
	// instant cold CachedKinds without reading block directories.
	CompatColumnKinds uint64 = 1 << 3
	// CompatRecentBlock marks parts whose footer includes SEC_RECENT pointing
	// to the recent-rows block.
	CompatRecentBlock uint64 = 1 << 4
	// CompatStringBounds marks parts whose non-constant string column
	// directories carry trailing 17-byte prefix bounds and hasNumeric metadata.
	CompatStringBounds uint64 = 1 << 5
	// CompatSingleToken marks parts whose non-constant single-token string
	// column directories carry flagSingleToken and trailing 8-byte
	// singleTokenMeta bounds and character masks.
	CompatSingleToken uint64 = 1 << 6
	// CompatWordRows marks parts whose unindexed flat string columns carry
	// flagWordRows and trailing sampled token postings at the end of their
	// chunks, located by a trailing uvarint suffix length in directory stats.
	CompatWordRows uint64 = 1 << 7
	// CompatNoWordIndex marks parts written with Options.NoWordIndex set so
	// later merges know to re-encode string columns when word_index is enabled.
	CompatNoWordIndex uint64 = 1 << 8
	// CompatTimeSlices marks parts carrying a part-level time-major minute
	// slice body and SEC_TIME_SLICES footer directory.
	CompatTimeSlices uint64 = 1 << 9
	// CompatDeferredIndexes marks an intermediate tier whose word lists,
	// n-gram filters, or dictionaries were intentionally deferred for a
	// later tier or final rewrite.
	CompatDeferredIndexes uint64 = 1 << 10
)

// Fixed 64-byte trailer field offsets (relative to trailer start = EOF - 64).
const (
	trailerFooterOffOffset  = 0  // uint64
	trailerFooterLenOffset  = 8  // uint64
	trailerHotTailOffOffset = 16 // uint64
	trailerCompatOffset     = 24 // uint64
	trailerIncompatOffset   = 32 // uint64
	trailerFooterCRCOffset  = 40 // uint32
	trailerCRCOffset        = 44 // uint32 (CRC32C of [0..44) || [48..64))
	trailerLenOffset        = 48 // uint16 (64)
	trailerUnicodeOffset    = 50 // uint16 ((major<<8)|(minor<<4)|patch)
	trailerDirsCRCOffset    = 52 // uint32 (0 if unset)
	trailerVersionOffset    = 56 // uint32 (1)
	trailerMagicOffset      = 60 // uint32 (0x5450584c "LXPT")
)

// Tagged TLV footer section directory layout and section IDs.
const (
	footerTableHeaderSize = 4  // u16 sectionCount + u16 reserved(0)
	sectionDescSize       = 16 // u16 id, u16 flags, u32 off, u32 storedLen, u32 rawLen

	secRequired uint16 = 1 << 0
	secZstd     uint16 = 1 << 1
	secKnown    uint16 = secRequired | secZstd

	secPaths          uint16 = 0x0001
	secSortKey        uint16 = 0x0002
	secBlockIndex     uint16 = 0x0003
	secFilters        uint16 = 0x0004
	secTotals         uint16 = 0x0005
	secCounts         uint16 = 0x0006
	secTimeCounts     uint16 = 0x0007
	secDictionaries   uint16 = 0x0008
	secNumRanges      uint16 = 0x0009
	secRecent         uint16 = 0x000A
	secColumnKinds    uint16 = 0x000B
	secSharedWords    uint16 = 0x000C
	secTimeSlices     uint16 = 0x000D
	secBlobTier       uint16 = 0x000E
	secTimeFolds      uint16 = 0x000F
	secZstdDicts      uint16 = 0x0010
	secBM25Stats      uint16 = 0x0011
	secPartWordCounts uint16 = 0x0012
	secPartIntSums    uint16 = 0x0013

	// hotTailMaxBytes caps EOF - dirsOff for which hotTailOff starts at dirsOff
	// so a single ranged GET brings dirs and footer together.
	hotTailMaxBytes = 1 << 20

	// defaultSpeculativeTailBytes is the default suffix GET size when no
	// TailHint is available from a manifest or catalog.
	defaultSpeculativeTailBytes = 256 << 10

	// maxFooterSectionBytes bounds the uncompressed size of any Zstd-compressed
	// TLV footer section before allocation.
	maxFooterSectionBytes = 64 << 20

	// Minimum raw payload sizes before Zstd-compressing eligible TLV sections.
	footerPathsZstdMin       = 16 << 10
	footerSortKeyZstdMin     = 32 << 10
	footerFiltersZstdMin     = 4 << 10
	footerCountsZstdMin      = 4 << 10
	footerNumRangesZstdMin   = 4 << 10
	footerSharedWordsZstdMin = 4 << 10
	footerTimeSlicesZstdMin  = 4 << 10
	footerTimeCountsZstdMin  = minCompressSize

	// validColumnKindsMask covers vec.KindNull (1) through vec.KindVariant (6).
	validColumnKindsMask uint8 = (1 << (vec.KindVariant + 1)) - (1 << vec.KindNull)
)

// currentTokenUnicodeVer is the packed Unicode version of the running Go toolchain.
var currentTokenUnicodeVer = packUnicodeVersion(unicode.Version)

// packUnicodeVersion packs a "major.minor.patch" Unicode version string into
// (major<<8)|(minor<<4)|patch (e.g. "17.0.0" -> 0x1100).
func packUnicodeVersion(v string) uint16 {
	var parts [3]uint8
	idx := 0
	for i := 0; i < len(v) && idx < 3; i++ {
		c := v[i]
		if c == '.' {
			idx++

			continue
		}
		if c >= '0' && c <= '9' {
			parts[idx] = parts[idx]*10 + (c - '0')
		}
	}

	return uint16(parts[0])<<8 | uint16(parts[1]&0x0f)<<4 | uint16(parts[2]&0x0f)
}

func unpackUnicodeVersion(v uint16) (major, minor, patch uint8) {
	return uint8(v >> 8), uint8((v >> 4) & 0x0f), uint8(v & 0x0f)
}

// TailHint carries manifest/catalog coordinates to open a part in 1 GET.
type TailHint struct {
	TotalSize        int64 // 0 if unknown before suffix GET
	HotTailOff       int64 // start of [dirs (if <= 1 MiB) | recent | footer..EOF]
	FooterOff        int64 // absolute offset of TLV footer
	FooterLen        int64 // byte length of TLV footer
	SpeculativeBytes int64 // fallback suffix GET size (default 256 KiB)
}

// TailHint returns the manifest coordinates recorded in the part's 64-byte trailer.
func (p *Part) TailHint() TailHint {
	return TailHint{
		TotalSize:        int64(p.totalSize),
		HotTailOff:       int64(p.hotTailOff),
		FooterOff:        int64(p.footerOff),
		FooterLen:        int64(p.footerLen),
		SpeculativeBytes: defaultSpeculativeTailBytes,
	}
}

// DirsOff returns the byte offset of the contiguous block directory region.
func (p *Part) DirsOff() uint64 { return uint64(p.dirsOff) }

// DirsLen returns the byte length of the contiguous block directory region.
func (p *Part) DirsLen() uint64 { return uint64(p.dirsLen) }

// TokenUnicodeVersion returns the (major, minor, patch) Unicode version used
// to build the part's token filters and word directories.
func (p *Part) TokenUnicodeVersion() (major, minor, patch uint8) {
	return unpackUnicodeVersion(p.tokenUnicodeVer)
}

// UnicodeMismatch reports whether the part's recorded Unicode token-rule
// version differs from the running Go toolchain's unicode.Version.
func (p *Part) UnicodeMismatch() bool {
	return p.tokenUnicodeVer != currentTokenUnicodeVer
}

// CompatFlags returns the compatible feature bitmask from the part's trailer.
func (p *Part) CompatFlags() uint64 { return p.compatFlags }

// IncompatFlags returns the incompatible feature bitmask from the part's trailer.
func (p *Part) IncompatFlags() uint64 { return p.incompatFlags }

// trailerV1 holds the decoded fields of a 64-byte LXPT v1 trailer.
type trailerV1 struct {
	footerOff       uint64
	footerLen       uint64
	hotTailOff      uint64
	compatFlags     uint64
	incompatFlags   uint64
	footerCRC       uint32
	trailerCRC      uint32
	trailerLen      uint16
	tokenUnicodeVer uint16
	dirsCRC         uint32
	version         uint32
	magic           uint32
}

func trailerChecksum(tr []byte) uint32 {
	crc := crc32.Checksum(tr[:trailerCRCOffset], castagnoli)

	return crc32.Update(crc, castagnoli, tr[trailerLenOffset:trailerSize])
}

func encodeTrailerV1(dst []byte, t trailerV1) {
	binary.LittleEndian.PutUint64(dst[trailerFooterOffOffset:], t.footerOff)
	binary.LittleEndian.PutUint64(dst[trailerFooterLenOffset:], t.footerLen)
	binary.LittleEndian.PutUint64(dst[trailerHotTailOffOffset:], t.hotTailOff)
	binary.LittleEndian.PutUint64(dst[trailerCompatOffset:], t.compatFlags)
	binary.LittleEndian.PutUint64(dst[trailerIncompatOffset:], t.incompatFlags)
	binary.LittleEndian.PutUint32(dst[trailerFooterCRCOffset:], t.footerCRC)
	binary.LittleEndian.PutUint16(dst[trailerLenOffset:], trailerSize)
	binary.LittleEndian.PutUint16(dst[trailerUnicodeOffset:], t.tokenUnicodeVer)
	binary.LittleEndian.PutUint32(dst[trailerDirsCRCOffset:], t.dirsCRC)
	binary.LittleEndian.PutUint32(dst[trailerVersionOffset:], formatVersion)
	binary.LittleEndian.PutUint32(dst[trailerMagicOffset:], fileMagic)
	binary.LittleEndian.PutUint32(dst[trailerCRCOffset:], trailerChecksum(dst))
}

func decodeTrailerV1(tr []byte, totalSize uint64) (trailerV1, error) {
	if len(tr) != trailerSize {
		return trailerV1{}, ErrCorrupt
	}
	magic := binary.LittleEndian.Uint32(tr[trailerMagicOffset:])
	if magic != fileMagic {
		return trailerV1{}, ErrCorrupt
	}
	wantCRC := binary.LittleEndian.Uint32(tr[trailerCRCOffset:])
	if trailerChecksum(tr) != wantCRC {
		return trailerV1{}, ErrCorrupt
	}
	version := binary.LittleEndian.Uint32(tr[trailerVersionOffset:])
	if version != formatVersion {
		return trailerV1{}, ErrUnsupportedVersion
	}
	tLen := binary.LittleEndian.Uint16(tr[trailerLenOffset:])
	if tLen != trailerSize {
		return trailerV1{}, ErrCorrupt
	}
	incompat := binary.LittleEndian.Uint64(tr[trailerIncompatOffset:])
	if incompat&^supportedIncompatFlags != 0 {
		return trailerV1{}, ErrUnsupportedFeature
	}
	footerOff := binary.LittleEndian.Uint64(tr[trailerFooterOffOffset:])
	footerLen := binary.LittleEndian.Uint64(tr[trailerFooterLenOffset:])
	hotTailOff := binary.LittleEndian.Uint64(tr[trailerHotTailOffOffset:])
	if totalSize < headerSize+trailerSize {
		return trailerV1{}, ErrCorrupt
	}
	limit := totalSize - trailerSize
	if footerOff < headerSize || footerOff > limit || footerLen != limit-footerOff {
		return trailerV1{}, ErrCorrupt
	}
	if hotTailOff < headerSize || hotTailOff > footerOff {
		return trailerV1{}, ErrCorrupt
	}

	return trailerV1{
		footerOff:       footerOff,
		footerLen:       footerLen,
		hotTailOff:      hotTailOff,
		compatFlags:     binary.LittleEndian.Uint64(tr[trailerCompatOffset:]),
		incompatFlags:   incompat,
		footerCRC:       binary.LittleEndian.Uint32(tr[trailerFooterCRCOffset:]),
		trailerCRC:      wantCRC,
		trailerLen:      tLen,
		tokenUnicodeVer: binary.LittleEndian.Uint16(tr[trailerUnicodeOffset:]),
		dirsCRC:         binary.LittleEndian.Uint32(tr[trailerDirsCRCOffset:]),
		version:         version,
		magic:           magic,
	}, nil
}

// ParseTailHint validates the 64-byte trailer at the end of tail and returns
// the part's TailHint without reading the rest of the part.
func ParseTailHint(tail []byte, totalSize int64) (TailHint, error) {
	if totalSize < headerSize+trailerSize || len(tail) < trailerSize || uint64(len(tail)) > uint64(totalSize) {
		return TailHint{}, ErrCorrupt
	}
	tr, err := decodeTrailerV1(tail[len(tail)-trailerSize:], uint64(totalSize))
	if err != nil {
		return TailHint{}, err
	}

	return TailHint{
		TotalSize:        totalSize,
		HotTailOff:       int64(tr.hotTailOff),
		FooterOff:        int64(tr.footerOff),
		FooterLen:        int64(tr.footerLen),
		SpeculativeBytes: defaultSpeculativeTailBytes,
	}, nil
}

type sectionDesc struct {
	id        uint16
	flags     uint16
	off       uint32
	storedLen uint32
	rawLen    uint32
}

// parseSectionTable validates the TLV section directory at the start of footer
// and appends descriptors for every section to dst. Unknown required sections
// return ErrUnsupportedFeature; unknown optional sections are preserved.
func parseSectionTable(footer []byte, dst []sectionDesc) ([]sectionDesc, error) {
	if len(footer) < footerTableHeaderSize {
		return nil, ErrCorrupt
	}
	count := int(binary.LittleEndian.Uint16(footer[0:]))
	reserved := binary.LittleEndian.Uint16(footer[2:])
	if reserved != 0 {
		return nil, ErrCorrupt
	}
	tableEnd := uint64(footerTableHeaderSize) + uint64(count)*sectionDescSize
	if tableEnd > uint64(len(footer)) {
		return nil, ErrCorrupt
	}
	descs := dst[:0]
	if cap(descs) < count {
		descs = make([]sectionDesc, 0, count)
	}
	prevEnd := tableEnd
	var seenKnown uint32
	for i := range count {
		e := footer[footerTableHeaderSize+i*sectionDescSize:]
		d := sectionDesc{
			id:        binary.LittleEndian.Uint16(e[0:]),
			flags:     binary.LittleEndian.Uint16(e[2:]),
			off:       binary.LittleEndian.Uint32(e[4:]),
			storedLen: binary.LittleEndian.Uint32(e[8:]),
			rawLen:    binary.LittleEndian.Uint32(e[12:]),
		}
		if uint64(d.off) < prevEnd || uint64(d.storedLen) > uint64(len(footer))-uint64(d.off) {
			return nil, ErrCorrupt
		}
		prevEnd = uint64(d.off) + uint64(d.storedLen)
		if d.flags&^secKnown != 0 {
			if d.flags&secRequired != 0 {
				return nil, ErrUnsupportedFeature
			}

			return nil, ErrCorrupt
		}
		if d.flags&secZstd == 0 {
			if d.rawLen != d.storedLen {
				return nil, ErrCorrupt
			}
		} else if uint64(d.rawLen) > maxFooterSectionBytes {
			return nil, ErrCorrupt
		}
		if d.id >= secPaths && d.id <= secPartIntSums {
			bit := uint32(1) << d.id
			if seenKnown&bit != 0 {
				return nil, ErrCorrupt
			}
			seenKnown |= bit
		} else if d.flags&secRequired != 0 {
			return nil, ErrUnsupportedFeature
		}
		descs = append(descs, d)
	}

	return descs, nil
}

// footerScratchPool pools temporary decompression buffers during Open so
// Zstd-compressed sections parsed into Go slices add minimal GC churn.
var footerScratchPool = sync.Pool{New: func() any { return new([]byte) }}

// decodeSectionPayload returns the raw bytes of desc from footer. When
// desc.flags&secZstd == 0, it aliases footer with zero allocations (owned=false).
// When Zstd-compressed, it validates rawLen against maxFooterSectionBytes and
// acct (if non-nil), decompresses into a freshly sized or pooled buffer, and
// returns owned=true.
func decodeSectionPayload(footer []byte, d sectionDesc, acct *mem.Account, reusable bool) (payload []byte, release func(), err error) {
	stored := footer[d.off : d.off+d.storedLen]
	if d.flags&secZstd == 0 {
		return stored, nil, nil
	}
	if uint64(d.rawLen) > maxFooterSectionBytes {
		return nil, nil, ErrCorrupt
	}
	if acct != nil {
		if err := acct.ReserveNow(int64(d.rawLen)); err != nil {
			return nil, nil, err
		}
	}
	codecs()
	var dst []byte
	var pooled *[]byte
	if reusable {
		pooled = footerScratchPool.Get().(*[]byte)
		if cap(*pooled) < int(d.rawLen) {
			*pooled = make([]byte, 0, d.rawLen)
		}
		dst = (*pooled)[:0]
	} else {
		dst = make([]byte, 0, d.rawLen)
	}
	out, derr := decoder.DecodeAll(stored, dst)
	if derr != nil || uint64(len(out)) != uint64(d.rawLen) {
		if pooled != nil {
			if cap(out) <= 4<<20 {
				*pooled = out[:0]
			}
			footerScratchPool.Put(pooled)
		}
		if acct != nil {
			acct.Release(int64(d.rawLen))
		}

		return nil, nil, ErrCorrupt
	}
	if pooled != nil {
		release = func() {
			if cap(out) <= 4<<20 {
				*pooled = out[:0]
			}
			footerScratchPool.Put(pooled)
			if acct != nil {
				acct.Release(int64(d.rawLen))
			}
		}
	}

	return out, release, nil
}

// footerSection holds a staged TLV section before assembly into the footer.
type footerSection struct {
	id      uint16
	flags   uint16
	rawLen  uint32
	payload []byte
}

// tlvFooterBuilder accumulates TLV sections and assembles the contiguous footer.
type tlvFooterBuilder struct {
	sections []footerSection
	anyZstd  bool
	zbuf     []byte
}

func (b *tlvFooterBuilder) addRaw(id, flags uint16, payload []byte) {
	b.sections = append(b.sections, footerSection{
		id:      id,
		flags:   flags,
		rawLen:  uint32(len(payload)),
		payload: payload,
	})
}

func (b *tlvFooterBuilder) addCompressible(id, flags uint16, raw []byte, minBytes int, level Level) {
	if len(raw) >= minBytes {
		codecs()
		enc := encoders[LevelFast]
		if level == LevelCompact {
			enc = encoders[LevelCompact]
		}
		comp := enc.EncodeAll(raw, b.zbuf[:0])
		if len(comp) < len(raw) {
			owned := make([]byte, len(comp))
			copy(owned, comp)
			b.zbuf = comp[:0]
			b.anyZstd = true
			b.sections = append(b.sections, footerSection{
				id:      id,
				flags:   flags | secZstd,
				rawLen:  uint32(len(raw)),
				payload: owned,
			})

			return
		}
		b.zbuf = comp[:0]
	}
	b.addRaw(id, flags, raw)
}

// addCompressibleCapped adds a compressible section only when its stored
// payload does not exceed maxStored bytes.
func (b *tlvFooterBuilder) addCompressibleCapped(id, flags uint16, raw []byte, minBytes int, level Level, maxStored int) {
	before := len(b.sections)
	prevZstd := b.anyZstd
	b.addCompressible(id, flags, raw, minBytes, level)
	if len(b.sections) > before && len(b.sections[before].payload) > maxStored {
		b.sections = b.sections[:before]
		b.anyZstd = prevZstd
	}
}

func (b *tlvFooterBuilder) encodedLen() int {
	total := footerTableHeaderSize + len(b.sections)*sectionDescSize
	for _, s := range b.sections {
		total += len(s.payload)
	}

	return total
}

func (b *tlvFooterBuilder) finish(dst []byte) []byte {
	tableSize := footerTableHeaderSize + len(b.sections)*sectionDescSize
	total := tableSize
	for _, s := range b.sections {
		total += len(s.payload)
	}
	if cap(dst) < total {
		dst = make([]byte, total)
	} else {
		dst = dst[:total]
	}
	binary.LittleEndian.PutUint16(dst[0:], uint16(len(b.sections)))
	binary.LittleEndian.PutUint16(dst[2:], 0)
	off := uint32(tableSize)
	for i, s := range b.sections {
		e := dst[footerTableHeaderSize+i*sectionDescSize:]
		binary.LittleEndian.PutUint16(e[0:], s.id)
		binary.LittleEndian.PutUint16(e[2:], s.flags)
		binary.LittleEndian.PutUint32(e[4:], off)
		binary.LittleEndian.PutUint32(e[8:], uint32(len(s.payload)))
		binary.LittleEndian.PutUint32(e[12:], s.rawLen)
		copy(dst[off:], s.payload)
		off += uint32(len(s.payload))
	}

	return dst
}

// appendRecentTLV copies all existing TLV sections from oldFooter verbatim
// (preserving Zstd compression and any unknown optional sections) and appends
// SEC_RECENT with payload recentPayload.
func appendRecentTLV(oldFooter, recentPayload []byte) ([]byte, error) {
	var descBuf [24]sectionDesc
	descs, err := parseSectionTable(oldFooter, descBuf[:0])
	if err != nil {
		return nil, err
	}
	oldCount := len(descs)
	newCount := oldCount + 1
	oldTableSize := footerTableHeaderSize + oldCount*sectionDescSize
	newTableSize := footerTableHeaderSize + newCount*sectionDescSize
	oldPayloads := oldFooter[oldTableSize:]
	out := make([]byte, newTableSize+len(oldPayloads)+len(recentPayload))
	binary.LittleEndian.PutUint16(out[0:], uint16(newCount))
	binary.LittleEndian.PutUint16(out[2:], 0)
	for i, d := range descs {
		e := out[footerTableHeaderSize+i*sectionDescSize:]
		binary.LittleEndian.PutUint16(e[0:], d.id)
		binary.LittleEndian.PutUint16(e[2:], d.flags)
		binary.LittleEndian.PutUint32(e[4:], d.off+sectionDescSize)
		binary.LittleEndian.PutUint32(e[8:], d.storedLen)
		binary.LittleEndian.PutUint32(e[12:], d.rawLen)
	}
	recentOff := uint32(newTableSize + len(oldPayloads))
	e := out[footerTableHeaderSize+oldCount*sectionDescSize:]
	binary.LittleEndian.PutUint16(e[0:], secRecent)
	binary.LittleEndian.PutUint16(e[2:], 0)
	binary.LittleEndian.PutUint32(e[4:], recentOff)
	binary.LittleEndian.PutUint32(e[8:], uint32(len(recentPayload)))
	binary.LittleEndian.PutUint32(e[12:], uint32(len(recentPayload)))
	copy(out[newTableSize:], oldPayloads)
	copy(out[recentOff:], recentPayload)

	return out, nil
}

// computeHotTailOff returns the starting offset of the Hot Tail region:
// dirsOff when EOF - dirsOff <= 1 MiB, otherwise fallbackOff (recentOff or footerOff).
func computeHotTailOff(dirsOff, fallbackOff, eof uint64) uint64 {
	if eof >= dirsOff && eof-dirsOff <= hotTailMaxBytes {
		return dirsOff
	}

	return fallbackOff
}

// footerRegionName maps a TLV section ID to its Usage.Regions key.
func footerRegionName(id uint16) string {
	switch id {
	case secPaths:
		return "footer.paths"
	case secSortKey:
		return "footer.sort_key"
	case secBlockIndex:
		return "footer.block_index"
	case secFilters:
		return "footer.filters"
	case secTotals:
		return "footer.totals"
	case secCounts:
		return "footer.counted_values"
	case secTimeCounts:
		return "footer.time_counts"
	case secDictionaries:
		return "footer.dictionaries"
	case secNumRanges:
		return "footer.number_ranges"
	case secRecent:
		return "footer.recent"
	case secColumnKinds:
		return "footer.column_kinds"
	case secSharedWords:
		return "footer.shared_words"
	case secTimeSlices:
		return "footer.time_slices"
	case secTimeFolds:
		return "footer.time_folds"
	case secZstdDicts:
		return "footer.zstd_dicts"
	case secBlobTier:
		return "footer.blob_tier"
	case secBM25Stats:
		return "footer.bm25_stats"
	case secPartWordCounts:
		return "footer.word_counts"
	case secPartIntSums:
		return "footer.int_sums"
	default:
		return "footer.other"
	}
}
