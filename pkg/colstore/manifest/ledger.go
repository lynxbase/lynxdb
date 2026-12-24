package manifest

import (
	"encoding/binary"
	"fmt"
	"math"
)

// WholeFileRG marks a LoadLedgerEntry that covers an entire source file rather
// than a Parquet row-group checkpoint slice.
const WholeFileRG int32 = -1

// LoadLedgerEntry records an atomically committed source file or Parquet
// row-group slice [RGStart, RGEnd) in the LXMF v1 manifest so interrupted
// server-side loads resume with zero duplicate rows.
type LoadLedgerEntry struct {
	URI             string
	ETag            string
	Size            int64
	RGStart         int32
	RGEnd           int32
	Rows            uint64
	Expired         uint64
	CommittedUnixNS int64
}

// IsWholeFile reports whether e represents a full-file commit rather than a
// row-group checkpoint slice.
func (e LoadLedgerEntry) IsWholeFile() bool {
	return e.RGStart == WholeFileRG && e.RGEnd == WholeFileRG
}

// LedgerKey identifies a unique committed slice for deduplication.
type LedgerKey struct {
	URI     string
	ETag    string
	Size    int64
	RGStart int32
	RGEnd   int32
}

// Key returns the deduplication key for e.
func (e LoadLedgerEntry) Key() LedgerKey {
	return LedgerKey{
		URI:     e.URI,
		ETag:    e.ETag,
		Size:    e.Size,
		RGStart: e.RGStart,
		RGEnd:   e.RGEnd,
	}
}

// EncodeLoadLedgerEntry encodes a single LoadLedgerEntry as an LXMF v1
// ExtTagLoadLedgerEntry TLV extension.
func EncodeLoadLedgerEntry(e LoadLedgerEntry) Extension {
	return EncodeLoadLedgerEntries([]LoadLedgerEntry{e})
}

// EncodeLoadLedgerEntries packs one or more LoadLedgerEntry records into a
// single little-endian varint-packed LXMF v1 ExtTagLoadLedgerEntry extension.
func EncodeLoadLedgerEntries(entries []LoadLedgerEntry) Extension {
	if len(entries) == 0 {
		return Extension{}
	}
	est := binary.MaxVarintLen64
	for i := range entries {
		est += len(entries[i].URI) + len(entries[i].ETag) + 48
	}
	buf := make([]byte, 0, est)
	buf = binary.AppendUvarint(buf, uint64(len(entries)))
	for i := range entries {
		e := &entries[i]
		buf = binary.AppendUvarint(buf, uint64(len(e.URI)))
		buf = append(buf, e.URI...)
		buf = binary.AppendUvarint(buf, uint64(len(e.ETag)))
		buf = append(buf, e.ETag...)
		buf = binary.AppendVarint(buf, e.Size)
		buf = binary.AppendVarint(buf, int64(e.RGStart))
		buf = binary.AppendVarint(buf, int64(e.RGEnd))
		buf = binary.AppendUvarint(buf, e.Rows)
		buf = binary.AppendUvarint(buf, e.Expired)
		buf = binary.LittleEndian.AppendUint64(buf, uint64(e.CommittedUnixNS))
	}

	return Extension{Tag: ExtTagLoadLedgerEntry, Value: buf}
}

// DecodeLoadLedgerEntries decodes all ExtTagLoadLedgerEntry extensions in exts,
// deduplicating repeated entries by LedgerKey while keeping the latest commit.
func DecodeLoadLedgerEntries(exts []Extension) ([]LoadLedgerEntry, error) {
	var out []LoadLedgerEntry
	var seen map[LedgerKey]int
	for _, ext := range exts {
		if ext.Tag != ExtTagLoadLedgerEntry || len(ext.Value) == 0 {
			continue
		}
		b := ext.Value
		count, n := binary.Uvarint(b)
		if n <= 0 {
			return nil, fmt.Errorf("%w: truncated load ledger count", ErrCorrupt)
		}
		b = b[n:]
		// Each entry needs at least 15 bytes on the wire (7 varints + 8B int64).
		if count > uint64(len(b))/15 {
			return nil, fmt.Errorf("%w: load ledger count %d exceeds payload size", ErrCorrupt, count)
		}
		if out == nil {
			out = make([]LoadLedgerEntry, 0, count)
			seen = make(map[LedgerKey]int, count)
		}
		for i := range count {
			e, rest, err := decodeOneLoadLedgerEntry(b)
			if err != nil {
				return nil, fmt.Errorf("%w: load ledger entry %d: %w", ErrCorrupt, i, err)
			}
			b = rest
			k := e.Key()
			if idx, ok := seen[k]; ok {
				out[idx] = e
			} else {
				seen[k] = len(out)
				out = append(out, e)
			}
		}
		if len(b) != 0 {
			return nil, fmt.Errorf("%w: %d trailing bytes in load ledger extension", ErrCorrupt, len(b))
		}
	}

	return out, nil
}

func decodeOneLoadLedgerEntry(b []byte) (LoadLedgerEntry, []byte, error) {
	var e LoadLedgerEntry

	uriLen, n := binary.Uvarint(b)
	if n <= 0 || uriLen > uint64(len(b)-n) {
		return e, nil, fmt.Errorf("truncated uri")
	}
	b = b[n:]
	e.URI = string(b[:uriLen])
	b = b[uriLen:]

	etagLen, n := binary.Uvarint(b)
	if n <= 0 || etagLen > uint64(len(b)-n) {
		return e, nil, fmt.Errorf("truncated etag")
	}
	b = b[n:]
	e.ETag = string(b[:etagLen])
	b = b[etagLen:]

	size, n := binary.Varint(b)
	if n <= 0 {
		return e, nil, fmt.Errorf("truncated size")
	}
	e.Size = size
	b = b[n:]

	rgStart, n := binary.Varint(b)
	if n <= 0 || rgStart < math.MinInt32 || rgStart > math.MaxInt32 {
		return e, nil, fmt.Errorf("invalid rg_start")
	}
	e.RGStart = int32(rgStart)
	b = b[n:]

	rgEnd, n := binary.Varint(b)
	if n <= 0 || rgEnd < math.MinInt32 || rgEnd > math.MaxInt32 {
		return e, nil, fmt.Errorf("invalid rg_end")
	}
	e.RGEnd = int32(rgEnd)
	b = b[n:]

	rows, n := binary.Uvarint(b)
	if n <= 0 {
		return e, nil, fmt.Errorf("truncated rows")
	}
	e.Rows = rows
	b = b[n:]

	expired, n := binary.Uvarint(b)
	if n <= 0 {
		return e, nil, fmt.Errorf("truncated expired")
	}
	e.Expired = expired
	b = b[n:]

	if len(b) < 8 {
		return e, nil, fmt.Errorf("truncated committed_ns")
	}
	e.CommittedUnixNS = int64(binary.LittleEndian.Uint64(b[:8]))
	b = b[8:]

	return e, b, nil
}

// MergeLoadLedgerEntries appends added entries onto base, updating existing
// entries with the same LedgerKey in place.
func MergeLoadLedgerEntries(base, added []LoadLedgerEntry) []LoadLedgerEntry {
	if len(added) == 0 {
		return base
	}
	index := make(map[LedgerKey]int, len(base)+len(added))
	for i := range base {
		index[base[i].Key()] = i
	}
	for i := range added {
		k := added[i].Key()
		if idx, ok := index[k]; ok {
			base[idx] = added[i]
		} else {
			index[k] = len(base)
			base = append(base, added[i])
		}
	}

	return base
}

// PruneLoadLedgerEntries drops entries committed strictly before cutoffUnixNS.
// A cutoff <= 0 retains all entries.
func PruneLoadLedgerEntries(entries []LoadLedgerEntry, cutoffUnixNS int64) (kept []LoadLedgerEntry, removed int) {
	if cutoffUnixNS <= 0 || len(entries) == 0 {
		return entries, 0
	}
	kept = make([]LoadLedgerEntry, 0, len(entries))
	for i := range entries {
		if entries[i].CommittedUnixNS >= cutoffUnixNS {
			kept = append(kept, entries[i])
		} else {
			removed++
		}
	}
	if len(kept) == 0 {
		return nil, removed
	}

	return kept, removed
}

// compactExtensions consolidates multiple ExtTagLoadLedgerEntry extensions into
// a single deduplicated extension while preserving all other extension tags in
// order. If an ExtTagLoadLedgerEntry payload is not in the binary ledger format,
// all extensions are returned unchanged.
func compactExtensions(exts []Extension) []Extension {
	if len(exts) == 0 {
		return nil
	}
	var ledgerCount int
	for _, ext := range exts {
		if ext.Tag == ExtTagLoadLedgerEntry {
			ledgerCount++
		}
	}
	if ledgerCount <= 1 {
		out := make([]Extension, len(exts))
		copy(out, exts)
		return out
	}
	entries, err := DecodeLoadLedgerEntries(exts)
	if err != nil {
		out := make([]Extension, len(exts))
		copy(out, exts)
		return out
	}
	out := make([]Extension, 0, len(exts)-ledgerCount+1)
	for _, ext := range exts {
		if ext.Tag != ExtTagLoadLedgerEntry {
			out = append(out, ext)
		}
	}
	if len(entries) > 0 {
		out = append(out, EncodeLoadLedgerEntries(entries))
	}
	return out
}

// ReplaceLoadLedgerExtensions replaces any ExtTagLoadLedgerEntry entries inside
// exts with entries (removing the tag completely when entries is empty).
func ReplaceLoadLedgerExtensions(exts []Extension, entries []LoadLedgerEntry) []Extension {
	out := make([]Extension, 0, len(exts)+1)
	for _, ext := range exts {
		if ext.Tag != ExtTagLoadLedgerEntry {
			out = append(out, ext)
		}
	}
	if len(entries) > 0 {
		out = append(out, EncodeLoadLedgerEntries(entries))
	}
	return out
}

