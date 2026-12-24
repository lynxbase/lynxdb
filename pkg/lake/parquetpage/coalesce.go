package parquetpage

import (
	"cmp"
	"math"
	"slices"

	"github.com/lynxbase/lynxdb/pkg/lake/lxidx"
)

const (
	// DefaultCoalesceGap is the default 64 KiB gap bridged when merging adjacent
	// Parquet dictionary and data page ranges into one S3/NVMe fetch.
	DefaultCoalesceGap int64 = 64 << 10 // 64 KiB

	// DefaultMaxRangeBytes is the default 2 MiB ceiling on one coalesced byte range.
	DefaultMaxRangeBytes int64 = 2 << 20 // 2 MiB

	stackRangeCap = 128
)

// RangeRequest represents one coalesced S3/NVMe byte range [Offset, Offset+Length).
type RangeRequest struct {
	Offset int64
	Length int64
}

// CoalesceSpans merges required DictPage and DataPage ranges across spans
// respecting gap (max bridged hole between adjacent ranges) and maxSpan (max
// total length of a merged range; a single page exceeding maxSpan is kept intact).
//
// When total input intervals <= 128 and dst has sufficient capacity, CoalesceSpans
// performs 0 heap allocations.
func CoalesceSpans(spans []lxidx.PageSpan, gap, maxSpan int64, dst []RangeRequest) []RangeRequest {
	out := dst[:0]
	if len(spans) == 0 {
		return out
	}
	if gap < 0 {
		gap = DefaultCoalesceGap
	}
	if maxSpan <= 0 {
		maxSpan = DefaultMaxRangeBytes
	}

	total := 0
	for i := range spans {
		sp := &spans[i]
		if sp.DictLen > 0 {
			total++
		}
		total += len(sp.Pages)
	}
	if total == 0 {
		return out
	}

	var stackRaw [stackRangeCap]RangeRequest
	var raw []RangeRequest
	if total <= len(stackRaw) {
		raw = stackRaw[:0]
	} else {
		raw = make([]RangeRequest, 0, total)
	}

	for i := range spans {
		sp := &spans[i]
		if sp.DictLen > 0 && sp.DictOff <= math.MaxInt64-uint64(sp.DictLen) {
			raw = append(raw, RangeRequest{
				Offset: int64(sp.DictOff),
				Length: int64(sp.DictLen),
			})
		}
		for _, p := range sp.Pages {
			if p.TotalPageBytes == 0 || p.ByteOffset > math.MaxInt64-uint64(p.TotalPageBytes) {
				continue
			}
			raw = append(raw, RangeRequest{
				Offset: int64(p.ByteOffset),
				Length: int64(p.TotalPageBytes),
			})
		}
	}

	return coalesceRawRanges(raw, gap, maxSpan, out)
}

func coalesceRawRanges(raw []RangeRequest, gap, maxSpan int64, dst []RangeRequest) []RangeRequest {
	out := dst[:0]
	if len(raw) == 0 {
		return out
	}
	if len(raw) > 1 && !isRangesSorted(raw) {
		sortRangeRequests(raw)
	}

	curOff := raw[0].Offset
	curEnd := curOff + raw[0].Length

	for i := 1; i < len(raw); i++ {
		next := raw[i]
		nextOff := next.Offset
		nextEnd := nextOff + next.Length

		// Exact duplicate or fully subsumed interval: skip without emitting.
		if nextEnd <= curEnd {
			continue
		}

		interGap := max(int64(0), nextOff-curEnd)
		mergedEnd := max(curEnd, nextEnd)
		mergedLen := mergedEnd - curOff

		if interGap <= gap && mergedLen <= maxSpan {
			curEnd = mergedEnd

			continue
		}

		out = append(out, RangeRequest{
			Offset: curOff,
			Length: curEnd - curOff,
		})
		curOff = nextOff
		curEnd = nextEnd
	}

	out = append(out, RangeRequest{
		Offset: curOff,
		Length: curEnd - curOff,
	})

	return out
}

func isRangesSorted(r []RangeRequest) bool {
	for i := 1; i < len(r); i++ {
		if r[i].Offset < r[i-1].Offset || (r[i].Offset == r[i-1].Offset && r[i].Length > r[i-1].Length) {
			return false
		}
	}

	return true
}

func sortRangeRequests(r []RangeRequest) {
	n := len(r)
	if n <= 32 {
		for i := 1; i < n; i++ {
			tmp := r[i]
			j := i
			for j > 0 {
				prev := r[j-1]
				if prev.Offset < tmp.Offset || (prev.Offset == tmp.Offset && prev.Length >= tmp.Length) {
					break
				}
				r[j] = prev
				j--
			}
			r[j] = tmp
		}

		return
	}
	slices.SortFunc(r, func(a, b RangeRequest) int {
		if c := cmp.Compare(a.Offset, b.Offset); c != 0 {
			return c
		}
		// Longer range first at identical offset so subsumed duplicates fold immediately.
		return cmp.Compare(b.Length, a.Length)
	})
}
