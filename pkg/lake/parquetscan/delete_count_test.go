package parquetscan

import (
	"testing"

	"github.com/lynxbase/lynxdb/pkg/vec"
)

func TestCountBitmapRangeExhaustiveAlignment(t *testing.T) {
	t.Parallel()
	const nBits = 205
	bm := make(vec.Bitmap, vec.BitmapWords(nBits))
	// Populate a mix of isolated bits, word boundaries (0, 63, 64, 127, 128, 191, 192),
	// and dense runs across all 4 words.
	setPos := []int{
		0, 1, 7, 31, 32, 62, 63,
		64, 65, 70, 71, 72, 73, 95, 126, 127,
		128, 140, 141, 142, 190, 191,
		192, 193, 200, 204,
	}
	isSet := make([]bool, nBits+32)
	for _, p := range setPos {
		bm.Set(p)
		isSet[p] = true
	}

	// Exhaustively check every [start, end) pair including empty ranges,
	// intra-word ranges, multi-word unaligned head/tail ranges, and ranges
	// extending past len(bm)*64.
	maxBound := uint32(len(bm)*64 + 16)
	for start := uint32(0); start <= maxBound; start++ {
		for end := start; end <= maxBound; end++ {
			want := 0
			for i := start; i < min(end, uint32(len(isSet))); i++ {
				if isSet[i] {
					want++
				}
			}
			if got := countBitmapRange(bm, start, end); got != want {
				t.Fatalf("countBitmapRange([%d, %d)) = %d, want %d", start, end, got, want)
			}
		}
	}
}
