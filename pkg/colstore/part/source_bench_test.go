package part

import (
	"context"
	"runtime"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/colstore/tokenfilter"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

// BenchmarkLocalFastPathDecode measures steady-state decoding on the local
// direct-slice fast path (0 B/op, 0 allocs/op, zero interface dispatch).
func BenchmarkLocalFastPathDecode(b *testing.B) {
	raw := buildRichRemotePart(b, false)
	p, err := Open(raw)
	if err != nil {
		b.Fatal(err)
	}
	var blk Block
	if err := p.OpenBlock(0, &blk); err != nil {
		b.Fatal(err)
	}
	refs := blk.Columns()
	var col vec.Column
	runtime.GC()
	// Warm up column buffers, pooled scratch, and sound checksums before timing.
	for i := range refs {
		if err := blk.Decode(&refs[i], &col); err != nil {
			b.Fatal(err)
		}
	}
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		for i := range refs {
			if err := blk.Decode(&refs[i], &col); err != nil {
				b.Fatal(err)
			}
		}
	}
}

// BenchmarkRemoteOpenAndPrune measures opening a part over MockRemoteSource
// and pruning all blocks through FilterCursor.
func BenchmarkRemoteOpenAndPrune(b *testing.B) {
	raw := buildRichRemotePart(b, false)
	local, err := Open(raw)
	if err != nil {
		b.Fatal(err)
	}
	hint := local.TailHint()
	policy := remoteS3Policy()
	hash := tokenfilter.AppendHashes(nil, []byte("nonexistent_token_xyz"))[0]
	ctx := context.Background()

	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		src := newMockRemoteSource(raw, policy)
		rp, err := OpenSource(ctx, src, hint)
		if err != nil {
			b.Fatal(err)
		}
		fc := rp.NewFilterCursor(ctx)
		for bi := 0; bi < rp.NumBlocks(); bi++ {
			if _, err := fc.MayContainToken(bi, hash); err != nil {
				b.Fatal(err)
			}
		}
		fc.Close()
		if leaked := src.CheckNoLeakedPins(); leaked != 0 {
			b.Fatalf("leaked pins: %d", leaked)
		}
	}
}
