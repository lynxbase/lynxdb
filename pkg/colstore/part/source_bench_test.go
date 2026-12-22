package part

import (
	"context"
	"runtime"
	"sync/atomic"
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

// BenchmarkRemoteDictFind measures cold (DictMetaTail + 1 macro-page) and warm
// (1 macro-page) Dictionary.FindContext latency, GET count, and bytes fetched
// over MockRemoteSource on a multi-macro-page dictionary.
func BenchmarkRemoteDictFind(b *testing.B) {
	const entries = 500_000
	_, ld, raw := syntheticPackedDict(b, entries)
	policy := remoteS3Policy()
	ctx := context.Background()

	makeRemote := func() (*Dictionary, *MockRemoteSource) {
		src := newMockRemoteSource(raw, policy)
		rd := &Dictionary{
			pathID:      ld.pathID,
			codes:       ld.codes,
			stored:      ld.stored,
			values:      ld.values,
			flat:        ld.flat,
			off:         ld.off,
			size:        ld.size,
			slotsLen:    ld.slotsLen,
			exceptLen:   ld.exceptLen,
			liveLen:     ld.liveLen,
			dataLen:     ld.dataLen,
			metaTailOff: ld.metaTailOff,
			metaTailLen: ld.metaTailLen,
			hasMetaTail: ld.hasMetaTail,
			exceptions:  ld.exceptions,
			head:        ld.head,
			source:      src,
			policy:      &policy,
			reader:      ld.reader,
			sound:       make([]atomic.Uint64, len(ld.sound)),
			wanted:      make([]atomic.Uint64, len(ld.wanted)),
		}
		rd.reader.codes = nil

		return rd, src
	}

	keys := make([][]byte, 64)
	for i := range keys {
		keys[i] = syntheticKey((i*7919 + 12345) % entries)
	}

	b.Run("cold", func(b *testing.B) {
		rd, src := makeRemote()
		defer func() {
			rd.close()
			if leaked := src.CheckNoLeakedPins(); leaked != 0 {
				b.Fatalf("leaked pins: %d", leaked)
			}
		}()
		b.ReportAllocs()
		var totalGets, totalBytes int64
		for i := 0; i < b.N; i++ {
			b.StopTimer()
			rd.recheck()
			src.resetStats()
			k := keys[i%len(keys)]
			b.StartTimer()
			_, ok, err := rd.FindContext(ctx, k)
			if err != nil || !ok {
				b.Fatalf("cold FindContext: ok=%v err=%v", ok, err)
			}
			b.StopTimer()
			g, _, _, nbytes, _ := src.stats()
			totalGets += int64(g)
			totalBytes += nbytes
		}
		b.ReportMetric(float64(totalGets)/float64(b.N), "gets/op")
		b.ReportMetric(float64(totalBytes)/float64(b.N), "fetched-B/op")
	})

	b.Run("warm", func(b *testing.B) {
		rd, src := makeRemote()
		defer func() {
			rd.close()
			if leaked := src.CheckNoLeakedPins(); leaked != 0 {
				b.Fatalf("leaked pins: %d", leaked)
			}
		}()
		if _, ok, err := rd.FindContext(ctx, keys[0]); err != nil || !ok {
			b.Fatalf("warmup FindContext: ok=%v err=%v", ok, err)
		}
		src.resetStats()
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			if _, ok, err := rd.FindContext(ctx, keys[i%len(keys)]); err != nil || !ok {
				b.Fatalf("warm FindContext: ok=%v err=%v", ok, err)
			}
		}
		b.StopTimer()
		g, _, _, nbytes, _ := src.stats()
		b.ReportMetric(float64(g)/float64(b.N), "gets/op")
		b.ReportMetric(float64(nbytes)/float64(b.N), "fetched-B/op")
	})
}
