package part

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math/rand"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lynxbase/lynxdb/pkg/colstore/shred"
	"github.com/lynxbase/lynxdb/pkg/colstore/tokenfilter"
	"github.com/lynxbase/lynxdb/pkg/mem"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

type activePin struct {
	off    int64
	length int64
	budget *mem.Budget
}

// MockRemoteSource implements PartSource, RangeInvalidator, and RangeReleaser
// over an immutable byte slice, returning disjoint buffers per pin, charging
// mem.BudgetFrom(ctx), recording exact GET counts and byte ranges, and
// supporting corrupt-range and error injection.
type MockRemoteSource struct {
	id     PartID
	raw    []byte
	policy IOPolicy

	mu             sync.Mutex
	nextToken      uint64
	active         map[uint64]activePin
	doubleReleased int
	gets           []ByteRange
	tailGets       int
	offset0Gets    int
	bytesRead      int64
	prefetches     []ByteRange
	invalidations  []ByteRange

	// Optional fault injection hooks.
	corruptOnce   func(off, length int64) bool
	corruptAlways func(off, length int64) bool
	corrupted     map[[2]int64]bool
	invalidated   map[[2]int64]bool
	failRange     func(ctx context.Context, off, length int64) error
	delay         time.Duration
}

var (
	_ PartSource       = (*MockRemoteSource)(nil)
	_ RangeInvalidator = (*MockRemoteSource)(nil)
	_ RangeReleaser    = (*MockRemoteSource)(nil)
)

func newMockRemoteSource(raw []byte, policy IOPolicy) *MockRemoteSource {
	return &MockRemoteSource{
		id:          PartID{Key: "remote/test.part", ETag: "etag-1", Size: int64(len(raw))},
		raw:         bytes.Clone(raw),
		policy:      policy,
		active:      make(map[uint64]activePin),
		corrupted:   make(map[[2]int64]bool),
		invalidated: make(map[[2]int64]bool),
	}
}

func (m *MockRemoteSource) ID() PartID         { return m.id }
func (m *MockRemoteSource) Size() int64        { return int64(len(m.raw)) }
func (m *MockRemoteSource) IOPolicy() IOPolicy { return m.policy }
func (m *MockRemoteSource) Close() error       { return nil }

func (m *MockRemoteSource) pin(ctx context.Context, off, length int64) (SectionView, error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return SectionView{}, err
		}
	}
	if m.delay > 0 {
		select {
		case <-time.After(m.delay):
		case <-ctx.Done():
			return SectionView{}, ctx.Err()
		}
	}
	if m.failRange != nil {
		if err := m.failRange(ctx, off, length); err != nil {
			return SectionView{}, err
		}
	}
	if off < 0 || length < 0 || off+length > int64(len(m.raw)) {
		return SectionView{}, ErrCorrupt
	}
	budget := mem.BudgetFrom(ctx)
	if budget != nil && length > 0 {
		if err := budget.Reserve(length, "part.remote_pin"); err != nil {
			return SectionView{}, err
		}
	}
	// Allocate a disjoint buffer so no two pins share a backing array.
	buf := make([]byte, length)
	copy(buf, m.raw[off:off+length])

	m.mu.Lock()
	m.gets = append(m.gets, ByteRange{Off: off, Len: length})
	m.bytesRead += length
	if off == 0 && length > 0 {
		m.offset0Gets++
	}
	key := [2]int64{off, length}
	shouldCorrupt := false
	if m.corruptAlways != nil && m.corruptAlways(off, length) {
		shouldCorrupt = true
	} else if m.corruptOnce != nil && m.corruptOnce(off, length) && !m.invalidated[key] {
		shouldCorrupt = true
		m.corrupted[key] = true
	}
	if shouldCorrupt && len(buf) > 0 {
		// PinTail returns [HotTailOff, EOF) = dirs || footer || trailer; flip
		// the trailing byte so OpenSource always sees corrupt footer/trailer
		// regardless of how large dirs is relative to the footer.
		if off+length == int64(len(m.raw)) {
			buf[len(buf)-1] ^= 0xFF
		} else {
			buf[len(buf)/2] ^= 0xFF
		}
	}
	m.nextToken++
	tok := m.nextToken
	m.active[tok] = activePin{off: off, length: length, budget: budget}
	m.mu.Unlock()

	return SectionView{Data: buf, Releaser: m, Token: tok}, nil
}

func (m *MockRemoteSource) PinRange(ctx context.Context, off, length int64) (SectionView, error) {
	return m.pin(ctx, off, length)
}

func (m *MockRemoteSource) PinTail(ctx context.Context, hint TailHint) (SectionView, int64, int64, error) {
	total := int64(len(m.raw))
	var off int64
	switch {
	case hint.HotTailOff > 0 && hint.HotTailOff < total && total-hint.HotTailOff <= hotTailMaxBytes:
		off = hint.HotTailOff
	case hint.FooterOff > 0 && hint.FooterOff < total:
		off = hint.FooterOff
	default:
		spec := hint.SpeculativeBytes
		if spec <= 0 {
			spec = defaultSpeculativeTailBytes
		}
		off = max(0, total-spec)
	}
	m.mu.Lock()
	m.tailGets++
	m.mu.Unlock()
	view, err := m.pin(ctx, off, total-off)
	if err != nil {
		return SectionView{}, 0, 0, err
	}

	return view, off, total, nil
}

func (m *MockRemoteSource) PrefetchRanges(_ context.Context, ranges []ByteRange) {
	m.mu.Lock()
	m.prefetches = append(m.prefetches, ranges...)
	m.mu.Unlock()
}

func (m *MockRemoteSource) InvalidateRange(off, length int64) {
	m.mu.Lock()
	m.invalidations = append(m.invalidations, ByteRange{Off: off, Len: length})
	for k := range m.corrupted {
		if k[0] < off+length && off < k[0]+k[1] {
			m.invalidated[k] = true
		}
	}
	m.invalidated[[2]int64{off, length}] = true
	m.mu.Unlock()
}

func (m *MockRemoteSource) ReleaseRange(token uint64) {
	m.mu.Lock()
	pin, ok := m.active[token]
	if !ok {
		m.doubleReleased++
		m.mu.Unlock()

		return
	}
	delete(m.active, token)
	m.mu.Unlock()
	if pin.budget != nil && pin.length > 0 {
		pin.budget.Release(pin.length)
	}
}

func (m *MockRemoteSource) CheckNoLeakedPins() int {
	m.mu.Lock()
	defer m.mu.Unlock()

	return len(m.active) + m.doubleReleased
}

func (m *MockRemoteSource) stats() (gets, tailGets, offset0Gets int, bytesRead int64, invalidations int) {
	m.mu.Lock()
	defer m.mu.Unlock()

	return len(m.gets), m.tailGets, m.offset0Gets, m.bytesRead, len(m.invalidations)
}

func (m *MockRemoteSource) resetStats() {
	m.mu.Lock()
	m.gets = m.gets[:0]
	m.tailGets = 0
	m.offset0Gets = 0
	m.bytesRead = 0
	m.prefetches = m.prefetches[:0]
	m.invalidations = m.invalidations[:0]
	m.mu.Unlock()
}

func remoteS3Policy() IOPolicy {
	return IOPolicy{
		CoalesceGap:       256 << 10,
		MinReadSize:       64 << 10,
		MaxReadSize:       4 << 20,
		PrefetchGroups:    4,
		WholeDictRatio:    0.40,
		DictMacroPageSize: 256 << 10,
		SkipHeaderCheck:   true,
	}
}

func buildRichRemotePart(t testing.TB, withDict bool) []byte {
	t.Helper()
	rng := rand.New(rand.NewSource(17))
	words := []string{"alpha", "beta", "gamma", "delta", "error", "timeout", "payment", "cache"}
	var buf bytes.Buffer
	opts := Options{Ordered: true, SortKey: []string{"svc"}, Dictionary: withDict}
	w := NewWriter(&buf, opts)
	w.pageBytes = 64 << 10
	batch := shred.NewBatch(shred.Options{})
	baseTime := int64(1_700_000_000e9)
	for blk := range 4 {
		batch.Reset()
		for i := range 512 {
			seq := blk*512 + i
			ts := baseTime + int64(seq)*1_000_000
			hexID := fmt.Sprintf("%016x%016x", uint64(seq)*0x9e3779b97f4a7c15, uint64(seq+1)*0xbf58476d1ce4e5b9)
			var sb strings.Builder
			fmt.Fprintf(&sb, `{"svc":"svc-%d","level":"%s","num":%d,"flt":%.2f,"flag":%t,"hex":"%s","ts_str":"2026-12-22T10:00:%02d.%06dZ","body":"%s %s payload-%04d %s"`,
				i%4, words[i%4], seq, float64(seq)*0.5, i%2 == 0, hexID,
				seq%60, seq%1000000,
				words[rng.Intn(len(words))], words[rng.Intn(len(words))], seq,
				strings.Repeat(words[i%len(words)]+" ", 24))
			if i%3 == 0 {
				fmt.Fprintf(&sb, `,"sparse_str":"only-%s-%d"`, words[i%len(words)], seq)
			}
			if i%5 == 0 {
				fmt.Fprintf(&sb, `,"arr":["%s","%s"]`, words[i%len(words)], words[(i+1)%len(words)])
			}
			sb.WriteByte('}')
			if err := batch.AddJSON([]byte(sb.String()), ts); err != nil {
				t.Fatal(err)
			}
		}
		batch.SortBy([]string{"svc"})
		if err := w.WriteBatch(batch); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}

	return bytes.Clone(buf.Bytes())
}

// TestMockRemoteSourceDifferentialScan scans parts through both Open(mmap) and
// OpenSource(ctx, MockRemoteSource, ...) asserting bit-for-bit identical rows,
// 0 offset-0 GETs when SkipHeaderCheck is true, and 0 leaked pins.
func TestMockRemoteSourceDifferentialScan(t *testing.T) {
	t.Parallel()
	for _, withDict := range []bool{false, true} {
		name := "plain"
		if withDict {
			name = "dict"
		}
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			raw := buildRichRemotePart(t, withDict)
			localPart, err := Open(raw)
			if err != nil {
				t.Fatal(err)
			}

			// Test with a speculative tail smaller than the footer to exercise
			// the 2-GET ErrTailTooShort retry path too.
			policy := remoteS3Policy()
			src := newMockRemoteSource(raw, policy)
			ctx := context.Background()
			remotePart, err := OpenSource(ctx, src, TailHint{SpeculativeBytes: 128})
			if err != nil {
				t.Fatalf("OpenSource: %v", err)
			}
			if _, _, off0, _, _ := src.stats(); off0 != 0 {
				t.Fatalf("SkipHeaderCheck=true produced %d offset-0 GETs, want 0", off0)
			}
			if leaked := src.CheckNoLeakedPins(); leaked != 0 {
				t.Fatalf("leaked pins right after OpenSource: %d", leaked)
			}

			// Also verify SkipHeaderCheck=false performs 1 offset-0 GET.
			pCheck := policy
			pCheck.SkipHeaderCheck = false
			srcCheck := newMockRemoteSource(raw, pCheck)
			if _, err := OpenSource(ctx, srcCheck, localPart.TailHint()); err != nil {
				t.Fatalf("OpenSource(SkipHeaderCheck=false): %v", err)
			}
			if _, _, off0, _, _ := srcCheck.stats(); off0 != 1 {
				t.Fatalf("SkipHeaderCheck=false produced %d offset-0 GETs, want 1", off0)
			}
			if leaked := srcCheck.CheckNoLeakedPins(); leaked != 0 {
				t.Fatalf("leaked pins on header-checked open: %d", leaked)
			}

			// Force remote directory fetching by clearing p.dirs when present.
			remotePart.dirs = nil

			if localPart.NumBlocks() != remotePart.NumBlocks() || localPart.Rows != remotePart.Rows {
				t.Fatalf("part shape mismatch: local (%d blocks, %d rows) vs remote (%d, %d)",
					localPart.NumBlocks(), localPart.Rows, remotePart.NumBlocks(), remotePart.Rows)
			}

			// Compare every block and every column across decode paths.
			var lb, rb Block
			rb.SetContext(ctx)
			defer lb.Release()
			defer rb.Release()

			for bi := 0; bi < localPart.NumBlocks(); bi++ {
				if err := localPart.OpenBlock(bi, &lb); err != nil {
					t.Fatal(err)
				}
				if err := remotePart.OpenBlock(bi, &rb); err != nil {
					t.Fatalf("remote OpenBlock(%d): %v", bi, err)
				}
				lrefs, rrefs := lb.Columns(), rb.Columns()
				if len(lrefs) != len(rrefs) {
					t.Fatalf("block %d: %d cols vs %d", bi, len(lrefs), len(rrefs))
				}

				// Exercise Block.Ahead on remote part.
				var wants []Want
				for j := range rrefs {
					wants = append(wants, Want{ID: rrefs[j].PathID, Use: UseValues})
				}
				rb.Ahead(wants)

				for j := range lrefs {
					lr, rr := &lrefs[j], &rrefs[j]
					var lc, rc vec.Column
					if err := lb.Decode(lr, &lc); err != nil {
						t.Fatal(err)
					}
					if err := rb.Decode(rr, &rc); err != nil {
						t.Fatalf("block %d col %d Decode: %v", bi, j, err)
					}
					assertEqualColumn(t, &lc, &rc, fmt.Sprintf("block %d col %d (%s)", bi, j, localPart.Paths()[lr.PathID]))

					// DecodePresence
					var lp, rp vec.Column
					if err := lb.DecodePresence(lr, &lp); err != nil {
						t.Fatal(err)
					}
					if err := rb.DecodePresence(rr, &rp); err != nil {
						t.Fatalf("block %d col %d DecodePresence: %v", bi, j, err)
					}
					if !slices.Equal(lp.Valid, rp.Valid) {
						t.Fatalf("block %d col %d DecodePresence mismatch", bi, j)
					}

					// DecodeLengths
					lok, lerr := lb.DecodeLengths(lr, &lp)
					rok, rerr := rb.DecodeLengths(rr, &rp)
					if lerr != nil || rerr != nil || lok != rok {
						t.Fatalf("block %d col %d DecodeLengths: local=(%v,%v) remote=(%v,%v)", bi, j, lok, lerr, rok, rerr)
					}
					if lok {
						assertEqualColumn(t, &lp, &rp, fmt.Sprintf("block %d col %d lengths", bi, j))
					}

					// DecodeRows for a subset of rows
					pickRows := []uint32{0, 7, 63, uint32(lb.Rows - 1)}
					if err := lb.DecodeRows(lr, pickRows, &lp); err != nil {
						t.Fatal(err)
					}
					if err := rb.DecodeRows(rr, pickRows, &rp); err != nil {
						t.Fatalf("block %d col %d DecodeRows: %v", bi, j, err)
					}
					for _, row := range pickRows {
						if lp.IsValid(int(row)) != rp.IsValid(int(row)) {
							t.Fatalf("block %d col %d row %d valid mismatch", bi, j, row)
						}
						if lp.IsValid(int(row)) && lr.Kind == vec.KindString && !bytes.Equal(lp.Bytes(int(row)), rp.Bytes(int(row))) {
							t.Fatalf("block %d col %d row %d bytes mismatch", bi, j, row)
						}
					}

					// DecodeEntries & DecodeCodes
					if lr.Dict() {
						var le, re vec.Column
						lok, lerr := lb.DecodeEntries(lr, &le)
						rok, rerr := rb.DecodeEntries(rr, &re)
						if lerr != nil || rerr != nil || lok != rok {
							t.Fatalf("DecodeEntries mismatch: %v/%v %v/%v", lok, lerr, rok, rerr)
						}
						if lok {
							assertEqualColumn(t, &le, &re, "entries")
						}
						ln, lok, lerr := lb.DecodeCodes(lr, &le)
						rn, rok, rerr := rb.DecodeCodes(rr, &re)
						if lerr != nil || rerr != nil || lok != rok || ln != rn {
							t.Fatalf("DecodeCodes mismatch: %d/%v/%v vs %d/%v/%v", ln, lok, lerr, rn, rok, rerr)
						}
					}

					// WordIndex
					if lr.index > 0 {
						lx, lerr := lb.Words(lr)
						rx, rerr := rb.Words(rr)
						if lerr != nil || rerr != nil || lx.Words() != rx.Words() {
							t.Fatalf("Words mismatch: %v/%v", lerr, rerr)
						}
						if lx.Words() > 0 {
							ll, lerr := lx.AppendList(0, nil)
							rl, rerr := rx.AppendList(0, nil)
							if lerr != nil || rerr != nil || !slices.Equal(ll, rl) {
								t.Fatalf("AppendList mismatch: %v vs %v (%v/%v)", ll, rl, lerr, rerr)
							}
						}
					}

					// DecodePackedHex16
					if localPart.Paths()[lr.PathID] == "hex" {
						var lh, rh Hex16Column
						lok, lerr := lb.DecodePackedHex16(lr, &lh)
						rok, rerr := rb.DecodePackedHex16(rr, &rh)
						if lerr != nil || rerr != nil || lok != rok || !slices.Equal(lh.Values, rh.Values) {
							t.Fatalf("DecodePackedHex16 mismatch: %v/%v %v/%v", lok, lerr, rok, rerr)
						}
					}
				}
				rb.Release()
			}

			// Verify MergeBounds over remotePart produces identical rows and 0 leaked pins.
			var merged bytes.Buffer
			mw := NewWriter(&merged, Options{Ordered: true, SortKey: []string{"svc"}})
			if err := MergeBounds(mw, []*Part{remotePart}, 256, Bound{}, Bound{}); err != nil {
				t.Fatalf("MergeBounds(remotePart): %v", err)
			}
			if err := mw.Close(); err != nil {
				t.Fatal(err)
			}
			mp, err := Open(merged.Bytes())
			if err != nil {
				t.Fatal(err)
			}
			if mp.Rows != localPart.Rows {
				t.Fatalf("merged rows = %d, want %d", mp.Rows, localPart.Rows)
			}

			// Verify AddUsage over remotePart matches localPart.
			var lu, ru Usage
			if err := localPart.AddUsage(&lu, func(string) bool { return true }); err != nil {
				t.Fatal(err)
			}
			if err := remotePart.AddUsage(&ru, func(string) bool { return true }); err != nil {
				t.Fatalf("remote AddUsage: %v", err)
			}
			if lu.Bytes != ru.Bytes || lu.Blocks != ru.Blocks || lu.Rows != ru.Rows {
				t.Fatalf("Usage mismatch: local=%+v remote=%+v", lu, ru)
			}

			if leaked := src.CheckNoLeakedPins(); leaked != 0 {
				t.Fatalf("leaked pins at end of differential test: %d", leaked)
			}
		})
	}
}

func assertEqualColumn(t *testing.T, want, got *vec.Column, label string) {
	t.Helper()
	if want.Kind != got.Kind || want.Rows != got.Rows || want.Layout != got.Layout {
		t.Fatalf("%s: header mismatch want=(%v,%d,%v) got=(%v,%d,%v)",
			label, want.Kind, want.Rows, want.Layout, got.Kind, got.Rows, got.Layout)
	}
	if !slices.Equal(want.Valid, got.Valid) {
		t.Fatalf("%s: Valid mismatch", label)
	}
	if !slices.Equal(want.Ints, got.Ints) || !slices.Equal(want.Floats, got.Floats) ||
		!slices.Equal(want.Bools, got.Bools) || !bytes.Equal(want.Data, got.Data) ||
		!slices.Equal(want.Offsets, got.Offsets) || !slices.Equal(want.Codes8, got.Codes8) ||
		!slices.Equal(want.Codes16, got.Codes16) {
		t.Fatalf("%s: payload mismatch", label)
	}
}

// TestRemotePartSelectiveTwoColumnScan verifies that scanning 2 columns of a
// wide block over a remote PartSource fetches only the requested column ranges
// (>= 5x fewer bytes than the full block length) with 0 leaked pins.
func TestRemotePartSelectiveTwoColumnScan(t *testing.T) {
	t.Parallel()
	rng := rand.New(rand.NewSource(99))
	var buf bytes.Buffer
	w := NewWriter(&buf, Options{})
	batch := shred.NewBatch(shred.Options{})
	const numCols = 24
	for i := range 2048 {
		var sb strings.Builder
		sb.WriteByte('{')
		for c := range numCols {
			if c > 0 {
				sb.WriteByte(',')
			}
			// Unique high-entropy strings so each column takes tens of KiB compressed.
			fmt.Fprintf(&sb, `"c%02d":"col%02d-row%06d-%016x-%016x"`,
				c, c, i, rng.Uint64(), rng.Uint64())
		}
		sb.WriteByte('}')
		if err := batch.AddJSON([]byte(sb.String()), int64(1_700_000_000e9+i*1000)); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.WriteBatch(batch); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	raw := buf.Bytes()
	localPart, err := Open(raw)
	if err != nil {
		t.Fatal(err)
	}
	blockBytes := int64(localPart.BlockBytes(0))

	policy := IOPolicy{
		CoalesceGap:     16 << 10,
		MinReadSize:     8 << 10,
		MaxReadSize:     4 << 20,
		SkipHeaderCheck: true,
	}
	src := newMockRemoteSource(raw, policy)
	ctx := context.Background()
	rp, err := OpenSource(ctx, src, localPart.TailHint())
	if err != nil {
		t.Fatal(err)
	}
	src.resetStats()

	var b Block
	b.SetContext(ctx)
	if err := rp.OpenBlock(0, &b); err != nil {
		t.Fatal(err)
	}
	id0, _ := rp.PathID("c00")
	idLast, _ := rp.PathID("c23")
	b.Ahead([]Want{{ID: id0, Use: UseValues}, {ID: idLast, Use: UseValues}})
	ref0, ok0 := b.Column(id0, vec.KindString)
	refLast, okLast := b.Column(idLast, vec.KindString)
	if !ok0 || !okLast {
		t.Fatal("missing target columns")
	}
	var col0, colLast vec.Column
	if err := b.Decode(ref0, &col0); err != nil {
		t.Fatal(err)
	}
	if err := b.Decode(refLast, &colLast); err != nil {
		t.Fatal(err)
	}
	b.Release()

	gets, _, _, fetchedBytes, _ := src.stats()
	if fetchedBytes*5 >= blockBytes {
		t.Fatalf("selective 2-column scan fetched %d bytes (block=%d bytes, gets=%d): want >= 5x reduction",
			fetchedBytes, blockBytes, gets)
	}
	if leaked := src.CheckNoLeakedPins(); leaked != 0 {
		t.Fatalf("leaked pins = %d, want 0", leaked)
	}
}

// TestRemoteFilterCursorCachesGroupStripes verifies that FilterCursor reuses
// one pinned stripe per filter group across all blocks in that group and
// matches local mmap pruning decisions identically.
func TestRemoteFilterCursorCachesGroupStripes(t *testing.T) {
	t.Parallel()
	var buf bytes.Buffer
	w := NewWriter(&buf, Options{})
	batch := shred.NewBatch(shred.Options{})
	for blk := range 16 {
		batch.Reset()
		for i := range 256 {
			tok := "normal"
			if blk%4 == 0 && i == 0 {
				tok = "needle"
			}
			doc := fmt.Sprintf(`{"msg":"block %d row %d %s"}`, blk, i, tok)
			if err := batch.AddJSON([]byte(doc), int64(1_700_000_000e9+(blk*256+i)*1000)); err != nil {
				t.Fatal(err)
			}
		}
		if err := w.WriteBatch(batch); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	raw := buf.Bytes()
	localPart, err := Open(raw)
	if err != nil {
		t.Fatal(err)
	}
	src := newMockRemoteSource(raw, remoteS3Policy())
	ctx := context.Background()
	remotePart, err := OpenSource(ctx, src, localPart.TailHint())
	if err != nil {
		t.Fatal(err)
	}
	src.resetStats()

	hash := tokenfilter.AppendHashes(nil, []byte("needle"))[0]
	fc := remotePart.NewFilterCursor(ctx)
	for bi := 0; bi < remotePart.NumBlocks(); bi++ {
		want, err := localPart.MayContainToken(bi, hash)
		if err != nil {
			t.Fatal(err)
		}
		got, err := fc.MayContainToken(bi, hash)
		if err != nil {
			t.Fatalf("fc.MayContainToken(%d): %v", bi, err)
		}
		if got != want {
			t.Fatalf("block %d: got %v, want %v", bi, got, want)
		}
	}
	fc.Close()

	gets, _, _, _, _ := src.stats()
	if gets > len(remotePart.groups) {
		t.Fatalf("FilterCursor issued %d PinRange calls across %d blocks in %d groups, want <= %d",
			gets, remotePart.NumBlocks(), len(remotePart.groups), len(remotePart.groups))
	}
	if leaked := src.CheckNoLeakedPins(); leaked != 0 {
		t.Fatalf("leaked pins = %d, want 0", leaked)
	}
}

// TestRemoteSourceFaultsAndCorruptRetry verifies cancellation, deadline
// exceeded, and single-retry recovery via RangeInvalidator with 0 leaked pins.
func TestRemoteSourceFaultsAndCorruptRetry(t *testing.T) {
	t.Parallel()
	raw := buildRichRemotePart(t, false)
	localPart, err := Open(raw)
	if err != nil {
		t.Fatal(err)
	}

	// 1. context.Canceled during OpenSource and OpenBlock/Decode.
	{
		src := newMockRemoteSource(raw, remoteS3Policy())
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		if _, err := OpenSource(ctx, src, localPart.TailHint()); !errors.Is(err, context.Canceled) {
			t.Fatalf("canceled OpenSource: got %v, want context.Canceled", err)
		}
		if leaked := src.CheckNoLeakedPins(); leaked != 0 {
			t.Fatalf("leaked pins after canceled OpenSource: %d", leaked)
		}

		rp, err := OpenSource(context.Background(), src, localPart.TailHint())
		if err != nil {
			t.Fatal(err)
		}
		var b Block
		b.SetContext(ctx)
		if err := rp.OpenBlock(0, &b); err == nil {
			// Directory may be cached in hot tail; decoding a column must fail with Canceled.
			ref := &b.Columns()[0]
			if derr := b.Decode(ref, new(vec.Column)); !errors.Is(derr, context.Canceled) {
				t.Fatalf("canceled Decode: got %v, want context.Canceled", derr)
			}
		} else if !errors.Is(err, context.Canceled) {
			t.Fatalf("canceled OpenBlock: got %v, want context.Canceled", err)
		}
		b.Release()
		if leaked := src.CheckNoLeakedPins(); leaked != 0 {
			t.Fatalf("leaked pins after canceled Decode: %d", leaked)
		}
	}

	// 2. context.DeadlineExceeded during remote read.
	{
		src := newMockRemoteSource(raw, remoteS3Policy())
		rp, err := OpenSource(context.Background(), src, localPart.TailHint())
		if err != nil {
			t.Fatal(err)
		}
		src.delay = 50 * time.Millisecond
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Millisecond)
		defer cancel()
		var b Block
		b.SetContext(ctx)
		rp.dirs = nil
		err = rp.OpenBlock(0, &b)
		b.Release()
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("timed-out OpenBlock: got %v, want context.DeadlineExceeded", err)
		}
		if leaked := src.CheckNoLeakedPins(); leaked != 0 {
			t.Fatalf("leaked pins after DeadlineExceeded: %d", leaked)
		}
	}

	// 3. Simulated transient corrupt range recovered via RangeInvalidator single retry.
	{
		src := newMockRemoteSource(raw, remoteS3Policy())
		src.corruptOnce = func(_, _ int64) bool { return true }
		rp, err := OpenSource(context.Background(), src, localPart.TailHint())
		if err != nil {
			t.Fatalf("OpenSource with corruptOnce: %v", err)
		}
		rp.dirs = nil
		var lb, rb Block
		defer lb.Release()
		defer rb.Release()
		if err := localPart.OpenBlock(0, &lb); err != nil {
			t.Fatal(err)
		}
		if err := rp.OpenBlock(0, &rb); err != nil {
			t.Fatalf("OpenBlock with corruptOnce dir: %v", err)
		}
		bodyID, _ := rp.PathID("body")
		lref, _ := lb.Column(bodyID, vec.KindString)
		rref, _ := rb.Column(bodyID, vec.KindString)
		var lc, rc vec.Column
		if err := lb.Decode(lref, &lc); err != nil {
			t.Fatal(err)
		}
		if err := rb.Decode(rref, &rc); err != nil {
			t.Fatalf("Decode with corruptOnce chunk: %v", err)
		}
		assertEqualColumn(t, &lc, &rc, "corruptOnce body")

		// Also exercise FilterCursor corruptOnce retry.
		fc := rp.NewFilterCursor(context.Background())
		hash := tokenfilter.AppendHashes(nil, []byte("alpha"))[0]
		want, _ := localPart.MayContainToken(0, hash)
		got, err := fc.MayContainToken(0, hash)
		fc.Close()
		if err != nil || got != want {
			t.Fatalf("FilterCursor corruptOnce: got=(%v,%v) want=%v", got, err, want)
		}
		rb.Release()

		_, _, _, _, invalidations := src.stats()
		if invalidations < 3 {
			t.Fatalf("expected >= 3 InvalidateRange calls (tail, dir, chunk/filter), got %d", invalidations)
		}
		if leaked := src.CheckNoLeakedPins(); leaked != 0 {
			t.Fatalf("leaked pins after corruptOnce recovery: %d", leaked)
		}
	}

	// 4. Persistent corruption fails after a single retry with ErrCorrupt and 0 leaked pins.
	{
		src := newMockRemoteSource(raw, remoteS3Policy())
		rp, err := OpenSource(context.Background(), src, localPart.TailHint())
		if err != nil {
			t.Fatal(err)
		}
		src.resetStats()
		src.corruptAlways = func(_, _ int64) bool { return true }
		var b Block
		if err := rp.OpenBlock(0, &b); err != nil {
			t.Fatal(err)
		}
		ref := &b.Columns()[0]
		if err := b.Decode(ref, new(vec.Column)); !errors.Is(err, ErrCorrupt) {
			t.Fatalf("corruptAlways Decode: got %v, want ErrCorrupt", err)
		}
		b.Release()
		_, _, _, _, invalidations := src.stats()
		if invalidations != 1 {
			t.Fatalf("corruptAlways invalidations = %d, want 1 (single retry)", invalidations)
		}
		if leaked := src.CheckNoLeakedPins(); leaked != 0 {
			t.Fatalf("leaked pins after corruptAlways: %d", leaked)
		}
	}
}

// TestRemoteSourceConcurrentReadersWithBudget exercises concurrent readers
// sharing one remote Part under a 4 MiB mem.Budget and verifies zero races,
// zero leaked pins, and zero retained budget charge after completion.
func TestRemoteSourceConcurrentReadersWithBudget(t *testing.T) {
	t.Parallel()
	raw := buildRichRemotePart(t, true)
	localPart, err := Open(raw)
	if err != nil {
		t.Fatal(err)
	}
	src := newMockRemoteSource(raw, remoteS3Policy())
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	budget := mem.NewBudget(4<<20, cancel)
	ctx = mem.WithBudget(ctx, budget)

	rp, err := OpenSource(ctx, src, localPart.TailHint())
	if err != nil {
		t.Fatalf("OpenSource under 4 MiB budget: %v", err)
	}
	rp.dirs = nil

	hash := tokenfilter.AppendHashes(nil, []byte("error"))[0]
	var wg sync.WaitGroup
	var errCount atomic.Int32
	for g := range 8 {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			var b Block
			b.SetContext(ctx)
			defer b.Release()
			fc := rp.NewFilterCursor(ctx)
			defer fc.Close()
			var col vec.Column
			for bi := 0; bi < rp.NumBlocks(); bi++ {
				if _, err := fc.MayContainToken(bi, hash); err != nil {
					errCount.Add(1)
					t.Errorf("worker %d filter block %d: %v", id, bi, err)

					return
				}
				if err := rp.OpenBlock(bi, &b); err != nil {
					errCount.Add(1)
					t.Errorf("worker %d OpenBlock %d: %v", id, bi, err)

					return
				}
				refs := b.Columns()
				for j := range refs {
					if err := b.Decode(&refs[j], &col); err != nil {
						errCount.Add(1)
						t.Errorf("worker %d block %d col %d: %v", id, bi, j, err)

						return
					}
				}
				b.Release()
			}
		}(g)
	}
	wg.Wait()
	if errCount.Load() != 0 {
		t.Fatalf("%d worker errors", errCount.Load())
	}
	if used := budget.Used(); used != 0 {
		t.Fatalf("budget.Used() = %d after concurrent scan, want 0", used)
	}
	if leaked := src.CheckNoLeakedPins(); leaked != 0 {
		t.Fatalf("leaked pins = %d, want 0", leaked)
	}

	// Tight budget must fail cleanly with *mem.LimitError and 0 leaked pins.
	tightCtx, tightCancel := context.WithCancel(context.Background())
	defer tightCancel()
	tightBudget := mem.NewBudget(64, tightCancel)
	tightCtx = mem.WithBudget(tightCtx, tightBudget)
	var tb Block
	tb.SetContext(tightCtx)
	tightErr := rp.OpenBlock(0, &tb)
	if tightErr == nil {
		bodyID, _ := rp.PathID("body")
		ref, _ := tb.Column(bodyID, vec.KindString)
		tightErr = tb.Decode(ref, new(vec.Column))
	}
	tb.Release()
	var limitErr *mem.LimitError
	if !errors.As(tightErr, &limitErr) {
		t.Fatalf("tight budget error = %v, want *mem.LimitError", tightErr)
	}
	if used := tightBudget.Used(); used != 0 {
		t.Fatalf("tightBudget.Used() = %d, want 0", used)
	}
	if leaked := src.CheckNoLeakedPins(); leaked != 0 {
		t.Fatalf("leaked pins after tight budget: %d", leaked)
	}
}

// TestRemoteWordIndexUseCountsAndMiniSectionIsolation verifies that over a
// remote PartSource (S3 policy):
//   - UseCounts (Block.Ahead + Block.WordIndex + Find + Rows + CanSettlePrefix)
//     fetches ONLY ref.indexDir bytes (>= 70% reduction) and 0 bytes of lists.
//   - Single-word AppendList on a multi-section (S >= 4) block pins and
//     decompresses ONLY its own mini-section (>= 2.5x fewer bytes than lists).
//   - Corrupting one mini-section leaves other sections readable, triggers
//     RangeInvalidator retry for ONLY that section, and returns ErrCorrupt on
//     persistent corruption.
func TestRemoteWordIndexUseCountsAndMiniSectionIsolation(t *testing.T) {
	t.Parallel()
	raw := buildMultiSectionOTelPart(t, 16384)
	local, err := Open(raw)
	if err != nil {
		t.Fatal(err)
	}
	hint := local.TailHint()
	policy := remoteS3Policy()
	ctx := context.Background()

	var lb Block
	if err := local.OpenBlock(0, &lb); err != nil {
		t.Fatal(err)
	}
	bodyID, _ := local.PathID("body")
	lref, _ := lb.Column(bodyID, vec.KindString)
	var lx WordIndex
	if ok, err := lb.WordIndex(lref, &lx); err != nil || !ok {
		t.Fatalf("local WordIndex: ok=%v err=%v", ok, err)
	}
	if lx.Sections() < 4 {
		t.Fatalf("expected >= 4 mini-sections, got %d", lx.Sections())
	}
	g := &local.groups[local.groupOf(0)]
	dirAbsOff := int64(g.wordDirsOff) + int64(lref.wordDirOff)
	dirAbsEnd := dirAbsOff + int64(lref.indexDir)
	listsAbsOff := int64(g.wordListsOff)
	listsAbsEnd := listsAbsOff + int64(g.wordListsLen)

	// 1. UseCounts: 0 bytes of lists fetched, >= 70% byte reduction vs ref.index.
	{
		src := newMockRemoteSource(raw, policy)
		rp, err := OpenSource(ctx, src, hint)
		if err != nil {
			t.Fatal(err)
		}
		var rb Block
		rb.SetContext(ctx)
		if err := rp.OpenBlock(0, &rb); err != nil {
			t.Fatal(err)
		}
		src.resetStats()
		rb.Ahead([]Want{{ID: bodyID, Use: UseCounts}})
		ref, _ := rb.Column(bodyID, vec.KindString)
		var rx WordIndex
		if ok, err := rb.WordIndex(ref, &rx); err != nil || !ok {
			t.Fatalf("remote WordIndex: ok=%v err=%v", ok, err)
		}
		hotIdx, ok := rx.Find([]byte("error"))
		if !ok || rx.Rows(hotIdx) != lx.Rows(hotIdx) {
			t.Fatalf("remote Find/Rows mismatch: ok=%v rows=%d want=%d", ok, rx.Rows(hotIdx), lx.Rows(hotIdx))
		}
		if rx.CanSettlePrefix([]byte("zzzz")) != lx.CanSettlePrefix([]byte("zzzz")) {
			t.Fatal("CanSettlePrefix mismatch")
		}
		lo, hi := rx.FindPrefix([]byte("tok0"))
		llo, lhi := lx.FindPrefix([]byte("tok0"))
		if lo != llo || hi != lhi {
			t.Fatalf("FindPrefix mismatch: [%d,%d) vs [%d,%d)", lo, hi, llo, lhi)
		}

		src.mu.Lock()
		gets := slices.Clone(src.gets)
		bytesRead := src.bytesRead
		src.mu.Unlock()

		for _, g := range gets {
			if g.Off < listsAbsEnd && g.Off+g.Len > listsAbsOff {
				t.Fatalf("UseCounts fetched lists bytes: GET [%d, %d) overlaps lists [%d, %d)",
					g.Off, g.Off+g.Len, listsAbsOff, listsAbsEnd)
			}
		}
		if len(gets) != 1 || gets[0].Off != dirAbsOff || gets[0].Off+gets[0].Len != dirAbsEnd {
			t.Fatalf("UseCounts GETs = %v, want single [%d, %d)", gets, dirAbsOff, dirAbsEnd)
		}
		if bytesRead != int64(lref.indexDir) {
			t.Fatalf("UseCounts fetched %d bytes, want exact ref.indexDir=%d (gets=%v)", bytesRead, lref.indexDir, gets)
		}
		reduction := 1.0 - float64(bytesRead)/float64(lref.index)
		if reduction < 0.70 {
			t.Fatalf("UseCounts byte reduction %.1f%% < 70%% (%d vs %d)", 100*reduction, bytesRead, lref.index)
		}
		rb.Release()
		if leaked := src.CheckNoLeakedPins(); leaked != 0 {
			t.Fatalf("leaked pins: %d", leaked)
		}
	}

	// 2. Single-word AppendList fetches ONLY 1 mini-section (>= 2.5x fewer bytes).
	wordSec0, wordSec0B, wordSec3 := -1, -1, -1
	for w := range lx.Words() {
		switch lx.wordSection(w) {
		case 0:
			if wordSec0 < 0 {
				wordSec0 = w
			} else if wordSec0B < 0 {
				wordSec0B = w
			}
		case 3:
			if wordSec3 < 0 {
				wordSec3 = w
			}
		}
	}
	if wordSec0 < 0 || wordSec0B < 0 || wordSec3 < 0 {
		t.Fatalf("missing test words: sec0=(%d,%d) sec3=%d", wordSec0, wordSec0B, wordSec3)
	}
	wantSec0, err := lx.AppendList(wordSec0, nil)
	if err != nil {
		t.Fatal(err)
	}
	wantSec0B, err := lx.AppendList(wordSec0B, nil)
	if err != nil {
		t.Fatal(err)
	}
	wantSec3, err := lx.AppendList(wordSec3, nil)
	if err != nil {
		t.Fatal(err)
	}
	sec0Off, sec0End := lx.listSectionAbsSpan(0)
	sec0AbsOff, sec0AbsEnd := int64(sec0Off), int64(sec0End)
	sec3Off, sec3End := lx.listSectionAbsSpan(3)
	sec3AbsOff, sec3AbsEnd := int64(sec3Off), int64(sec3End)

	{
		src := newMockRemoteSource(raw, policy)
		rp, err := OpenSource(ctx, src, hint)
		if err != nil {
			t.Fatal(err)
		}
		var rb Block
		rb.SetContext(ctx)
		if err := rp.OpenBlock(0, &rb); err != nil {
			t.Fatal(err)
		}
		ref, _ := rb.Column(bodyID, vec.KindString)
		var rx WordIndex
		if ok, err := rb.WordIndex(ref, &rx); err != nil || !ok {
			t.Fatalf("remote WordIndex: ok=%v err=%v", ok, err)
		}
		src.resetStats()
		got0, err := rx.AppendList(wordSec0, nil)
		if err != nil || !slices.Equal(got0, wantSec0) {
			t.Fatalf("AppendList sec0 mismatch: err=%v len=%d want=%d", err, len(got0), len(wantSec0))
		}
		src.mu.Lock()
		gets := slices.Clone(src.gets)
		bytesRead := src.bytesRead
		src.mu.Unlock()
		if len(gets) != 1 || gets[0].Off != sec0AbsOff || gets[0].Off+gets[0].Len != sec0AbsEnd {
			t.Fatalf("AppendList sec0 GETs = %v, want single [%d, %d)", gets, sec0AbsOff, sec0AbsEnd)
		}
		if float64(lx.ListsSize())/float64(bytesRead) < 2.5 {
			t.Fatalf("single-section reduction %.2fx < 2.5x (sec0=%d B, total lists=%d B)",
				float64(lx.ListsSize())/float64(bytesRead), bytesRead, lx.ListsSize())
		}

		// Second word in same section 0 must issue 0 additional GETs.
		src.resetStats()
		got0B, err := rx.AppendList(wordSec0B, nil)
		if err != nil || !slices.Equal(got0B, wantSec0B) {
			t.Fatalf("AppendList sec0B mismatch: err=%v", err)
		}
		if g, _, _, n, _ := src.stats(); g != 0 || n != 0 {
			t.Fatalf("second word in same section issued %d GETs (%d B), want 0", g, n)
		}
		rb.Release()
		if leaked := src.CheckNoLeakedPins(); leaked != 0 {
			t.Fatalf("leaked pins: %d", leaked)
		}
	}

	// 3. Remote corruptOnce on section 3 triggers single RangeInvalidator retry for section 3 only.
	{
		src := newMockRemoteSource(raw, policy)
		src.corruptOnce = func(off, length int64) bool {
			return off == sec3AbsOff && off+length == sec3AbsEnd
		}
		rp, err := OpenSource(ctx, src, hint)
		if err != nil {
			t.Fatal(err)
		}
		var rb Block
		rb.SetContext(ctx)
		if err := rp.OpenBlock(0, &rb); err != nil {
			t.Fatal(err)
		}
		ref, _ := rb.Column(bodyID, vec.KindString)
		var rx WordIndex
		if ok, err := rb.WordIndex(ref, &rx); err != nil || !ok {
			t.Fatalf("WordIndex: ok=%v err=%v", ok, err)
		}
		src.resetStats()
		// Section 0 succeeds with 0 invalidations.
		if got, err := rx.AppendList(wordSec0, nil); err != nil || !slices.Equal(got, wantSec0) {
			t.Fatalf("sec0 read failed: err=%v", err)
		}
		if _, _, _, _, inv := src.stats(); inv != 0 {
			t.Fatalf("unexpected invalidations on healthy section 0: %d", inv)
		}
		// Section 3 triggers 1 invalidation on [sec3AbsOff, sec3AbsEnd) and succeeds on retry.
		got3, err := rx.AppendList(wordSec3, nil)
		if err != nil || !slices.Equal(got3, wantSec3) {
			t.Fatalf("sec3 retry failed: err=%v len=%d want=%d", err, len(got3), len(wantSec3))
		}
		src.mu.Lock()
		invs := slices.Clone(src.invalidations)
		src.mu.Unlock()
		if len(invs) != 1 || invs[0].Off != sec3AbsOff || invs[0].Len != sec3AbsEnd-sec3AbsOff {
			t.Fatalf("invalidations = %v, want single [%d, +%d)", invs, sec3AbsOff, sec3AbsEnd-sec3AbsOff)
		}
		rb.Release()
		if leaked := src.CheckNoLeakedPins(); leaked != 0 {
			t.Fatalf("leaked pins: %d", leaked)
		}
	}

	// 4. Remote corruptAlways on section 3 invalidates once and returns ErrCorrupt,
	// while section 0 and directory reads still succeed.
	{
		src := newMockRemoteSource(raw, policy)
		src.corruptAlways = func(off, length int64) bool {
			return off == sec3AbsOff && off+length == sec3AbsEnd
		}
		rp, err := OpenSource(ctx, src, hint)
		if err != nil {
			t.Fatal(err)
		}
		var rb Block
		rb.SetContext(ctx)
		if err := rp.OpenBlock(0, &rb); err != nil {
			t.Fatal(err)
		}
		ref, _ := rb.Column(bodyID, vec.KindString)
		var rx WordIndex
		if ok, err := rb.WordIndex(ref, &rx); err != nil || !ok {
			t.Fatalf("WordIndex: ok=%v err=%v", ok, err)
		}
		if _, err := rx.AppendList(wordSec3, nil); !errors.Is(err, ErrCorrupt) {
			t.Fatalf("persistent corrupt section 3 returned %v, want ErrCorrupt", err)
		}
		if _, _, _, _, inv := src.stats(); inv != 1 {
			t.Fatalf("expected 1 invalidation before ErrCorrupt, got %d", inv)
		}
		if got, err := rx.AppendList(wordSec0, nil); err != nil || !slices.Equal(got, wantSec0) {
			t.Fatalf("section 0 should remain readable after section 3 failed: err=%v", err)
		}
		rb.Release()
		if leaked := src.CheckNoLeakedPins(); leaked != 0 {
			t.Fatalf("leaked pins: %d", leaked)
		}
	}
}

// TestRemote512BlockFilterGroupAndGroupWordDirs verifies the hard acceptance
// gates for issue #221 over MockRemoteSource on a 512-block compacted part:
//   - Probing 1 token across all 512 blocks issues 1 GET (<= 192 KiB full
//     stripe, <= 64 KiB single-column sub-span).
//   - Single-word count (UseCounts) over all 512 blocks reads GroupWordDirs
//     for the queried pathID in 1 coalesced GET (0 bytes of unqueried columns'
//     word directories, 0 bytes of GroupWordLists, 0 bytes of block chunks).
//   - Targeted RangeInvalidator recovery on a single corrupt block directory
//     inside GroupWordDirs does not corrupt or invalidate neighboring blocks.
func TestRemote512BlockFilterGroupAndGroupWordDirs(t *testing.T) {
	t.Parallel()
	const nBlocks = 512
	raw := buildIndexed512BlockPart(t, nBlocks, Options{
		FilterGroupBlocks: CompactFilterGroupBlocks,
		FilterGroupBytes:  CompactFilterGroupBytes,
	})
	local, err := Open(raw)
	if err != nil {
		t.Fatal(err)
	}
	if len(local.groups) != 1 {
		t.Fatalf("expected 1 filter group for 512 blocks, got %d", len(local.groups))
	}
	g := &local.groups[0]
	bodyID, _ := local.PathID("body")
	msgID, _ := local.PathID("message")
	_, bodyCol := g.findWordCol(bodyID, vec.KindString)
	_, msgCol := g.findWordCol(msgID, vec.KindString)
	if bodyCol == nil || msgCol == nil {
		t.Fatal("missing body/message groupWordCol")
	}

	// Ground-truth counts from local part.
	wantErrRows := 0
	var lb Block
	for bi := range nBlocks {
		if err := local.OpenBlock(bi, &lb); err != nil {
			t.Fatal(err)
		}
		ref, _ := lb.Column(bodyID, vec.KindString)
		var lx WordIndex
		if ok, err := lb.WordIndex(ref, &lx); err != nil || !ok {
			t.Fatalf("local WordIndex block %d: ok=%v err=%v", bi, ok, err)
		}
		if wi, found := lx.Find([]byte("error")); found {
			wantErrRows += lx.Rows(wi)
		}
	}

	hint := local.TailHint()
	policy := remoteS3Policy()
	ctx := context.Background()
	probeHash := tokenfilter.AppendHashes(nil, []byte("absent_probe_token"))[0]

	// 1. Whole-block FilterCursor probe across all 512 blocks: 1 GET <= 192 KiB.
	{
		src := newMockRemoteSource(raw, policy)
		rp, err := OpenSource(ctx, src, hint)
		if err != nil {
			t.Fatal(err)
		}
		src.resetStats()
		fc := rp.NewFilterCursor(ctx)
		for bi := range nBlocks {
			want, err := local.MayContainToken(bi, probeHash)
			if err != nil {
				t.Fatal(err)
			}
			got, err := fc.MayContainToken(bi, probeHash)
			if err != nil || got != want {
				t.Fatalf("block %d MayContainToken: got=(%v,%v) want=%v", bi, got, err, want)
			}
		}
		fc.Close()
		gets, _, _, bytesRead, _ := src.stats()
		if gets != 1 {
			t.Fatalf("512-block full-stripe token probe issued %d GETs, want 1", gets)
		}
		if bytesRead > 192<<10 {
			t.Fatalf("512-block full-stripe token probe fetched %d B > 192 KiB", bytesRead)
		}
		if leaked := src.CheckNoLeakedPins(); leaked != 0 {
			t.Fatalf("leaked pins: %d", leaked)
		}
	}

	// 2. Single-column FilterCursor probe across all 512 blocks: 1 GET <= 64 KiB.
	{
		src := newMockRemoteSource(raw, policy)
		rp, err := OpenSource(ctx, src, hint)
		if err != nil {
			t.Fatal(err)
		}
		src.resetStats()
		fc := rp.NewFilterCursor(ctx)
		for bi := range nBlocks {
			want, err := local.MayContainTokenIn(bi, bodyID, vec.KindString, probeHash)
			if err != nil {
				t.Fatal(err)
			}
			got, err := fc.MayContainTokenIn(bi, bodyID, vec.KindString, probeHash)
			if err != nil || got != want {
				t.Fatalf("block %d MayContainTokenIn: got=(%v,%v) want=%v", bi, got, err, want)
			}
		}
		fc.Close()
		gets, _, _, bytesRead, _ := src.stats()
		if gets != 1 {
			t.Fatalf("512-block single-column token probe issued %d GETs, want 1", gets)
		}
		if bytesRead > 64<<10 {
			t.Fatalf("512-block single-column token probe fetched %d B > 64 KiB", bytesRead)
		}
		if leaked := src.CheckNoLeakedPins(); leaked != 0 {
			t.Fatalf("leaked pins: %d", leaked)
		}
	}

	// 3. UseCounts over all 512 blocks on body: 1 coalesced GET for body's
	// GroupWordDirs, 0 bytes of message dirs, 0 bytes of lists, 0 bytes of chunks.
	{
		src := newMockRemoteSource(raw, policy)
		rp, err := OpenSource(ctx, src, hint)
		if err != nil {
			t.Fatal(err)
		}
		// Ensure dirs are cached (or pre-opened) so we measure purely the UseCounts I/O.
		if rp.dirs == nil {
			rp.AdviseDirs(0, nBlocks)
			var pre Block
			pre.SetContext(ctx)
			for bi := range nBlocks {
				if err := rp.OpenBlock(bi, &pre); err != nil {
					t.Fatal(err)
				}
			}
			pre.Release()
		}
		src.resetStats()

		var rb Block
		rb.SetContext(ctx)
		gotErrRows := 0
		for bi := range nBlocks {
			if err := rp.OpenBlock(bi, &rb); err != nil {
				t.Fatal(err)
			}
			rb.Ahead([]Want{{ID: bodyID, Use: UseCounts}})
			ref, _ := rb.Column(bodyID, vec.KindString)
			var rx WordIndex
			if ok, err := rb.WordIndex(ref, &rx); err != nil || !ok {
				t.Fatalf("remote block %d WordIndex: ok=%v err=%v", bi, ok, err)
			}
			if wi, found := rx.Find([]byte("error")); found {
				gotErrRows += rx.Rows(wi)
			}
		}
		rb.Release()
		if gotErrRows != wantErrRows {
			t.Fatalf("512-block UseCounts total=%d, want %d", gotErrRows, wantErrRows)
		}

		bodyDirOff := int64(g.wordDirsOff + bodyCol.dirsOff)
		bodyDirEnd := bodyDirOff + int64(bodyCol.dirsLen)
		msgDirOff := int64(g.wordDirsOff + msgCol.dirsOff)
		msgDirEnd := msgDirOff + int64(msgCol.dirsLen)
		listsOff := int64(g.wordListsOff)
		listsEnd := listsOff + int64(g.wordListsLen)
		blocksEnd := int64(g.off)

		src.mu.Lock()
		gets := slices.Clone(src.gets)
		bytesRead := src.bytesRead
		src.mu.Unlock()

		if len(gets) != 1 || gets[0].Off != bodyDirOff || gets[0].Off+gets[0].Len != bodyDirEnd {
			t.Fatalf("512-block UseCounts GETs = %v, want single [%d, %d)", gets, bodyDirOff, bodyDirEnd)
		}
		if bytesRead != int64(bodyCol.dirsLen) {
			t.Fatalf("512-block UseCounts bytesRead=%d, want %d", bytesRead, bodyCol.dirsLen)
		}
		for _, r := range gets {
			if r.Off < msgDirEnd && r.Off+r.Len > msgDirOff {
				t.Fatalf("fetched unqueried message dirs: GET %+v overlaps [%d,%d)", r, msgDirOff, msgDirEnd)
			}
			if r.Off < listsEnd && r.Off+r.Len > listsOff {
				t.Fatalf("fetched GroupWordLists: GET %+v overlaps [%d,%d)", r, listsOff, listsEnd)
			}
			if r.Off < blocksEnd {
				t.Fatalf("fetched block chunks: GET %+v < %d", r, blocksEnd)
			}
		}
		if leaked := src.CheckNoLeakedPins(); leaked != 0 {
			t.Fatalf("leaked pins: %d", leaked)
		}
	}

	// 4. Targeted RangeInvalidator recovery on a single corrupt block directory
	// inside GroupWordDirs leaves neighboring blocks healthy.
	{
		if err := local.OpenBlock(7, &lb); err != nil {
			t.Fatal(err)
		}
		ref7, _ := lb.Column(bodyID, vec.KindString)
		dir7Off := int64(g.wordDirsOff) + int64(ref7.wordDirOff)
		dir7Len := int64(ref7.indexDir)

		// 4a. Transient corruption on first coalesced pin (mockRemoteSource flips
		// the middle byte of the pinned span, landing inside midBlock's directory)
		// recovers cleanly via targeted InvalidateRange([midDirOff, midDirLen))
		// without disturbing neighboring blocks.
		midByte := int64(g.wordDirsOff+bodyCol.dirsOff) + int64(bodyCol.dirsLen)/2
		midBlock := -1
		var midDirOff, midDirLen int64
		for bi := range nBlocks {
			if err := local.OpenBlock(bi, &lb); err != nil {
				t.Fatal(err)
			}
			r, _ := lb.Column(bodyID, vec.KindString)
			off := int64(g.wordDirsOff) + int64(r.wordDirOff)
			if midByte >= off && midByte < off+int64(r.indexDir) {
				midBlock = bi
				midDirOff, midDirLen = off, int64(r.indexDir)

				break
			}
		}
		if midBlock < 0 {
			t.Fatal("could not locate block holding midpoint of GroupWordDirs")
		}

		srcRetry := newMockRemoteSource(raw, policy)
		srcRetry.corruptOnce = func(off, length int64) bool {
			return off == int64(g.wordDirsOff+bodyCol.dirsOff) && length == int64(bodyCol.dirsLen)
		}
		rpRetry, err := OpenSource(ctx, srcRetry, hint)
		if err != nil {
			t.Fatal(err)
		}
		var rb Block
		rb.SetContext(ctx)
		if err := rpRetry.OpenBlock(midBlock, &rb); err != nil {
			t.Fatal(err)
		}
		rMid, _ := rb.Column(bodyID, vec.KindString)
		var rx WordIndex
		if ok, err := rb.WordIndex(rMid, &rx); err != nil || !ok {
			t.Fatalf("transient corrupt block %d did not recover: ok=%v err=%v", midBlock, ok, err)
		}
		srcRetry.mu.Lock()
		retryInvs := slices.Clone(srcRetry.invalidations)
		srcRetry.mu.Unlock()
		if len(retryInvs) != 1 || retryInvs[0].Off != midDirOff || retryInvs[0].Len != midDirLen {
			t.Fatalf("transient invalidations = %v, want single [%d, +%d)", retryInvs, midDirOff, midDirLen)
		}
		rb.Release()
		if leaked := srcRetry.CheckNoLeakedPins(); leaked != 0 {
			t.Fatalf("leaked pins: %d", leaked)
		}

		// 4b. Persistent corruption of block 7 fails only block 7 after one
		// targeted InvalidateRange, while neighboring blocks 6 and 8 succeed.
		badRaw := slices.Clone(raw)
		badRaw[dir7Off+10] ^= 0xff
		srcBad := newMockRemoteSource(badRaw, policy)
		rp, err := OpenSource(ctx, srcBad, hint)
		if err != nil {
			t.Fatal(err)
		}
		if err := rp.OpenBlock(6, &rb); err != nil {
			t.Fatal(err)
		}
		r6, _ := rb.Column(bodyID, vec.KindString)
		if ok, err := rb.WordIndex(r6, &rx); err != nil || !ok {
			t.Fatalf("block 6 failed before block 7: ok=%v err=%v", ok, err)
		}
		if err := rp.OpenBlock(7, &rb); err != nil {
			t.Fatal(err)
		}
		r7, _ := rb.Column(bodyID, vec.KindString)
		if _, err := rb.WordIndex(r7, &rx); !errors.Is(err, ErrCorrupt) {
			t.Fatalf("corrupt block 7 returned %v, want ErrCorrupt", err)
		}
		srcBad.mu.Lock()
		invs := slices.Clone(srcBad.invalidations)
		srcBad.mu.Unlock()
		if len(invs) != 1 || invs[0].Off != dir7Off || invs[0].Len != dir7Len {
			t.Fatalf("block 7 invalidations = %v, want single [%d, +%d)", invs, dir7Off, dir7Len)
		}
		if err := rp.OpenBlock(8, &rb); err != nil {
			t.Fatal(err)
		}
		r8, _ := rb.Column(bodyID, vec.KindString)
		if ok, err := rb.WordIndex(r8, &rx); err != nil || !ok {
			t.Fatalf("neighboring block 8 failed after block 7 error: ok=%v err=%v", ok, err)
		}
		rb.Release()
		if leaked := srcBad.CheckNoLeakedPins(); leaked != 0 {
			t.Fatalf("leaked pins: %d", leaked)
		}
	}
}

// TestRemoteAheadSkipsAlreadyPinnedSpans verifies that a second Block.Ahead
// call on a remote PartSource drops spans already covered by an existing block
// pin instead of coalescing them with new spans and re-fetching their bytes.
func TestRemoteAheadSkipsAlreadyPinnedSpans(t *testing.T) {
	t.Parallel()
	batch := shred.NewBatch(shred.Options{})
	for i := range 512 {
		doc := fmt.Sprintf(`{"a":"val-a-%06d-padding-0123456789","b":"val-b-%06d-padding-9876543210"}`, i, i)
		if err := batch.AddJSON([]byte(doc), int64(1_700_000_000e9+i*1000)); err != nil {
			t.Fatal(err)
		}
	}
	var buf bytes.Buffer
	w := NewWriter(&buf, Options{})
	if err := w.WriteBatch(batch); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	raw := buf.Bytes()
	localPart, err := Open(raw)
	if err != nil {
		t.Fatal(err)
	}
	policy := IOPolicy{
		CoalesceGap:     64 << 10,
		MinReadSize:     8 << 10,
		MaxReadSize:     4 << 20,
		SkipHeaderCheck: true,
	}
	src := newMockRemoteSource(raw, policy)
	ctx := context.Background()
	rp, err := OpenSource(ctx, src, localPart.TailHint())
	if err != nil {
		t.Fatal(err)
	}
	var b Block
	b.SetContext(ctx)
	if err := rp.OpenBlock(0, &b); err != nil {
		t.Fatal(err)
	}
	defer b.Release()
	idA, _ := rp.PathID("a")
	idB, _ := rp.PathID("b")
	refA, _ := b.Column(idA, vec.KindString)
	refB, _ := b.Column(idB, vec.KindString)

	src.resetStats()
	b.Ahead([]Want{{ID: idA, Use: UseValues}})
	gets1, _, _, bytes1, _ := src.stats()
	if gets1 != 1 || bytes1 != int64(refA.length) {
		t.Fatalf("first Ahead(a): gets=%d bytes=%d, want 1 / %d", gets1, bytes1, refA.length)
	}

	// Second Ahead asks for both a (already pinned) and b (adjacent within CoalesceGap).
	// It must fetch only b and never re-fetch a.
	b.Ahead([]Want{{ID: idA, Use: UseValues}, {ID: idB, Use: UseValues}})
	gets2, _, _, bytes2, _ := src.stats()
	if gets2 != 2 || bytes2 != int64(refA.length)+int64(refB.length) {
		t.Fatalf("second Ahead(a, b): gets=%d bytes=%d, want 2 / %d",
			gets2, bytes2, int64(refA.length)+int64(refB.length))
	}

	// Third Ahead asking for already-pinned columns is a no-op.
	b.Ahead([]Want{{ID: idA, Use: UseValues}, {ID: idB, Use: UseValues}})
	gets3, _, _, bytes3, _ := src.stats()
	if gets3 != gets2 || bytes3 != bytes2 {
		t.Fatalf("third Ahead(a, b): gets=%d bytes=%d, want %d / %d", gets3, bytes3, gets2, bytes2)
	}
	b.Release()
	if leaked := src.CheckNoLeakedPins(); leaked != 0 {
		t.Fatalf("leaked pins = %d, want 0", leaked)
	}
}
