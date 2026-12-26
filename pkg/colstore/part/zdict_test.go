package part

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"sync"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/mem"
	"github.com/lynxbase/lynxdb/pkg/timestamp"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

func TestZstdDictGate(t *testing.T) {
	if !zdictGain(1000, 1000, 800, 100000, 4996) || zdictGain(1000, 1000, 800, 100000, 4997) {
		t.Fatal("gate must include dictionary and CRC at exactly 15% savings")
	}
	opts := Options{Ordered: true, NoTokenFilter: true, Level: LevelCompact, ZstdDict: true, BlobTier: true}
	for _, tc := range []struct{ rows, size int }{{255, 34 << 10}, {256, 14 << 10}} {
		src := spanPart(t, spanBatch(tc.rows, tc.size-1024, 1024), opts)
		p := compactSpans(t, src, opts)
		if p.zdicts != nil || src.zdicts != nil {
			t.Fatal("trained below threshold or during flush")
		}
		p.Close()
		src.Close()
	}
}

func TestZstdDictMerge(t *testing.T) {
	batch := spanBatch(512, 30<<10, 4<<10)
	stamp := batch.Col("stamp", vec.KindString)
	for i, ns := range batch.Times {
		stamp.AppendBytes(i, timestamp.AppendRFC3339(nil, ns))
	}
	opts := Options{Ordered: true, NoTokenFilter: true, ZstdDict: true, Dictionary: true}
	src := spanPart(t, batch, opts)
	defer src.Close()
	if src.HasBlobTier() || src.zdicts != nil {
		t.Fatal("L0 format changed")
	}
	limit := new(dictionaryLimit)
	opts.DictionaryBudget = limit
	opts.Level = LevelCompact
	plain := compactSpans(t, src, opts)
	defer plain.Close()
	if plain.zdicts != nil || limit.held.Load() != 0 {
		t.Fatal("budget starvation must not cache failure")
	}
	limit.limit.Store(256 << 20)
	p := compactSpans(t, src, opts)
	defer p.Close()
	if limit.held.Load() != 0 || p.zdicts == nil || len(p.zdicts.entries) != 1 {
		t.Fatalf("missing dictionary or leaked memory: %v, %d", p.zdicts, limit.held.Load())
	}
	if p.zdicts.load.Load() != nil {
		t.Fatal("eager dictionary load")
	}
	e := p.zdicts.entries[0]
	if e.Len < zdictMinSize || e.Len > zdictTargetSize || e.ID == 0 {
		t.Fatalf("bad entry %+v", e)
	}
	var out bytes.Buffer
	w := NewWriter(&out, opts)
	if err := Merge(w, []*Part{p}, 512); err != nil {
		t.Fatal(err)
	}
	_, _, copied, _ := w.Counts()
	if copied != 1 {
		t.Fatalf("copied %d blocks", copied)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	q, err := Open(out.Bytes())
	if err != nil {
		t.Fatal(err)
	}
	defer q.Close()
	for _, part := range []*Part{p, q} {
		id, ok := part.PathID("stamp")
		if !ok || !part.TimeFold(id).Valid() {
			t.Fatal("lost time fold alongside Zstd dictionary")
		}
	}
	if q.zdicts.entries[0].ID != e.ID {
		t.Fatal("lost dictionary")
	}
	off, n, _ := p.ColdBlobRange()
	qoff, qn, _ := q.ColdBlobRange()
	if !bytes.Equal(p.blocks[off:off+n], q.blocks[qoff:qoff+qn]) {
		t.Fatal("recompressed copied frames")
	}
	opts.ZstdDict = false
	opts.Level = LevelFast
	disabled := compactSpans(t, q, opts)
	defer disabled.Close()
	if disabled.zdicts != nil {
		t.Fatal("disabled writer retained dictionary")
	}
	checkSpanValues(t, plain, disabled)
}

func checkSpanValues(t *testing.T, a, b *Part) {
	t.Helper()
	var x, y Block
	defer x.Release()
	defer y.Release()
	var u, v vec.Column
	if a.NumBlocks() != b.NumBlocks() {
		t.Fatal("different block counts")
	}
	for i := 0; i < a.NumBlocks(); i++ {
		for _, pair := range []struct {
			p     *Part
			block *Block
			col   *vec.Column
		}{{a, &x, &u}, {b, &y, &v}} {
			if err := pair.p.OpenBlock(i, pair.block); err != nil {
				t.Fatal(err)
			}
			id, _ := pair.p.PathID("prompt")
			ref, ok := pair.block.Column(id, vec.KindString)
			if !ok {
				t.Fatal("no prompt")
			}
			if err := pair.block.Decode(ref, pair.col); err != nil {
				t.Fatal(err)
			}
		}
		if u.Rows != v.Rows {
			t.Fatal("different row counts")
		}
		for j := range u.Rows {
			if !bytes.Equal(u.Bytes(j), v.Bytes(j)) {
				t.Fatalf("block %d row %d differs", i, j)
			}
		}
	}
}

func TestZstdDictDifferential100K(t *testing.T) {
	if raceDetector || testing.Short() {
		t.Skip("large differential test")
	}
	opts := Options{Ordered: true, NoTokenFilter: true, BlobTier: true, Level: LevelCompact}
	var out bytes.Buffer
	w := NewWriter(&out, opts)
	batch := spanBatch(1000, 5<<10, 256)
	for i := range 100 {
		for j := range batch.Times {
			batch.Times[j] = int64(i*1000 + j + 1)
		}
		if err := w.WriteBatch(batch); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	src, err := Open(out.Bytes())
	if err != nil {
		t.Fatal(err)
	}
	defer src.Close()
	plain := compactSpans(t, src, opts)
	defer plain.Close()
	opts.ZstdDict = true
	p := compactSpans(t, src, opts)
	defer p.Close()
	if p.zdicts == nil || len(p.zdicts.entries) == 0 {
		t.Fatal("expected dictionary")
	}
	checkSpanValues(t, plain, p)
}

func TestZstdDictSchemaDrift(t *testing.T) {
	opts := Options{Ordered: true, NoTokenFilter: true, BlobTier: true, ZstdDict: true, Level: LevelCompact, ZstdDictSize: zdictMinSize}
	batch := spanBatch(512, 30<<10, 4<<10)
	// Vary the first byte to exercise the general trainer.
	col := batch.Lookup("prompt", vec.KindString)
	for i := range batch.Rows {
		col.Bytes(i)[0] = byte(i)
	}
	src := spanPart(t, batch, opts)
	defer src.Close()
	trained := compactSpans(t, src, opts)
	defer trained.Close()
	if trained.zdicts == nil || len(trained.zdicts.entries) != 1 || trained.zdicts.entries[0].Len != zdictMinSize {
		t.Fatal("expected a trained dictionary at the configured size")
	}
	checkSpanValues(t, src, trained)

	// A different prompt shared by the next run invalidates the old ratio.
	for i := range batch.Rows {
		val := col.Bytes(i)
		for j := range val[:30<<10] {
			val[j] ^= 0x20
		}
	}
	changed := spanPart(t, batch, opts)
	defer changed.Close()
	var out bytes.Buffer
	w := NewWriter(&out, opts)
	if err := Merge(w, []*Part{trained, changed}, 1024); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	p, err := Open(out.Bytes())
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	if p.zdicts == nil || len(p.zdicts.entries) > 0 && p.zdicts.entries[0].ID == trained.zdicts.entries[0].ID {
		t.Fatal("reused a stale dictionary")
	}
}

func TestZstdDictNegativeCache(t *testing.T) {
	opts := Options{Ordered: true, NoTokenFilter: true, BlobTier: true, ZstdDict: true, Level: LevelCompact}
	src := spanPart(t, spanBatch(256, 0, 20<<10), opts)
	defer src.Close()
	p := compactSpans(t, src, opts)
	defer p.Close()
	id, _ := p.PathID("prompt")
	if p.zdicts == nil || p.zdicts.tried[id] < zdictMinRawBytes || len(p.zdicts.entries) > 0 {
		t.Fatal("incompressible column not cached")
	}
	opts.DictionaryBudget = new(dictionaryLimit)
	q := compactSpans(t, p, opts)
	defer q.Close()
	if q.zdicts == nil || q.zdicts.tried[id] != p.zdicts.tried[id] {
		t.Fatal("lost rejection threshold")
	}
	var out bytes.Buffer
	w := NewWriter(&out, opts)
	if err := Merge(w, []*Part{p, q}, 512); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	doubled, err := Open(out.Bytes())
	if err != nil {
		t.Fatal(err)
	}
	defer doubled.Close()
	if doubled.zdicts != nil {
		t.Fatal("doubling must expire rejection and allow retry after starvation")
	}
}

type zdictSource struct {
	*countingBlobSource
	budget *mem.Budget
}

func (s *zdictSource) PinRange(ctx context.Context, off, length int64) (SectionView, error) {
	if s.overlapsCold(off, length) && mem.BudgetFrom(ctx) != s.budget {
		return SectionView{}, errors.New("dictionary pin charged to query")
	}
	return s.countingBlobSource.PinRange(ctx, off, length)
}

func TestZstdDictConcurrentLazyRead(t *testing.T) {
	batch := spanBatch(512, 30<<10, 4<<10)
	tools := batch.Col("tools", vec.KindVariant)
	prompt := batch.Lookup("prompt", vec.KindString)
	for i := range batch.Rows {
		tools.AppendBytes(i, prompt.Bytes(i)[1024:])
	}
	opts := Options{Ordered: true, NoTokenFilter: true, BlobTier: true, ZstdDict: true, Level: LevelCompact, AcquireCore: func() (func(), bool) { return func() {}, true }}
	src := spanPart(t, batch, opts)
	defer src.Close()
	local := compactSpans(t, src, opts)
	defer local.Close()
	if local.zdicts == nil || len(local.zdicts.entries) != 2 {
		t.Fatal("missing dictionaries")
	}
	e := local.zdicts.entries[0]
	remote := newCountingBlobSource("test", local.blocks, e.Off, local.zdicts.size())
	budget := mem.NewBudget(128<<20, nil)
	p, err := OpenSource(mem.WithBudget(context.Background(), budget), &zdictSource{remote, budget}, local.TailHint())
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := p.zstdDec(ctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled load: %v", err)
	}
	if remote.coldGets.Load() != 0 {
		t.Fatal("eager pin")
	}
	var wg sync.WaitGroup
	for i := range 16 {
		wg.Go(func() {
			var b Block
			defer b.Release()
			if err := p.OpenBlock(0, &b); err != nil {
				t.Error(err)
				return
			}
			b.SetContext(mem.WithBudget(context.Background(), mem.NewBudget(16<<20, nil)))
			col := prompt
			if i%2 != 0 {
				col = tools
			}
			id, _ := p.PathID(col.Path)
			ref, ok := b.Column(id, col.Kind)
			if !ok {
				t.Error("missing column")
				return
			}
			var v vec.Column
			if _, _, err := b.BlobTextOf(ref, []uint32{uint32(i)}, &v); err != nil || !bytes.Equal(v.Bytes(0), col.Bytes(i)) {
				t.Errorf("row %d: %v", i, err)
			}
		})
	}
	wg.Wait()
	if remote.coldGets.Load() != 1 || remote.coldBytes.Load() != int64(local.zdicts.size()) || budget.Used() == 0 {
		t.Fatalf("pins %d, bytes %d, budget %d", remote.coldGets.Load(), remote.coldBytes.Load(), budget.Used())
	}
	p.Close()
	p.Close()
	if budget.Used() != 0 {
		t.Fatal("decoder budget not released")
	}
	if _, err := local.zstdDec(context.Background()); err != nil {
		t.Fatal(err)
	}
	local.blocks[e.Off+17] ^= 1
	local.Recheck()
	if _, err := local.zstdDec(context.Background()); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("dictionary corruption: %v", err)
	}
}

func FuzzZstdDictSection(f *testing.F) {
	payload := binary.LittleEndian.AppendUint32([]byte{1}, 32769)
	payload = append(payload, 0, byte(vec.KindString))
	payload = binary.LittleEndian.AppendUint64(payload, headerSize)
	payload = binary.LittleEndian.AppendUint32(payload, zdictMinSize)
	payload = binary.LittleEndian.AppendUint32(payload, 0)
	f.Add(append(payload, 0), true)
	f.Add([]byte{0, 1, 0, 128, 128, 128, 2}, false)
	f.Fuzz(func(t *testing.T, data []byte, required bool) {
		p := &Part{paths: []string{"prompt"}, dirsOff: 1 << 20, blob: &partBlobState{}, incompatFlags: IncompatBlobTier}
		if err := p.readZstdDicts(data, required); err != nil && !errors.Is(err, ErrCorrupt) {
			t.Fatal(err)
		}
	})
}

func TestZstdDictSidecarAndCorruption(t *testing.T) {
	opts := Options{Ordered: true, NoTokenFilter: true, BlobTier: true, ZstdDict: true, Level: LevelCompact}
	src := spanPart(t, spanBatch(256, 30<<10, 4<<10), opts)
	defer src.Close()
	var sink MemoryBlobSidecarSink
	opts.BlobSidecar, opts.BlobSidecarBytes = &sink, 1
	p := compactSpans(t, src, opts)
	defer p.Close()
	side, ok := p.BlobSidecar()
	if !ok || p.zdicts == nil || len(p.zdicts.entries) != 1 {
		t.Fatal("missing sidecar dictionary")
	}
	p.SetBlobSource(sink.Source())
	opts.PassthroughSidecar = &side
	q := compactSpans(t, p, opts)
	defer q.Close()
	if ref, ok := q.BlobSidecar(); !ok || ref != side {
		t.Fatal("lost sidecar reference")
	}
	q.SetBlobSource(sink.Source())
	checkSpanValues(t, src, q)

	raw := bytes.Clone(q.blocks)
	e := q.zdicts.entries[0]
	raw[e.Off+uint64(e.Len)] ^= 1
	damaged, err := Open(raw)
	if err != nil {
		t.Fatalf("eager read: %v", err)
	}
	defer damaged.Close()
	if _, err := damaged.zstdDec(context.Background()); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("CRC damage: %v", err)
	}
	raw[e.Off+uint64(e.Len)] ^= 1
	tr, err := decodeTrailerV1(raw[len(raw)-trailerSize:], uint64(len(raw)))
	if err != nil {
		t.Fatal(err)
	}
	footer := raw[tr.footerOff : tr.footerOff+tr.footerLen]
	sections, err := parseSectionTable(footer, nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, d := range sections {
		if d.id != secZstdDicts {
			continue
		}
		// In this fixture, count and path ID are each one byte. Corrupt the
		// descriptor itself and recompute both enclosing checksums.
		for _, at := range []int{0, 5, 6, 14, 18} {
			b := &footer[int(d.off)+at]
			*b ^= 0x80
			rewriteV1Trailer(raw, nil)
			if _, err := Open(raw); !errors.Is(err, ErrCorrupt) {
				t.Fatalf("footer byte %d: %v", at, err)
			}
			*b ^= 0x80
		}
		return
	}
	t.Fatal("missing SEC_ZSTD_DICTS")
}
