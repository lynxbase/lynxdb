package part

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/colstore/tokenfilter"
	"github.com/lynxbase/lynxdb/pkg/colstore/variant"
	"github.com/lynxbase/lynxdb/pkg/mem"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

func TestBM25Metadata(t *testing.T) {
	t.Parallel()
	docs := pagedDocs(16384)
	opts := Options{Ordered: true, SortKey: []string{"ts"}}
	p := buildTuned(t, docs, 16384, opts, smallPages)
	checkBM25(t, p)
	var out bytes.Buffer
	w := NewWriter(&out, opts)
	if err := Merge(w, []*Part{p}, 16384); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	merged, err := Open(out.Bytes())
	if err != nil {
		t.Fatal(err)
	}
	if w.copied == 0 || len(merged.bm25) != len(p.bm25) {
		t.Fatal("lost BM25 on block copy")
	}
	checkBM25(t, merged)
}

func checkBM25(t *testing.T, p *Part) {
	t.Helper()
	var b Block
	defer b.Release()
	if err := p.OpenBlock(0, &b); err != nil {
		t.Fatal(err)
	}
	if len(p.bm25) == 0 {
		t.Fatal("no BM25 metadata")
	}
	for _, loc := range p.bm25 {
		ref, ok := b.Column(loc.path, loc.kind)
		if !ok {
			t.Fatal("missing column")
		}
		x, err := b.Words(ref)
		if err != nil || x == nil {
			t.Fatalf("missing word index: %v", err)
		}
		m, err := b.BM25(ref, x)
		if err != nil || m == nil {
			t.Fatalf("BM25: %v", err)
		}
		norms, err := m.Norms()
		if err != nil {
			t.Fatal(err)
		}
		var c vec.Column
		if err := b.Decode(ref, &c); err != nil {
			t.Fatal(err)
		}
		var total uint64
		counts := make([]map[string]uint32, x.Universe())
		weights := make([]uint32, x.Universe())
		for r := range b.Rows {
			if c.IsValid(r) {
				id := r
				if x.Entries() {
					id = int(c.Code(r))
				}
				weights[id]++
			}
		}
		for id, weight := range weights {
			if weight == 0 {
				continue
			}
			var v []byte
			if x.Entries() {
				v = c.DictValue(id)
			} else {
				v = c.Bytes(id)
			}
			counts[id] = map[string]uint32{}
			var dl uint32
			add := func(s []byte) {
				_, spans := tokenfilter.AppendHashesSpans(nil, nil, s)
				for k := 0; k < len(spans); k += 2 {
					word := tokenfilter.AppendFolded(nil, s[spans[k]:spans[k+1]])
					counts[id][string(word)]++
					dl++
				}
			}
			if ref.Kind == vec.KindVariant {
				variant.ForEachString(v, add)
			} else {
				add(v)
			}
			if norms[id] != EncodeNorm(dl) {
				t.Fatalf("%s norm %d: %d want length %d", p.Paths()[loc.path], id, norms[id], dl)
			}
			total += uint64(weight) * uint64(dl)
		}
		if stats, ok := p.BM25Stats(ref.PathID); !ok || stats != m.BM25Stats || stats.Tokens != total || stats.Docs != uint64(ref.Count) {
			t.Fatalf("%s: stats %+v, want %d tokens %d docs", p.Paths()[loc.path], stats, total, ref.Count)
		}
		for i := range x.Words() {
			word := string(x.AppendWord(i, nil))
			ids, err := x.AppendList(i, nil)
			if err != nil {
				t.Fatal(err)
			}
			tf, err := m.AppendTF(i, nil)
			if err != nil || len(tf) != len(ids) {
				t.Fatalf("%s: posting count %d want %d: %v", word, len(tf), len(ids), err)
			}
			mini, err := m.MiniMax(i)
			if err != nil || (mini == nil) != (x.Rows(i) < 256) {
				t.Fatalf("%s mini: %v", word, err)
			}
			maxTF, minNorm := m.Impact(i)
			for j, id := range ids {
				if want := counts[id][word]; tf[j] != want || uint32(maxTF) < min(255, want) || minNorm > norms[id] {
					t.Fatalf("%s posting %d: tf=%d want %d max=%d min=%d", word, id, tf[j], want, maxTF, minNorm)
				}
				k := id / 128 * 2
				if mini != nil && (uint32(mini[k]) < min(255, tf[j]) || mini[k+1] > norms[id]) {
					t.Fatalf("%s mini %d unsound", word, k/2)
				}
			}
		}
	}
}

func bm25Repeated(t testing.TB) *Part {
	t.Helper()
	docs := make([]string, 4096)
	for i := range docs {
		n := 2 + i%5
		if i == 17 {
			n = 500
		}
		docs[i] = fmt.Sprintf(`{"body":"%s unique%d single"}`, strings.Repeat("error ", n), i)
	}
	return buildTuned(t, docs, len(docs), Options{}, smallPages)
}

func TestBM25LazyCRC(t *testing.T) {
	t.Parallel()
	p := bm25Repeated(t)
	checkBM25(t, p)
	var b Block
	if err := p.OpenBlock(0, &b); err != nil {
		t.Fatal(err)
	}
	loc := p.bm25[0]
	off := b.start + int(loc.off)
	for k, n := range loc.length {
		if n == 0 {
			t.Fatalf("empty section %d", k)
		}
		raw := slices.Clone(p.data)
		raw[off] ^= 1
		off += int(n)
		bad, err := Open(raw)
		if err != nil {
			t.Fatalf("eager verification: %v", err)
		}
		if err := bad.OpenBlock(0, &b); err != nil {
			t.Fatal(err)
		}
		ref, _ := b.Column(loc.path, loc.kind)
		x, err := b.Words(ref)
		if err != nil {
			t.Fatal(err)
		}
		i, ok := x.Find([]byte("error"))
		if !ok {
			t.Fatal("expected listed error")
		}
		if _, err := x.AppendList(i, nil); err != nil {
			t.Fatalf("boolean read: %v", err)
		}
		m, err := b.BM25(ref, x)
		if k != bmMeta && err != nil {
			t.Fatal(err)
		}
		switch k {
		case bmTF:
			_, err = m.AppendTF(i, nil)
		case bmNorms:
			_, err = m.Norms()
		case bmMini:
			_, err = m.MiniMax(i)
		}
		if !errors.Is(err, ErrCorrupt) {
			t.Fatalf("section %d: %v", k, err)
		}
	}
	raw := slices.Clone(p.data)
	descs, err := parseSectionTable(raw[p.footerOff:p.footerOff+p.footerLen], nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, d := range descs {
		if d.id == secBM25Stats {
			raw[p.footerOff+uint64(d.off)] ^= 1
		}
	}
	if _, err := Open(raw); !errors.Is(err, ErrCorrupt) {
		t.Fatal(err)
	}
}

func TestBM25Remote(t *testing.T) {
	t.Parallel()
	local := bm25Repeated(t)
	src := newMockRemoteSource(local.data, IOPolicy{SkipHeaderCheck: true})
	p, err := OpenSource(t.Context(), src, local.TailHint())
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	var b Block
	if err := p.OpenBlock(0, &b); err != nil {
		t.Fatal(err)
	}
	loc := p.bm25[0]
	ref, _ := b.Column(loc.path, loc.kind)
	src.resetStats()
	x, err := b.Words(ref)
	if err != nil {
		t.Fatal(err)
	}
	i, ok := x.Find([]byte("error"))
	if !ok {
		t.Fatal("error not listed")
	}
	if _, err := x.AppendList(i, nil); err != nil {
		t.Fatal(err)
	}
	off := int64(b.start) + int64(loc.off)
	for _, r := range src.gets {
		if r.Off < off+int64(loc.size) && r.Off+r.Len > off {
			t.Fatalf("boolean read touched BM25: %+v", r)
		}
	}
	src.resetStats()
	m, err := b.BM25(ref, x)
	if err != nil {
		t.Fatal(err)
	}
	if maxTF, _ := m.Impact(i); maxTF != 255 {
		t.Fatalf("saturated max=%d", maxTF)
	}
	for range 2 {
		if _, err := m.MiniMax(i); err != nil {
			t.Fatal(err)
		}
		if _, err := m.Norms(); err != nil {
			t.Fatal(err)
		}
		if tf, err := m.AppendTF(i, nil); err != nil || tf[17] != 500 {
			t.Fatalf("frequency overflow: %v", err)
		}
	}
	if len(src.gets) != 4 {
		t.Fatalf("got %d GETs, want one per section", len(src.gets))
	}
	b.Release()
	if src.CheckNoLeakedPins() != 0 {
		t.Fatal("leaked section pins")
	}
}

func TestBM25Budget(t *testing.T) {
	t.Parallel()
	p := bm25Repeated(t)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	budget := mem.NewBudget(128, cancel)
	var b Block
	b.SetContext(mem.WithBudget(ctx, budget))
	if err := p.OpenBlock(0, &b); err != nil {
		t.Fatal(err)
	}
	ref, _ := b.Column(p.bm25[0].path, vec.KindString)
	x, err := b.Words(ref)
	if err != nil {
		t.Fatal(err)
	}
	m, err := b.BM25(ref, x)
	if err == nil {
		_, err = m.Norms()
	}
	b.Release()
	var limit *mem.LimitError
	if !errors.As(err, &limit) || ctx.Err() == nil || budget.Used() != 0 {
		t.Fatalf("limit: %v, ctx: %v, held=%d", err, ctx.Err(), budget.Used())
	}
}

func TestBM25Groups(t *testing.T) {
	t.Parallel()
	docs := templatedDocs(16384)
	for _, repeat := range []bool{false, true} {
		if repeat {
			// The same posting sets still group well, but every listed
			// term now has a frequency greater than one.
			for i, doc := range docs {
				parts := strings.Split(doc, `"`)
				docs[i] = fmt.Sprintf(`{"line":"%s %s"}`, parts[3], parts[3])
			}
		}
		p := buildPart(t, docs, 16384, Options{})
		var b Block
		if err := p.OpenBlock(0, &b); err != nil {
			t.Fatal(err)
		}
		id, _ := p.PathID("line")
		ref, _ := b.Column(id, vec.KindString)
		x, err := b.Words(ref)
		if err != nil || x == nil || (x.groups == 0) != repeat {
			t.Fatalf("unexpected grouping with repeats=%t: %v", repeat, err)
		}
		checkBM25(t, p)
	}
}
