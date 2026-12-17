package part

import (
	"bytes"
	"fmt"
	"math/rand/v2"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/colstore/shred"
	"github.com/lynxbase/lynxdb/pkg/colstore/tokenfilter"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

// noWordsPart writes rows of a service, a stamp and a message, keyed by
// the service, from first on.
func noWordsPart(t *testing.T, first int, opts Options) *Part {
	t.Helper()
	opts.Ordered, opts.SortKey = true, []string{"svc"}
	var buf bytes.Buffer
	w := NewWriter(&buf, opts)
	batch := shred.NewBatch(shred.Options{})
	for i := first; i < first+3000; i++ {
		doc := fmt.Sprintf(`{"svc":"s%05d","stamp":"2026-01-15T08:00:00.%09dZ","msg":"alpha m%d"}`, i, 100000000+i, i)
		if err := batch.AddJSON([]byte(doc), int64(1000+i)); err != nil {
			t.Fatal(err)
		}
		if batch.Rows == 1024 {
			if err := w.WriteBatch(batch); err != nil {
				t.Fatal(err)
			}
			batch.Reset()
		}
	}
	if err := w.WriteBatch(batch); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	p, err := Open(buf.Bytes())
	if err != nil {
		t.Fatal(err)
	}

	return p
}

// stampWord returns the hash of the word that only the stamp of row i holds.
func stampWord(i int) uint64 {
	return tokenfilter.AppendHashes(nil, fmt.Appendf(nil, "00.%09dZ", 100000000+i))[0]
}

func TestPathsWithoutWordsStayOutOfTheFilters(t *testing.T) {
	t.Parallel()
	p := noWordsPart(t, 0, Options{NoWords: []string{"stamp"}})
	stamp, _ := p.PathID("stamp")
	msg, _ := p.PathID("msg")
	if !p.NoWords(stamp) || p.NoWords(msg) {
		t.Fatalf("no words: stamp %v, msg %v", p.NoWords(stamp), p.NoWords(msg))
	}
	alpha := tokenfilter.AppendHashes(nil, []byte("alpha"))[0]
	stampWords := 0
	for b := 0; b < p.NumBlocks(); b++ {
		row := b * 1024
		if may, err := p.MayContainToken(b, stampWord(row)); err != nil {
			t.Fatal(err)
		} else if may {
			stampWords++
		}
		// A search of the path by name reads its values.
		if may, err := p.MayContainTokenIn(b, stamp, vec.KindString, stampWord(row)); err != nil || !may {
			t.Fatalf("block %d: the stamp's word is %v by its path, %v", b, may, err)
		}
		if may, err := p.MayContainToken(b, alpha); err != nil || !may {
			t.Fatalf("block %d: the message's word is %v, %v", b, may, err)
		}
	}
	// A filter may admit a word it lacks, rarely.
	if stampWords == p.NumBlocks() {
		t.Fatalf("every block's filter holds the words of the stamp")
	}
	var u Usage
	if err := p.AddUsage(&u, anyPath); err != nil || u.Regions["footer.unparsed"] != 0 {
		t.Fatalf("usage: %v, %d unparsed bytes", err, u.Regions["footer.unparsed"])
	}
}

// The block of recent fields, which a query of the newest events reads
// instead of its part, has the part's paths without words.
func TestRecentFieldsKeepPathsWithoutWords(t *testing.T) {
	t.Parallel()
	var data bytes.Buffer
	w := NewWriter(&data, Options{Ordered: true, SortKey: []string{"key"}, NoWords: []string{"stamp"}})
	rng := rand.NewChaCha8([32]byte{18})
	batch := shred.NewBatch(shred.Options{})
	// The recent fields must fit in 1/1024 of the encoded part.
	noise := make([]byte, 1024)
	const rows = 8192
	for block := range 2 {
		batch.Reset()
		for row := range rows {
			batch.Col("key", vec.KindString).AppendBytes(row, []byte("k"))
			batch.Col("stamp", vec.KindString).AppendBytes(row, fmt.Appendf(nil, "2026-01-15T08:00:00.%09dZ", block*rows+row))
			// The newest rows, whose fields the block keeps, are small.
			if block == 0 || row < rows-512 {
				_, _ = rng.Read(noise)
				batch.Col("payload", vec.KindString).AppendBytes(row, noise)
			}
			batch.Times = append(batch.Times, int64(block*rows+row))
		}
		batch.Rows = rows
		if err := w.WriteBatch(batch); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	p, err := Open(data.Bytes())
	if err != nil {
		t.Fatal(err)
	}
	at, tail, err := p.RecentSuffix()
	if err != nil || len(tail) == 0 {
		t.Fatalf("recent fields: %d bytes, %v", len(tail), err)
	}
	indexed, err := Open(append(bytes.Clone(data.Bytes()[:at]), tail...))
	if err != nil {
		t.Fatal(err)
	}
	small, err := indexed.RecentBlock()
	if err != nil {
		t.Fatal(err)
	}
	if id, ok := small.PathID("stamp"); !ok || !small.NoWords(id) {
		t.Fatalf("the recent fields have words of the stamp (path %v)", ok)
	}
}

// A merge that takes blocks whose filters lack the words of a path keeps
// the path without words, so that a search by its name never skips them.
func TestMergesKeepPathsWithoutWords(t *testing.T) {
	t.Parallel()
	without := noWordsPart(t, 0, Options{NoWords: []string{"stamp"}})
	with := noWordsPart(t, 3000, Options{})
	var buf bytes.Buffer
	w := NewWriter(&buf, Options{Ordered: true, SortKey: []string{"svc"}})
	if err := Merge(w, []*Part{without, with}, 1024); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	merged, err := Open(buf.Bytes())
	if err != nil {
		t.Fatal(err)
	}
	stamp, _ := merged.PathID("stamp")
	// The parts hold apart keys, so their blocks are taken as stored.
	if !merged.NoWords(stamp) {
		t.Fatal("the merged part has words of the stamp in every block")
	}
	for b := 0; b < merged.NumBlocks(); b++ {
		var bl Block
		if err := merged.OpenBlock(b, &bl); err != nil {
			t.Fatal(err)
		}
		ref, ok := bl.Column(stamp, vec.KindString)
		if !ok {
			continue
		}
		var c vec.Column
		if err := bl.DecodeValues(ref, &c); err != nil {
			t.Fatal(err)
		}
		for i := 0; i < c.Rows; i += 97 {
			h := tokenfilter.AppendHashes(nil, c.Bytes(i))
			if may, err := merged.MayContainTokensIn(b, stamp, vec.KindString, h); err != nil || !may {
				t.Fatalf("block %d: %s is %v by its path, %v", b, c.Bytes(i), may, err)
			}
		}
	}
}
