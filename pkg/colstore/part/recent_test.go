package part

import (
	"bytes"
	"errors"
	"math/rand"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/colstore/shred"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

func TestRecentRowsKeepFieldsAndPhysicalTies(t *testing.T) {
	t.Parallel()
	var data bytes.Buffer
	w := NewWriter(&data, Options{Ordered: true, SortKey: []string{"key"}, NoTokenFilter: true})
	rng := rand.New(rand.NewSource(17))
	batch := shred.NewBatch(shred.Options{})
	noise := make([]byte, 2048)
	const rows = 8192
	for block := range 2 {
		batch.Reset()
		for row := range rows {
			tm := int64(0)
			if row%32 == 0 {
				tm = 1
				if (row/32)%2 == block || block == 1 && row == 0 {
					tm = 2
				}
				batch.Col("name", vec.KindString).AppendBytes(row, []byte("row"))
				batch.Col("row", vec.KindInt).AppendInt(row, int64(block*rows+row))
				if row%64 == 0 {
					batch.Col("extra", vec.KindNull).AppendNull(row)
				}
			} else {
				_, _ = rng.Read(noise)
				batch.Col("payload", vec.KindString).AppendBytes(row, noise)
			}
			batch.Times = append(batch.Times, tm)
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
		t.Fatalf("recent tail: %d bytes, %v", len(tail), err)
	}
	indexed := append(bytes.Clone(data.Bytes()[:at]), tail...)
	p, err = Open(indexed)
	if err != nil {
		t.Fatal(err)
	}
	var b Block
	for block := range 2 {
		for i := range rows / 32 {
			source := i * 32
			row, found := p.RecentPosition(uint64(block)<<16 | uint64(source))
			small, err := p.RecentBlock()
			want := i%2 == block || block == 1 && i == 0
			// One extra tie precedes the last of the 256 rows.
			if block == 1 && i == rows/32-1 {
				want = false
			}
			if err != nil || found != want {
				t.Fatalf("block %d row %d: %v, %v", block, source, found, err)
			}
			if !want {
				continue
			}
			if err := small.OpenBlock(0, &b); err != nil {
				t.Fatal(err)
			}
			path, _ := small.PathID("row")
			ref, _ := b.Column(path, vec.KindInt)
			var c vec.Column
			if err := b.Decode(ref, &c); err != nil || c.Int(row) != int64(block*rows+source) {
				t.Fatalf("wrong row: %v", err)
			}
			path, _ = small.PathID("extra")
			ref, _ = b.Column(path, vec.KindNull)
			if err := b.DecodePresence(ref, &c); err != nil || c.IsValid(row) != (source%64 == 0) {
				t.Fatalf("wrong null presence: %v", err)
			}
		}
	}
	if _, again, err := p.RecentSuffix(); err != nil || len(again) != 0 {
		t.Fatalf("indexing the same part twice: %d bytes, %v", len(again), err)
	}
	// Rechecking the parent also rechecks fields read from a secondary block.
	small, err := p.RecentBlock()
	if err != nil {
		t.Fatal(err)
	}
	if err := small.OpenBlock(0, &b); err != nil {
		t.Fatal(err)
	}
	id, _ := small.PathID("row")
	ref, _ := b.Column(id, vec.KindInt)
	var cell vec.Column
	if err := b.Decode(ref, &cell); err != nil {
		t.Fatal(err)
	}
	b.data[ref.off] ^= 1
	p.Recheck()
	if err := b.Decode(ref, &cell); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("damaged row: %v", err)
	}
	b.data[ref.off] ^= 1
	// Corrupting the secondary part never redirects a row silently.
	indexed[at] ^= 1
	p, err = Open(indexed)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := p.RecentBlock(); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("corrupt recent fields: %v", err)
	}
}
