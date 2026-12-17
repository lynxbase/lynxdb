package part

import (
	"bytes"
	"fmt"
	"math/rand"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/vec"
)

func packedDictPageColumn(t testing.TB, sparse bool) (*Block, *ColumnRef) {
	t.Helper()
	random := rand.New(rand.NewSource(441))
	const alphabet = "abcdefghijklmnopqrstuvwxyz234567"
	values := make([]string, 1536)
	for i := range values {
		var id [24]byte
		for j := range id {
			id[j] = alphabet[random.Intn(len(alphabet))]
		}
		values[i] = "did:plc:" + string(id[:])
	}
	var lines, file bytes.Buffer
	for row := range 16384 {
		if sparse && row%7 == 0 {
			lines.WriteString("{}\n")
		} else {
			fmt.Fprintf(&lines, "{\"id\":%q}\n", values[random.Intn(len(values))])
		}
	}
	w := NewWriter(&file, Options{})
	writeNDJSON(t, w, lines.Bytes(), 16384, "")
	p, err := Open(file.Bytes())
	if err != nil {
		t.Fatal(err)
	}
	b := new(Block)
	if err := p.OpenBlock(0, b); err != nil {
		t.Fatal(err)
	}
	id, _ := p.PathID("id")
	ref, ok := b.Column(id, vec.KindString)
	if !ok || ref.enc != encDict {
		t.Fatal("expected a block dictionary")
	}
	return b, ref
}

func TestPickedBlockDictionary(t *testing.T) {
	t.Parallel()
	for _, sparse := range []bool{false, true} {
		b, ref := packedDictPageColumn(t, sparse)
		var all, picked vec.Column
		rows := []uint32{16383, 42, 1400, 2, 42, 0, 9099, 8, 16382}
		if err := b.Decode(ref, &all); err != nil {
			t.Fatal(err)
		}
		if err := b.DecodeRows(ref, rows, &picked); err != nil {
			t.Fatal(err)
		}
		for _, row := range rows {
			r := int(row)
			if all.IsValid(r) != picked.IsValid(r) || all.IsValid(r) && !bytes.Equal(picked.Bytes(r), all.Bytes(r)) {
				t.Fatalf("sparse %v row %d differs from full dictionary decode", sparse, r)
			}
		}
	}
}

func BenchmarkPickedBlockDictionary(b *testing.B) {
	blk, ref := packedDictPageColumn(b, true)
	var col vec.Column
	rows := []uint32{815, 4024, 12004}
	b.ReportAllocs()
	for b.Loop() {
		if err := blk.DecodeRows(ref, rows, &col); err != nil {
			b.Fatal(err)
		}
	}
}
