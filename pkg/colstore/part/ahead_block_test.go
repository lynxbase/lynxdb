package part

import (
	"fmt"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/vec"
)

// TestAheadJoinsNearChunks requires Block.Ahead to ask for the chunks of the
// columns it is given in one request per run of near chunks, covering every
// byte of them, and a later read of those columns to ask for nothing.
func TestAheadJoinsNearChunks(t *testing.T) {
	p := buildPart(t, sampleDocs(6000), 3000, Options{})
	type span struct{ off, n int }
	var asked []span
	p.SetReadAhead(func(off, n int) { asked = append(asked, span{off, n}) })
	var b Block
	if err := p.OpenBlock(0, &b); err != nil {
		t.Fatal(err)
	}
	refs := b.Columns()
	var ids []Want
	for i := range refs {
		if len(ids) == 0 || ids[len(ids)-1].ID != refs[i].PathID {
			ids = append(ids, Want{ID: refs[i].PathID})
		}
	}
	asked = asked[:0]
	b.Ahead(ids)
	if len(asked) == 0 || len(asked) >= len(refs) {
		t.Fatalf("the chunks of %d columns took %d requests", len(refs), len(asked))
	}
	for i := range refs {
		from, to := b.start+int(refs[i].off), b.start+int(refs[i].off+refs[i].length)
		covered := false
		for _, s := range asked {
			covered = covered || (s.off <= from && to <= s.off+s.n)
		}
		if refs[i].length > 0 && !covered {
			t.Fatalf("column %d, bytes %d to %d, was not asked for", i, from, to)
		}
	}
	asked = asked[:0]
	b.Ahead(ids)
	var col vec.Column
	for i := range refs {
		if err := b.Decode(&refs[i], &col); err != nil {
			t.Fatal(err)
		}
	}
	if len(asked) != 0 {
		t.Fatalf("columns asked for already took %d requests more", len(asked))
	}
}

// Block.Ahead asks for what each use reads of an indexed column, and the
// reads that follow ask for nothing more: the chunk for its values, the
// index alone for the counts of its words, the index with the codes of a
// dictionary for the lists, in one request each.
func TestAheadAsksForWhatIsRead(t *testing.T) {
	p := buildTuned(t, pagedDocs(20000), 16384, Options{}, smallPages)
	var asked [][2]int
	p.SetReadAhead(func(off, n int) { asked = append(asked, [2]int{off, off + n}) })
	var b Block
	tried := map[bool]bool{}
	for k := 0; k < p.NumBlocks(); k++ {
		if err := p.OpenBlock(k, &b); err != nil {
			t.Fatal(err)
		}
		for _, ref := range b.Columns() {
			dict := ref.enc == encDict
			if ref.index == 0 || ref.flags&flagSparse != 0 || tried[dict] {
				continue
			}
			tried[dict] = true
			at := b.start + int(ref.off)
			chunk, end := at+int(ref.length), at+int(ref.length+ref.index)
			lists := chunk
			if dict {
				lists = at + int(ref.head)
			}
			for _, c := range []struct {
				use      Use
				from, to int
			}{{UseValues, at, chunk}, {UseCounts, chunk, end}, {UseLists, lists, end}, {UseBoth, at, end}} {
				p.ForgetReadAhead()
				asked = asked[:0]
				b.Ahead([]Want{{ID: ref.PathID, Use: c.use}})
				if len(asked) != 1 || asked[0] != [2]int{c.from, c.to} {
					t.Fatalf("dictionary %v, use %d: asked for %v, want [%d %d]", dict, c.use, asked, c.from, c.to)
				}
			}
			// The reads of the lists ask for nothing that Ahead did not.
			p.ForgetReadAhead()
			b.Ahead([]Want{{ID: ref.PathID, Use: UseLists}})
			asked = asked[:0]
			b.wordCols = b.wordCols[:0]
			x, err := b.Words(&ref)
			if err != nil || x == nil {
				t.Fatal(err)
			}
			for w := range x.Words() {
				if _, err := x.AppendList(w, nil); err != nil {
					t.Fatal(err)
				}
			}
			var codes vec.Column
			if _, _, err := b.DecodeCodes(&ref, &codes); err != nil {
				t.Fatal(err)
			}
			if len(asked) != 0 {
				t.Fatalf("dictionary %v: the reads of the lists asked for %v more", dict, asked)
			}
		}
	}
	if !tried[true] || !tried[false] {
		t.Fatalf("indexed columns tried, by dictionary: %v", tried)
	}
}

// UseLists and UseCounts advise only string columns of a multi-kind path, so
// non-string sibling kinds are not read ahead or merged across aheadGap.
func TestAheadWordUsesSkipNonStringKinds(t *testing.T) {
	words := []string{"error", "failed", "timeout", "order", "cache", "retry"}
	docs := make([]string, 8192)
	for i := range docs {
		switch i % 8 {
		case 0:
			docs[i] = fmt.Sprintf(`{"ts":%d,"msg":null,"pad":"padding value %x"}`, 1_700_000_000_000_000+i, i)
		case 1:
			docs[i] = fmt.Sprintf(`{"ts":%d,"msg":%d,"pad":"padding value %x"}`, 1_700_000_000_000_000+i, i%100, i)
		case 2:
			docs[i] = fmt.Sprintf(`{"ts":%d,"msg":["%s","other"],"pad":"padding value %x"}`, 1_700_000_000_000_000+i, words[i%len(words)], i)
		default:
			docs[i] = fmt.Sprintf(`{"ts":%d,"msg":"%s %s request id%d payload text %x","pad":"padding value %x"}`,
				1_700_000_000_000_000+i, words[i%len(words)], words[(i*3)%len(words)], i, i*2654435761, i)
		}
	}
	p := buildTuned(t, docs, 8192, Options{}, smallPages)
	var asked [][2]int
	p.SetReadAhead(func(off, n int) { asked = append(asked, [2]int{off, off + n}) })
	var b Block
	if err := p.OpenBlock(0, &b); err != nil {
		t.Fatal(err)
	}
	id, ok := p.PathID("msg")
	if !ok {
		t.Fatal("missing msg path")
	}
	if len(b.Path(id)) < 4 {
		t.Fatalf("expected multi-kind msg path, got %d columns", len(b.Path(id)))
	}
	strRef, ok := b.Column(id, vec.KindString)
	if !ok || strRef.index == 0 {
		t.Fatalf("expected indexed string column for msg, ok=%v ref=%+v", ok, strRef)
	}
	idxStart, idxEnd := b.start+int(strRef.off+strRef.length), b.start+int(strRef.off+strRef.length+strRef.index)
	for _, use := range []Use{UseLists, UseCounts} {
		p.ForgetReadAhead()
		asked = asked[:0]
		b.Ahead([]Want{{ID: id, Use: use}})
		if len(asked) != 1 || asked[0] != [2]int{idxStart, idxEnd} {
			t.Fatalf("use %d advised %v, want [[%d %d]]", use, asked, idxStart, idxEnd)
		}
	}
}
