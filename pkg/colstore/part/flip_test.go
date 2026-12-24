package part

import (
	"fmt"
	"hash/crc64"
	"math/rand"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/colstore/tokenfilter"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

// flipDocs returns events whose blocks hold every section a reader meets:
// free text, flat and paged with an index of its words; templated lines,
// whose lists range over groups of rows; long entries of a dictionary with
// an index; identifiers packed, some of them empty; and two sparse fields
// in the same rows, which share their presence.
func flipDocs(n int) []string {
	r := rand.New(rand.NewSource(11))
	words := strings.Fields("error failed timeout payment order cache user retry connection refused upstream")
	templates := []string{
		"Failed password for invalid user admin from host %d port %d ssh2",
		"Accepted publickey for root from host %d port %d",
		"Connection closed by authenticating user git host %d port %d preauth",
	}
	entries := make([]string, 300)
	for e := range entries {
		entries[e] = fmt.Sprintf("entry %d of a dictionary %s %x %x %x %x", e, words[e%len(words)], r.Uint64(), r.Uint64(), r.Uint64(), r.Uint64())
	}
	docs := make([]string, n)
	for i := range docs {
		var b strings.Builder
		fmt.Fprintf(&b, `{"msg":"%s %s %s request %x"`, words[r.Intn(len(words))], words[r.Intn(len(words))], words[r.Intn(len(words))], r.Uint64())
		fmt.Fprintf(&b, `,"line":%q`, fmt.Sprintf(templates[min(int(r.ExpFloat64()), 2)], r.Intn(1<<20), r.Intn(1<<16)))
		fmt.Fprintf(&b, `,"entry":"%s"`, entries[r.Intn(len(entries))])
		id := fmt.Sprintf("%016x", r.Uint64())
		if i%1000 == 7 {
			id = ""
		}
		fmt.Fprintf(&b, `,"id":"%s"`, id)
		if r.Intn(3) == 0 {
			fmt.Fprintf(&b, `,"a":"x%d","b":"y%d"`, r.Intn(9), r.Intn(9))
		}
		b.WriteString("}")
		docs[i] = b.String()
	}

	return docs
}

// readEverything reads every string column of every block of the part in
// data in every way there is, and returns a digest of each read that
// succeeded; it reports whether any read failed.
func readEverything(data []byte) (map[string]uint64, bool) {
	out, failed := map[string]uint64{}, false
	p, err := Open(data)
	if err != nil {
		return out, true
	}
	table := crc64.MakeTable(crc64.ECMA)
	digest := func(key string, parts ...[]byte) {
		h := uint64(0)
		for _, x := range parts {
			h = crc64.Update(h, table, x)
			h = crc64.Update(h, table, []byte{0xff})
		}
		out[key] = h
	}
	text := func(c *vec.Column) [][]byte {
		var vs [][]byte
		for r := 0; r < c.Rows; r++ {
			switch {
			case !c.IsValid(r):
				vs = append(vs, []byte{0})
			case c.Layout == vec.Dict:
				vs = append(vs, append([]byte{1}, c.DictValue(c.Code(r))...))
			default:
				vs = append(vs, append([]byte{1}, c.Bytes(r)...))
			}
		}

		return vs
	}
	ids := func(list []uint32) []byte { return fmt.Appendf(nil, "%v", list) }
	var b Block
	for k := 0; k < p.NumBlocks(); k++ {
		if err := p.OpenBlock(k, &b); err != nil {
			failed = true

			continue
		}
		refs := b.Columns()
		for j := range refs {
			ref := &refs[j]
			if ref.Kind != vec.KindString {
				continue
			}
			key := fmt.Sprintf("%d/%d/", k, ref.PathID)
			var c vec.Column
			if err := b.Decode(ref, &c); err != nil {
				failed = true
			} else {
				digest(key+"decode", text(&c)...)
			}
			if err := b.DecodePresence(ref, &c); err != nil {
				failed = true
			} else {
				digest(key+"presence", ids(vec.MaskIndexes(nil, presenceMask(&c))))
			}
			if ok, err := b.DecodeLengths(ref, &c); err != nil {
				failed = true
			} else if ok {
				var ls []byte
				for r := 0; r < c.Rows; r++ {
					if c.IsValid(r) {
						ls = fmt.Appendf(ls, "%d,", c.Int(r))
					} else {
						ls = append(ls, '-')
					}
				}
				digest(key+"lengths", ls)
			}
			if size, ok, err := b.DecodeCodes(ref, &c); err != nil {
				failed = true
			} else if ok {
				digest(key+"codes", fmt.Appendf(nil, "%d %v %v", size, c.Codes8, c.Codes16))
			}
			if rows, ok, err := b.FindEqual(ref, []byte("x3"), nil); err != nil {
				failed = true
			} else if ok {
				digest(key+"equal", ids(rows))
			}
			some := []uint32{0, uint32(b.Rows / 3), uint32(b.Rows - 1)}
			if err := b.DecodeRows(ref, some, &c); err != nil {
				failed = true
			} else {
				var picked [][]byte
				for _, r := range some {
					if c.IsValid(int(r)) {
						picked = append(picked, slices.Clone(c.Bytes(int(r))))
					}
				}
				digest(key+"rows", picked...)
			}
			if x, err := b.Words(ref); err != nil {
				failed = true
			} else if x != nil {
				var lists [][]byte
				for w := range x.Words() {
					list, err := x.AppendList(w, nil)
					if err != nil {
						lists, failed = nil, true

						break
					}
					lists = append(lists, ids(list))
				}
				if lists != nil {
					digest(key+"lists", lists...)
				}
			}
			if ref.flags&flagPaged != 0 {
				var picked vec.Column
				want := []uint32{0, 1, 2}
				if _, _, err := b.TextOf(ref, want, &picked); err != nil {
					failed = true
				} else {
					var vs [][]byte
					for i := range want {
						vs = append(vs, picked.Data[picked.Offsets[i]:picked.Offsets[i+1]])
					}
					digest(key+"text", vs...)
				}
			}
			if ref.flags&flagPageFilter != 0 {
				var vs [][]byte
				h := tokenfilter.AppendHashes(nil, []byte("rare"))
				if _, _, _, err := b.ScanFilteredPages(ref, h, func(_ int, offsets []uint32, data []byte) {
					for i := 0; i+1 < len(offsets); i++ {
						vs = append(vs, slices.Clone(data[offsets[i]:offsets[i+1]]))
					}
				}); err != nil {
					failed = true
				} else {
					digest(key+"pf", vs...)
				}
			}
		}
	}

	return out, failed
}

// presenceMask returns which rows of c hold a value, as a mask.
func presenceMask(c *vec.Column) []uint8 {
	m := make([]uint8, c.Rows)
	for r := range m {
		if c.IsValid(r) {
			m[r] = 0xFF
		}
	}

	return m
}

// A part with indexes of words, lists over groups, paged text, dictionaries,
// shared presence and packed identifiers neither panics nor reads anything
// other than what it holds when a byte of it is flipped: every read either
// fails or gives what it gives on the intact part.
func TestFlippedBytesOfIndexedPartsFailOrReadTheSame(t *testing.T) {
	t.Parallel()
	p := buildTuned(t, flipDocs(2*4096), 4096, Options{}, smallPages)
	// Half the flips fall on what the new sections hold: the front of a
	// paged chunk and the head of its pages, and the index of its words.
	var hot [][2]int
	var indexed, grouped, paged, dicts, shared int
	var b Block
	for k := 0; k < p.NumBlocks(); k++ {
		if err := p.OpenBlock(k, &b); err != nil {
			t.Fatal(err)
		}
		for _, ref := range b.Columns() {
			if ref.index > 0 {
				indexed++
				var x WordIndex
				if ok, err := b.WordIndex(&ref, &x); err != nil || !ok {
					t.Fatal(err)
				}
				if x.groups > 0 {
					grouped++
				}
				if ref.enc == encDict {
					dicts++
				}
			}
			if ref.flags&flagPaged != 0 {
				paged++
				at := b.start + int(ref.off)
				hot = append(hot, [2]int{at, at + int(ref.front) + 64})
			}
			if ref.index > 0 {
				dirS, dirE := testWordIndexDirSpan(p, &b, &ref)
				hot = append(hot, [2]int{dirS, dirE})
				lS, lE := testWordIndexListsSpan(p, &b, &ref)
				if lE > lS {
					hot = append(hot, [2]int{lS, lE})
				}
			}
			if ref.flags&flagSharedPresence != 0 {
				shared++
			}
		}
	}
	packed, _ := packedStrings(sectionsOf(t, p, "id"))
	if indexed == 0 || grouped == 0 || paged == 0 || dicts == 0 || shared == 0 || packed == 0 {
		t.Fatalf("indexed %d, grouped %d, paged %d, dictionaries with an index %d, shared presence %d, packed %d",
			indexed, grouped, paged, dicts, shared, packed)
	}
	good := p.data
	want, failed := readEverything(good)
	if failed {
		t.Fatal("the intact part failed a read")
	}
	r := rand.New(rand.NewSource(13))
	// Under the race detector or -short, where each read takes far longer and no
	// goroutines meet, run 30 flips instead of 600.
	trials := 600
	if testing.Short() || raceDetector {
		trials = 30
	}
	type flipSpec struct {
		at   int
		mask byte
	}
	specs := make([]flipSpec, trials)
	for trial := range trials {
		at := r.Intn(len(good))
		if trial%2 == 0 {
			h := hot[r.Intn(len(hot))]
			at = min(h[0]+r.Intn(h[1]-h[0]), len(good)-1)
		}
		specs[trial] = flipSpec{at: at, mask: byte(1 + r.Intn(255))}
	}
	workers := min(max(runtime.GOMAXPROCS(0), 1), 8, trials)
	var next atomic.Int64
	var wg sync.WaitGroup
	wg.Add(workers)
	for range workers {
		go func() {
			defer wg.Done()
			bad := make([]byte, len(good))
			for {
				idx := int(next.Add(1) - 1)
				if idx >= trials {
					return
				}
				sp := specs[idx]
				copy(bad, good)
				bad[sp.at] ^= sp.mask
				got, _ := readEverything(bad)
				for key, h := range got {
					if want[key] != h {
						t.Errorf("flipping byte %d of %d changed what %s reads", sp.at, len(bad), key)

						return
					}
				}
			}
		}()
	}
	wg.Wait()
}
