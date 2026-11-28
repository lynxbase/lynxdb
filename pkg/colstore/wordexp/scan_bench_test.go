package wordexp

import (
	"fmt"
	"strings"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/colstore/tokenfilter"
)

// sampleValues returns the values of every eighth block, as the text check
// would see them.
func sampleValues(s *Store) [][]byte {
	var out [][]byte
	for i := 0; i < len(s.Blocks); i += 8 {
		b := s.Blocks[i]
		for v := 0; v < b.Values(); v++ {
			out = append(out, b.Data[b.Offsets[v]:b.Offsets[v+1]])
		}
	}

	return out
}

// BenchmarkScanner times the two scanners of the text check on one
// goroutine over the same values, for OR queries of 1 to 8 words, which
// need every word looked for in every value.
func BenchmarkScanner(b *testing.B) {
	s := testStore(b)
	vals := sampleValues(s)
	size := 0
	for _, v := range vals {
		size += len(v)
	}
	sets := []string{"error", "error failed", "connection request conversion post", or8}
	for _, set := range sets {
		q := AnyOf(set)
		p1, _ := CompileOnePass(q)
		pipe := &Pipe{}
		pp := &PipePlan{p1: p1, hashes: p1.hashes, td: newTeddy(strings.Fields(set))}
		w := &pworker{p: pipe}
		want := -1
		for _, sc := range []struct {
			name string
			kind int
		}{{"hash", ScanHash}, {"teddy", ScanTeddy}, {"starts", ScanStarts}} {
			pp.scan = sc.kind
			b.Run(fmt.Sprintf("%s/words=%d", sc.name, len(strings.Fields(set))), func(b *testing.B) {
				b.SetBytes(int64(size))
				n := 0
				for b.Loop() {
					n = 0
					for _, v := range vals {
						if w.holds(pp, v) {
							n++
						}
					}
				}
				if want < 0 {
					want = n
				} else if n != want {
					b.Fatalf("%s: %d values, want %d", sc.name, n, want)
				}
			})
		}
	}
	// Today's pass, one per word, for reference.
	for _, set := range sets {
		var pats []tokenfilter.Pattern
		for _, w := range strings.Fields(set) {
			pats = append(pats, tokenfilter.Word(w).IgnoreCase())
		}
		b.Run(fmt.Sprintf("today/words=%d", len(pats)), func(b *testing.B) {
			b.SetBytes(int64(size))
			for b.Loop() {
				n := 0
				for _, v := range vals {
					for _, p := range pats {
						if p.Match(v) {
							n++

							break
						}
					}
				}
			}
		})
	}
}

// BenchmarkTokenize times the hashing of every token of every value, which
// LynxDB's writer already does for the token filters.
func BenchmarkTokenize(b *testing.B) {
	s := testStore(b)
	var hashes []uint64
	b.SetBytes(int64(s.Rows))
	for b.Loop() {
		for _, blk := range s.Blocks {
			for v := 0; v < blk.Values(); v++ {
				hashes = tokenfilter.AppendHashes(hashes[:0], blk.Data[blk.Offsets[v]:blk.Offsets[v+1]])
			}
		}
	}
}
