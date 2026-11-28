package wordexp

import (
	"fmt"
	"strings"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/colstore/tokenfilter"
)

var workloadWords = strings.Fields("error failed order payment charge cache connection request conversion post send confirmation email service expected deadline exception refused card place to got 200 500")

// TestClasses prints, for each workload word, the share of blocks in which
// it is in class A (a list), B (the filter rules it out) and C (neither),
// and the share of its rows in blocks of class A and C.
func TestClasses(t *testing.T) {
	s := testStore(t)
	hashes := make([]uint64, len(workloadWords))
	for i, w := range workloadWords {
		hashes[i] = tokenfilter.AppendHashes(nil, []byte(w))[0]
	}
	// rows[i][b] is the rows of block b that hold word i.
	rows := make([][]int, len(workloadWords))
	for i := range rows {
		rows[i] = make([]int, len(s.Blocks))
	}
	var tz tokenizer
	var tk Tokens
	for bi, b := range s.Blocks {
		tz.gather(b, &tk, nil)
		for k, h := range tk.Hashes {
			for i, x := range hashes {
				if x == h {
					rows[i][bi] = int(tk.Rows[k])
				}
			}
		}
	}
	for _, T := range []int{2, 4, 16, 64} {
		t.Logf("T %d: word, blocks A/B/C %% of %d, of C blocks without the word, rows in A/C %%", T, len(s.Blocks))
		for i, w := range workloadWords {
			var a, bb, c, cEmpty, rowsA, rowsC, total int
			for bi, b := range s.Blocks {
				n := rows[i][bi]
				total += n
				switch {
				case n >= T:
					a++
					rowsA += n
				case !mayContain(b, hashes[i]):
					bb++
				default:
					c++
					rowsC += n
					if n == 0 {
						cEmpty++
					}
				}
			}
			pct := func(x, of int) string {
				if of == 0 {
					return "  -  "
				}

				return fmt.Sprintf("%5.1f", 100*float64(x)/float64(of))
			}
			t.Logf("  %-12s rows %8d  blocks A %s B %s C %s (C empty %3d)  rows A %s C %s", w, total,
				pct(a, len(s.Blocks)), pct(bb, len(s.Blocks)), pct(c, len(s.Blocks)), cEmpty, pct(rowsA, total), pct(rowsC, total))
		}
	}
}
