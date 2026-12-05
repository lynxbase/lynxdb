package exec

import (
	"bytes"
	"encoding/binary"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/vec"
)

// TestResultValueBeyondFourGiB reads back the rows of a string column whose
// bytes pass 2^32: the offsets of the rows past the boundary must not wrap.
func TestResultValueBeyondFourGiB(t *testing.T) {
	if testing.Short() {
		t.Skip("builds a column of more than 4 GiB")
	}

	const rows = 1<<27 + 2 // 32-byte strings: 4 GiB + 64 bytes in all
	valueOf := func(i int) []byte {
		v := make([]byte, 32)
		binary.BigEndian.PutUint64(v, uint64(i))

		return v
	}

	var c colVec
	c.reserve(rows, rows*32)
	for i := 0; i < rows; i++ {
		c.appendBytes(vec.KindString, valueOf(i))
	}
	res := Result{Columns: []Column{c.column("TraceId")}, Rows: rows}

	for _, row := range []int{0, 1, 1<<27 - 1, 1 << 27, 1<<27 + 1} {
		got := res.Value(row, 0).Bytes
		if want := valueOf(row); !bytes.Equal(got, want) {
			t.Fatalf("row %d: got %x, want %x", row, got, want)
		}
	}
}
