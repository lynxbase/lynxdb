package exec

import (
	"bytes"
	"fmt"
	"runtime"
	"strconv"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/vec"
)

// overFourGiB returns a buffer of more than 4 GiB, of which a test writes
// only the end: the memory of the rest is never touched. It is released when
// the test ends. A test that needs it is skipped where int has 32 bits.
func overFourGiB(t *testing.T) []byte {
	t.Helper()
	if strconv.IntSize < 64 {
		t.Skip("needs an int of 64 bits")
	}
	// 1 << 32, written so that the test compiles where int has 32 bits.
	buf := make([]byte, 1<<(strconv.IntSize/2)+1<<20)
	t.Cleanup(func() {
		buf = nil
		runtime.GC()
	})

	return buf
}

// TestStringsPastFourGiB reads back the rows of string columns whose bytes
// pass 4 GiB: the row that reaches 4 GiB, the rows after it and the rows
// after one longer than 4 GiB, appended one by one and merged from sinks.
func TestStringsPastFourGiB(t *testing.T) {
	t.Parallel()
	buf := overFourGiB(t)
	four := len(buf) - 1<<20
	// first returns a column whose first row is the first n bytes of buf.
	first := func(n int) (*colVec, []Value) {
		c := &colVec{}
		c.data = buf[:n]
		c.appendBytes(vec.KindString, nil)

		return c, []Value{{Kind: vec.KindString, Bytes: buf[:n]}}
	}
	text := func(kind vec.Kind, i, n int) Value {
		return Value{Kind: kind, Bytes: fmt.Appendf(nil, "%0*d", n, i)[:n]}
	}
	check := func(t *testing.T, c *colVec, want []Value) {
		t.Helper()
		res := Result{Columns: []Column{c.column("s")}, Rows: c.len()}
		if res.Rows != len(want) {
			t.Fatalf("got %d rows, want %d", res.Rows, len(want))
		}
		for i, w := range want {
			got := res.Value(i, 0)
			var built []byte
			if w.Kind == vec.KindString || w.Kind == vec.KindVariant {
				built = c.bytes(i)
			}
			switch {
			case got.Kind != w.Kind || got.Int != w.Int:
				t.Errorf("row %d: got %+v, want %+v", i, got, w)
			case len(w.Bytes) > 1<<20:
				// A row of buf, whose bytes the test does not read.
				if len(got.Bytes) != len(w.Bytes) || &got.Bytes[0] != &w.Bytes[0] || len(built) != len(w.Bytes) {
					t.Errorf("row %d: got %d bytes, want the %d bytes of the buffer", i, len(got.Bytes), len(w.Bytes))
				}
			case !bytes.Equal(got.Bytes, w.Bytes) || !bytes.Equal(built, w.Bytes):
				t.Errorf("row %d: got %q and %q, want %q", i, got.Bytes, built, w.Bytes)
			}
		}
	}

	t.Run("appended", func(t *testing.T) {
		c, want := first(four - 40)
		for _, v := range []Value{
			text(vec.KindString, 1, 16),
			{},
			text(vec.KindString, 3, 16),
			text(vec.KindVariant, 4, 8), // ends at 4 GiB
			{Kind: vec.KindInt, Int: 5},
			{Kind: vec.KindNull},
			text(vec.KindString, 7, 16),
			{Kind: vec.KindString, Bytes: []byte{}},
			text(vec.KindString, 9, 16),
		} {
			c.appendValue(v)
			want = append(want, v)
		}
		check(t, c, want)
	})
	t.Run("after a row of more than 4 GiB", func(t *testing.T) {
		c, want := first(four + 16)
		for i := 1; i <= 2; i++ {
			v := text(vec.KindString, i, 16)
			c.appendValue(v)
			want = append(want, v)
		}
		check(t, c, want)
	})
	t.Run("appended after a truncation", func(t *testing.T) {
		c, want := first(four - 40)
		for i := 1; i <= 3; i++ {
			c.appendValue(text(vec.KindString, i, 16))
		}
		// The row that passed 4 GiB goes, and the rows after it pass again.
		c.truncate(2)
		want = append(want, text(vec.KindString, 1, 16))
		for i := 4; i <= 5; i++ {
			v := text(vec.KindString, i, 16)
			c.appendValue(v)
			want = append(want, v)
		}
		check(t, c, want)
	})
	t.Run("merged", func(t *testing.T) {
		c, want := first(four - 40)
		// The rows of the first sink end 24 and 8 bytes before 4 GiB and 8
		// bytes after it; those of the second end past it.
		for s := range 2 {
			var src colVec
			for i := range 3 {
				v := text(vec.KindString, 10*s+i, 16)
				src.appendValue(v)
				want = append(want, v)
			}
			c.appendAll(&src)
		}
		check(t, c, want)
	})
}
