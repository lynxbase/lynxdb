package part

import (
	"bytes"
	"fmt"
	"reflect"
	"runtime"
	"sort"
	"strings"
	"testing"
	"unsafe"

	"github.com/lynxbase/lynxdb/pkg/colstore/shred"
)

// memSpan is memory that a value reaches, from addr up to end, at path.
type memSpan struct {
	addr, end uintptr
	path      string
}

// reachedMemory calls visit with the memory of every pointer, slice, string
// and map that v reaches, slices over their whole capacity, once each.
func reachedMemory(v reflect.Value, path string, seen map[uintptr]bool, visit func(memSpan)) {
	switch v.Kind() {
	case reflect.Pointer:
		if v.IsNil() {
			return
		}
		p := v.Pointer()
		visit(memSpan{p, p + max(v.Type().Elem().Size(), 1), path})
		if seen[p] {
			return
		}
		seen[p] = true
		reachedMemory(v.Elem(), path+".*", seen, visit)
	case reflect.Slice:
		if v.Cap() == 0 {
			return
		}
		p, elem := v.Pointer(), v.Type().Elem()
		visit(memSpan{p, p + uintptr(v.Cap())*max(elem.Size(), 1), path})
		if !holdsPointers(elem) || seen[p] {
			return
		}
		seen[p] = true
		whole := v.Slice3(0, v.Cap(), v.Cap())
		for i := range whole.Len() {
			reachedMemory(whole.Index(i), path+"[]", seen, visit)
		}
	case reflect.Array:
		if holdsPointers(v.Type().Elem()) {
			for i := range v.Len() {
				reachedMemory(v.Index(i), path+"[]", seen, visit)
			}
		}
	case reflect.Struct:
		for i := range v.NumField() {
			reachedMemory(v.Field(i), path+"."+v.Type().Field(i).Name, seen, visit)
		}
	case reflect.Map:
		if v.IsNil() {
			return
		}
		for it := v.MapRange(); it.Next(); {
			reachedMemory(it.Key(), path+"{key}", seen, visit)
			reachedMemory(it.Value(), path+"{}", seen, visit)
		}
	case reflect.Interface:
		if !v.IsNil() {
			reachedMemory(v.Elem(), path, seen, visit)
		}
	case reflect.String:
		if s := v.String(); len(s) > 0 {
			p := uintptr(unsafe.Pointer(unsafe.StringData(s)))
			visit(memSpan{p, p + uintptr(len(s)), path})
		}
	}
}

// holdsPointers reports whether a value of t may hold a pointer.
func holdsPointers(t reflect.Type) bool {
	switch t.Kind() {
	case reflect.Pointer, reflect.Slice, reflect.Map, reflect.String, reflect.Interface, reflect.Func, reflect.Chan,
		reflect.UnsafePointer:
		return true
	case reflect.Array:
		return holdsPointers(t.Elem())
	case reflect.Struct:
		for i := range t.NumField() {
			if holdsPointers(t.Field(i).Type) {
				return true
			}
		}
	}

	return false
}

// The buffers of a writer, made ready for the pool, hold no pointer into
// the batches it wrote, so that a pooled writer keeps none of them alive:
// flat, dictionary and sparse columns with indexes of words, strings,
// arrays, constants and numbers.
func TestPooledWriterBuffersHoldNoBatch(t *testing.T) {
	t.Parallel()
	// Start with fresh buffers instead of borrowing from the global writerPool,
	// where a concurrent large-part test can leave buffers near maxWriterBytes.
	w := &Writer{ids: make(map[string]uint32, 64), writerBuffers: new(writerBuffers)}
	w.addStr = w.hashTokens
	w.Reset(new(bytes.Buffer), Options{})
	smallPages(w)
	var spans []memSpan
	seen := map[uintptr]bool{}
	// A block of fewer indexed columns after one of more leaves columns of
	// the first past the length of the writer's.
	var batches []*shred.Batch
	docs := pagedDocs(8192)
	most := 0
	for from := 0; from < len(docs); from += 4096 {
		batch := shred.NewBatch(shred.Options{})
		for i, d := range docs[from : from+4096] {
			if from > 0 {
				d = fmt.Sprintf(`{"text":%q}`, strings.Repeat("alone ", 20+i%7))
			}
			if err := batch.AddJSON([]byte(d), int64(1000+from+i)); err != nil {
				t.Fatal(err)
			}
		}
		if err := w.WriteBatch(batch); err != nil {
			t.Fatal(err)
		}
		most = max(most, len(w.ix.cols))
		batches = append(batches, batch)
		reachedMemory(reflect.ValueOf(batch), "batch", seen, func(s memSpan) { spans = append(spans, s) })
	}
	if most < 2 || len(w.ix.cols) >= most {
		t.Fatalf("indexed columns: at most %d, in the last block %d", most, len(w.ix.cols))
	}
	buffers := w.writerBuffers
	if !writerPool.Reset(buffers) {
		t.Fatal("the pool keeps no such buffers")
	}
	// The batches' memory as ranges apart, each named by its first span.
	sort.Slice(spans, func(i, j int) bool { return spans[i].addr < spans[j].addr })
	var merged []memSpan
	for _, sp := range spans {
		if n := len(merged); n > 0 && sp.addr < merged[n-1].end {
			merged[n-1].end = max(merged[n-1].end, sp.end)

			continue
		}
		merged = append(merged, sp)
	}
	inBatch := func(addr uintptr) (memSpan, bool) {
		k := sort.Search(len(merged), func(i int) bool { return merged[i].addr > addr })
		if k > 0 && addr < merged[k-1].end {
			return merged[k-1], true
		}

		return memSpan{}, false
	}
	found := map[string]bool{}
	reachedMemory(reflect.ValueOf(buffers), "buffers", map[uintptr]bool{}, func(s memSpan) {
		if b, ok := inBatch(s.addr); ok && !found[s.path] {
			found[s.path] = true
			t.Errorf("%s points into the batch at %s", s.path, b.path)
		}
	})
	// The spans hold only uintptrs. Keep both batches live so the allocator
	// cannot reuse their addresses for unrelated writer buffers.
	runtime.KeepAlive(batches)
}

// heldMemory returns the bytes of the distinct memory that v reaches.
func heldMemory(v reflect.Value) int {
	var spans []memSpan
	reachedMemory(v, "", map[uintptr]bool{}, func(s memSpan) { spans = append(spans, s) })
	sort.Slice(spans, func(i, j int) bool { return spans[i].addr < spans[j].addr })
	n, end := 0, uintptr(0)
	for _, s := range spans {
		from := max(s.addr, end)
		if s.end > from {
			n += int(s.end - from)
			end = s.end
		}
	}

	return n
}

// The buffers of the indexes of words count what they hold, so that the
// pool keeps or lets go of a writer by its memory: of a writer that wrote
// dictionary and flat columns with indexes, made ready for the pool, held
// is the memory its buffers reach, each byte once.
func TestIndexBuffersCountWhatTheyHold(t *testing.T) {
	t.Parallel()
	w := NewWriter(new(bytes.Buffer), Options{})
	smallPages(w)
	docs := pagedDocs(2 * 16384)
	for from := 0; from < len(docs); from += 16384 {
		batch := shred.NewBatch(shred.Options{})
		for i, d := range docs[from : from+16384] {
			if err := batch.AddJSON([]byte(d), int64(1000+from+i)); err != nil {
				t.Fatal(err)
			}
		}
		if err := w.WriteBatch(batch); err != nil {
			t.Fatal(err)
		}
	}
	dicts := 0
	for _, c := range w.ix.cols {
		if c.dict {
			dicts++
		}
	}
	if dicts == 0 || dicts == len(w.ix.cols) {
		t.Fatalf("%d of %d indexed columns are dictionaries", dicts, len(w.ix.cols))
	}
	writerPool.Reset(w.writerBuffers)
	held, reached := w.ix.held(), heldMemory(reflect.ValueOf(&w.ix).Elem())
	t.Logf("held %d, reached %d", held, reached)
	if held != reached {
		t.Fatalf("the index buffers count %d bytes and reach %d", held, reached)
	}
}

// A dictionary column can keep a slice of the old entryRows allocation
// after appending the rows of another column grows the backing array.
// Returning the writer to the pool must drop those old references even
// when the column is beyond the current length of ix.cols.
func TestPooledIndexBuffersReleaseOldEntryRows(t *testing.T) {
	t.Parallel()
	b := new(writerBuffers)
	b.ix.entryRows = make([]uint32, 256)
	b.ix.cols = append(b.ix.cols, indexColumn{entryRows: b.ix.entryRows})
	b.ix.entryRows = append(b.ix.entryRows, 0)
	b.ix.cols = b.ix.cols[:0]

	if !writerPool.Reset(b) {
		t.Fatal("the pool keeps no such buffers")
	}
	held, reached := b.ix.held(), heldMemory(reflect.ValueOf(&b.ix).Elem())
	if held != reached {
		t.Fatalf("the index buffers count %d bytes and reach %d", held, reached)
	}
}
