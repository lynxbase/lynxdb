package part

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"hash/crc32"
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

// indexedWordsPart returns a part whose text column has an index of words
// in every block, with words of every length up to 255 bytes and none
// sharing a prefix, as in words of random letters.
func indexedWordsPart(t *testing.T) *Part {
	t.Helper()
	r := rand.New(rand.NewSource(7))
	vocab := make([]string, 200)
	for i := range vocab {
		n := 1 + r.Intn(20)
		if i%10 == 0 {
			n = 200 + r.Intn(56)
		}
		var b strings.Builder
		for range n {
			b.WriteByte("abcdefghijklmnopqrstuvwxyz0123456789"[r.Intn(36)])
		}
		vocab[i] = b.String()
	}
	vocab = append(vocab, directoryWords...)
	docs := make([]string, 8192)
	for i := range docs {
		var b strings.Builder
		for range 8 + r.Intn(10) {
			b.WriteString(vocab[min(int(r.ExpFloat64()*30), len(vocab)-1)])
			b.WriteByte(' ')
		}
		for range 10 {
			fmt.Fprintf(&b, "%x ", r.Uint64())
		}
		docs[i] = fmt.Sprintf(`{"text":%q}`, b.String())
	}

	return buildTuned(t, docs, 4096, Options{}, smallPages)
}

// textDirectories returns, for each block of p with an index on the text
// column, the bytes of the part from the start of its index to its end.
func textDirectories(t *testing.T, p *Part) (spans [][2]int) {
	t.Helper()
	var b Block
	id := slices.Index(p.Paths(), "text")
	for i := range p.NumBlocks() {
		if err := p.OpenBlock(i, &b); err != nil {
			t.Fatal(err)
		}
		ref, ok := b.Column(uint32(id), vec.KindString)
		if !ok || ref.index == 0 {
			continue
		}
		dirS, dirE := testWordIndexDirSpan(p, &b, ref)
		spans = append(spans, [2]int{dirS, dirE})
	}

	return spans
}

// probeIndex calls every reader of the index of text in every block of the
// part in data, finds each of probes, and returns where it found them.
func probeIndex(data []byte, probes [][]byte) (found map[string]int, err error) {
	defer func() {
		if e := recover(); e != nil {
			err = fmt.Errorf("panic: %v", e)
		}
	}()
	found = map[string]int{}
	p, err := Open(data)
	if err != nil {
		return found, nil
	}
	id := slices.Index(p.Paths(), "text")
	var b Block
	for i := range p.NumBlocks() {
		if err := p.OpenBlock(i, &b); err != nil {
			continue
		}
		ref, ok := b.Column(uint32(id), vec.KindString)
		if !ok {
			continue
		}
		x, err := b.Words(ref)
		if err != nil || x == nil {
			continue
		}
		for w := range x.Words() {
			word := x.AppendWord(w, nil)
			if len(word) > 255*wordBucket {
				return found, fmt.Errorf("word %d of %d bytes", w, len(word))
			}
			_ = x.Rows(w)
			if _, err := x.AppendList(w, nil); err != nil {
				break
			}
		}
		for _, word := range probes {
			if at, ok := x.Find(word); ok {
				if at < 0 || at >= x.Words() {
					return found, fmt.Errorf("found %q at %d of %d", word, at, x.Words())
				}
				found[fmt.Sprintf("%d/%s", i, word)] = at
			}
		}
	}

	return found, nil
}

// A directory whose bytes are changed and whose checksum is made again, as
// one written to fool the reader would be, neither panics nor reads past
// itself: Find, AppendWord, Rows and AppendList give an error or an answer.
func TestCraftedDirectoriesDoNotPanic(t *testing.T) {
	t.Parallel()
	p := indexedWordsPart(t)
	good := p.data
	dirs := textDirectories(t, p)
	if len(dirs) == 0 {
		t.Fatal("no index")
	}
	var probes [][]byte
	var bb Block
	id := slices.Index(p.Paths(), "text")
	for i := range p.NumBlocks() {
		if err := p.OpenBlock(i, &bb); err != nil {
			t.Fatal(err)
		}
		ref, _ := bb.Column(uint32(id), vec.KindString)
		x, err := bb.Words(ref)
		if err != nil || x == nil {
			continue
		}
		for w := range x.Words() {
			word := x.AppendWord(w, nil)
			probes = append(probes, word, append(slices.Clone(word), 'a'), word[:len(word)-1])
		}
	}
	probes = append(probes, nil, []byte{}, []byte{0}, []byte{0xff}, bytes.Repeat([]byte{0xff}, 300), bytes.Repeat([]byte{'z'}, 255))
	want, err := probeIndex(good, probes)
	if err != nil {
		t.Fatal(err)
	}
	var fewer, other atomic.Int64
	trials := 3000
	if testing.Short() || raceDetector {
		trials = 300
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
				trial := int(next.Add(1) - 1)
				if trial >= trials {
					return
				}
				r := rand.New(rand.NewSource(17 + int64(trial)))
				copy(bad, good)
				d := dirs[r.Intn(len(dirs))]
				dirBuf := bad[d[0]:d[1]]
				tr := dirBuf[len(dirBuf)-indexTrailer:]
				wordBytes := int(binary.LittleEndian.Uint32(tr[8:]))
				words := int(binary.LittleEndian.Uint32(tr[0:]))
				flags := binary.LittleEndian.Uint32(tr[16:]) &^ indexGroupsMask
				wordSecBytes := 0
				if flags&flagIndexSections != 0 {
					wordSecBytes = (words + 1) / 2
				}
				bucketsOff := wordBytes + 4*words + wordSecBytes
				bucketsEnd := bucketsOff + 4*((words+wordBucket-1)/wordBucket)
				// The words, the entries, the bucket starts.
				region := [][2]int{{0, wordBytes}, {wordBytes, wordBytes + 4*words},
					{bucketsOff, bucketsEnd}}[r.Intn(3)]
				if region[1] <= region[0] {
					continue
				}
				for range 1 + r.Intn(4) {
					at := region[0] + r.Intn(region[1]-region[0])
					switch r.Intn(3) {
					case 0:
						dirBuf[at] ^= byte(1 + r.Intn(255))
					case 1:
						dirBuf[at] = byte(r.Intn(4)) * 0x55
					default:
						dirBuf[at] = 0xff
					}
				}
				binary.LittleEndian.PutUint32(tr[24:], crc32.Checksum(dirBuf[:len(dirBuf)-4], castagnoli))
				got, err := probeIndex(bad, probes)
				if err != nil {
					t.Errorf("trial %d: %v", trial, err)

					return
				}
				if len(got) < len(want) {
					fewer.Add(1)
				}
				for k, at := range got {
					if wat, ok := want[k]; !ok || wat != at {
						other.Add(1)

						break
					}
				}
			}
		}()
	}
	wg.Wait()
	t.Logf("%d of %d crafted directories find fewer words, %d find a word elsewhere", fewer.Load(), trials, other.Load())
}

// A directory crafted case by case: a shared prefix longer than the word
// before it, a word running past its bucket, bucket starts out of order or
// at the end, words out of order.
func TestCraftedDirectoryCases(t *testing.T) {
	t.Parallel()
	p := indexedWordsPart(t)
	good := p.data
	d := textDirectories(t, p)[0]
	probes := [][]byte{[]byte("error"), []byte("w001"), []byte("abcdefgh"), bytes.Repeat([]byte("w"), 255)}
	edit := func(name string, f func(words, buckets []byte)) {
		t.Run(name, func(t *testing.T) {
			bad := slices.Clone(good)
			dirBuf := bad[d[0]:d[1]]
			tr := dirBuf[len(dirBuf)-indexTrailer:]
			wordBytes := int(binary.LittleEndian.Uint32(tr[8:]))
			n := int(binary.LittleEndian.Uint32(tr[0:]))
			flags := binary.LittleEndian.Uint32(tr[16:]) &^ indexGroupsMask
			wordSecBytes := 0
			if flags&flagIndexSections != 0 {
				wordSecBytes = (n + 1) / 2
			}
			bucketsOff := wordBytes + 4*n + wordSecBytes
			bucketsEnd := bucketsOff + 4*((n+wordBucket-1)/wordBucket)
			f(dirBuf[:wordBytes], dirBuf[bucketsOff:bucketsEnd])
			binary.LittleEndian.PutUint32(tr[24:], crc32.Checksum(dirBuf[:len(dirBuf)-4], castagnoli))
			if _, err := probeIndex(bad, probes); err != nil {
				t.Fatal(err)
			}
		})
	}
	// The second word of the first bucket: its shared count, then its own.
	second := func(words []byte) int { return 1 + int(words[0]) }
	edit("shared past the word before", func(words, _ []byte) { words[second(words)] = 0xff })
	edit("more past the bucket", func(words, _ []byte) { words[second(words)+1] = 0xff })
	edit("first word past the bucket", func(words, _ []byte) { words[0] = 0xff })
	edit("first word empty", func(words, _ []byte) { words[0] = 0 })
	edit("bucket at the last byte", func(words, buckets []byte) {
		if len(buckets) >= 8 {
			binary.LittleEndian.PutUint32(buckets[len(buckets)-4:], uint32(len(words)-1))
		}
	})
	edit("buckets out of order", func(_, buckets []byte) {
		if len(buckets) >= 12 {
			a, b := binary.LittleEndian.Uint32(buckets[4:]), binary.LittleEndian.Uint32(buckets[8:])
			binary.LittleEndian.PutUint32(buckets[4:], b)
			binary.LittleEndian.PutUint32(buckets[8:], a)
		}
	})
	edit("words out of order", func(words, _ []byte) {
		if n := int(words[0]); n > 0 {
			words[1] = 0xff
		}
	})
}

// Words whose folded bytes are as long as the longest listed, one byte
// more, and ones whose raw bytes are longer or shorter than their folded
// bytes around that bound, get a list exactly when their folded bytes are
// at most 255.
func TestWordsListedUpToTheirBound(t *testing.T) {
	t.Parallel()
	words := []string{
		strings.Repeat("a", 255), strings.Repeat("b", 256), strings.Repeat("c", 254),
		// K, three bytes, folds to k in a token with a letter outside ASCII:
		// 100 of them and an é are 302 bytes raw, 102 folded.
		strings.Repeat("K", 100) + "é",
		// Ⱥ, two bytes, folds to three: 85 are 170 raw, 255 folded; 86 are
		// 172 raw, 258 folded.
		strings.Repeat("Ⱥ", 85), strings.Repeat("Ⱥ", 86),
		// ẞ, three bytes, folds to ß, two: 100 are 300 raw, 200 folded.
		strings.Repeat("ẞ", 100),
		// İ in a token of ASCII stays two bytes: 127 and an x are 255.
		strings.Repeat("İ", 127) + "x", strings.Repeat("İ", 128),
	}
	r := rand.New(rand.NewSource(3))
	docs := make([]string, 8192)
	for i := range docs {
		var b strings.Builder
		for k, w := range words {
			if r.Intn(3) != 0 || k == i%len(words) {
				b.WriteString(w)
				b.WriteByte(' ')
			}
		}
		for range 12 {
			fmt.Fprintf(&b, "%x ", r.Uint64())
		}
		docs[i] = fmt.Sprintf(`{"text":%q}`, b.String())
	}
	p := buildTuned(t, docs, 4096, Options{}, smallPages)
	checkIndexes(t, p)
	var b Block
	listed := map[string]bool{}
	for i := range p.NumBlocks() {
		if err := p.OpenBlock(i, &b); err != nil {
			t.Fatal(err)
		}
		x := textWords(t, p, &b)
		for _, w := range words {
			folded := tokenfilter.AppendFolded(nil, []byte(w))
			_, ok := x.Find(folded)
			listed[w] = listed[w] || ok
			if ok && len(folded) > maxWordBytes {
				t.Errorf("block %d lists %d folded bytes", i, len(folded))
			}
		}
	}
	for _, w := range words {
		folded := tokenfilter.AppendFolded(nil, []byte(w))
		if len(folded) <= maxWordBytes && !listed[w] {
			t.Errorf("a word of %d raw bytes, %d folded, is listed in no block", len(w), len(folded))
		}
	}
}
