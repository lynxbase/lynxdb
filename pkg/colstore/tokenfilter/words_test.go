package tokenfilter

import (
	"math/rand"
	"os"
	"testing"
)

// A Words matcher finds a word exactly where Word(w).IgnoreCase() does.
func TestWordsAgreeWithWord(t *testing.T) {
	t.Parallel()
	r := rand.New(rand.NewSource(5))
	pieces := []string{"error", "Error", "ERR", "err", "or", "a", "b1", "200", "2000", "x", "é", "K", "İ",
		"東", " ", "  ", "-", "_", ".", "=", "\xff", "\x00", "eRRor", "errors", "aé", "1"}
	words := []string{"error", "err", "or", "a", "b1", "200", "x", "errors", "1", "e"}
	ws := NewWords(words)
	pats := make([]Pattern, len(words))
	for j, w := range words {
		pats[j] = Word(w).IgnoreCase()
		if got, ok := pats[j].ASCIIWord(); !ok || got != w {
			t.Fatalf("ASCIIWord of %q: %q %v", w, got, ok)
		}
	}
	for range 200000 {
		var v []byte
		for k := r.Intn(12); k > 0; k-- {
			v = append(v, pieces[r.Intn(len(pieces))]...)
		}
		got := ws.Holds(v, ^uint64(0), 0)
		for j := range words {
			if want := pats[j].Match(v); want != (got>>j&1 == 1) {
				t.Fatalf("%q in %q: Words says %v, Word says %v", words[j], v, !want, want)
			}
		}
		// Spot-check live and stop masks.
		live := uint64(0b1010101010)
		gotLive := ws.Holds(v, live, 0)
		if gotLive != got&live {
			t.Fatalf("live mask %b on %q: got %b, want %b", live, v, gotLive, got&live)
		}
		if stop := uint64(0b0010010010); (ws.Holds(v, live, stop)&stop != 0) != (got&live&stop != 0) {
			t.Fatalf("stop mask %b on %q disagreed", stop, v)
		}
	}
	// Also test Holds on a Words matcher without 1-byte words (uses holdsDirect, ws.t == nil).
	longWords := []string{"error", "err", "or", "b1", "200", "errors"}
	longWS := NewWords(longWords)
	if longWS.t != nil {
		t.Fatal("expected compact Words without 6 KiB token-start table")
	}
	longPats := make([]Pattern, len(longWords))
	for j, w := range longWords {
		longPats[j] = Word(w).IgnoreCase()
	}
	for range 50000 {
		var v []byte
		for k := r.Intn(12); k > 0; k-- {
			v = append(v, pieces[r.Intn(len(pieces))]...)
		}
		got := longWS.Holds(v, ^uint64(0), 0)
		for j := range longWords {
			if want := longPats[j].Match(v); want != (got>>j&1 == 1) {
				t.Fatalf("holdsDirect %q in %q: got %v, want %v", longWords[j], v, !want, want)
			}
		}
		live := uint64(0b101010)
		if gotLive := longWS.Holds(v, live, 0); gotLive != got&live {
			t.Fatalf("holdsDirect live %b on %q: got %b, want %b", live, v, gotLive, got&live)
		}
		if stop := uint64(0b001010); (longWS.Holds(v, live, stop)&stop != 0) != (got&live&stop != 0) {
			t.Fatalf("holdsDirect stop %b on %q disagreed", stop, v)
		}
	}
	for _, p := range []Pattern{Word("Error"), Word("two words").IgnoreCase(), Prefix("err").IgnoreCase(), Word("café").IgnoreCase()} {
		if w, ok := p.ASCIIWord(); ok {
			t.Errorf("%q is no ASCII word", w)
		}
	}
}

func TestWordsListHolders(t *testing.T) {
	t.Parallel()
	ws := NewWords([]string{"error", "timeout"})
	values := []string{"an error", "ok", "TIMEOUT!", "errors", "", "x error timeout"}
	var data []byte
	offsets := []uint32{0}
	for _, v := range values {
		data = append(data, v...)
		offsets = append(offsets, uint32(len(data)))
	}
	if got := ws.AppendHolders(nil, offsets, data); len(got) != 3 || got[0] != 0 || got[1] != 2 || got[2] != 5 {
		t.Fatalf("holders %v, want [0 2 5]", got)
	}
}

func TestWordsBatchMasksAndSkipAgreeWithWord(t *testing.T) {
	t.Parallel()
	r := rand.New(rand.NewSource(13))
	pieces := []string{"error", "Error", "ERR", "err", "or", "a", "b1", "200", "2000", "x", "é", "K", "İ",
		"東", " ", "  ", "-", "_", ".", "=", "\xff", "\x00", "eRRor", "errors", "aé", "1",
		"payment", "PAYMENT", "exception", "refused", "send", "confirmation", "email", "expected", "deadline", "middle"}

	wordSets := [][]string{
		{"payment", "exception", "refused", "send", "confirmation", "email", "expected", "deadline"},
		{"error", "err", "or", "b1", "200", "errors"},
		{"error", "err", "or", "a", "b1", "200", "x", "errors", "1", "e"},
		{"w00", "w01", "w02", "w03", "w04", "w05", "w06", "w07", "w08", "w09",
			"w10", "w11", "w12", "w13", "w14", "w15", "w16", "w17", "payment", "deadline"},
	}
	const numEntries = 4096
	var data []byte
	offsets := make([]uint32, 0, numEntries+1)
	offsets = append(offsets, 0)
	for range numEntries {
		// Include empty entries and entries of every length across 32/64-byte boundaries.
		for k := r.Intn(10); k > 0; k-- {
			data = append(data, pieces[r.Intn(len(pieces))]...)
		}
		offsets = append(offsets, uint32(len(data)))
	}

	for si, words := range wordSets {
		ws := NewWords(words)
		pats := make([]Pattern, len(words))
		for j, w := range words {
			pats[j] = Word(w).IgnoreCase()
		}
		allMask := (uint64(1) << len(words)) - 1
		lives := []uint64{allMask, 0, 1, allMask & 0x5555555555555555, allMask & 0xAAAAAAAAAAAAAAAA}
		if len(words) >= 8 {
			lives = append(lives, 0b10010110, 0b00000111)
		}
		for _, live := range lives {
			for _, skipPct := range []int{0, 10, 50, 100} {
				var skip []uint64
				if skipPct > 0 {
					skip = make([]uint64, (numEntries+63)/64)
					for i := 0; i < numEntries; i++ {
						if skipPct == 100 || r.Intn(100) < skipPct {
							skip[i>>6] |= 1 << (uint(i) & 63)
						}
					}
				}
				var want []uint32
				for i := 0; i < numEntries; i++ {
					if skip != nil && skipBit(skip, i) {
						continue
					}
					v := data[offsets[i]:offsets[i+1]]
					hit := false
					for j := range words {
						if live&(1<<j) != 0 && pats[j].Match(v) {
							hit = true
							break
						}
					}
					if hit {
						want = append(want, uint32(i))
					}
				}
				got := ws.AppendHoldersMask(nil, offsets, data, live, skip)
				if len(got) != len(want) {
					t.Fatalf("set %d live %b skip %d%%: got %d matches, want %d", si, live, skipPct, len(got), len(want))
				}
				for k := range want {
					if got[k] != want[k] {
						t.Fatalf("set %d live %b skip %d%%: mismatch at %d: got %d, want %d", si, live, skipPct, k, got[k], want[k])
					}
				}

				// Verify OrHoldersMask matches skip | want.
				bitsOut := make([]uint64, (numEntries+63)/64)
				copy(bitsOut, skip)
				ws.OrHoldersMask(bitsOut, offsets, data, live)
				wantBits := make([]uint64, (numEntries+63)/64)
				copy(wantBits, skip)
				for _, idx := range want {
					wantBits[idx>>6] |= 1 << (idx & 63)
				}
				for w := range wantBits {
					if bitsOut[w] != wantBits[w] {
						t.Fatalf("set %d live %b skip %d%%: OrHoldersMask word %d got %x, want %x", si, live, skipPct, w, bitsOut[w], wantBits[w])
					}
				}
			}
		}
	}
}

// TestWordsTeddyTablesBitExact verifies the 2-byte and 3-byte Slim Teddy
// nibble tables and chunk-shift math against Word(w).IgnoreCase() on every
// platform, including non-amd64 hosts.
func TestWordsTeddyTablesBitExact(t *testing.T) {
	t.Parallel()
	r := rand.New(rand.NewSource(29))
	words := []string{"payment", "exception", "refused", "send", "confirmation", "email", "expected", "deadline", "retry", "timeout", "ok", "id"}
	ws := NewWords(words)
	pats := make([]Pattern, len(words))
	for j, w := range words {
		pats[j] = Word(w).IgnoreCase()
	}
	vocab := []string{"payment", "Payment", "EXCEPTION", "refused", "send", "confirmation", "email",
		"expected", "deadline", "retry", "timeout", "ok", "OK", "id", "middle", "service",
		"connection", "é", "K", " ", "-", "a1b2"}
	var data []byte
	offsets := []uint32{0}
	for range 1000 {
		for k := r.Intn(8); k > 0; k-- {
			data = append(data, vocab[r.Intn(len(vocab))]...)
		}
		offsets = append(offsets, uint32(len(data)))
	}

	simTeddy := func(width int, fpLen int, live uint64) []uint32 {
		var activeBuckets uint8
		for b := 0; b < 8; b++ {
			if ws.bucketWords[b]&live != 0 {
				activeBuckets |= 1 << b
			}
		}
		var loT, hiT [][16]uint8
		var fpOff []int
		if fpLen == 3 {
			loT, hiT, fpOff = ws.teddy3Lo[:], ws.teddy3Hi[:], ws.fp3Off
		} else {
			loT, hiT, fpOff = ws.teddy2Lo[:], ws.teddy2Hi[:], ws.fp2Off
		}
		var dst []uint32
		n := len(offsets) - 1
		end := int(offsets[n])
		entry, pos := 0, 0
		for pos+fpLen-1 < end && entry < n {
			buf := data[pos:end]
			rel := -1
			var bm uint8
			prev0 := make([]uint8, width)
			prev1 := make([]uint8, width)
			i := 0
			for ; i+width <= len(buf); i += width {
				r0 := make([]uint8, width)
				r1 := make([]uint8, width)
				r2 := make([]uint8, width)
				for lane := 0; lane < width; lane++ {
					c := buf[i+lane]
					r0[lane] = loT[0][c&0x0F] & hiT[0][c>>4] & activeBuckets
					r1[lane] = loT[1][c&0x0F] & hiT[1][c>>4]
					if fpLen == 3 {
						r2[lane] = loT[2][c&0x0F] & hiT[2][c>>4]
					}
				}
				for lane := 0; lane < width; lane++ {
					var cand uint8
					if fpLen == 3 {
						var s0, s1 uint8
						if lane < 2 {
							s0 = prev0[width-2+lane]
						} else {
							s0 = r0[lane-2]
						}
						if lane < 1 {
							s1 = prev1[width-1]
						} else {
							s1 = r1[lane-1]
						}
						cand = s0 & s1 & r2[lane]
					} else {
						var s0 uint8
						if lane < 1 {
							s0 = prev0[width-1]
						} else {
							s0 = r0[lane-1]
						}
						cand = s0 & r1[lane]
					}
					if cand != 0 {
						rel, bm = i+lane-(fpLen-1), cand
						break
					}
				}
				if rel >= 0 {
					break
				}
				prev0, prev1 = r0, r1
			}
			if rel < 0 {
				scanned := 0
				if i >= fpLen-1 {
					scanned = i - (fpLen - 1)
				}
				pos += scanned
				for j := 0; j+fpLen-1 < end-pos; j++ {
					m := activeBuckets
					for k := 0; k < fpLen; k++ {
						c := data[pos+j+k]
						m &= loT[k][c&0x0F] & hiT[k][c>>4]
					}
					if m != 0 {
						rel, bm = j, m
						break
					}
				}
				if rel < 0 {
					break
				}
			}
			at := pos + rel
			entry = advanceEntry(offsets, entry, n, at)
			lo, hi := int(offsets[entry]), int(offsets[entry+1])
			matched := false
			for b := 0; b < 8; b++ {
				if bm&(1<<b) != 0 {
					if cand := ws.bucketWords[b] & live; cand != 0 && ws.verifyAnyAt(data, lo, hi, at, cand, fpOff) {
						matched = true
						break
					}
				}
			}
			if matched {
				dst = append(dst, uint32(entry))
				entry++
				if entry >= n {
					break
				}
				pos = int(offsets[entry])
				continue
			}
			pos = at + 1
		}
		return dst
	}

	// 3-byte Teddy on the first 10 words (all len >= 3), 2-byte Teddy on all 12 words (includes "ok", "id").
	live3 := (uint64(1) << 10) - 1
	live2 := (uint64(1) << 12) - 1
	for _, tc := range []struct {
		name  string
		width int
		fpLen int
		live  uint64
	}{
		{"neon-3B", 16, 3, live3},
		{"avx2-3B", 32, 3, live3},
		{"avx512-3B", 64, 3, live3},
		{"neon-2B", 16, 2, live2},
		{"avx2-2B", 32, 2, live2},
		{"avx512-2B", 64, 2, live2},
		{"neon-3B-subset", 16, 3, 0b1010101010},
		{"avx2-3B-subset", 32, 3, 0b1010101010},
		{"neon-2B-subset", 16, 2, 0b110000101010},
		{"avx512-2B-subset", 64, 2, 0b110000101010},
	} {
		t.Run(tc.name, func(t *testing.T) {
			want := ws.AppendHoldersMask(nil, offsets, data, tc.live, nil)
			got := simTeddy(tc.width, tc.fpLen, tc.live)
			if len(got) != len(want) {
				t.Fatalf("got %d matches, want %d", len(got), len(want))
			}
			for i := range want {
				if got[i] != want[i] {
					t.Fatalf("match %d: got %d, want %d", i, got[i], want[i])
				}
			}
		})
	}
}

// TestWordsParityExhaustive exercises 1..64 words, 2-byte and 3+ byte needles,
// non-aligned data slice offsets, input sizes up to 128 KiB, and skip bitmaps,
// asserting bit-exact parity with Word(w).IgnoreCase().Match across every SIMD width.
func TestWordsParityExhaustive(t *testing.T) {
	t.Parallel()
	r := rand.New(rand.NewSource(71))

	makeWords := func(n int, include2Byte bool) []string {
		out := make([]string, n)
		for i := 0; i < n; i++ {
			if include2Byte && i == n-1 {
				out[i] = "ok"
				continue
			}
			if include2Byte && i == n/2 {
				out[i] = "id"
				continue
			}
			out[i] = string([]byte{
				byte('a' + (i*7)%26),
				byte('a' + (i*11+3)%26),
				byte('a' + (i*13+5)%26),
				byte('0' + i%10),
			})
		}
		return out
	}

	// Test sizes from 1B through >128 KiB with unaligned backing slices.
	for _, tc := range []struct {
		name     string
		numWords int
		twoByte  bool
		entries  int
		entryLen int
		alignOff int
	}{
		{"1B-unaligned", 8, false, 1, 1, 1},
		{"15B-unaligned", 8, true, 3, 5, 3},
		{"31B-unaligned", 16, false, 4, 8, 7},
		{"64B-boundary", 32, false, 4, 16, 15},
		{"129B-boundary", 64, true, 5, 26, 31},
		{"128KiB-64words-3B", 64, false, 2048, 64, 13},
		{"128KiB-64words-2B", 64, true, 2048, 64, 29},
	} {
		t.Run(tc.name, func(t *testing.T) {
			words := makeWords(tc.numWords, tc.twoByte)
			ws := NewWords(words)
			pats := make([]Pattern, len(words))
			for j, w := range words {
				pats[j] = Word(w).IgnoreCase()
			}

			raw := make([]byte, tc.alignOff)
			offsets := make([]uint32, 0, tc.entries+1)
			offsets = append(offsets, 0)
			for e := 0; e < tc.entries; e++ {
				start := len(raw) - tc.alignOff
				for len(raw)-tc.alignOff-start < tc.entryLen {
					switch r.Intn(8) {
					case 0:
						w := words[r.Intn(len(words))]
						for k := 0; k < len(w); k++ {
							c := w[k]
							if r.Intn(2) == 0 && c >= 'a' && c <= 'z' {
								c -= 0x20
							}
							raw = append(raw, c)
						}
					case 1:
						raw = append(raw, ' ', '-', '/', '.', '\n')
					default:
						raw = append(raw, byte('a'+r.Intn(26)))
					}
				}
				raw = raw[:tc.alignOff+start+tc.entryLen]
				offsets = append(offsets, uint32(len(raw)-tc.alignOff))
			}
			data := raw[tc.alignOff:]

			allLive := ^uint64(0)
			if tc.numWords < 64 {
				allLive = (uint64(1) << tc.numWords) - 1
			}
			lives := []uint64{allLive, allLive & 0x5555555555555555}
			for _, live := range lives {
				skip := make([]uint64, (tc.entries+63)/64)
				for i := 0; i < tc.entries; i++ {
					if r.Intn(5) == 0 {
						skip[i>>6] |= 1 << (uint(i) & 63)
					}
				}
				var want []uint32
				for i := 0; i < tc.entries; i++ {
					if skipBit(skip, i) {
						continue
					}
					v := data[offsets[i]:offsets[i+1]]
					for j := range words {
						if live&(1<<j) != 0 && pats[j].Match(v) {
							want = append(want, uint32(i))
							break
						}
					}
				}
				got := ws.AppendHoldersMask(nil, offsets, data, live, skip)
				if len(got) != len(want) {
					t.Fatalf("live=%x got %d matches, want %d", live, len(got), len(want))
				}
				for i := range want {
					if got[i] != want[i] {
						t.Fatalf("live=%x match %d: got %d, want %d", live, i, got[i], want[i])
					}
				}
				outBits := make([]uint64, len(skip))
				copy(outBits, skip)
				ws.OrHoldersMask(outBits, offsets, data, live)
				wantBits := make([]uint64, len(skip))
				copy(wantBits, skip)
				for _, idx := range want {
					wantBits[idx>>6] |= 1 << (idx & 63)
				}
				for i := range wantBits {
					if outBits[i] != wantBits[i] {
						t.Fatalf("live=%x OrHoldersMask[%d]=%x want %x", live, i, outBits[i], wantBits[i])
					}
				}
			}
		})
	}
}

func FuzzWordsParity(f *testing.F) {
	f.Add([]byte("failed to send payment confirmation email ok id"), uint8(0), uint64(0xFFF))
	f.Add([]byte("0123456789abcdef DEADLINE EXCEPTION ok"), uint8(7), uint64(0x3F))
	f.Add(make([]byte, 193), uint8(15), uint64(0xFF))
	f.Fuzz(func(t *testing.T, raw []byte, offsetByte uint8, liveMask uint64) {
		words := []string{"payment", "exception", "refused", "deadline", "confirmation", "email", "timeout", "retry", "ok", "id", "w10", "w11"}
		ws := NewWords(words)
		pats := make([]Pattern, len(words))
		for j, w := range words {
			pats[j] = Word(w).IgnoreCase()
		}
		off := int(offsetByte) & 31
		if off > len(raw) {
			off = 0
		}
		data := raw[off:]
		if len(data) == 0 {
			return
		}
		// Split data into irregular entries across vector boundaries.
		offsets := []uint32{0}
		for pos := 0; pos < len(data); {
			step := int(data[pos]&31) + 1
			if pos+step > len(data) {
				step = len(data) - pos
			}
			pos += step
			offsets = append(offsets, uint32(pos))
		}
		n := len(offsets) - 1
		live := liveMask & ((uint64(1) << len(words)) - 1)
		var want []uint32
		for i := 0; i < n; i++ {
			v := data[offsets[i]:offsets[i+1]]
			for j := range words {
				if live&(1<<j) != 0 && pats[j].Match(v) {
					want = append(want, uint32(i))
					break
				}
			}
		}
		got := ws.AppendHoldersMask(nil, offsets, data, live, nil)
		if len(got) != len(want) {
			t.Fatalf("got %d matches, want %d", len(got), len(want))
		}
		for i := range want {
			if got[i] != want[i] {
				t.Fatalf("match %d: got %d, want %d", i, got[i], want[i])
			}
		}
	})
}

// benchValues returns log-like values: words of a vocabulary, ids and
// numbers, about 80 bytes each.
func benchValues(n int) ([]uint32, []byte) {
	r := rand.New(rand.NewSource(9))
	vocab := []string{"failed", "to", "send", "order", "confirmation", "email", "service", "expected", "200", "got",
		"500", "request", "connection", "refused", "payment", "charge", "card", "cache", "user", "id", "timeout"}
	var data []byte
	offsets := []uint32{0}
	for range n {
		for k := 0; k < 10; k++ {
			if k > 0 {
				data = append(data, ' ')
			}
			if r.Intn(5) == 0 {
				data = append(data, []byte("a1b2c3d4")...)
			} else {
				data = append(data, vocab[r.Intn(len(vocab))]...)
			}
		}
		offsets = append(offsets, uint32(len(data)))
	}

	return offsets, data
}

// BenchmarkWordsScan measures multi-word OR scan throughput across 2, 8, 32, and 64 words.
func BenchmarkWordsScan(b *testing.B) {
	offsets, data := benchValues(16384)
	pool := make([]string, 64)
	for i := range pool {
		pool[i] = string([]byte{
			byte('k' + i%15),
			byte('q' + (i/15)%10),
			byte('v' + (i*3)%5),
			byte('0' + i%10),
			byte('a' + (i*7)%26),
		})
	}
	for _, k := range []int{2, 8, 32, 64} {
		ws := NewWords(pool[:k])
		b.Run("words="+string([]byte{byte('0' + k/10), byte('0' + k%10)}), func(b *testing.B) {
			b.SetBytes(int64(len(data)))
			var dst []uint32
			for b.Loop() {
				dst = ws.AppendHolders(dst[:0], offsets, data)
			}
		})
	}
}

// BenchmarkWords compares one pass for k rare words with a pass per word.
func BenchmarkWords(b *testing.B) {
	offsets, data := benchValues(16384)
	all := []string{"deadline", "exception", "refusedx", "paymentx", "sendx", "emailx", "expectedx", "confirmationx"}
	if os.Getenv("WORDS_FREQUENT") != "" {
		all = []string{"failed", "send", "order", "email", "service", "expected", "request", "connection"}
	}
	for _, k := range []int{1, 2, 3, 4, 8} {
		words := all[:k]
		b.Run("one pass/"+string(rune('0'+k)), func(b *testing.B) {
			ws := NewWords(words)
			b.SetBytes(int64(len(data)))
			var dst []uint32
			for b.Loop() {
				dst = ws.AppendHolders(dst[:0], offsets, data)
			}
		})
		b.Run("per word/"+string(rune('0'+k)), func(b *testing.B) {
			pats := make([]Pattern, k)
			for j, w := range words {
				pats[j] = Word(w).IgnoreCase()
			}
			b.SetBytes(int64(len(data)))
			var dst []uint32
			for b.Loop() {
				for _, p := range pats {
					dst = p.AppendMatches(dst[:0], offsets, data)
				}
			}
		})
	}
}

func TestSubstringsAgreeWithSubstring(t *testing.T) {
	t.Parallel()
	if got, ok := Substring("Status=503").IgnoreCase().ASCIISubstring(); !ok || got != "status=503" {
		t.Fatalf("ASCIISubstring(Substring): got (%q, %v)", got, ok)
	}
	if gp, err := Glob("*nnec*"); err != nil {
		t.Fatal(err)
	} else if got, ok := gp.ASCIISubstring(); !ok || got != "nnec" {
		t.Fatalf("ASCIISubstring(Glob *nnec*): got (%q, %v)", got, ok)
	}
	for _, reject := range []Pattern{
		Substring("exact"),
		Word("error").IgnoreCase(),
		Prefix("err").IgnoreCase(),
		Substring("café").IgnoreCase(),
		Substring("").IgnoreCase(),
	} {
		if got, ok := reject.ASCIISubstring(); ok {
			t.Errorf("ASCIISubstring unexpectedly accepted %q", got)
		}
	}
	if gp, err := Glob("*tion"); err != nil {
		t.Fatal(err)
	} else if got, ok := gp.ASCIISubstring(); ok {
		t.Errorf("ASCIISubstring unexpectedly accepted *tion: %q", got)
	}

	r := rand.New(rand.NewSource(83))
	pieces := []string{
		"error_timeout", "ERROR_TIMEOUT", "status=503", "POST /api", "user@host",
		"connection", "nnec", "ware", "software", "a_b", "A_B", "a`b", "a@b",
		"[x]", "{X}", "ok", "id", "z", "=", " ", "-", "_", "/", ":", "\xff", "\x00", "é",
	}
	sets := [][]string{
		{"error_timeout", "status=503", "post /", "user@host", "nnec", "ware", "a_b", "[x]"},
		{"ok", "id", "a=", "_b", "POST /", "status=503"},
		{"error_timeout", "a", "=", "ok", "nnec", "status=503"},
		func() []string {
			out := make([]string, 64)
			for i := range out {
				out[i] = string([]byte{
					byte('a' + (i*5)%26),
					byte("=_/:@-"[i%6]),
					byte('0' + i%10),
					byte('a' + (i*11+3)%26),
				})
			}
			out[0] = "error_timeout"
			out[31] = "status=503"
			out[63] = "a_b"

			return out
		}(),
	}

	const numEntries = 2048
	alignOff := 13
	raw := make([]byte, alignOff)
	offsets := make([]uint32, 0, numEntries+1)
	offsets = append(offsets, 0)
	for range numEntries {
		for k := r.Intn(8); k > 0; k-- {
			raw = append(raw, pieces[r.Intn(len(pieces))]...)
		}
		offsets = append(offsets, uint32(len(raw)-alignOff))
	}
	data := raw[alignOff:]

	for si, needles := range sets {
		ws := NewSubstrings(needles)
		pats := make([]Pattern, len(needles))
		for j, s := range needles {
			pats[j] = Substring(s).IgnoreCase()
		}
		allMask := ^uint64(0)
		if len(needles) < 64 {
			allMask = (uint64(1) << len(needles)) - 1
		}
		for _, live := range []uint64{allMask, 1, allMask & 0x5555555555555555, allMask & 0xAAAAAAAAAAAAAAAA} {
			skip := make([]uint64, (numEntries+63)/64)
			for i := 0; i < numEntries; i++ {
				if r.Intn(4) == 0 {
					skip[i>>6] |= 1 << (uint(i) & 63)
				}
			}
			var want []uint32
			for i := 0; i < numEntries; i++ {
				v := data[offsets[i]:offsets[i+1]]
				if i < 200 {
					gotHolds := ws.Holds(v, live, 0)
					var wantHolds uint64
					for j := range needles {
						if live&(1<<j) != 0 && pats[j].Match(v) {
							wantHolds |= 1 << j
						}
					}
					if gotHolds != wantHolds {
						t.Fatalf("set %d Holds(%q): got %x, want %x", si, v, gotHolds, wantHolds)
					}
				}
				if skipBit(skip, i) {
					continue
				}
				for j := range needles {
					if live&(1<<j) != 0 && pats[j].Match(v) {
						want = append(want, uint32(i))

						break
					}
				}
			}
			got := ws.AppendHoldersMask(nil, offsets, data, live, skip)
			if len(got) != len(want) {
				t.Fatalf("set %d live=%x: got %d matches, want %d", si, live, len(got), len(want))
			}
			for k := range want {
				if got[k] != want[k] {
					t.Fatalf("set %d live=%x match %d: got %d, want %d", si, live, k, got[k], want[k])
				}
			}
			outBits := make([]uint64, len(skip))
			copy(outBits, skip)
			ws.OrHoldersMask(outBits, offsets, data, live)
			wantBits := make([]uint64, len(skip))
			copy(wantBits, skip)
			for _, idx := range want {
				wantBits[idx>>6] |= 1 << (idx & 63)
			}
			for w := range wantBits {
				if outBits[w] != wantBits[w] {
					t.Fatalf("set %d live=%x OrHoldersMask[%d]=%x want %x", si, live, w, outBits[w], wantBits[w])
				}
			}
		}
	}
}

func FuzzSubstringsParity(f *testing.F) {
	f.Add([]byte("STATUS=503 POST /api ERROR_TIMEOUT a_b [X] software"), uint8(0), uint64(0xFFF))
	f.Add([]byte("a`b {X} 0123456789abcdef NNEC ware _z"), uint8(11), uint64(0x3F))
	f.Add(make([]byte, 257), uint8(19), uint64(0xFFFF))
	f.Fuzz(func(t *testing.T, raw []byte, offsetByte uint8, liveMask uint64) {
		needles := []string{
			"error_timeout", "status=503", "post /", "user@host",
			"nnec", "ware", "a_b", "[x]", "ok", "_z", "t:1", "c-d",
			"x1", "y2", "z3", "q4",
		}
		ws := NewSubstrings(needles)
		pats := make([]Pattern, len(needles))
		for j, s := range needles {
			pats[j] = Substring(s).IgnoreCase()
		}
		off := int(offsetByte) & 31
		if off > len(raw) {
			off = 0
		}
		data := raw[off:]
		if len(data) == 0 {
			return
		}
		offsets := []uint32{0}
		for pos := 0; pos < len(data); {
			step := int(data[pos]&31) + 1
			if pos+step > len(data) {
				step = len(data) - pos
			}
			pos += step
			offsets = append(offsets, uint32(pos))
		}
		n := len(offsets) - 1
		live := liveMask & ((uint64(1) << len(needles)) - 1)
		var want []uint32
		for i := 0; i < n; i++ {
			v := data[offsets[i]:offsets[i+1]]
			for j := range needles {
				if live&(1<<j) != 0 && pats[j].Match(v) {
					want = append(want, uint32(i))

					break
				}
			}
		}
		got := ws.AppendHoldersMask(nil, offsets, data, live, nil)
		if len(got) != len(want) {
			t.Fatalf("got %d matches, want %d", len(got), len(want))
		}
		for i := range want {
			if got[i] != want[i] {
				t.Fatalf("match %d: got %d, want %d", i, got[i], want[i])
			}
		}
	})
}
