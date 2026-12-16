package part

import (
	"bytes"
	"fmt"
	"math/rand"
	"testing"
)

func packStrings(vals []string) (payload []byte, stride int) {
	for _, v := range vals {
		payload = append(payload, v...)
	}

	return payload, len(vals[0])
}

func TestPackedRoundTripsIdentifierShapes(t *testing.T) {
	t.Parallel()
	r := rand.New(rand.NewSource(7))
	random := func(n int, alphabet string) string {
		b := make([]byte, n)
		for i := range b {
			b[i] = alphabet[r.Intn(len(alphabet))]
		}

		return string(b)
	}
	const base32, hex = "abcdefghijklmnopqrstuvwxyz234567", "0123456789abcdef"
	shapes := map[string]func() string{
		"did": func() string { return "did:plc:" + random(24, base32) },
		"cid": func() string { return "bafyrei" + random(52, base32) },
		"uuid": func() string {
			return random(8, hex) + "-" + random(4, hex) + "-4" + random(3, hex) + "-" + random(4, hex) + "-" + random(12, hex)
		},
		"sha":      func() string { return random(40, hex) },
		"one bit":  func() string { return "flag=" + random(1, "01") },
		"64 chars": func() string { return random(11, "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_") },
	}
	var s packScratch
	for name, gen := range shapes {
		for _, count := range []int{16, 17, 1000, 4097} {
			vals := make([]string, count)
			for i := range vals {
				vals[i] = gen()
			}
			payload, stride := packStrings(vals)
			body, ok := appendSymbols([]byte("head"), payload, stride, &s)
			if !ok {
				t.Fatalf("%s x%d: not packed", name, count)
			}
			body = body[4:]
			if count >= 1000 && len(body) > len(payload)*7/8 {
				t.Errorf("%s x%d: %d bytes packed into %d", name, count, len(payload), len(body))
			}
			got, err := readSymbols([]byte("pre"), body, len(payload), &s)
			if err != nil || !bytes.Equal(got[3:], payload) || string(got[:3]) != "pre" {
				t.Fatalf("%s x%d: round trip failed: %v", name, count, err)
			}
			// Damage must fail or decode to something, never panic.
			for trial := 0; trial < 200; trial++ {
				bad := append([]byte(nil), body...)
				bad[r.Intn(len(bad))] ^= byte(1 + r.Intn(255))
				_, _ = readSymbols(nil, bad, len(payload), &s)
				_, _ = readSymbols(nil, bad[:r.Intn(len(bad))], len(payload), &s)
			}
		}
		if name == "uuid" {
			vals := make([]string, 2000)
			for i := range vals {
				vals[i] = gen()
			}
			payload, stride := packStrings(vals)
			body, _ := appendSymbols(nil, payload, stride, &s)
			// 31 hexadecimal digits vary; the dashes and the version do not.
			if want := 2000 * 31 * 4 / 8; len(body) > want+150 {
				t.Errorf("uuids packed into %d bytes, want about %d", len(body), want)
			}
		}
	}
}

func TestPackedSpendsFewBitsWhereAPositionVariesLittle(t *testing.T) {
	t.Parallel()
	// Sortable base32 timestamps: the leading characters barely change and
	// the trailing ones take every value.
	const alphabet = "234567abcdefghijklmnopqrstuvwxyz"
	var vals []string
	for i := 0; i < 4000; i++ {
		v := uint64(1732206349000000+i*3301) << 10
		b := make([]byte, 13)
		for j := 12; j >= 0; j-- {
			b[j] = alphabet[v&31]
			v >>= 5
		}
		vals = append(vals, string(b))
	}
	payload, stride := packStrings(vals)
	var s packScratch
	body, ok := appendSymbols(nil, payload, stride, &s)
	if !ok {
		t.Fatal("not packed")
	}
	// About 24 bits of the 65 change over this span, against 13 bytes raw.
	if len(body) > 4000*7/2 {
		t.Fatalf("%d strings of 13 bytes packed into %d bytes", len(vals), len(body))
	}
	got, err := readSymbols(nil, body, len(payload), &s)
	if err != nil || !bytes.Equal(got, payload) {
		t.Fatalf("round trip failed: %v", err)
	}
}

func TestPackedLeavesOtherDataToTheGeneralCodec(t *testing.T) {
	t.Parallel()
	r := rand.New(rand.NewSource(9))
	var s packScratch
	text := func() string {
		b := make([]byte, 20)
		for i := range b {
			b[i] = byte(32 + r.Intn(95))
		}

		return string(b)
	}
	cases := map[string][]string{}
	for i := 0; i < 500; i++ {
		cases["text"] = append(cases["text"], text())
		cases["equal"] = append(cases["equal"], "same-value-here")
		// Digits that are mostly zero carry far less than four bits each.
		skewed := "000000000000"
		if r.Intn(10) == 0 {
			skewed = fmt.Sprintf("%012d", r.Int63n(1e12))
		}
		cases["skewed"] = append(cases["skewed"], skewed)
	}
	cases["few"] = []string{"abc1", "abc2", "abc3"}
	for name, vals := range cases {
		payload, stride := packStrings(vals)
		if _, ok := appendSymbols(nil, payload, stride, &s); ok {
			t.Errorf("%s was packed", name)
		}
	}
	if _, ok := appendSymbols(nil, []byte("abcdefg"), 3, &s); ok {
		t.Error("a payload that is no multiple of its stride was packed")
	}
	if _, ok := appendSymbols(nil, []byte("abcdefg"), 0, &s); ok {
		t.Error("a payload without a stride was packed")
	}
}

// TestPackedStringsSpellFromAnyString requires any run of the strings of a
// packed section, from any string on, to spell as they were given, for
// strings that every way of spelling them takes: codes of four bits in two
// runs of bytes, codes of one width in every byte, and bytes that differ in
// width or lowest code or do not vary.
func TestPackedStringsSpellFromAnyString(t *testing.T) {
	t.Parallel()
	r := rand.New(rand.NewSource(9))
	random := func(n int, alphabet string) string {
		b := make([]byte, n)
		for i := range b {
			b[i] = alphabet[r.Intn(len(alphabet))]
		}

		return string(b)
	}
	const base32, hex = "abcdefghijklmnopqrstuvwxyz234567", "0123456789abcdef"
	shapes := []struct {
		name          string
		id            func() string
		uniform, runs bool
	}{
		{"hexadecimal", func() string { return random(32, hex) }, true, true},
		{"odd hexadecimal", func() string { return random(15, "0123456789ABCDEF") }, true, true},
		{"sixteen apart", func() string { return random(20, "02468acegikmoqsu") }, true, false},
		{"octal", func() string { return random(21, "01234567") }, true, false},
		{"base32", func() string { return random(26, base32) }, true, false},
		{"64 chars", func() string { return random(11, "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_") }, true, false},
		{"cid", func() string { return "bafyrei" + random(52, base32) }, false, false},
		{"uuid", func() string {
			return random(8, hex) + "-" + random(4, hex) + "-1" + random(3, hex) + "-" + random(1, "89ab") + random(3, hex) + "-" + random(12, hex)
		}, false, false},
	}
	var s packScratch
	// A head of which no byte varies is refused.
	if _, err := readSymbols(nil, []byte{2, 1, 'a', 'a', 'b', 0, 0, 0, 0, 0}, 2, &s); err != ErrCorrupt {
		t.Fatalf("a head without codes reads: %v", err)
	}
	for _, shape := range shapes {
		for _, count := range []int{1000, 1001} {
			vals := make([]string, count)
			for i := range vals {
				vals[i] = shape.id()
			}
			payload, stride := packStrings(vals)
			body, ok := appendSymbols(nil, payload, stride, &s)
			if !ok {
				t.Fatalf("%s: not packed", shape.name)
			}
			var p packedReader
			if err := p.open(body, len(payload), &s); err != nil {
				t.Fatal(err)
			}
			if (p.uniform >= 0) != shape.uniform || p.runs != shape.runs {
				t.Fatalf("%s: uniform %v, runs %v; the test no longer covers what it names", shape.name, p.uniform >= 0, p.runs)
			}
			runs := [][2]int{{0, count}, {count - 1, count}, {0, 1}, {1, 2}, {7, 9}, {3, count - 5}}
			for range 300 {
				from := r.Intn(count)
				runs = append(runs, [2]int{from, from + 1 + r.Intn(count-from)})
			}
			for _, run := range runs {
				out := make([]byte, (run[1]-run[0])*stride)
				p.put(out, run[0], run[1])
				if want := payload[run[0]*stride : run[1]*stride]; !bytes.Equal(out, want) {
					t.Fatalf("%s x%d: strings %d to %d spell %q, want %q", shape.name, count, run[0], run[1], out[:min(len(out), 64)], want[:min(len(want), 64)])
				}
			}
		}
	}
}
