package part

import (
	"bytes"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"math/rand/v2"
	"strconv"
	"testing"
)

// TestFastLevelsCodeTextWithNothingToMatch requires the faster levels to
// shrink random text of a small alphabet, in which they find no repeats,
// about as far as the entropy of its characters allows, instead of storing
// it as it is, and to store as they are random bytes and bytes that
// entropy coding would shrink by less than an eighth.
func TestFastLevelsCodeTextWithNothingToMatch(t *testing.T) {
	t.Parallel()
	rng := rand.New(rand.NewPCG(5, 6))
	random := func(n int) []byte {
		b := make([]byte, n)
		for i := range b {
			b[i] = byte(rng.Uint32())
		}
		return b
	}
	const size = 64 << 10
	var hexText, base64Text, digits []byte
	for len(hexText) < size {
		hexText = append(hexText, hex.EncodeToString(random(4+rng.IntN(16)))...)
	}
	for len(base64Text) < size {
		base64Text = append(base64Text, base64.RawStdEncoding.EncodeToString(random(12+rng.IntN(24)))...)
	}
	for len(digits) < size {
		digits = strconv.AppendUint(digits, rng.Uint64N(1<<(1+rng.IntN(40))), 10)
	}
	// One bit in three set gives bytes of 7.5 bits of entropy.
	skewed := make([]byte, size)
	for i := range skewed {
		for bit := range 8 {
			if rng.IntN(3) == 0 {
				skewed[i] |= 1 << bit
			}
		}
	}
	// Four bits a character for hexadecimal, six for base64 and about 3.4,
	// rounded up to whole bits of a Huffman code, for digits.
	cases := []struct {
		name    string
		payload []byte
		percent int
		stored  bool
	}{
		{"hexadecimal", hexText, 52, false},
		{"base64", base64Text, 77, false},
		{"digits", digits, 48, false},
		{"random bytes", random(size), 101, true},
		{"bits set one time in three", skewed, 101, true},
	}
	for _, level := range []Level{LevelFast, LevelFastest} {
		bc := blobCodec{codec: CodecZstd, level: level}
		var scratch, buf []byte
		for _, tc := range cases {
			out := bc.appendBlob(nil, tc.payload, &scratch)
			if len(out)*100 > len(tc.payload)*tc.percent {
				t.Errorf("level %d: %s takes %d bytes of %d", level, tc.name, len(out), len(tc.payload))
			}
			if head, _ := binary.Uvarint(out); (head&3 == blobStored) != tc.stored {
				t.Errorf("level %d: %s stored as it is: %v, want %v", level, tc.name, head&3 == blobStored, tc.stored)
			}
			got, rest, _, err := readBlob(out, &buf)
			if err != nil || len(rest) != 0 || !bytes.Equal(got, tc.payload) {
				t.Fatalf("level %d: %s does not read back: %v", level, tc.name, err)
			}
		}
	}
}
