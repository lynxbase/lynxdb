package part

import (
	"math/rand"
	"testing"
)

func BenchmarkPackedIdentifiers(b *testing.B) {
	r := rand.New(rand.NewSource(1))
	const base32 = "abcdefghijklmnopqrstuvwxyz234567"
	var payload []byte
	for i := 0; i < 16384; i++ {
		payload = append(payload, "bafyrei"...)
		for j := 0; j < 52; j++ {
			payload = append(payload, base32[r.Intn(32)])
		}
	}
	var s packScratch
	body, ok := appendSymbols(nil, payload, 59, &s)
	if !ok {
		b.Fatal("not packed")
	}
	b.Run("pack", func(b *testing.B) {
		b.SetBytes(int64(len(payload)))
		for i := 0; i < b.N; i++ {
			body, _ = appendSymbols(body[:0], payload, 59, &s)
		}
	})
	out := make([]byte, 0, len(payload))
	b.Run("unpack", func(b *testing.B) {
		b.SetBytes(int64(len(payload)))
		for i := 0; i < b.N; i++ {
			out, _ = readSymbols(out[:0], body, len(payload), &s)
		}
	})
	var zbuf, raw []byte
	bc := blobCodec{codec: CodecZstd, level: LevelFast}
	blob := bc.appendBlob(nil, payload, &zbuf)
	b.Run("zstd encode", func(b *testing.B) {
		b.SetBytes(int64(len(payload)))
		for i := 0; i < b.N; i++ {
			blob = bc.appendBlob(blob[:0], payload, &zbuf)
		}
	})
	b.Run("zstd decode", func(b *testing.B) {
		b.SetBytes(int64(len(payload)))
		for i := 0; i < b.N; i++ {
			if _, _, _, err := readBlob(blob, &raw); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Logf("raw %d bytes, packed %d, zstd %d", len(payload), len(body), len(blob))
}

// BenchmarkUnpackIdentifiers spells packed sections of 4096 identifiers of
// the shapes that logs hold, as reading a block's dictionary entries does.
func BenchmarkUnpackIdentifiers(b *testing.B) {
	r := rand.New(rand.NewSource(2))
	const hexDigits = "0123456789abcdef"
	shapes := []struct {
		name string
		id   func() string
	}{
		{"hex32", func() string { return randomOf(r, hexDigits, 32) }},
		{"hex16", func() string { return randomOf(r, hexDigits, 16) }},
		{"uuid1", func() string {
			// A time-based UUID: the time varies, the node and clock repeat.
			return randomOf(r, hexDigits, 8) + "-" + randomOf(r, hexDigits, 4) + "-11f0-" + []string{"8cb0", "9abb", "b8a0"}[r.Intn(3)] + "-" + []string{"ca9da35a6fe9", "624c7c844f2f", "3a118dcda722"}[r.Intn(3)]
		}},
		{"base32", func() string { return "bafyrei" + randomOf(r, "abcdefghijklmnopqrstuvwxyz234567", 52) }},
	}
	for _, shape := range shapes {
		var payload []byte
		for range 4096 {
			payload = append(payload, shape.id()...)
		}
		var s packScratch
		body, ok := appendSymbols(nil, payload, len(payload)/4096, &s)
		if !ok {
			b.Fatalf("%s: not packed", shape.name)
		}
		b.Run(shape.name, func(b *testing.B) {
			out := make([]byte, 0, len(payload))
			b.SetBytes(int64(len(payload)))
			for b.Loop() {
				out, _ = readSymbols(out[:0], body, len(payload), &s)
			}
			if string(out) != string(payload) {
				b.Fatal("unpacked strings differ")
			}
		})
	}
}

func randomOf(r *rand.Rand, alphabet string, n int) string {
	b := make([]byte, n)
	for i := range b {
		b[i] = alphabet[r.Intn(len(alphabet))]
	}

	return string(b)
}
