package compress

import (
	"bufio"
	"bytes"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"strings"
	"sync"
	"testing"
	"unicode/utf8"

	"github.com/klauspost/compress/gzip"
	"github.com/klauspost/compress/zstd"

	"github.com/lynxbase/lynxdb/pkg/ingest/limits"
	"github.com/lynxbase/lynxdb/pkg/ingest/parquet"
	"github.com/lynxbase/lynxdb/pkg/mem"
)

func gzipBytes(t testing.TB, data []byte) []byte {
	t.Helper()
	var buf bytes.Buffer
	w := gzip.NewWriter(&buf)
	if _, err := w.Write(data); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

func zstdBytes(t testing.TB, data []byte) []byte {
	t.Helper()
	var buf bytes.Buffer
	w, err := zstd.NewWriter(&buf)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := w.Write(data); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

func sampleLines(n int) []byte {
	var b bytes.Buffer
	for i := range n {
		fmt.Fprintf(&b, "2026-01-02T03:04:%02dZ level=INFO host=web-%02d msg=\"request %d ok\"\n", i%60, i%10, i)
	}
	return b.Bytes()
}

func TestStripExtension(t *testing.T) {
	cases := []struct {
		in       string
		wantPath string
		want     Codec
	}{
		{"orders.csv.gz", "orders.csv", CodecGzip},
		{"orders.tsv.zst", "orders.tsv", CodecZstd},
		{"events.ndjson.ZST", "events.ndjson", CodecZstd},
		{"events.jsonl.GZ", "events.jsonl", CodecGzip},
		{"logs/app.log.gzip", "logs/app.log", CodecGzip},
		{"logs/app.log.zstd", "logs/app.log", CodecZstd},
		{"access.log", "access.log", CodecNone},
		{"data.parquet", "data.parquet", CodecNone},
		{".gz", ".gz", CodecNone},
		{"dir/.zst", "dir/.zst", CodecNone},
		{"", "", CodecNone},
	}
	for _, tc := range cases {
		gotPath, gotCodec := StripExtension(tc.in)
		if gotPath != tc.wantPath || gotCodec != tc.want {
			t.Errorf("StripExtension(%q) = (%q, %v), want (%q, %v)", tc.in, gotPath, gotCodec, tc.wantPath, tc.want)
		}
	}
}

func TestOpenPlainAndUTF8(t *testing.T) {
	// Construct a UTF-8 log where a 3-byte rune ('日') straddles the 8 KiB probe boundary.
	prefix := strings.Repeat("a", probeBytes-1)
	utf8Boundary := prefix + "日本語ログ行\n" + strings.Repeat("b", 1000) + "\n"

	cases := []struct {
		name string
		data string
	}{
		{"empty", ""},
		{"one_byte", "x"},
		{"short", "ok\n"},
		{"plain_logs", string(sampleLines(200))},
		{"utf8_bom", "\xef\xbb\xbfa,b\n1,2\n"},
		{"utf8_boundary", utf8Boundary},
		{"ansi_escapes", "\x1b[31mERROR\x1b[0m failed to connect\n\x1b[32mINFO\x1b[0m recovered\n"},
		{"stray_control_byte", strings.Repeat("level=info msg=ok\n", 20) + "stray\x07bell\n"},
		{"single_latin1_byte", strings.Repeat("level=info msg=ok\n", 20) + "caf\xe9\n"},
		{"bzh_plain_text", "BZhello world\nsecond line\n"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			budget := mem.NewBudget(1<<20, nil)
			s, err := Open(strings.NewReader(tc.data), tc.name+".log", Options{Budget: budget})
			if err != nil {
				t.Fatalf("Open: %v", err)
			}
			if s.Codec != CodecNone || s.IsParquet {
				t.Fatalf("got codec=%v isParquet=%v, want none/false", s.Codec, s.IsParquet)
			}
			got, err := io.ReadAll(s)
			if err != nil {
				t.Fatalf("ReadAll: %v", err)
			}
			if string(got) != tc.data {
				t.Fatalf("mismatch: got %d bytes, want %d bytes", len(got), len(tc.data))
			}
			if err := s.Close(); err != nil {
				t.Fatalf("Close: %v", err)
			}
			// Idempotent second Close.
			if err := s.Close(); err != nil {
				t.Fatalf("second Close: %v", err)
			}
			if budget.Used() != 0 {
				t.Fatalf("budget leaked: used=%d", budget.Used())
			}
		})
	}
}

func TestOpenExistingBufioReader(t *testing.T) {
	want := string(sampleLines(50))
	br := bufio.NewReaderSize(strings.NewReader(want), 64<<10)
	budget := mem.NewBudget(1<<20, nil)
	s, err := Open(br, "plain.log", Options{Budget: budget})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	if s.outerBuf != nil {
		t.Fatal("expected existing bufio.Reader to be reused without pooling")
	}
	got, err := io.ReadAll(s)
	if err != nil {
		t.Fatalf("ReadAll: %v", err)
	}
	if string(got) != want {
		t.Fatalf("got %d bytes, want %d", len(got), len(want))
	}
	_ = s.Close()
	if budget.Used() != 0 {
		t.Fatalf("budget leaked: used=%d", budget.Used())
	}
}

func TestOpenGzipAndZstd(t *testing.T) {
	plain := sampleLines(1000)

	// Multi-member gzip (3 concatenated streams).
	part1 := plain[:len(plain)/3]
	part2 := plain[len(plain)/3 : 2*len(plain)/3]
	part3 := plain[2*len(plain)/3:]
	var multiGz bytes.Buffer
	multiGz.Write(gzipBytes(t, part1))
	multiGz.Write(gzipBytes(t, part2))
	multiGz.Write(gzipBytes(t, part3))

	// Concatenated multi-frame zstd (3 concatenated frames).
	var multiZst bytes.Buffer
	multiZst.Write(zstdBytes(t, part1))
	multiZst.Write(zstdBytes(t, part2))
	multiZst.Write(zstdBytes(t, part3))

	cases := []struct {
		name      string
		payload   []byte
		want      []byte
		wantCodec Codec
	}{
		{"gzip", gzipBytes(t, plain), plain, CodecGzip},
		{"gzip_multimember", multiGz.Bytes(), plain, CodecGzip},
		{"gzip_empty", gzipBytes(t, nil), nil, CodecGzip},
		{"zstd", zstdBytes(t, plain), plain, CodecZstd},
		{"zstd_multiframe", multiZst.Bytes(), plain, CodecZstd},
		{"zstd_empty", zstdBytes(t, nil), nil, CodecZstd},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			budget := mem.NewBudget(32<<20, nil)
			s, err := Open(bytes.NewReader(tc.payload), tc.name, Options{Budget: budget})
			if err != nil {
				t.Fatalf("Open: %v", err)
			}
			if s.Codec != tc.wantCodec {
				t.Fatalf("codec = %v, want %v", s.Codec, tc.wantCodec)
			}
			if budget.Used() == 0 {
				t.Fatal("expected positive budget reservation while stream is open")
			}
			got, err := io.ReadAll(s)
			if err != nil {
				t.Fatalf("ReadAll: %v", err)
			}
			if !bytes.Equal(got, tc.want) {
				t.Fatalf("decoded mismatch: got %d bytes, want %d bytes", len(got), len(tc.want))
			}
			if err := s.Close(); err != nil {
				t.Fatalf("Close: %v", err)
			}
			if budget.Used() != 0 {
				t.Fatalf("budget leaked: used=%d", budget.Used())
			}
		})
	}
}

func TestOpenForcedCodec(t *testing.T) {
	plain := sampleLines(10)
	s, err := Open(bytes.NewReader(gzipBytes(t, plain)), "forced.bin", Options{Forced: CodecGzip})
	if err != nil {
		t.Fatalf("forced gzip: %v", err)
	}
	got, err := io.ReadAll(s)
	_ = s.Close()
	if err != nil || !bytes.Equal(got, plain) {
		t.Fatalf("forced gzip read: err=%v, len=%d", err, len(got))
	}

	if _, err := Open(strings.NewReader("not gzip\n"), "bad.gz", Options{Forced: CodecGzip}); err == nil || !strings.Contains(err.Error(), "bad.gz") {
		t.Fatalf("expected gzip error naming bad.gz, got %v", err)
	}
	if _, err := Open(strings.NewReader("not zstd\n"), "bad.zst", Options{Forced: CodecZstd}); err == nil || !strings.Contains(err.Error(), "bad.zst") {
		t.Fatalf("expected zstd error naming bad.zst, got %v", err)
	}
}

func TestOpenParquet(t *testing.T) {
	rawParquet := append([]byte(parquet.Magic), bytes.Repeat([]byte{0x00, 0x01, 0x02}, 64)...)
	s, err := Open(bytes.NewReader(rawParquet), "events.parquet", Options{})
	if err != nil {
		t.Fatalf("Open raw parquet: %v", err)
	}
	if !s.IsParquet || s.Codec != CodecNone {
		t.Fatalf("got IsParquet=%v Codec=%v", s.IsParquet, s.Codec)
	}
	got, err := io.ReadAll(s)
	_ = s.Close()
	if err != nil || !bytes.Equal(got, rawParquet) {
		t.Fatalf("parquet bytes corrupted: err=%v, len=%d", err, len(got))
	}

	for name, wrapped := range map[string][]byte{
		"events.parquet.gz":  gzipBytes(t, rawParquet),
		"events.parquet.zst": zstdBytes(t, rawParquet),
	} {
		_, err := Open(bytes.NewReader(wrapped), name, Options{})
		if !errors.Is(err, ErrCompressedParquet) {
			t.Errorf("%s: got %v, want ErrCompressedParquet", name, err)
		}
		if err == nil || !strings.Contains(err.Error(), name) || !strings.Contains(err.Error(), "block-compressed") {
			t.Errorf("%s: unexpected error message: %v", name, err)
		}
	}
}

func TestOpenRejectsUnsupportedCompression(t *testing.T) {
	cases := []struct {
		name  string
		codec string
		data  []byte
	}{
		{"archive.bz2", "bzip2", []byte("BZh91AY&SY\x00\x00\x00\x01")},
		{"short.bz2", "bzip2", []byte("BZh")},
		{"archive.xz", "xz", []byte{0xFD, 0x37, 0x7A, 0x58, 0x5A, 0x00, 0x00, 0x04}},
		{"archive.zip", "zip", []byte{0x50, 0x4B, 0x03, 0x04, 0x14, 0x00}},
		{"empty.zip", "zip", []byte{0x50, 0x4B, 0x05, 0x06, 0x00, 0x00}},
		{"archive.lz4", "lz4", []byte{0x04, 0x22, 0x4D, 0x18, 0x64, 0x40}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			budget := mem.NewBudget(1<<20, nil)
			_, err := Open(bytes.NewReader(tc.data), tc.name, Options{Budget: budget})
			if !errors.Is(err, ErrUnsupportedCompression) {
				t.Fatalf("got %v, want ErrUnsupportedCompression", err)
			}
			if !strings.Contains(err.Error(), tc.name) || !strings.Contains(err.Error(), tc.codec) {
				t.Fatalf("error %q should name %q and %q", err.Error(), tc.name, tc.codec)
			}
			if budget.Used() != 0 {
				t.Fatalf("budget leaked: used=%d", budget.Used())
			}
		})
	}
}

func TestOpenRejectsBinaryInputs(t *testing.T) {
	rng := rand.New(rand.NewPCG(42, 99))
	random100K := make([]byte, 100<<10)
	for i := range random100K {
		random100K[i] = byte(rng.Uint32())
	}

	// Non-NUL binary payload with >5% control bytes and invalid UTF-8.
	highBitBinary := bytes.Repeat([]byte{0xFF, 0xFE, 0x01, 0x02, 'a', 'b'}, 500)

	cases := []struct {
		name string
		data []byte
	}{
		{"program.elf", append([]byte{0x7F, 'E', 'L', 'F', 2, 1, 1, 0}, make([]byte, 64)...)},
		{"image.png", append([]byte{0x89, 'P', 'N', 'G', 0x0D, 0x0A, 0x1A, 0x0A}, make([]byte, 64)...)},
		{"photo.jpg", []byte{0xFF, 0xD8, 0xFF, 0xE0, 0x00, 0x10, 'J', 'F', 'I', 'F'}},
		{"doc.pdf", []byte("%PDF-1.7\n1 0 obj\n<< /Type /Catalog >>\nendobj\n")},
		{"nul_byte.log", []byte("valid text line\nwith\x00nul byte\n")},
		{"random_100k.bin", random100K},
		{"high_bit_binary.bin", highBitBinary},
		{"elf_in_gz.gz", gzipBytes(t, append([]byte{0x7F, 'E', 'L', 'F'}, make([]byte, 64)...))},
		{"random_in_zst.zst", zstdBytes(t, random100K)},
		{"nested_gzip.gz.gz", gzipBytes(t, gzipBytes(t, []byte("hello\n")))},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			budget := mem.NewBudget(32<<20, nil)
			_, err := Open(bytes.NewReader(tc.data), tc.name, Options{Budget: budget})
			if !errors.Is(err, ErrBinaryInput) {
				t.Fatalf("got %v, want ErrBinaryInput", err)
			}
			if !strings.Contains(err.Error(), tc.name) {
				t.Fatalf("error %q does not name %q", err.Error(), tc.name)
			}
			if budget.Used() != 0 {
				t.Fatalf("budget leaked: used=%d", budget.Used())
			}
		})
	}

	// AllowBinary permits raw binary payloads when explicitly requested.
	s, err := Open(bytes.NewReader(highBitBinary), "raw.bin", Options{AllowBinary: true})
	if err != nil {
		t.Fatalf("AllowBinary: %v", err)
	}
	got, err := io.ReadAll(s)
	_ = s.Close()
	if err != nil || !bytes.Equal(got, highBitBinary) {
		t.Fatalf("AllowBinary read mismatch: err=%v, len=%d", err, len(got))
	}
}

func TestOpenCorruptAndTruncatedStreams(t *testing.T) {
	smallPlain := sampleLines(20)
	largePlain := sampleLines(5000) // > 250 KiB, spans beyond the 8 KiB peek

	smallGz := gzipBytes(t, smallPlain)
	largeGz := gzipBytes(t, largePlain)
	flippedLargeGz := bytes.Clone(largeGz)
	flippedLargeGz[len(flippedLargeGz)/2] ^= 0xFF
	badTrailerGz := bytes.Clone(largeGz)
	badTrailerGz[len(badTrailerGz)-6] ^= 0x01
	trailingGarbageGz := append(bytes.Clone(smallGz), []byte("not-a-gzip-member")...)

	smallZst := zstdBytes(t, smallPlain)
	largeZst := zstdBytes(t, largePlain)
	flippedLargeZst := bytes.Clone(largeZst)
	flippedLargeZst[len(flippedLargeZst)/2] ^= 0xFF

	cases := []struct {
		name string
		data []byte
	}{
		{"small_truncated.gz", smallGz[:len(smallGz)-4]},
		{"header_truncated.gz", smallGz[:5]},
		{"large_truncated.gz", largeGz[:len(largeGz)-4]},
		{"large_half.gz", largeGz[:len(largeGz)/2]},
		{"large_flipped.gz", flippedLargeGz},
		{"large_bad_crc.gz", badTrailerGz},
		{"trailing_garbage.gz", trailingGarbageGz},
		{"small_truncated.zst", smallZst[:len(smallZst)-4]},
		{"header_truncated.zst", smallZst[:6]},
		{"large_truncated.zst", largeZst[:len(largeZst)-4]},
		{"large_half.zst", largeZst[:len(largeZst)/2]},
		{"large_flipped.zst", flippedLargeZst},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			budget := mem.NewBudget(32<<20, nil)
			s, err := Open(bytes.NewReader(tc.data), tc.name, Options{Budget: budget})
			if err == nil {
				_, err = io.ReadAll(s)
				_ = s.Close()
			}
			if err == nil {
				t.Fatalf("%s: expected error for corrupt stream, got nil", tc.name)
			}
			if !strings.Contains(err.Error(), tc.name) {
				t.Fatalf("%s: error %q does not name file", tc.name, err.Error())
			}
			if budget.Used() != 0 {
				t.Fatalf("budget leaked: used=%d", budget.Used())
			}
		})
	}

	// Verify pooled decoders recover cleanly after corrupt streams.
	for _, tc := range []struct {
		name string
		data []byte
	}{
		{"valid.gz", largeGz},
		{"valid.zst", largeZst},
	} {
		s, err := Open(bytes.NewReader(tc.data), tc.name, Options{})
		if err != nil {
			t.Fatalf("after corrupt, Open %s: %v", tc.name, err)
		}
		got, err := io.ReadAll(s)
		_ = s.Close()
		if err != nil || !bytes.Equal(got, largePlain) {
			t.Fatalf("after corrupt, ReadAll %s: err=%v, len=%d", tc.name, err, len(got))
		}
	}
}

func TestOpenZipBombAndBudget(t *testing.T) {
	// 100 MiB all-zeros zstd stream capped at 10 MiB.
	const bombSize = 100 << 20
	const capSize = 10 << 20

	var zeroBomb bytes.Buffer
	zw, err := zstd.NewWriter(&zeroBomb)
	if err != nil {
		t.Fatal(err)
	}
	zeros := make([]byte, 1<<20)
	for range bombSize / len(zeros) {
		if _, err := zw.Write(zeros); err != nil {
			t.Fatal(err)
		}
	}
	if err := zw.Close(); err != nil {
		t.Fatal(err)
	}

	budget := mem.NewBudget(32<<20, nil)
	s, err := Open(bytes.NewReader(zeroBomb.Bytes()), "bomb.zst", Options{
		MaxDecompressedBytes:   capSize,
		MaxDecompressedSetting: "ingest.limits.max_decompressed_body_bytes",
		AllowBinary:            true,
		Budget:                 budget,
	})
	if err != nil {
		t.Fatalf("Open bomb: %v", err)
	}
	n, err := io.Copy(io.Discard, s)
	_ = s.Close()
	if !limits.IsTooLarge(err) {
		t.Fatalf("expected limits.TooLargeError, got %v (copied %d bytes)", err, n)
	}
	if !strings.Contains(err.Error(), "bomb.zst") || !strings.Contains(err.Error(), "ingest.limits.max_decompressed_body_bytes") {
		t.Fatalf("unexpected error: %v", err)
	}
	if n > capSize {
		t.Fatalf("copied %d bytes > limit %d", n, capSize)
	}
	if budget.Peak() > 32<<20 {
		t.Fatalf("budget peak %d exceeded 32 MiB", budget.Peak())
	}
	if budget.Used() != 0 {
		t.Fatalf("budget leaked: used=%d", budget.Used())
	}

	// Text bomb (non-binary) in gzip and zstd also trips TooLargeError.
	var textBomb bytes.Buffer
	tw := gzip.NewWriter(&textBomb)
	chunk := bytes.Repeat([]byte("a"), 1<<20)
	for range 20 {
		if _, err := tw.Write(chunk); err != nil {
			t.Fatal(err)
		}
	}
	if err := tw.Close(); err != nil {
		t.Fatal(err)
	}
	s, err = Open(bytes.NewReader(textBomb.Bytes()), "textbomb.gz", Options{
		MaxDecompressedBytes: 1 << 20,
		Budget:               budget,
	})
	if err != nil {
		t.Fatalf("Open textbomb.gz: %v", err)
	}
	_, err = io.Copy(io.Discard, s)
	_ = s.Close()
	if !limits.IsTooLarge(err) {
		t.Fatalf("expected limits.TooLargeError for textbomb.gz, got %v", err)
	}
	if budget.Used() != 0 {
		t.Fatalf("budget leaked: used=%d", budget.Used())
	}

	// Exact boundary: limit == len succeeds; limit == len-1 fails.
	exact := bytes.Repeat([]byte("line\n"), 2000) // 10,000 bytes
	exactGz := gzipBytes(t, exact)
	s, err = Open(bytes.NewReader(exactGz), "exact.gz", Options{MaxDecompressedBytes: int64(len(exact))})
	if err != nil {
		t.Fatalf("exact limit Open: %v", err)
	}
	got, err := io.ReadAll(s)
	_ = s.Close()
	if err != nil || len(got) != len(exact) {
		t.Fatalf("exact limit read: err=%v, len=%d", err, len(got))
	}

	s, err = Open(bytes.NewReader(exactGz), "over.gz", Options{MaxDecompressedBytes: int64(len(exact) - 1)})
	if err == nil {
		_, err = io.ReadAll(s)
		_ = s.Close()
	}
	if !limits.IsTooLarge(err) {
		t.Fatalf("over-by-1 limit: got %v, want TooLargeError", err)
	}
}

func TestOpenBudgetExhaustion(t *testing.T) {
	plain := sampleLines(100)
	gz := gzipBytes(t, plain)
	zs := zstdBytes(t, bytes.Repeat(plain, 20))

	// Budget smaller than peek buffer fails on plain input.
	tiny := mem.NewBudget(1024, nil)
	_, err := Open(bytes.NewReader(plain), "plain.log", Options{Budget: tiny})
	var le *mem.LimitError
	if !errors.As(err, &le) {
		t.Fatalf("tiny budget plain: got %v, want *mem.LimitError", err)
	}
	if tiny.Used() != 0 {
		t.Fatalf("tiny budget leaked: %d", tiny.Used())
	}

	// Budget fits peek buffer (64 KiB) but not gzip working set + inner peek (128 KiB).
	gzSmall := mem.NewBudget(100<<10, nil)
	_, err = Open(bytes.NewReader(gz), "a.gz", Options{Budget: gzSmall})
	if !errors.As(err, &le) {
		t.Fatalf("small budget gzip: got %v, want *mem.LimitError", err)
	}
	if gzSmall.Used() != 0 {
		t.Fatalf("gzSmall budget leaked: %d", gzSmall.Used())
	}

	// Budget fits peek buffer but not zstd window.
	zsSmall := mem.NewBudget(100<<10, nil)
	_, err = Open(bytes.NewReader(zs), "a.zst", Options{Budget: zsSmall})
	if !errors.As(err, &le) {
		t.Fatalf("small budget zstd: got %v, want *mem.LimitError", err)
	}
	if zsSmall.Used() != 0 {
		t.Fatalf("zsSmall budget leaked: %d", zsSmall.Used())
	}
}

func TestOpenConcurrentRace(t *testing.T) {
	plain := sampleLines(500)
	gz := gzipBytes(t, plain)
	zs := zstdBytes(t, plain)
	bad := gz[:len(gz)/2]
	budget := mem.NewBudget(512<<20, nil)

	var wg sync.WaitGroup
	for g := range 16 {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := range 20 {
				var src []byte
				var expectErr bool
				switch (id + i) % 4 {
				case 0:
					src = plain
				case 1:
					src = gz
				case 2:
					src = zs
				case 3:
					src = bad
					expectErr = true
				}
				s, err := Open(bytes.NewReader(src), "concurrent", Options{Budget: budget})
				if err != nil {
					if !expectErr {
						t.Errorf("unexpected Open error: %v", err)
					}
					continue
				}
				got, err := io.ReadAll(s)
				_ = s.Close()
				if expectErr {
					if err == nil {
						t.Errorf("expected read error for corrupt input")
					}
					continue
				}
				if err != nil || !bytes.Equal(got, plain) {
					t.Errorf("decoded mismatch: err=%v, len=%d", err, len(got))
				}
			}
		}(g)
	}
	wg.Wait()
	if budget.Used() != 0 {
		t.Fatalf("budget leaked after concurrent run: used=%d", budget.Used())
	}
}

func probeBinaryReference(sample []byte, atEOF bool) bool {
	if len(sample) == 0 {
		return false
	}
	bad := 0
	sampled := len(sample)
	for i := 0; i < len(sample); {
		b := sample[i]
		if b < 0x80 {
			if b == 0x00 {
				return true
			}
			if b < 0x20 && !isAllowedControl(b) {
				bad++
			}
			i++
			continue
		}
		r, size := utf8.DecodeRune(sample[i:])
		if r == utf8.RuneError && size == 1 {
			if !atEOF && len(sample)-i < utf8.UTFMax && !utf8.FullRune(sample[i:]) {
				sampled = i
				break
			}
			bad++
			i++
			continue
		}
		i += size
	}
	return sampled > 0 && bad*20 > sampled
}

func TestProbeBinaryMatchesReference(t *testing.T) {
	// Exhaustively check every byte value (0..255) adjacent to '\n' and other
	// bytes across all 32 lane positions to verify SWAR borrow math.
	buf := make([]byte, 64)
	for pos := range 32 {
		for b := range 256 {
			for i := range buf {
				buf[i] = 'a'
			}
			buf[pos] = byte(b)
			if pos+1 < len(buf) {
				buf[pos+1] = '\n'
			}
			if pos > 0 {
				buf[pos-1] = '\n'
			}
			for _, atEOF := range []bool{false, true} {
				got := probeBinary(buf, atEOF)
				want := probeBinaryReference(buf, atEOF)
				if got != want {
					t.Fatalf("pos=%d b=0x%02x atEOF=%v: got %v, want %v", pos, b, atEOF, got, want)
				}
			}
		}
	}

	// Verify random slices of varying lengths (0..128) against reference.
	rng := rand.New(rand.NewPCG(123, 456))
	for range 2000 {
		n := rng.IntN(129)
		s := make([]byte, n)
		for i := range s {
			if rng.IntN(10) == 0 {
				s[i] = byte(rng.IntN(256))
			} else {
				s[i] = byte(' ' + rng.IntN(95))
			}
		}
		for _, atEOF := range []bool{false, true} {
			if got, want := probeBinary(s, atEOF), probeBinaryReference(s, atEOF); got != want {
				t.Fatalf("len=%d atEOF=%v: got %v, want %v", n, atEOF, got, want)
			}
		}
	}
}

func FuzzOpen(f *testing.F) {
	plain := []byte("2026-01-01T00:00:00Z level=info msg=hello\n")
	f.Add(plain)
	f.Add(gzipBytes(f, plain))
	f.Add(zstdBytes(f, plain))
	f.Add([]byte("BZh91AY&SY"))
	f.Add([]byte{0x7F, 'E', 'L', 'F', 0, 0})
	f.Add([]byte("PAR1xxxx"))
	f.Add([]byte("%PDF-1.7\n"))

	f.Fuzz(func(t *testing.T, data []byte) {
		budget := mem.NewBudget(64<<20, nil)
		s, err := Open(bytes.NewReader(data), "fuzz", Options{
			MaxDecompressedBytes: 64 << 10,
			Budget:               budget,
		})
		if err == nil {
			_, _ = io.Copy(io.Discard, s)
			_ = s.Close()
		}
		if budget.Used() != 0 {
			t.Fatalf("budget leaked: used=%d", budget.Used())
		}
	})
}
