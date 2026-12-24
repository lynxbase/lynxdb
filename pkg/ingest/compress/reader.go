package compress

import (
	"bufio"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"path/filepath"
	"strings"
	"sync"
	"unicode/utf8"

	"github.com/klauspost/compress/gzip"
	"github.com/klauspost/compress/zstd"

	"github.com/lynxbase/lynxdb/pkg/ingest/limits"
	"github.com/lynxbase/lynxdb/pkg/ingest/parquet"
	"github.com/lynxbase/lynxdb/pkg/mem"
)

// Codec identifies the stream compression format detected or forced by Open.
type Codec uint8

const (
	CodecNone Codec = iota
	CodecGzip
	CodecZstd
)

// String returns the canonical lowercase codec name.
func (c Codec) String() string {
	switch c {
	case CodecGzip:
		return "gzip"
	case CodecZstd:
		return "zstd"
	default:
		return "none"
	}
}

var (
	// ErrUnsupportedCompression reports a recognized but unsupported
	// compression header (bzip2, xz, zip, or lz4).
	ErrUnsupportedCompression = errors.New("unsupported compression format")
	// ErrBinaryInput reports non-text binary content rejected before ingest.
	ErrBinaryInput = errors.New("binary input")
	// ErrCompressedParquet reports a Parquet stream wrapped inside gzip or zstd.
	ErrCompressedParquet = errors.New("compressed Parquet input")
)

const (
	peekBufSize       = 64 << 10
	probeBytes        = 8 << 10
	gzipWorkingBytes  = 64 << 10
	zstdMinWindow     = 64 << 10
	zstdDefaultWindow = 8 << 20
	zstdMaxWindow     = 32 << 20
)

var (
	probePool = sync.Pool{
		New: func() any {
			return new([probeBytes]byte)
		},
	}
	bufioPool = sync.Pool{
		New: func() any {
			return bufio.NewReaderSize(nil, peekBufSize)
		},
	}
	gzipPool = sync.Pool{
		New: func() any {
			return new(gzip.Reader)
		},
	}
	zstdPool = sync.Pool{
		New: func() any {
			d, err := zstd.NewReader(
				nil,
				zstd.WithDecoderConcurrency(1),
				zstd.WithDecoderMaxWindow(zstdMaxWindow),
			)
			if err != nil {
				panic(err)
			}
			return d
		},
	}
)

// Options configures stream decompression, binary rejection, and memory accounting.
type Options struct {
	// Forced overrides magic detection when non-zero (e.g. an explicit
	// --compression flag in CLI or bulk load callers, #193).
	Forced Codec
	// MaxDecompressedBytes caps total decompressed output (0 = unlimited for
	// CLI/load; set to the server decompressed body limit for HTTP push).
	MaxDecompressedBytes int64
	// MaxDecompressedSetting optionally names the configuration setting included
	// in limits.TooLargeError when MaxDecompressedBytes is exceeded.
	MaxDecompressedSetting string
	// AllowBinary disables the 8 KiB binary-input probe and known binary magic
	// rejections (for explicit raw-byte overrides).
	AllowBinary bool
	// Budget charges pooled decoder window and read buffer bytes against pkg/mem.Budget.
	Budget *mem.Budget
}

// Stream wraps an input reader with transparent gzip/zstd decompression and
// binary rejection. Callers must call Close to return pooled decoders and
// release Budget reservations.
type Stream struct {
	io.Reader
	Codec     Codec
	IsParquet bool

	outerPeek   *[probeBytes]byte // borrowed from probePool when non-nil
	innerPeek   *[probeBytes]byte // borrowed from probePool when non-nil
	outerBuf    *bufio.Reader     // borrowed from bufioPool when non-nil (compressed streams only)
	gzipReader  *gzip.Reader      // borrowed from gzipPool when non-nil
	zstdReader  *zstd.Decoder     // borrowed from zstdPool when non-nil
	outerPrefix prefixReader
	innerPrefix prefixReader
	acct        mem.Account
	dec         decodeReader
	closed      bool
}

// Close resets and returns any pooled readers/decoders and releases Budget
// reservations. Close is idempotent and does not close the underlying reader
// passed to Open.
func (s *Stream) Close() error {
	if s == nil || s.closed {
		return nil
	}
	s.closed = true
	s.Reader = nil
	s.dec.r = nil
	s.outerPrefix = prefixReader{}
	s.innerPrefix = prefixReader{}

	if s.innerPeek != nil {
		probePool.Put(s.innerPeek)
		s.innerPeek = nil
	}
	if s.gzipReader != nil {
		_ = s.gzipReader.Reset(nil)
		gzipPool.Put(s.gzipReader)
		s.gzipReader = nil
	}
	if s.zstdReader != nil {
		_ = s.zstdReader.Reset(nil)
		zstdPool.Put(s.zstdReader)
		s.zstdReader = nil
	}
	if s.outerBuf != nil {
		s.outerBuf.Reset(nil)
		bufioPool.Put(s.outerBuf)
		s.outerBuf = nil
	}
	if s.outerPeek != nil {
		probePool.Put(s.outerPeek)
		s.outerPeek = nil
	}
	s.acct.ReleaseAll()
	return nil
}

// Open inspects the start of r to detect gzip, zstd, Parquet, unsupported
// compression, or binary content, returning a streaming reader positioned at
// the start of the (uncompressed) payload. After the initial 8 KiB probe
// window is consumed, plain streams read directly from r without double
// buffering.
func Open(r io.Reader, name string, opts Options) (*Stream, error) {
	s := &Stream{
		acct: mem.NewAccount(opts.Budget, "compress"),
	}

	var (
		head  []byte
		atEOF bool
		br    *bufio.Reader
	)
	if existing, ok := r.(*bufio.Reader); ok && existing.Size() >= probeBytes {
		var peekErr error
		head, peekErr = existing.Peek(probeBytes)
		if peekErr != nil && !errors.Is(peekErr, io.EOF) {
			s.Close()
			return nil, wrapName(name, peekErr)
		}
		atEOF = errors.Is(peekErr, io.EOF)
		br = existing
	} else {
		if err := s.acct.ReserveNow(probeBytes); err != nil {
			s.Close()
			return nil, wrapName(name, err)
		}
		buf := probePool.Get().(*[probeBytes]byte)
		s.outerPeek = buf
		n, eof, readErr := readProbe(r, buf[:])
		if readErr != nil {
			s.Close()
			return nil, wrapName(name, readErr)
		}
		head = buf[:n]
		atEOF = eof
		s.outerPrefix = prefixReader{r: r, buf: head, eof: atEOF}
	}

	passThrough := func() io.Reader {
		if br != nil {
			return br
		}
		return &s.outerPrefix
	}

	codec := opts.Forced
	if codec == CodecNone {
		kind, detail := classifyMagic(head)
		switch kind {
		case magicGzip:
			codec = CodecGzip
		case magicZstd:
			codec = CodecZstd
		case magicParquet:
			s.Reader = passThrough()
			s.IsParquet = true
			return s, nil
		case magicUnsupported:
			s.Close()
			return nil, fmt.Errorf("%s%w %q (supported: gzip, zstd)", namePrefix(name), ErrUnsupportedCompression, detail)
		case magicBinary:
			if !opts.AllowBinary {
				s.Close()
				return nil, fmt.Errorf("%s%w (%s)", namePrefix(name), ErrBinaryInput, detail)
			}
			s.Reader = passThrough()
			return s, nil
		default:
			if !opts.AllowBinary && probeBinary(head, atEOF) {
				s.Close()
				return nil, fmt.Errorf("%s%w: non-text bytes in stream", namePrefix(name), ErrBinaryInput)
			}
			s.Reader = passThrough()
			return s, nil
		}
	}

	s.Codec = codec

	// Compressed decoders benefit from a 64 KiB buffered reader (also satisfies
	// flate.Reader / io.ByteReader for gzip.Reader so gzip allocates no internal buffer).
	var decCharge int64
	if br == nil {
		decCharge += peekBufSize
	}
	switch codec {
	case CodecGzip:
		decCharge += gzipWorkingBytes + probeBytes
	case CodecZstd:
		decCharge += zstdWindowCharge(head) + probeBytes
	default:
		s.Close()
		return nil, fmt.Errorf("%s%w (%d)", namePrefix(name), ErrUnsupportedCompression, codec)
	}
	if err := s.acct.ReserveNow(decCharge); err != nil {
		s.Close()
		return nil, wrapName(name, err)
	}

	if br == nil {
		br = bufioPool.Get().(*bufio.Reader)
		br.Reset(&s.outerPrefix)
		s.outerBuf = br
	}

	var rawDecoded io.Reader
	switch codec {
	case CodecGzip:
		gr := gzipPool.Get().(*gzip.Reader)
		s.gzipReader = gr
		if err := gr.Reset(br); err != nil {
			s.Close()
			return nil, wrapName(name, err)
		}
		gr.Multistream(true)
		rawDecoded = gr
	case CodecZstd:
		zd := zstdPool.Get().(*zstd.Decoder)
		s.zstdReader = zd
		if err := zd.Reset(br); err != nil {
			s.Close()
			return nil, wrapName(name, err)
		}
		rawDecoded = zd
	}

	var innerSrc io.Reader = rawDecoded
	if opts.MaxDecompressedBytes > 0 || name != "" {
		s.dec = decodeReader{
			r:       rawDecoded,
			name:    name,
			codec:   codec,
			limit:   opts.MaxDecompressedBytes,
			setting: opts.MaxDecompressedSetting,
		}
		innerSrc = &s.dec
	}

	innerBuf := probePool.Get().(*[probeBytes]byte)
	s.innerPeek = innerBuf
	m, innerEOF, innerErr := readProbe(innerSrc, innerBuf[:])
	if innerErr != nil {
		s.Close()
		return nil, innerErr
	}
	innerHead := innerBuf[:m]

	innerKind, innerDetail := classifyMagic(innerHead)
	switch innerKind {
	case magicParquet:
		s.Close()
		return nil, fmt.Errorf("%s%w: Parquet is already block-compressed; decompress or load raw .parquet", namePrefix(name), ErrCompressedParquet)
	case magicUnsupported:
		s.Close()
		return nil, fmt.Errorf("%s%w %q (supported: gzip, zstd)", namePrefix(name), ErrUnsupportedCompression, innerDetail)
	case magicBinary:
		if !opts.AllowBinary {
			s.Close()
			return nil, fmt.Errorf("%s%w (%s)", namePrefix(name), ErrBinaryInput, innerDetail)
		}
	default:
		if !opts.AllowBinary && probeBinary(innerHead, innerEOF) {
			s.Close()
			return nil, fmt.Errorf("%s%w: non-text bytes in stream", namePrefix(name), ErrBinaryInput)
		}
	}

	s.innerPrefix = prefixReader{r: innerSrc, buf: innerHead, eof: innerEOF}
	s.Reader = &s.innerPrefix
	return s, nil
}

// StripExtension removes a recognized outer compression extension (.gz, .gzip,
// .zst, .zstd, case-insensitive) from path and returns the inner path together
// with the extension's codec. When path has no recognized compression suffix,
// it returns (path, CodecNone).
func StripExtension(path string) (innerPath string, extCodec Codec) {
	if path == "" {
		return "", CodecNone
	}
	ext := filepath.Ext(path)
	if ext == "" {
		return path, CodecNone
	}
	base := filepath.Base(path)
	if len(base) <= len(ext) {
		return path, CodecNone
	}
	switch strings.ToLower(ext) {
	case ".gz", ".gzip":
		return path[:len(path)-len(ext)], CodecGzip
	case ".zst", ".zstd":
		return path[:len(path)-len(ext)], CodecZstd
	default:
		return path, CodecNone
	}
}

type magicKind uint8

const (
	magicUnknown magicKind = iota
	magicGzip
	magicZstd
	magicParquet
	magicUnsupported
	magicBinary
)

func classifyMagic(head []byte) (magicKind, string) {
	n := len(head)
	if n < 2 {
		return magicUnknown, ""
	}
	if head[0] == 0x1F && head[1] == 0x8B {
		return magicGzip, "gzip"
	}
	if n >= 4 {
		switch {
		case head[0] == 0x28 && head[1] == 0xB5 && head[2] == 0x2F && head[3] == 0xFD:
			return magicZstd, "zstd"
		case parquet.IsParquet(head):
			return magicParquet, "parquet"
		case head[0] == 0x04 && head[1] == 0x22 && head[2] == 0x4D && head[3] == 0x18:
			return magicUnsupported, "lz4"
		case head[0] == 0x50 && head[1] == 0x4B &&
			((head[2] == 0x03 && head[3] == 0x04) ||
				(head[2] == 0x05 && head[3] == 0x06) ||
				(head[2] == 0x07 && head[3] == 0x08)):
			return magicUnsupported, "zip"
		case head[0] == 0x7F && head[1] == 0x45 && head[2] == 0x4C && head[3] == 0x46:
			return magicBinary, "ELF"
		case head[0] == 0x89 && head[1] == 0x50 && head[2] == 0x4E && head[3] == 0x47:
			return magicBinary, "PNG"
		case head[0] == 0x25 && head[1] == 0x50 && head[2] == 0x44 && head[3] == 0x46:
			return magicBinary, "PDF"
		}
	}
	if n >= 6 &&
		head[0] == 0xFD && head[1] == 0x37 && head[2] == 0x7A &&
		head[3] == 0x58 && head[4] == 0x5A && head[5] == 0x00 {
		return magicUnsupported, "xz"
	}
	if n >= 3 {
		if head[0] == 0x42 && head[1] == 0x5A && head[2] == 0x68 &&
			(n == 3 || (head[3] >= '1' && head[3] <= '9')) {
			return magicUnsupported, "bzip2"
		}
		if head[0] == 0xFF && head[1] == 0xD8 && head[2] == 0xFF {
			return magicBinary, "JPEG"
		}
	}
	return magicUnknown, ""
}

// probeBinary reports whether sample looks like non-text binary data.
// Any NUL byte (0x00) rejects immediately. Otherwise, non-whitespace control
// bytes (< 0x20 excluding \t, \n, \v, \f, \r, and 0x1B ANSI escape) plus
// invalid UTF-8 bytes exceeding 5% of sampled bytes reject as binary.
func probeBinary(sample []byte, atEOF bool) bool {
	n := len(sample)
	if n == 0 {
		return false
	}

	const (
		hiMask   = 0x8080808080808080
		spMask   = 0x2020202020202020
		lfMask   = 0x0A0A0A0A0A0A0A0A
		onesMask = 0x0101010101010101
	)

	bad := 0
	sampled := n
	i := 0

	// Fast SWAR path: validate 32 bytes (4x uint64) per iteration for printable
	// ASCII [0x20, 0x7F] plus '\n' (0x0A). When all high bits are 0, masking
	// '\n' via XOR+borrow only ever sets bit 7 on 0x0A ('\n') or 0x0B ('\v'),
	// both of which are allowed control bytes, then ORing (mask>>2) maps them
	// into [0x20, 0x7F] before the < 0x20 borrow test.
	for i+32 <= n {
		b := sample[i : i+32 : i+32]
		w0 := binary.LittleEndian.Uint64(b[0:8])
		w1 := binary.LittleEndian.Uint64(b[8:16])
		w2 := binary.LittleEndian.Uint64(b[16:24])
		w3 := binary.LittleEndian.Uint64(b[24:32])
		if ((w0 | w1 | w2 | w3) & hiMask) != 0 {
			break
		}
		x0 := w0 ^ lfMask
		x1 := w1 ^ lfMask
		x2 := w2 ^ lfMask
		x3 := w3 ^ lfMask
		m0 := w0 | (((x0 - onesMask) &^ x0 & hiMask) >> 2)
		m1 := w1 | (((x1 - onesMask) &^ x1 & hiMask) >> 2)
		m2 := w2 | (((x2 - onesMask) &^ x2 & hiMask) >> 2)
		m3 := w3 | (((x3 - onesMask) &^ x3 & hiMask) >> 2)
		if (((m0 - spMask) | (m1 - spMask) | (m2 - spMask) | (m3 - spMask)) & hiMask) != 0 {
			break
		}
		i += 32
	}

	for i < n {
		if i+8 <= n {
			w := binary.LittleEndian.Uint64(sample[i : i+8])
			if (w & hiMask) == 0 {
				x := w ^ lfMask
				m := w | (((x - onesMask) &^ x & hiMask) >> 2)
				if ((m - spMask) & hiMask) == 0 {
					i += 8
					continue
				}
				for _, b := range sample[i : i+8] {
					if b >= 0x20 {
						continue
					}
					if b == 0x00 {
						return true
					}
					if !isAllowedControl(b) {
						bad++
					}
				}
				i += 8
				continue
			}
		}

		b := sample[i]
		if b < 0x80 {
			if b >= 0x20 {
				i++
				continue
			}
			if b == 0x00 {
				return true
			}
			if !isAllowedControl(b) {
				bad++
			}
			i++
			continue
		}

		r, size := utf8.DecodeRune(sample[i:])
		if r == utf8.RuneError && size == 1 {
			// A valid multi-byte UTF-8 character can straddle the end of the
			// 8 KiB probe window when more bytes remain in the stream.
			if !atEOF && n-i < utf8.UTFMax && !utf8.FullRune(sample[i:]) {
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

func isAllowedControl(b byte) bool {
	// \t (0x09), \n (0x0A), \v (0x0B), \f (0x0C), \r (0x0D), ESC (0x1B).
	return (b >= '\t' && b <= '\r') || b == 0x1B
}

func zstdWindowCharge(head []byte) int64 {
	var hdr zstd.Header
	if err := hdr.Decode(head); err != nil {
		return zstdDefaultWindow
	}
	var w uint64
	switch {
	case hdr.SingleSegment && hdr.HasFCS:
		w = min(hdr.FrameContentSize, zstdDefaultWindow)
	case hdr.WindowSize > 0:
		w = min(hdr.WindowSize, zstdMaxWindow)
	default:
		return zstdDefaultWindow
	}
	if w < zstdMinWindow {
		return zstdMinWindow
	}
	return int64(w)
}

type prefixReader struct {
	r   io.Reader
	buf []byte
	pos int
	eof bool
}

func (p *prefixReader) Read(dst []byte) (int, error) {
	if p.pos < len(p.buf) {
		n := copy(dst, p.buf[p.pos:])
		p.pos += n
		if p.pos == len(p.buf) && p.eof {
			return n, io.EOF
		}
		return n, nil
	}
	if p.eof {
		return 0, io.EOF
	}
	return p.r.Read(dst)
}

func readProbe(r io.Reader, buf []byte) (int, bool, error) {
	n := 0
	for n < len(buf) {
		k, err := r.Read(buf[n:])
		n += k
		if err == io.EOF {
			return n, true, nil
		}
		if err != nil {
			return n, false, err
		}
	}
	return n, false, nil
}

type decodeReader struct {
	r       io.Reader
	name    string
	setting string
	limit   int64
	read    int64
	tooBig  *limits.TooLargeError
	codec   Codec
}

func (d *decodeReader) Read(p []byte) (int, error) {
	if d.limit <= 0 {
		n, err := d.r.Read(p)
		if err != nil && err != io.EOF {
			return n, wrapName(d.name, err)
		}
		return n, err
	}

	if d.tooBig != nil {
		return 0, wrapName(d.name, d.tooBig)
	}
	if d.read >= d.limit {
		var one [1]byte
		n, err := d.r.Read(one[:])
		if n > 0 {
			return 0, d.exceeded()
		}
		if err != nil && err != io.EOF {
			return 0, wrapName(d.name, err)
		}
		return 0, err
	}

	remaining := d.limit - d.read
	if int64(len(p)) > remaining+1 {
		p = p[:remaining+1]
	}
	n, err := d.r.Read(p)
	if n > 0 {
		if d.read+int64(n) > d.limit {
			return 0, d.exceeded()
		}
		d.read += int64(n)
	}
	if err != nil && err != io.EOF {
		return n, wrapName(d.name, err)
	}
	return n, err
}

func (d *decodeReader) exceeded() error {
	d.tooBig = &limits.TooLargeError{
		Stage:    limits.StageDecompressed,
		Encoding: d.codec.String(),
		Limit:    d.limit,
		Setting:  d.setting,
	}
	return wrapName(d.name, d.tooBig)
}

func namePrefix(name string) string {
	if name == "" {
		return ""
	}
	return name + ": "
}

func wrapName(name string, err error) error {
	if name == "" {
		return err
	}
	return fmt.Errorf("%s: %w", name, err)
}
