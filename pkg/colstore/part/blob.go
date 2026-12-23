// Package part implements the immutable columnar part: a sequence of
// self-contained blocks followed by a footer that indexes them.
package part

import (
	"encoding/binary"
	"errors"
	"sync"

	"github.com/klauspost/compress/zstd"
	"github.com/pierrec/lz4/v4"
)

// ErrCorrupt reports part bytes that do not decode.
var ErrCorrupt = errors.New("part: corrupt data")

// minCompressSize is the payload size below which setting up a decoder
// costs more time than the few bytes compression saves are worth.
const minCompressSize = 512

// sectionWindow is how far back the faster levels look for repeats.
const sectionWindow = 1 << 20

var (
	codecOnce sync.Once
	encoders  [3]*zstd.Encoder
	// literals holds, for the faster levels, an encoder that entropy-codes
	// the bytes of a zstd block in which it finds nothing to match; those
	// of encoders store them as they are.
	literals [3]*zstd.Encoder
	decoder  *zstd.Decoder
)

// literalShare is the share of a section, one in this many, that the
// faster levels must save before they are trusted to have found what there
// is to save: a section they shrink less is coded again by literals, which
// is kept when it saves that share. Random text of a small alphabet has
// nothing to match, and the faster levels store it as it is: of 256 KiB of
// 32-digit hexadecimal ids, the default level keeps 100% in 28 µs on one
// core and the literals 50.0% in 212 µs (the better level: 50.2% in
// 760 µs), and of base64 75%. Presence bitmaps that they shrink by a few
// percent stay as they are: on 10m OTel log events the coded bitmaps of
// a sparse column saved 4% and took 40% longer to read.
const literalShare = 8

// Level selects the compression effort of a part.
type Level uint8

const (
	// LevelFast favors write speed; it suits freshly flushed parts.
	LevelFast Level = iota
	// LevelCompact favors size; it suits merged parts that live long.
	LevelCompact
	// LevelFastest costs the least time; it suits parts that a merge
	// replaces soon.
	LevelFastest
)

func codecs() {
	codecOnce.Do(func() {
		// EncodeAll and DecodeAll are stateless and safe for concurrent use.
		// A section rarely exceeds the window, and every encoder state keeps
		// twice the window as history.
		window := zstd.WithWindowSize(sectionWindow)
		encoders[LevelFast], _ = zstd.NewWriter(nil, zstd.WithEncoderLevel(zstd.SpeedDefault), zstd.WithEncoderCRC(false), window)
		encoders[LevelCompact], _ = zstd.NewWriter(nil, zstd.WithEncoderLevel(zstd.SpeedBetterCompression), zstd.WithEncoderCRC(false))
		encoders[LevelFastest], _ = zstd.NewWriter(nil, zstd.WithEncoderLevel(zstd.SpeedFastest), zstd.WithEncoderCRC(false), window)
		lit := zstd.WithAllLitEntropyCompression(true)
		literals[LevelFast], _ = zstd.NewWriter(nil, zstd.WithEncoderLevel(zstd.SpeedDefault), zstd.WithEncoderCRC(false), window, lit)
		literals[LevelFastest], _ = zstd.NewWriter(nil, zstd.WithEncoderLevel(zstd.SpeedFastest), zstd.WithEncoderCRC(false), window, lit)
		decoder, _ = zstd.NewReader(nil, zstd.WithDecoderConcurrency(0))
	})
}

// Codec selects how the bytes of string and variant values are compressed.
type Codec uint8

const (
	// CodecZstd gives the smallest parts.
	CodecZstd Codec = iota
	// CodecLZ4 decodes several times faster and compresses less.
	CodecLZ4
	// CodecNone stores the bytes as they are.
	CodecNone
)

// How the payload of a section is stored, kept in the low bits of its head.
const (
	blobStored = 0
	blobZstd   = 1
	blobLZ4    = 2
	blobPacked = 3
)

// blobCodec compresses sections with one codec and reuses its buffers.
type blobCodec struct {
	codec Codec
	level Level
	lz    lz4.Compressor
	pack  packScratch
	// again holds a section coded a second time by literals.
	again []byte
}

// appendPackedBlob appends payload, strings of length stride laid end to
// end, as a packed section built in scratch, and reports whether it did;
// when it did not, dst is unchanged.
func (bc *blobCodec) appendPackedBlob(dst, payload []byte, stride int, scratch *[]byte) ([]byte, bool) {
	if len(payload) < minCompressSize {
		return dst, false
	}
	body, ok := appendSymbols((*scratch)[:0], payload, stride, &bc.pack)
	*scratch = body
	if !ok || len(body)+binary.MaxVarintLen32 >= len(payload) {
		return dst, false
	}
	dst = binary.AppendUvarint(dst, uint64(len(body))<<2|blobPacked)
	dst = binary.AppendUvarint(dst, uint64(len(payload)))

	return append(dst, body...), true
}

// appendPackedBlobWithLens appends payload, the non-empty strings whose
// lengths are lens (zeros mark empty strings), as a blobPacked section built
// in scratch. When lenOutliers == 0 it tries standard blobPacked first; if
// lenOutliers > 0 or rare symbols cause standard packing to decline, it falls
// back to outlier-tolerant packedExceptions (reporting usedExc == true).
func (bc *blobCodec) appendPackedBlobWithLens(dst, payload []byte, lens []int64, stride, lenOutliers int, scratch *[]byte) (out []byte, packed, usedExc bool) {
	if len(payload) < minCompressSize || stride <= 0 {
		return dst, false, false
	}
	if lenOutliers == 0 {
		if out, ok := bc.appendPackedBlob(dst, payload, stride, scratch); ok {
			return out, true, false
		}
	}
	body, ok := appendSymbolsWithOutliers((*scratch)[:0], payload, lens, stride, bc)
	*scratch = body
	if !ok || len(body)+binary.MaxVarintLen32 >= len(payload) {
		return dst, false, false
	}
	dst = binary.AppendUvarint(dst, uint64(len(body))<<2|blobPacked)
	dst = binary.AppendUvarint(dst, uint64(len(payload)))

	return append(dst, body...), true, true
}

// unpackers holds the scratch of packed sections being read.
var unpackers = sync.Pool{New: func() any { return new(packScratch) }}

// appendBlob appends payload as a length-prefixed section, compressed through
// scratch when that makes it smaller.
func (bc *blobCodec) appendBlob(dst, payload []byte, scratch *[]byte) []byte {
	if bc.codec != CodecNone && len(payload) >= minCompressSize {
		kind := uint64(blobZstd)
		if bc.codec == CodecLZ4 {
			kind = blobLZ4
			if n := lz4.CompressBlockBound(len(payload)); cap(*scratch) < n {
				*scratch = make([]byte, n)
			}
			// An incompressible payload reports zero bytes written.
			n, err := bc.lz.CompressBlock(payload, (*scratch)[:cap(*scratch)])
			if err != nil {
				n = 0
			}
			*scratch = (*scratch)[:n]
		} else {
			codecs()
			*scratch = encoders[bc.level].EncodeAll(payload, (*scratch)[:0])
			if lit, share := literals[bc.level], len(payload)/literalShare; lit != nil && len(*scratch) > len(payload)-share {
				bc.again = lit.EncodeAll(payload, bc.again[:0])
				if len(bc.again) <= len(payload)-share {
					*scratch, bc.again = bc.again, *scratch
				}
			}
		}
		if c := *scratch; len(c) != 0 && len(c)+binary.MaxVarintLen32 < len(payload) {
			dst = binary.AppendUvarint(dst, uint64(len(c))<<2|kind)
			dst = binary.AppendUvarint(dst, uint64(len(payload)))

			return append(dst, c...)
		}
	}
	dst = binary.AppendUvarint(dst, uint64(len(payload))<<2|blobStored)

	return append(dst, payload...)
}

// readBlob returns the payload of the section at the start of src and the
// bytes after it; stored reports a payload that aliases src instead of living
// in buf.
func readBlob(src []byte, buf *[]byte) (payload, rest []byte, stored bool, err error) {
	head, n := binary.Uvarint(src)
	if n <= 0 {
		return nil, nil, false, ErrCorrupt
	}
	src = src[n:]
	size, kind := head>>2, head&3
	if kind == blobStored {
		if size > uint64(len(src)) {
			return nil, nil, false, ErrCorrupt
		}

		return src[:size], src[size:], true, nil
	}
	// A caller that gives no room for decoded bytes reads stored sections
	// alone.
	if buf == nil {
		return nil, nil, false, ErrCorrupt
	}
	rawLen, n := binary.Uvarint(src)
	if n <= 0 || size > uint64(len(src)-n) || rawLen > maxSectionSize {
		return nil, nil, false, ErrCorrupt
	}
	src = src[n:]
	if cap(*buf) < int(rawLen) {
		*buf = make([]byte, 0, rawLen)
	}
	var out []byte
	switch kind {
	case blobZstd:
		codecs()
		var derr error
		if out, derr = decoder.DecodeAll(src[:size], (*buf)[:0]); derr != nil {
			return nil, nil, false, ErrCorrupt
		}
	case blobLZ4:
		got, derr := lz4.UncompressBlock(src[:size], (*buf)[:rawLen])
		if derr != nil {
			return nil, nil, false, ErrCorrupt
		}
		out = (*buf)[:got]
	case blobPacked:
		scratch := unpackers.Get().(*packScratch)
		var derr error
		out, derr = readSymbols((*buf)[:0], src[:size], int(rawLen), scratch)
		unpackers.Put(scratch)
		if derr != nil {
			return nil, nil, false, ErrCorrupt
		}
	default:
		return nil, nil, false, ErrCorrupt
	}
	if uint64(len(out)) != rawLen {
		return nil, nil, false, ErrCorrupt
	}
	*buf = out

	return out, src[size:], false, nil
}

const maxSectionSize = 1 << 30
