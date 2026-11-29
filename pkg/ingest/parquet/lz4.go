package parquet

import (
	"encoding/binary"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"unsafe"

	"github.com/parquet-go/parquet-go"
	"github.com/parquet-go/parquet-go/compress"
	"github.com/parquet-go/parquet-go/format"
	"github.com/pierrec/lz4/v4"
)

// hadoopLZ4 decodes the deprecated LZ4 codec of the format. Hadoop, and so
// parquet-mr and Spark, write it as frames of a big-endian uncompressed
// size, a big-endian compressed size and an LZ4 block; some older writers
// wrote one bare block, which is read when the frames do not add up, as
// Arrow does.
type hadoopLZ4 struct{}

func (hadoopLZ4) String() string { return "LZ4" }

func (hadoopLZ4) CompressionCodec() format.CompressionCodec { return format.Lz4 }

func (hadoopLZ4) Encode(dst, _ []byte) ([]byte, error) {
	return dst, errors.New("parquet: the reader does not write LZ4")
}

// Decode takes in dst the room of the page's uncompressed size, which the
// library gives it from the page header, and decodes into no more.
func (hadoopLZ4) Decode(dst, src []byte) ([]byte, error) {
	if out, ok := decodeFrames(dst[:0], src, cap(dst)); ok {
		return out, nil
	}
	n, err := lz4.UncompressBlock(src, dst[:cap(dst)])
	if err != nil {
		return dst[:0], fmt.Errorf("parquet: LZ4 page: %w", err)
	}

	return dst[:n], nil
}

// decodeFrames decodes src as Hadoop frames of at most room bytes in all,
// and reports false when it is not made of them.
func decodeFrames(dst, src []byte, room int) ([]byte, bool) {
	for len(src) > 0 {
		if len(src) < 8 {
			return dst, false
		}
		size, packed := int(binary.BigEndian.Uint32(src)), int(binary.BigEndian.Uint32(src[4:]))
		src = src[8:]
		if packed > len(src) || size > room-len(dst) {
			return dst, false
		}
		at := len(dst)
		dst = slices.Grow(dst, size)[:at+size]
		n, err := lz4.UncompressBlock(src[:packed], dst[at:])
		if err != nil || n != size {
			return dst, false
		}
		src = src[packed:]
	}

	return dst, true
}

// useHadoopLZ4 has the columns of pf that hold LZ4 pages decode them.
// parquet-go knows the codec by number but cannot decode it, and keeps the
// codec of each column in a field of its own that has no setter: the field
// is set through reflection, and a file with such columns fails to open
// once a release of the library no longer has it.
func useHadoopLZ4(pf *parquet.File) error {
	md := pf.Metadata()
	lz4Columns := map[int]bool{}
	// The library takes the codec of a column from its first chunk.
	if len(md.RowGroups) > 0 {
		for i, cc := range md.RowGroups[0].Columns {
			if cc.MetaData.Codec == format.Lz4 {
				lz4Columns[i] = true
			}
		}
	}
	if len(lz4Columns) == 0 {
		return nil
	}
	codec := reflect.ValueOf(compress.Codec(hadoopLZ4{}))
	var set func(c *parquet.Column) error
	set = func(c *parquet.Column) error {
		if !c.Leaf() {
			for _, child := range c.Columns() {
				if err := set(child); err != nil {
					return err
				}
			}

			return nil
		}
		if !lz4Columns[c.Index()] {
			return nil
		}
		field := reflect.ValueOf(c).Elem().FieldByName("compression")
		if !field.IsValid() || field.Type() != reflect.TypeFor[compress.Codec]() {
			return errors.New("parquet: this build cannot read the LZ4 codec")
		}
		reflect.NewAt(field.Type(), unsafe.Pointer(field.UnsafeAddr())).Elem().Set(codec)

		return nil
	}

	return set(pf.Root())
}
