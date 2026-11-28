package wordexp

import (
	"sync"

	"github.com/klauspost/compress/zstd"
)

// The codec of LynxDB's fresh parts: zstd at its default level with a window
// of 1 MiB and no checksum, as package part sets it up.
var (
	codecOnce sync.Once
	encoder   *zstd.Encoder
	decoder   *zstd.Decoder
)

func codecs() {
	codecOnce.Do(func() {
		encoder, _ = zstd.NewWriter(nil, zstd.WithEncoderLevel(zstd.SpeedDefault), zstd.WithEncoderCRC(false), zstd.WithWindowSize(1<<20))
		decoder, _ = zstd.NewReader(nil, zstd.WithDecoderConcurrency(0))
	})
}

// compress appends the zstd frame of src to dst.
func compress(dst, src []byte) []byte {
	codecs()

	return encoder.EncodeAll(src, dst)
}

// decompress appends the bytes of the frame src to dst.
func decompress(dst, src []byte) []byte {
	codecs()
	out, err := decoder.DecodeAll(src, dst)
	if err != nil {
		panic(err)
	}

	return out
}
