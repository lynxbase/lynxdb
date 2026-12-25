package objstore

import (
	"bytes"
	"context"
	"testing"
)

func BenchmarkLocalFSStore(b *testing.B) {
	ctx := context.Background()
	st, err := NewLocalFSStore(b.TempDir())
	if err != nil {
		b.Fatal(err)
	}
	defer func() { _ = st.Close() }()

	payload := bytes.Repeat([]byte("LXIX-sidecar-hotcache-block-"), 1024) // 28 KiB
	key := "v1/00a4/sidecar_sample.lxidx"
	if _, err := st.PutIfNoneMatch(ctx, key, bytes.NewReader(payload), PutOptions{ContentLength: int64(len(payload))}); err != nil {
		b.Fatal(err)
	}

	b.Run("LocalPath", func(b *testing.B) {
		b.ReportAllocs()
		var sink int
		for b.Loop() {
			p, err := st.LocalPath(key)
			if err != nil {
				b.Fatal(err)
			}
			sink += len(p)
		}
		_ = sink
	})

	b.Run("GetRange_4KiB", func(b *testing.B) {
		dst := make([]byte, 4096)
		rng := ByteRange{Offset: 0, Length: 4096}
		b.ReportAllocs()
		b.SetBytes(4096)
		var sink int
		for b.Loop() {
			n, err := st.GetRange(ctx, key, rng, dst, GetOptions{})
			if err != nil {
				b.Fatal(err)
			}
			sink += n
		}
		_ = sink
	})
}
