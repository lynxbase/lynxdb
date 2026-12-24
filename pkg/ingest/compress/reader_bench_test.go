package compress

import (
	"bytes"
	"io"
	"testing"

	"github.com/klauspost/compress/gzip"
	"github.com/klauspost/compress/zstd"

	"github.com/lynxbase/lynxdb/internal/benchdata"
)

func BenchmarkProbeBinary(b *testing.B) {
	ascii := bytes.Repeat([]byte("2026-01-02T03:04:05Z level=INFO host=web-01 status=200 msg=\"request ok\"\n"), 120)[:probeBytes]
	utf8Sample := bytes.Repeat([]byte("2026-01-02T03:04:05Z level=INFO msg=\"ユーザー接続成功 ok\"\n"), 160)[:probeBytes]
	binarySample := bytes.Clone(ascii)
	binarySample[probeBytes-1] = 0x00

	for _, tc := range []struct {
		name   string
		sample []byte
	}{
		{"ascii_8k", ascii},
		{"utf8_8k", utf8Sample},
		{"nul_end_8k", binarySample},
	} {
		b.Run(tc.name, func(b *testing.B) {
			b.SetBytes(int64(len(tc.sample)))
			b.ReportAllocs()
			for b.Loop() {
				_ = probeBinary(tc.sample, false)
			}
		})
	}
}

func BenchmarkOpenRead(b *testing.B) {
	data := benchdata.New(1, 1<<20).Append(nil, 40000)

	var gz, zs bytes.Buffer
	gw := gzip.NewWriter(&gz)
	_, _ = gw.Write(data)
	_ = gw.Close()
	zw, err := zstd.NewWriter(&zs)
	if err != nil {
		b.Fatal(err)
	}
	_, _ = zw.Write(data)
	_ = zw.Close()

	cases := []struct {
		name    string
		payload []byte
	}{
		{"plain", data},
		{"gzip", gz.Bytes()},
		{"zstd", zs.Bytes()},
	}

	for _, tc := range cases {
		b.Run(tc.name, func(b *testing.B) {
			b.SetBytes(int64(len(data)))
			b.ReportAllocs()
			buf := make([]byte, 64<<10)
			for b.Loop() {
				s, err := Open(bytes.NewReader(tc.payload), tc.name, Options{})
				if err != nil {
					b.Fatal(err)
				}
				n, err := io.CopyBuffer(io.Discard, s, buf)
				if err != nil || n != int64(len(data)) {
					b.Fatalf("read %d bytes: %v", n, err)
				}
				_ = s.Close()
			}
		})
	}
}

func BenchmarkOpenReadParallel(b *testing.B) {
	data := benchdata.New(1, 1<<20).Append(nil, 20000)

	var gz, zs bytes.Buffer
	gw := gzip.NewWriter(&gz)
	_, _ = gw.Write(data)
	_ = gw.Close()
	zw, err := zstd.NewWriter(&zs)
	if err != nil {
		b.Fatal(err)
	}
	_, _ = zw.Write(data)
	_ = zw.Close()

	cases := []struct {
		name    string
		payload []byte
	}{
		{"plain", data},
		{"gzip", gz.Bytes()},
		{"zstd", zs.Bytes()},
	}

	for _, tc := range cases {
		b.Run(tc.name, func(b *testing.B) {
			b.SetBytes(int64(len(data)))
			b.ReportAllocs()
			b.RunParallel(func(pb *testing.PB) {
				buf := make([]byte, 64<<10)
				for pb.Next() {
					s, err := Open(bytes.NewReader(tc.payload), tc.name, Options{})
					if err != nil {
						b.Error(err)
						return
					}
					n, err := io.CopyBuffer(io.Discard, s, buf)
					if err != nil || n != int64(len(data)) {
						b.Errorf("read %d bytes: %v", n, err)
						_ = s.Close()
						return
					}
					_ = s.Close()
				}
			})
		})
	}
}
