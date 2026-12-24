package wal

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"sync"
	"sync/atomic"
	"testing"
)

func makeBenchPayload(size int) []byte {
	line := []byte(`{"ts":1700000000000000000,"level":"info","service":"checkout","host":"node-01","msg":"order processed successfully","latency_ms":12.4,"status":200}` + "\n")
	reps := max(1, (size+len(line)-1)/len(line))
	buf := bytes.Repeat(line, reps)
	if len(buf) > size {
		if nl := bytes.LastIndexByte(buf[:size], '\n'); nl > 0 {
			buf = buf[:nl+1]
		}
	}
	return buf
}

// BenchmarkLocalWALGroupCommit measures group-committed local NVMe WAL
// throughput, latency, and allocations across 1, 16, 64, and 256 concurrent
// writers with 1 KiB, 64 KiB, and 1 MiB payloads.
func BenchmarkLocalWALGroupCommit(b *testing.B) {
	writerCounts := []int{1, 16, 64, 256}
	payloadSizes := []struct {
		name string
		size int
	}{
		{"1KiB", 1 << 10},
		{"64KiB", 64 << 10},
		{"1MiB", 1 << 20},
	}

	for _, ps := range payloadSizes {
		payload := makeBenchPayload(ps.size)
		for _, writers := range writerCounts {
			name := fmt.Sprintf("payload=%s/writers=%d", ps.name, writers)
			b.Run(name, func(b *testing.B) {
				dir := b.TempDir()
				w, err := OpenLocal(LocalConfig{
					Dir:            dir,
					BatchBytes:     DefaultLocalBatchBytes,
					CommitInterval: DefaultLocalCommitInterval,
					SegmentBytes:   DefaultLocalSegmentBytes,
					Codec:          CodecLZ4,
				})
				if err != nil {
					b.Fatal(err)
				}
				defer w.Close()

				b.SetBytes(int64(len(payload)))
				b.ReportAllocs()
				b.ResetTimer()

				var next atomic.Int64
				target := int64(b.N)
				var wg sync.WaitGroup
				wg.Add(writers)
				for g := range writers {
					idx := fmt.Sprintf("idx_%d", g%8)
					go func(index string) {
						defer wg.Done()
						ctx := context.Background()
						rec := Record{
							Index: index,
							AtNS:  1700000000000000000,
							Lines: payload,
						}
						for next.Add(1) <= target {
							if _, err := w.Append(ctx, rec); err != nil {
								b.Error(err)
								return
							}
						}
					}(idx)
				}
				wg.Wait()
				b.StopTimer()
				_ = w.Close()
				_ = os.RemoveAll(dir)
			})
		}
	}
}

func BenchmarkFrameEncodeDecodeLZ4(b *testing.B) {
	payload := makeBenchPayload(64 << 10)
	recs := make([]Record, 16)
	seqs := make([]uint64, 16)
	for i := range recs {
		seqs[i] = uint64(i + 1)
		recs[i] = Record{Index: "logs", AtNS: 1700000000000000000, Lines: payload}
	}

	b.Run("Encode", func(b *testing.B) {
		var comp = new(struct {
			staged []byte
			frame  []byte
		})
		comp.staged = make([]byte, payloadPrefixReserve, (1<<20)+payloadPrefixReserve)
		comp.frame = make([]byte, 0, 1<<20)
		b.SetBytes(int64(len(payload) * len(recs)))
		b.ReportAllocs()
		for b.Loop() {
			comp.staged = comp.staged[:payloadPrefixReserve]
			for i := range recs {
				comp.staged = appendRecordPayload(comp.staged, 1, seqs[i], recs[i])
			}
			raw := finalizeRawPayload(comp.staged, uint64(len(recs)))
			var err error
			comp.frame, err = encodeFrameFromRaw(comp.frame[:0], raw, CodecLZ4, 1, 16, 1700000000000000000, nil, nil)
			if err != nil {
				b.Fatal(err)
			}
		}
	})

	frame, err := EncodeFrame(nil, CodecLZ4, seqs, recs, 1700000000000000000)
	if err != nil {
		b.Fatal(err)
	}
	b.Run("Decode", func(b *testing.B) {
		b.SetBytes(int64(len(payload) * len(recs)))
		b.ReportAllocs()
		for b.Loop() {
			_, err := DecodeFrames(frame, false, func(_ FrameHeader, _ uint64, _ Record) error {
				return nil
			})
			if err != nil {
				b.Fatal(err)
			}
		}
	})
}
