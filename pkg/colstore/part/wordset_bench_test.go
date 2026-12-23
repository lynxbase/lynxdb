package part

import (
	"bytes"
	"fmt"
	"math/rand"
	"strings"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/colstore/tokenfilter"
)

func BenchmarkAddWords(b *testing.B) {
	rng := rand.New(rand.NewSource(42))
	templates := []string{
		"handling incoming HTTP/2 request on envoy ingress listener cluster=frontend-prod route=checkout_v2 upstream_host=10.42.19.88:8443",
		"executing prepared PostgreSQL statement SELECT order_id, status, total_cents FROM orders WHERE account_id = $1 AND created_at >= $2",
		"publishing domain event OrderAuthorized to kafka topic payments.events.v3 partition=7 compression=zstd acks=all",
		"redis cluster pipeline completed commands=12 hits=11 misses=1 pool_active=18 pool_idle=6 endpoint=cache-shard-03.internal:6379",
	}
	const numRows = 4096
	type rowData struct {
		text   []byte
		hashes []uint64
		spans  []uint32
	}
	makeRows := func(extra func(i int) string) ([]rowData, int64) {
		rows := make([]rowData, numRows)
		var totalBytes int64
		for i := range rows {
			s := fmt.Sprintf("%s trace_seq=%d shard=%d req=%08x %s",
				templates[i%len(templates)], i%256, i%16, rng.Uint32()&0xfff, extra(i))
			text := []byte(s)
			hashes, spans := tokenfilter.AppendHashesSpans(nil, nil, text)
			rows[i] = rowData{text: text, hashes: hashes, spans: spans}
			totalBytes += int64(len(text))
		}

		return rows, totalBytes
	}

	b.Run("no_collisions", func(b *testing.B) {
		rows, totalBytes := makeRows(func(int) string { return "" })
		w := NewWriter(new(bytes.Buffer), Options{})
		w.ix.collecting = true
		b.SetBytes(totalBytes)
		b.ReportAllocs()
		for b.Loop() {
			w.ix.words = w.ix.words[:0]
			w.ix.pairTokens = w.ix.pairTokens[:0]
			w.collectWords()
			for i := range rows {
				r := &rows[i]
				w.ix.pairTokens = w.addWords(&w.ix.wordSet, r.hashes, r.spans, r.text, w.ix.pairTokens)
			}
		}
	})

	b.Run("two_way_collision", func(b *testing.B) {
		rows, totalBytes := makeRows(func(i int) string {
			if i%2 == 0 {
				return collideA
			}

			return collideB
		})
		w := NewWriter(new(bytes.Buffer), Options{})
		w.ix.collecting = true
		b.SetBytes(totalBytes)
		b.ReportAllocs()
		for b.Loop() {
			w.ix.words = w.ix.words[:0]
			w.ix.pairTokens = w.ix.pairTokens[:0]
			w.collectWords()
			for i := range rows {
				r := &rows[i]
				w.ix.pairTokens = w.addWords(&w.ix.wordSet, r.hashes, r.spans, r.text, w.ix.pairTokens)
			}
		}
	})

	b.Run("adversarial_512_same_hash", func(b *testing.B) {
		var sb strings.Builder
		for i := range 512 {
			fmt.Fprintf(&sb, "forgedword%04d ", i)
		}
		text := []byte(sb.String())
		_, spans := tokenfilter.AppendHashesSpans(nil, nil, text)
		hashes := make([]uint64, len(spans)/2)
		for i := range hashes {
			hashes[i] = 0xdeadbeefcafebabe
		}
		w := NewWriter(new(bytes.Buffer), Options{})
		w.ix.collecting = true
		b.SetBytes(int64(len(text)) * 16)
		b.ReportAllocs()
		for b.Loop() {
			w.ix.words = w.ix.words[:0]
			w.ix.pairTokens = w.ix.pairTokens[:0]
			w.collectWords()
			for range 16 {
				w.ix.pairTokens = w.addWords(&w.ix.wordSet, hashes, spans, text, w.ix.pairTokens)
			}
		}
	})
}
