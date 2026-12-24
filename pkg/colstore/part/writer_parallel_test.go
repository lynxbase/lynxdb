package part

import (
	"bytes"
	"fmt"
	"strings"
	"sync"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/colstore/shred"
)

func testCoreAcquirer(totalCores int) func() (func(), bool) {
	if totalCores <= 1 {
		return nil
	}
	gate := make(chan struct{}, totalCores-1)
	release := func() { <-gate }

	return func() (func(), bool) {
		select {
		case gate <- struct{}{}:
			return release, true
		default:
			return nil, false
		}
	}
}

func TestParallelWriteBatchAndMergeAreBitIdentical(t *testing.T) {
	t.Parallel()
	// 18 blocks crosses trialEvery (16) so compression trials re-evaluate too.
	blocks, _ := buildOTelWideBlocksForTest(t, 18, 2048)

	// Include a block with mixed types and large String+Variant on the same path.
	mixed := shred.NewBatch(shred.Options{TimeFields: []string{"Timestamp"}})
	bigPayload := strings.Repeat("alpha beta gamma delta epsilon zeta ", 20)
	for i := range 512 {
		var line string
		if i%2 == 0 {
			line = fmt.Sprintf(`{"Timestamp":%d,"ServiceName":"mixed","poly":%d,"dual":%q}`, 1_700_000_000_000+int64(i), i*7, fmt.Sprintf("%s-%d", bigPayload, i))
		} else {
			line = fmt.Sprintf(`{"Timestamp":%d,"ServiceName":"mixed","poly":"str-%04d","dual":[%q,%d]}`, 1_700_000_000_000+int64(i), i, fmt.Sprintf("%s-%d", bigPayload, i), i)
		}
		if errs, _ := mixed.AddNDJSON([]byte(line+"\n"), 0, shred.Intake{}, nil); len(errs) > 0 {
			t.Fatal(errs[0].Err)
		}
	}
	mixed.SortBy([]string{"ServiceName"})
	blocks = append(blocks, mixed)

	encodeWithCores := func(cores int, level Level) ([]byte, error) {
		var buf bytes.Buffer
		w := NewWriter(&buf, Options{
			Ordered:     true,
			SortKey:     []string{"ServiceName"},
			Level:       level,
			AcquireCore: testCoreAcquirer(cores),
		})
		for _, blk := range blocks {
			if err := w.WriteBatch(blk); err != nil {
				return nil, err
			}
		}
		if err := w.Close(); err != nil {
			return nil, err
		}

		return bytes.Clone(buf.Bytes()), nil
	}

	fastCoreCounts := []int{2, 4, 16}
	mergeCoreCounts := []int{2, 8, 16}
	if testing.Short() || raceDetector {
		fastCoreCounts = []int{2, 4}
		mergeCoreCounts = []int{2, 8}
	}

	var (
		seqFast, seqCompact, gotCompact          []byte
		seqFastErr, seqCompactErr, gotCompactErr error
	)
	fastOuts := make([][]byte, len(fastCoreCounts))
	fastErrs := make([]error, len(fastCoreCounts))
	var encodeWG sync.WaitGroup
	encodeWG.Add(3 + len(fastCoreCounts))
	go func() {
		defer encodeWG.Done()
		seqFast, seqFastErr = encodeWithCores(1, LevelFast)
	}()
	for i, cores := range fastCoreCounts {
		go func(idx, c int) {
			defer encodeWG.Done()
			fastOuts[idx], fastErrs[idx] = encodeWithCores(c, LevelFast)
		}(i, cores)
	}
	go func() {
		defer encodeWG.Done()
		seqCompact, seqCompactErr = encodeWithCores(1, LevelCompact)
	}()
	go func() {
		defer encodeWG.Done()
		gotCompact, gotCompactErr = encodeWithCores(8, LevelCompact)
	}()
	encodeWG.Wait()

	if seqFastErr != nil {
		t.Fatal(seqFastErr)
	}
	if seqCompactErr != nil {
		t.Fatal(seqCompactErr)
	}
	if gotCompactErr != nil {
		t.Fatal(gotCompactErr)
	}
	for i, cores := range fastCoreCounts {
		if fastErrs[i] != nil {
			t.Fatal(fastErrs[i])
		}
		if !bytes.Equal(fastOuts[i], seqFast) {
			t.Fatalf("WriteBatch LevelFast with %d cores produced %d bytes differing from sequential %d bytes", cores, len(fastOuts[i]), len(seqFast))
		}
	}
	if !bytes.Equal(gotCompact, seqCompact) {
		t.Fatalf("WriteBatch LevelCompact with 8 cores produced %d bytes differing from sequential %d bytes", len(gotCompact), len(seqCompact))
	}

	// Verify MergeBounds (parallel decodeRows + parallel WriteBatch + shared dictionaries)
	// also produces bit-for-bit identical output parts.
	pA, err := Open(seqFast)
	if err != nil {
		t.Fatal(err)
	}
	pB, err := Open(bytes.Clone(seqFast))
	if err != nil {
		t.Fatal(err)
	}
	mergeWithCores := func(cores int) ([]byte, error) {
		var buf bytes.Buffer
		w := NewWriter(&buf, Options{
			Ordered:     true,
			SortKey:     []string{"ServiceName"},
			Level:       LevelCompact,
			Dictionary:  true,
			Stored:      func(*Part) bool { return false },
			AcquireCore: testCoreAcquirer(cores),
		})
		if err := MergeBounds(w, []*Part{pA, pB}, 3000, Bound{}, Bound{}); err != nil {
			return nil, err
		}
		if err := w.Close(); err != nil {
			return nil, err
		}

		return bytes.Clone(buf.Bytes()), nil
	}
	var (
		seqMerged    []byte
		seqMergedErr error
	)
	mergeOuts := make([][]byte, len(mergeCoreCounts))
	mergeErrs := make([]error, len(mergeCoreCounts))
	var mergeWG sync.WaitGroup
	mergeWG.Add(1 + len(mergeCoreCounts))
	go func() {
		defer mergeWG.Done()
		seqMerged, seqMergedErr = mergeWithCores(1)
	}()
	for i, cores := range mergeCoreCounts {
		go func(idx, c int) {
			defer mergeWG.Done()
			mergeOuts[idx], mergeErrs[idx] = mergeWithCores(c)
		}(i, cores)
	}
	mergeWG.Wait()
	if seqMergedErr != nil {
		t.Fatal(seqMergedErr)
	}
	for i, cores := range mergeCoreCounts {
		if mergeErrs[i] != nil {
			t.Fatal(mergeErrs[i])
		}
		if !bytes.Equal(mergeOuts[i], seqMerged) {
			t.Fatalf("MergeBounds with %d cores produced %d bytes differing from sequential %d bytes", cores, len(mergeOuts[i]), len(seqMerged))
		}
	}
}

func buildOTelWideBlocksForTest(tb testing.TB, numBlocks, blockRows int) ([]*shred.Batch, int64) {
	tb.Helper()
	var totalBytes int64
	blocks := make([]*shred.Batch, 0, numBlocks)
	// Ensure Body exceeds pageBytes (>1 MiB) in the first block so parallel
	// appendPages is exercised alongside parallel column encoding and indexing.
	longBody := strings.Repeat("envoy ingress upstream checkout postgres kafka redis span ", 12)
	var line []byte
	for blk := range numBlocks {
		batch := shred.NewBatch(shred.Options{TimeFields: []string{"Timestamp"}})
		bodyPrefix := "short log message"
		if blk%6 == 0 {
			bodyPrefix = longBody
		}
		for r := range blockRows {
			idx := blk*blockRows + r
			ts := int64(1_732_000_000_000_000_000) + int64(idx)*200_000
			line = line[:0]
			line = fmt.Appendf(line,
				`{"Timestamp":%d,"TimestampTime":"2026-11-28T12:00:%02d.%09dZ","TraceId":"%016x%016x","SpanId":"%016x","SeverityText":"INFO","SeverityNumber":9,"ServiceName":"svc-%02d","Body":"%s seq=%d shard=%d",`+
					`"ResourceAttributes":{"host.name":"ip-10-42-%d-%d.internal","k8s.pod.name":"pod-%02d-%04x","region":"eu-west-1"},`+
					`"LogAttributes":{"http.status_code":%d,"latency_ms":%f,"ok":%t,"retries":%d`,
				ts, (idx/1000)%60, idx%1_000_000_000,
				uint64(idx+1)*0x9e3779b97f4a7c15, uint64(idx+7)*0xbf58476d1ce4e5b9, uint64(idx+3)*0x94d049bb133111eb,
				r%8, bodyPrefix, idx, idx%16,
				idx%16, idx%250, idx%24, idx%4096,
				200+(idx%4)*100, float64(idx%1000)*0.25, idx%2 == 0, idx%5,
			)
			for s := range 8 {
				if (idx+s)%3 == 0 {
					line = fmt.Appendf(line, `,"extra_%02d":"v-%04x"`, s, (idx*13+s)&0xffff)
				}
			}
			line = append(line, '}', '}', '\n')
			totalBytes += int64(len(line))
			if errs, _ := batch.AddNDJSON(line, 0, shred.Intake{}, nil); len(errs) != 0 {
				tb.Fatal(errs[0].Err)
			}
		}
		batch.SortBy([]string{"ServiceName"})
		blocks = append(blocks, batch)
	}

	return blocks, totalBytes
}
