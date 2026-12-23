package part

import (
	"bytes"
	"fmt"
	"math/rand"
	"slices"
	"testing"
	"time"

	"github.com/lynxbase/lynxdb/pkg/colstore/tokenfilter"
)

func blockRowCounts(p *Part) []int {
	counts := make([]int, p.NumBlocks())
	for i := range counts {
		counts[i], _, _ = p.BlockStats(i)
	}

	return counts
}

func TestMergeBalancesShortTailAtEndOfRun(t *testing.T) {
	t.Parallel()
	const blockRows = 256
	for _, tc := range []struct {
		name string
		rows int
		want []int
	}{
		{"single_short", 50, []int{50}},
		{"single_full", 256, []int{256}},
		{"sliver_1", 257, []int{128, 129}},
		{"sliver_11", 267, []int{133, 134}},
		{"sliver_63", 319, []int{159, 160}},
		{"quarter_not_balanced", 320, []int{256, 64}},
		{"multi_block_sliver", 256*3 + 17, []int{256, 256, 136, 137}},
		{"multi_block_exact", 256 * 3, []int{256, 256, 256}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			r := rand.New(rand.NewSource(int64(tc.rows + 7)))
			var srcs []*Part
			per := tc.rows / 2
			for src := range 2 {
				n := per
				if src == 1 {
					n = tc.rows - per
				}
				docs := make([]string, n)
				times := make([]int64, n)
				for i := range n {
					doc := fmt.Sprintf(`{"src":%d,"seq":%d,"svc":"s%02d","level":%d,"msg":"m%d"`, src, i, r.Intn(8), r.Intn(4), i%31)
					if i%5 == 0 {
						doc += fmt.Sprintf(`,"opt":%d`, i)
					}
					docs[i] = doc + "}"
					times[i] = int64(i*10 + src + 1)
				}
				srcs = append(srcs, orderedBlocks(t, docs, times, 128))
			}
			for _, opts := range []Options{
				{Ordered: true, SortKey: mergeKey, RecentRows: true},
				{Ordered: true, SortKey: mergeKey, Level: LevelCompact, RecentRows: true},
			} {
				var buf bytes.Buffer
				w := NewWriter(&buf, opts)
				if err := Merge(w, srcs, blockRows); err != nil {
					t.Fatal(err)
				}
				if err := w.Close(); err != nil {
					t.Fatal(err)
				}
				got, err := Open(buf.Bytes())
				if err != nil {
					t.Fatal(err)
				}
				if counts := blockRowCounts(got); !slices.Equal(counts, tc.want) {
					t.Fatalf("level=%v block counts = %v, want %v", opts.Level, counts, tc.want)
				}
				want := encodedAgain(t, srcs, blockRows, nil, nil)
				sameRows(t, got, want)
				var u Usage
				if err := got.AddUsage(&u, anyPath); err != nil {
					t.Fatal(err)
				}
				for name, n := range u.Regions {
					if n < 0 || (n != 0 && (name == "blocks.unaccounted" || name == "directories.unaccounted" || name == "footer.unparsed")) {
						t.Fatalf("region %s = %d", name, n)
					}
				}
			}
		})
	}
}

func TestMergeBalancesIssue218Example16384Plus737(t *testing.T) {
	t.Parallel()
	const (
		blockRows = 16384
		total     = blockRows + 737
	)
	var srcs []*Part
	for src := range 2 {
		n := total / 2
		if src == 1 {
			n = total - n
		}
		docs := make([]string, n)
		times := make([]int64, n)
		for i := range n {
			docs[i] = fmt.Sprintf(`{"src":%d,"seq":%d,"svc":"api","level":%d,"msg":"row_%d"}`, src, i, i%4, i%97)
			times[i] = int64(i*2 + src + 1)
		}
		srcs = append(srcs, orderedBlocks(t, docs, times, 4096))
	}
	got := mergeParts(t, srcs, blockRows)
	wantCounts := []int{8560, 8561}
	if counts := blockRowCounts(got); !slices.Equal(counts, wantCounts) {
		t.Fatalf("block counts = %v, want %v", counts, wantCounts)
	}
	sameRows(t, got, encodedAgain(t, srcs, blockRows, nil, nil))
}

func TestMergeBalancesShortTailBeforeCopyBlock(t *testing.T) {
	t.Parallel()
	const blockRows = 256
	// Two interleaving sources under svc="a0" produce 256+20 = 276 decoded rows,
	// followed by a disjoint source under svc="z0" with 4 full copyable blocks,
	// and a second interleaving tail under svc="zz" with 256+10 = 266 decoded rows.
	makeSrc := func(src int, specs []struct {
		svc   string
		count int
	}) *Part {
		var docs []string
		var times []int64
		seq := 0
		for _, sp := range specs {
			for i := range sp.count {
				docs = append(docs, fmt.Sprintf(`{"src":%d,"seq":%d,"svc":"%s","level":1,"tag":"t%d"}`, src, seq, sp.svc, i%19))
				times = append(times, int64(i*2+src+1))
				seq++
			}
		}

		return orderedBlocks(t, docs, times, blockRows)
	}
	s0 := makeSrc(0, []struct {
		svc   string
		count int
	}{{"a0", 138}, {"zz", 133}})
	s1 := makeSrc(1, []struct {
		svc   string
		count int
	}{{"a0", 138}, {"zz", 133}})
	s2 := makeSrc(2, []struct {
		svc   string
		count int
	}{{"m0", 4 * blockRows}})

	srcs := []*Part{s0, s1, s2}
	got := mergeWith(t, srcs, blockRows, nil, nil, Options{RecentRows: true})
	sameRows(t, got, encodedAgain(t, srcs, blockRows, nil, nil))
	if copied := copiedBlocks(t, got); copied != 4 {
		t.Fatalf("copied %d blocks, want 4", copied)
	}
	wantCounts := []int{138, 138, 256, 256, 256, 256, 133, 133}
	if counts := blockRowCounts(got); !slices.Equal(counts, wantCounts) {
		t.Fatalf("block counts = %v, want %v", counts, wantCounts)
	}
}

func TestMergeBalancesShortTailWithSharedDictionaryAndResiduals(t *testing.T) {
	t.Parallel()
	const (
		blockRows = 2048
		total     = blockRows*8 + 29 // 16413 rows -> 7*2048 + 1038 + 1039
	)
	opts := Options{Ordered: true, SortKey: mergeKey, Dictionary: true, RecentRows: true}
	sharedPool := make([]string, 800)
	for i := range sharedPool {
		sharedPool[i] = atURI(int64(1000+i), "app.bsky.feed.post")
	}
	heavyPool := make([]string, 1200)
	for i := range heavyPool {
		heavyPool[i] = atURI(int64(5000+i), "app.bsky.feed.post")
	}
	sparsePool := make([]string, 600)
	for i := range sparsePool {
		sparsePool[i] = atURI(int64(9000+i), "app.bsky.feed.post")
	}
	r := rand.New(rand.NewSource(42))
	var srcs []*Part
	for src := range 2 {
		n := total / 2
		if src == 1 {
			n = total - n
		}
		docs := make([]string, n)
		times := make([]int64, n)
		for i := range n {
			shared := sharedPool[r.Intn(len(sharedPool))]
			var mixed string
			if i%20 < 9 {
				mixed = heavyPool[r.Intn(len(heavyPool))]
			} else {
				mixed = atURI(int64(100000+src*20000+i), "app.bsky.feed.post")
			}
			doc := fmt.Sprintf(`{"src":%d,"seq":%d,"svc":"s%02d","level":%d,"shared_full":"%s","shared_res":"%s"`,
				src, i, i%3, i%2, shared, mixed)
			if i%10 < 8 {
				doc += fmt.Sprintf(`,"sparse_shared":"%s"`, sparsePool[r.Intn(len(sparsePool))])
			}
			if i == n-1 {
				doc += `,"needle":"tail_marker_token"`
			}
			docs[i] = doc + "}"
			times[i] = int64(i*10 + src + 1)
		}
		srcs = append(srcs, orderedBlocks(t, docs, times, 1024))
	}

	var buf bytes.Buffer
	w := NewWriter(&buf, opts)
	if err := Merge(w, srcs, blockRows); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	got, err := Open(buf.Bytes())
	if err != nil {
		t.Fatal(err)
	}
	wantCounts := []int{2048, 2048, 2048, 2048, 2048, 2048, 2048, 1038, 1039}
	if counts := blockRowCounts(got); !slices.Equal(counts, wantCounts) {
		t.Fatalf("block counts = %v, want %v", counts, wantCounts)
	}
	want := encodedAgain(t, srcs, blockRows, nil, nil)
	sameRows(t, got, want)

	// Verify encShared (dense and sparse) ran on the balanced tail blocks.
	var sawShared, sawSparseShared bool
	var blk Block
	for bi := 7; bi < 9; bi++ {
		if err := got.OpenBlock(bi, &blk); err != nil {
			t.Fatal(err)
		}
		for _, ref := range blk.Columns() {
			switch got.Paths()[ref.PathID] {
			case "shared_full":
				if ref.enc == encShared {
					sawShared = true
				}
			case "sparse_shared":
				if ref.enc == encShared && ref.flags&flagSparse != 0 {
					sawSparseShared = true
				}
			}
		}
	}
	if !sawShared || !sawSparseShared {
		t.Fatalf("balanced tail encodings: encShared=%v sparseShared=%v", sawShared, sawSparseShared)
	}
	needleHash := tokenfilter.AppendHashes(nil, []byte("tail_marker_token"))[0]
	hits := 0
	for i := range got.NumBlocks() {
		may, err := got.MayContainToken(i, needleHash)
		if err != nil {
			t.Fatal(err)
		}
		if may {
			hits++
		}
	}
	if hits == 0 {
		t.Fatal("token filter missed tail_marker_token in balanced part")
	}
	if got.RecentCount() == 0 {
		t.Fatal("expected non-empty recent rows section")
	}
	rb, err := got.RecentBlock()
	if err != nil {
		t.Fatal(err)
	}
	if rb.Rows != uint64(got.RecentCount()) {
		t.Fatalf("recent block rows = %d, want %d", rb.Rows, got.RecentCount())
	}

	// Now test encSharedResidual + compact exceptions + sparse gaps with a short tail.
	// 2 * 12300 = 24600 rows; blockRows = 4096 -> 6*4096 + 24 -> 5*4096 + 2060 + 2060.
	resOpts := Options{Ordered: true, SortKey: sharedKey, Dictionary: true, RecentRows: true}
	docs0, _, _ := zipfURIDocs(301, 12300, 1000, 0.56, true, true, true, "k")
	docs1, _, _ := zipfURIDocs(302, 12300, 1000, 0.56, true, true, true, "k")
	rp0 := plannedPart(t, docs0, 2048, resOpts)
	rp1 := plannedPart(t, docs1, 2048, resOpts)
	var resBuf bytes.Buffer
	rw := NewWriter(&resBuf, resOpts)
	if err := Merge(rw, []*Part{rp0, rp1}, 4096); err != nil {
		t.Fatal(err)
	}
	if err := rw.Close(); err != nil {
		t.Fatal(err)
	}
	resGot, err := Open(resBuf.Bytes())
	if err != nil {
		t.Fatal(err)
	}
	wantResCounts := []int{4096, 4096, 4096, 4096, 4096, 2060, 2060}
	if counts := blockRowCounts(resGot); !slices.Equal(counts, wantResCounts) {
		t.Fatalf("residual block counts = %v, want %v", counts, wantResCounts)
	}
	holdRows(t, []*Part{resGot}, docs0, docs1)
	sawRes := 0
	for bi := 5; bi < 7; bi++ {
		if err := resGot.OpenBlock(bi, &blk); err != nil {
			t.Fatal(err)
		}
		for _, ref := range blk.Columns() {
			if resGot.Paths()[ref.PathID] == "uri" && ref.enc == encSharedResidual {
				sawRes++
			}
		}
	}
	if sawRes != 2 {
		t.Fatalf("expected encSharedResidual on both balanced tail blocks, got %d/2", sawRes)
	}
}

func TestMergeBalancesShortTailAfterRangeSteal(t *testing.T) {
	t.Parallel()
	const blockRows = 128
	var srcs []*Part
	for src := range 2 {
		docs := make([]string, 2000)
		times := make([]int64, 2000)
		for i := range 2000 {
			docs[i] = fmt.Sprintf(`{"src":%d,"seq":%d,"svc":"api","level":1}`, src, i)
			times[i] = int64(i*2 + src + 1)
		}
		srcs = append(srcs, orderedBlocks(t, docs, times, 256))
	}
	// Cut right at 10*128 + 15 = 1295 rows so the victim ends in a 15-row sliver
	// before balancing and must emit 128*9 + 71 + 72.
	cut := Bound{Key: AppendKeyInt(AppendKeyString(nil, []byte("api")), 1), Time: 1296, HasTime: true}
	sink := &heldSink{reached: make(chan struct{}), release: make(chan struct{})}
	limit := &RangeLimit{}
	w := NewWriter(sink, Options{Ordered: true, SortKey: mergeKey})
	merged := make(chan error, 1)
	go func() { merged <- MergeBoundsLimit(w, srcs, blockRows, Bound{}, Bound{}, limit) }()
	<-sink.reached
	lowered := make(chan bool, 1)
	go func() { lowered <- limit.LowerBound(cut) }()
	for !limit.pending.Load() {
		time.Sleep(time.Millisecond)
	}
	close(sink.release)
	if !<-lowered {
		t.Fatal("victim refused steal bound")
	}
	if err := <-merged; err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	head, err := Open(sink.buf.Bytes())
	if err != nil {
		t.Fatal(err)
	}
	if got := limit.Rows(); got != int64(head.Rows) {
		t.Fatalf("limit.Rows() = %d, head.Rows = %d", got, head.Rows)
	}
	counts := blockRowCounts(head)
	if len(counts) < 2 || counts[len(counts)-2] != 71 || counts[len(counts)-1] != 72 {
		t.Fatalf("victim tail blocks not balanced: %v", counts)
	}
	var tailBuf bytes.Buffer
	tw := NewWriter(&tailBuf, Options{Ordered: true, SortKey: mergeKey})
	if err := MergeBounds(tw, srcs, blockRows, cut, Bound{}); err != nil || tw.Close() != nil {
		t.Fatal("tail merge failed")
	}
	tail, err := Open(tailBuf.Bytes())
	if err != nil {
		t.Fatal(err)
	}
	whole := decodeRows(t, mergeParts(t, srcs, blockRows))
	joined := append(decodeRows(t, head), decodeRows(t, tail)...)
	if len(joined) != len(whole) {
		t.Fatalf("head+tail has %d rows, whole has %d", len(joined), len(whole))
	}
	for i := range whole {
		if joined[i].text != whole[i].text || joined[i].time != whole[i].time {
			t.Fatalf("row %d mismatch", i)
		}
	}
}
