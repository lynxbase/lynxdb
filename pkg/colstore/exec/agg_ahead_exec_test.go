package exec_test

import (
	"bytes"
	"context"
	"fmt"
	"math/rand"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lynxbase/lynxdb/pkg/colstore"
	"github.com/lynxbase/lynxdb/pkg/colstore/exec"
	"github.com/lynxbase/lynxdb/pkg/colstore/part"
	"github.com/lynxbase/lynxdb/pkg/colstore/shred"
)

// TestAggReadsAheadSettledFilterColumns verifies that when block statistics
// settle a filter leaf whose column the aggregate reads, post-filter read-ahead
// still asks for that column (and coalesces it with sibling aggregate columns),
// while zero-match blocks, unread settled leaves, and presence-only aggregates
// on dense columns advise no value bytes.
func TestAggReadsAheadSettledFilterColumns(t *testing.T) {
	t.Parallel()
	r := rand.New(rand.NewSource(31))
	docs := make([][]byte, 8192)
	for i := range docs {
		docs[i] = diffDoc(r, i, len(docs))
	}
	snap := diffStore(t, docs, nil, "asasasc", false, 4096)

	var askedBytes, askedCalls atomic.Int64
	for _, h := range snap.Parts() {
		h.Part.SetReadAhead(func(_, n int) {
			askedCalls.Add(1)
			askedBytes.Add(int64(n))
		})
	}
	runPPL := func(t *testing.T, text string) (bytes, calls int64, rows []string, st exec.Stats) {
		t.Helper()
		for _, h := range snap.Parts() {
			h.Part.ForgetReadAhead()
		}
		askedBytes.Store(0)
		askedCalls.Store(0)
		plan, err := pplPlan(text, time.Time{})
		if err != nil {
			t.Fatal(err)
		}
		res, err := exec.Run(context.Background(), snap, plan, exec.Options{Workers: 1, Forgetful: true})
		if err != nil {
			t.Fatal(err)
		}

		return askedBytes.Load(), askedCalls.Load(), resultRows(res), res.Stats
	}

	t.Run("settled numeric leaf with word filter matches without leaf", func(t *testing.T) {
		withoutBytes, withoutCalls, wantRows, _ := runPPL(t, `source=x | where match(msg, 'error') | stats avg(n)`)
		withBytes, withCalls, gotRows, _ := runPPL(t, `source=x | where match(msg, 'error') AND n >= 0 | stats avg(n)`)
		if !slices.Equal(gotRows, wantRows) {
			t.Fatalf("rows = %v, want %v", gotRows, wantRows)
		}
		if withBytes != withoutBytes || withCalls != withoutCalls {
			t.Errorf("with settled leaf: %d bytes / %d calls; without leaf: %d bytes / %d calls",
				withBytes, withCalls, withoutBytes, withoutCalls)
		}
	})

	t.Run("settled leaf coalesces with sibling aggregate columns", func(t *testing.T) {
		withoutBytes, withoutCalls, wantRows, _ := runPPL(t, `source=x | stats avg(n), sum(code) by kind`)
		withBytes, withCalls, gotRows, _ := runPPL(t, `source=x | where n >= 0 | stats avg(n), sum(code) by kind`)
		if !slices.Equal(gotRows, wantRows) {
			t.Fatalf("rows = %v, want %v", gotRows, wantRows)
		}
		if withBytes != withoutBytes || withCalls != withoutCalls {
			t.Errorf("with settled leaf: %d bytes / %d calls; unfiltered: %d bytes / %d calls",
				withBytes, withCalls, withoutBytes, withoutCalls)
		}
	})

	t.Run("settled leaf not read by aggregate advises no extra bytes", func(t *testing.T) {
		withoutBytes, withoutCalls, wantRows, _ := runPPL(t, `source=x | where match(msg, 'error') | stats avg(code)`)
		withBytes, withCalls, gotRows, _ := runPPL(t, `source=x | where match(msg, 'error') AND n >= 0 | stats avg(code)`)
		if !slices.Equal(gotRows, wantRows) {
			t.Fatalf("rows = %v, want %v", gotRows, wantRows)
		}
		if withBytes != withoutBytes || withCalls != withoutCalls {
			t.Errorf("unread settled leaf: %d bytes / %d calls; without leaf: %d bytes / %d calls",
				withBytes, withCalls, withoutBytes, withoutCalls)
		}
	})

	t.Run("stats-settled reject advises zero bytes", func(t *testing.T) {
		gotBytes, gotCalls, gotRows, st := runPPL(t, `source=x | where n >= 999 | stats avg(n)`)
		if st.RowsMatched != 0 || gotBytes != 0 || gotCalls != 0 {
			t.Errorf("stats-settled reject: bytes=%d calls=%d matched=%d rows=%v, want 0",
				gotBytes, gotCalls, st.RowsMatched, gotRows)
		}
	})

	t.Run("presence-only count on dense settled leaf advises zero value bytes", func(t *testing.T) {
		gotBytes, gotCalls, _, st := runPPL(t, `source=x | where n >= 0 | stats count(n)`)
		if st.RowsMatched != 8192 {
			t.Fatalf("matched %d rows, want 8192", st.RowsMatched)
		}
		if gotBytes != 0 || gotCalls != 0 {
			t.Errorf("dense count(n) with settled n >= 0 advised %d bytes / %d calls, want 0", gotBytes, gotCalls)
		}
	})

	t.Run("zero-match word filter does not advise settled leaf", func(t *testing.T) {
		withoutBytes, _, _, _ := runPPL(t, `source=x | where match(msg, 'absentword') | stats avg(n)`)
		withBytes, _, _, st := runPPL(t, `source=x | where match(msg, 'absentword') AND n >= 0 | stats avg(n)`)
		if st.RowsMatched != 0 || withBytes != withoutBytes {
			t.Errorf("zero-match word filter: with=%d bytes without=%d bytes matched=%d",
				withBytes, withoutBytes, st.RowsMatched)
		}
	})
}

type mockExecRemoteSource struct {
	data   []byte
	policy part.IOPolicy

	mu      sync.Mutex
	gets    int
	bytes   int64
	outPins int
	nextTok uint64
}

func (m *mockExecRemoteSource) ID() part.PartID {
	return part.PartID{Key: "mock-remote", Size: int64(len(m.data))}
}
func (m *mockExecRemoteSource) Size() int64             { return int64(len(m.data)) }
func (m *mockExecRemoteSource) IOPolicy() part.IOPolicy { return m.policy }
func (m *mockExecRemoteSource) Close() error            { return nil }

func (m *mockExecRemoteSource) ReleaseRange(uint64) {
	m.mu.Lock()
	m.outPins--
	m.mu.Unlock()
}

func (m *mockExecRemoteSource) PinRange(_ context.Context, off, length int64) (part.SectionView, error) {
	if off < 0 || length < 0 || off+length > int64(len(m.data)) {
		return part.SectionView{}, fmt.Errorf("out of range [%d,+%d)", off, length)
	}
	m.mu.Lock()
	m.gets++
	m.bytes += length
	m.outPins++
	m.nextTok++
	tok := m.nextTok
	m.mu.Unlock()
	buf := make([]byte, length)
	copy(buf, m.data[off:off+length])

	return part.SectionView{Data: buf, Releaser: m, Token: tok}, nil
}

func (m *mockExecRemoteSource) PinTail(ctx context.Context, hint part.TailHint) (part.SectionView, int64, int64, error) {
	total := int64(len(m.data))
	var off int64
	switch {
	case hint.HotTailOff > 0 && hint.HotTailOff < total:
		off = hint.HotTailOff
	case hint.FooterOff > 0 && hint.FooterOff < total:
		off = hint.FooterOff
	case hint.SpeculativeBytes > 0:
		off = max(0, total-hint.SpeculativeBytes)
	}
	v, err := m.PinRange(ctx, off, total-off)

	return v, off, total, err
}

func (m *mockExecRemoteSource) PrefetchRanges(context.Context, []part.ByteRange) {}

func (m *mockExecRemoteSource) reset() {
	m.mu.Lock()
	m.gets = 0
	m.bytes = 0
	m.mu.Unlock()
}

func (m *mockExecRemoteSource) stats() (gets int, bytes int64, pins int) {
	m.mu.Lock()
	defer m.mu.Unlock()

	return m.gets, m.bytes, m.outPins
}

// TestRemoteAggSettledFilterCoalescesAndUnsettledDoesNotRefetch verifies on a
// remote PartSource that:
//   - a stats-settled filter leaf read by an aggregate coalesces with sibling
//     aggregate columns into a single PinRange per block;
//   - an unsettled filter leaf already pinned by aheadOpen is not re-fetched
//     when post-filter read-ahead pins sibling aggregate columns.
func TestRemoteAggSettledFilterCoalescesAndUnsettledDoesNotRefetch(t *testing.T) {
	t.Parallel()
	const rows = 4096
	batch := shred.NewBatch(shred.Options{TimeField: "ts"})
	for i := range rows {
		doc := fmt.Sprintf(`{"ts":%d,"n":%d,"m":%d,"pad":"row-%06d"}`,
			1_700_000_000_000_000+int64(i)*1000, i%100, i%250, i)
		if err := batch.AddJSON([]byte(doc), 0); err != nil {
			t.Fatal(err)
		}
	}
	var buf bytes.Buffer
	pw := part.NewWriter(&buf, part.Options{})
	if err := pw.WriteBatch(batch); err != nil {
		t.Fatal(err)
	}
	if err := pw.Close(); err != nil {
		t.Fatal(err)
	}
	raw := buf.Bytes()
	localPart, err := part.Open(raw)
	if err != nil {
		t.Fatal(err)
	}
	src := &mockExecRemoteSource{
		data: raw,
		policy: part.IOPolicy{
			CoalesceGap:     64 << 10,
			MinReadSize:     8 << 10,
			MaxReadSize:     4 << 20,
			SkipHeaderCheck: true,
		},
	}
	rp, err := part.OpenSource(context.Background(), src, localPart.TailHint())
	if err != nil {
		t.Fatal(err)
	}
	tbl := colstore.NewTable()
	t.Cleanup(tbl.Close)
	if err := tbl.Apply([]*colstore.Handle{colstore.NewHandle(rp, nil)}, nil); err != nil {
		t.Fatal(err)
	}
	snap := tbl.Snapshot()
	t.Cleanup(snap.Release)

	runRemote := func(t *testing.T, ppl string) (int, int64, []string) {
		t.Helper()
		src.reset()
		plan, err := pplPlan(ppl, time.Time{})
		if err != nil {
			t.Fatal(err)
		}
		res, err := exec.Run(context.Background(), snap, plan, exec.Options{Workers: 1, Forgetful: true})
		if err != nil {
			t.Fatal(err)
		}
		gets, fetched, pins := src.stats()
		if pins != 0 {
			t.Fatalf("leaked pins = %d, want 0", pins)
		}

		return gets, fetched, resultRows(res)
	}

	// Settled leaf: n >= 0 holds for all rows, so n and m coalesce into one PinRange
	// matching the unfiltered aggregate. Use stddev_samp/var_samp so both integer
	// chunks are read (avg/sum settle directly from SEC_PART_INT_SUMS with zero chunk reads).
	unfiltGets, unfiltBytes, wantRows := runRemote(t, `source=x | stats stddev_samp(n), var_samp(m)`)
	settledGets, settledBytes, gotRows := runRemote(t, `source=x | where n >= 0 | stats stddev_samp(n), var_samp(m)`)
	if !slices.Equal(gotRows, wantRows) {
		t.Fatalf("settled rows = %v, want %v", gotRows, wantRows)
	}
	if settledGets != unfiltGets || settledBytes != unfiltBytes {
		t.Errorf("settled remote agg: %d gets / %d bytes; unfiltered: %d gets / %d bytes",
			settledGets, settledBytes, unfiltGets, unfiltBytes)
	}

	// Unsettled leaf: n >= 50 pins n in aheadOpen, then post-filter read-ahead
	// pins only m without re-fetching n (total bytes <= unfiltered coalesced span,
	// since gap bytes between n and m are not even fetched when pinned separately).
	unsettledGets, unsettledBytes, _ := runRemote(t, `source=x | where n >= 50 | stats stddev_samp(n), var_samp(m)`)
	// 1 dir open + 1 pin for n + 1 pin for m = 3 gets (never re-pinning n+m together).
	if unsettledBytes > unfiltBytes {
		t.Errorf("unsettled remote agg fetched %d bytes (%d gets), exceeding single coalesced span %d bytes",
			unsettledBytes, unsettledGets, unfiltBytes)
	}
}
