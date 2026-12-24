package exec_test

import (
	"bytes"
	"context"
	"fmt"
	"sort"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/colstore"
	"github.com/lynxbase/lynxdb/pkg/colstore/exec"
	"github.com/lynxbase/lynxdb/pkg/colstore/part"
	"github.com/lynxbase/lynxdb/pkg/colstore/shred"
	"github.com/lynxbase/lynxdb/pkg/colstore/tokenfilter"
	"github.com/lynxbase/lynxdb/pkg/objstore"
)

// coldTrackingSource wraps a raw LXPT v1 byte slice as a remote PartSource and
// counts bytes read inside [coldOff, coldOff+coldLen).
type coldTrackingSource struct {
	id        part.PartID
	data      []byte
	coldOff   uint64
	coldLen   uint64
	coldGets  atomic.Int64
	coldBytes atomic.Int64
	hotGets   atomic.Int64
}

func (s *coldTrackingSource) ID() part.PartID { return s.id }
func (s *coldTrackingSource) Size() int64     { return int64(len(s.data)) }
func (s *coldTrackingSource) Close() error    { return nil }
func (s *coldTrackingSource) IOPolicy() part.IOPolicy {
	return part.IOPolicy{
		CoalesceGap:     256 << 10,
		MinReadSize:     64 << 10,
		MaxReadSize:     4 << 20,
		SkipHeaderCheck: true,
	}
}
func (s *coldTrackingSource) PrefetchRanges(context.Context, []part.ByteRange) {}
func (s *coldTrackingSource) PrefetchSectionClass(context.Context, []part.ByteRange, objstore.PriorityClass) {
}

func (s *coldTrackingSource) PinRange(ctx context.Context, off, length int64) (part.SectionView, error) {
	return s.PinSectionClass(ctx, off, length, objstore.ClassColumnar)
}

func (s *coldTrackingSource) PinSectionClass(ctx context.Context, off, length int64, _ objstore.PriorityClass) (part.SectionView, error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return part.SectionView{}, err
		}
	}
	if off < 0 || length < 0 || off+length > int64(len(s.data)) {
		return part.SectionView{}, part.ErrCorrupt
	}
	if s.coldLen > 0 && uint64(off) < s.coldOff+s.coldLen && s.coldOff < uint64(off+length) {
		s.coldGets.Add(1)
		s.coldBytes.Add(length)
	} else {
		s.hotGets.Add(1)
	}
	cp := make([]byte, length)
	copy(cp, s.data[off:off+length])

	return part.SectionView{Data: cp}, nil
}

func (s *coldTrackingSource) PinTail(ctx context.Context, hint part.TailHint) (part.SectionView, int64, int64, error) {
	total := int64(len(s.data))
	off := max(int64(0), total-(256<<10))
	if hint.HotTailOff > 0 && hint.HotTailOff < total {
		off = hint.HotTailOff
	} else if hint.FooterOff > 0 && hint.FooterOff < total {
		off = hint.FooterOff
	}
	view, err := s.PinSectionClass(ctx, off, total-off, objstore.ClassMetadata)

	return view, off, total, err
}

func makeBlobDiffDocs(t testing.TB) [][]byte {
	t.Helper()
	// Cover 1 KiB, 16 KiB, 256 KiB, and 4 MiB rows plus sparse rows and JSON blobs.
	sizes := []int{1 << 10, 16 << 10, 256 << 10}
	docs := make([][]byte, 0, 36)
	for i := range 36 {
		ts := int64(1_700_000_000_000_000_000) + int64(i)*1_000_000
		model := fmt.Sprintf("model-%d", i%3)
		tokens := 100 + i*10
		if i%9 == 0 {
			docs = append(docs, []byte(fmt.Sprintf(`{"ts":%d,"model":%q,"tokens":%d,"span_id":"span-%03d"}`, ts, model, tokens, i)))
			continue
		}
		sz := sizes[i%len(sizes)]
		if i == 17 {
			sz = 4 << 20 // 4 MiB prompt row
		}
		var sb strings.Builder
		sb.Grow(sz)
		fmt.Fprintf(&sb, "span_%03d ", i)
		if i%4 == 1 {
			sb.WriteString("RateLimitError retry_after_ms ")
		}
		if i == 17 || i == 25 {
			sb.WriteString("needle_sub_9999 ")
		}
		pad := fmt.Sprintf("llm_turn_%d_context_window_text ", i%7)
		for sb.Len() < sz {
			sb.WriteString(pad)
		}
		prompt := sb.String()[:sz]
		doc := fmt.Sprintf(
			`{"ts":%d,"model":%q,"tokens":%d,"span_id":"span-%03d","prompt":%q,"meta_json":%q}`,
			ts, model, tokens, i, prompt, fmt.Sprintf(`{"role":"assistant","tag":"t%d","summary":%q}`, i%5, prompt[:min(len(prompt), 128)]),
		)
		docs = append(docs, []byte(doc))
	}

	return docs
}

func buildDiffTableWithOpts(t testing.TB, docs [][]byte, opts part.Options) (*colstore.Table, *coldTrackingSource) {
	t.Helper()
	var buf bytes.Buffer
	var sink part.MemoryBlobSidecarSink
	useSidecar := opts.BlobSidecarBytes > 0
	if useSidecar {
		opts.BlobSidecar = &sink
	}
	w := part.NewWriter(&buf, opts)
	b := shred.NewBatch(shred.Options{TimeField: "ts"})
	for _, doc := range docs {
		if err := b.AddJSON(doc, 0); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.WriteBatch(b); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	raw := buf.Bytes()
	lp, err := part.Open(raw)
	if err != nil {
		t.Fatal(err)
	}
	coldOff, coldLen, _ := lp.ColdBlobRange()
	hint := lp.TailHint()
	lp.Close()

	src := &coldTrackingSource{
		id:      part.PartID{Key: "diff.part", Size: int64(len(raw))},
		data:    raw,
		coldOff: coldOff,
		coldLen: coldLen,
	}
	p, err := part.OpenSource(context.Background(), src, hint)
	if err != nil {
		t.Fatal(err)
	}
	if useSidecar {
		p.SetBlobSource(sink.Source())
	}
	tbl := colstore.NewTable()
	if err := tbl.Apply([]*colstore.Handle{colstore.NewHandle(p, nil)}, nil); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(tbl.Close)

	return tbl, src
}

func TestBlobTierDifferentialQueriesAndZeroColdAnalyticalIO(t *testing.T) {
	t.Parallel()
	docs := makeBlobDiffDocs(t)

	pagedTbl, _ := buildDiffTableWithOpts(t, docs, part.Options{BlobTier: false})
	inlineBlobTbl, inlineSrc := buildDiffTableWithOpts(t, docs, part.Options{BlobTier: true})
	sidecarBlobTbl, _ := buildDiffTableWithOpts(t, docs, part.Options{BlobTier: true, BlobSidecarBytes: 1})

	likePat, err := tokenfilter.Glob("*needle_sub_9999*")
	if err != nil {
		t.Fatalf("tokenfilter.Glob: %v", err)
	}

	type qcase struct {
		name string
		plan exec.Node
	}
	queries := []qcase{
		{
			name: "T4_analytical_rollup",
			plan: &exec.Aggregate{
				Input: &exec.Scan{},
				Keys:  []exec.Named{named("model", str("model"))},
				Aggs: []exec.Agg{
					{Func: exec.Sum, Name: "sum_tokens", Arg: num("tokens")},
					{Func: exec.Count, Name: "cnt"},
				},
			},
		},
		{
			name: "T2_single_span_4MiB_prompt_lookup",
			plan: &exec.Sort{
				Input: &exec.Project{
					Input: &exec.Scan{Filter: exec.Eq(str("span_id"), exec.Str("span-017"))},
					Exprs: []exec.Named{
						named("span_id", str("span_id")),
						named("prompt", str("prompt")),
					},
				},
				Limit: 1,
			},
		},
		{
			name: "T5_fulltext_CONTAINS",
			plan: &exec.Sort{
				Input: &exec.Project{
					Input: &exec.Scan{Filter: exec.Match(str("prompt"), tokenfilter.Word("RateLimitError"))},
					Exprs: []exec.Named{
						named("span_id", str("span_id")),
						named("tokens", num("tokens")),
					},
				},
				Limit: 50,
			},
		},
		{
			name: "T6_substring_LIKE",
			plan: &exec.Sort{
				Input: &exec.Project{
					Input: &exec.Scan{Filter: exec.Match(str("prompt"), likePat)},
					Exprs: []exec.Named{
						named("span_id", str("span_id")),
						named("model", str("model")),
					},
				},
				Limit: 50,
			},
		},
		{
			name: "json_extract_on_blob_column",
			plan: &exec.Project{
				Input: &exec.Scan{Filter: exec.Eq(str("span_id"), exec.Str("span-017"))},
				Exprs: []exec.Named{
					named("span_id", str("span_id")),
					named("role", exec.JSONExtract(str("meta_json"), exec.CompileJSONSpec([]string{"role"}, false))),
					named("tag", exec.JSONExtract(str("meta_json"), exec.CompileJSONSpec([]string{"tag"}, false))),
				},
			},
		},
	}

	run := func(tbl *colstore.Table, plan exec.Node) []string {
		snap := tbl.Snapshot()
		defer snap.Release()
		res, err := exec.DefaultLimits().Run(context.Background(), snap, plan, exec.Options{Workers: 2})
		if err != nil {
			t.Fatalf("exec.Run: %v", err)
		}
		rows := resultRows(res)
		sort.Strings(rows)

		return rows
	}

	for _, qc := range queries {
		t.Run(qc.name, func(t *testing.T) {
			want := run(pagedTbl, qc.plan)
			if len(want) == 0 {
				t.Fatalf("baseline returned 0 rows")
			}

			inlineSrc.coldGets.Store(0)
			inlineSrc.coldBytes.Store(0)
			gotInline := run(inlineBlobTbl, qc.plan)
			gotSidecar := run(sidecarBlobTbl, qc.plan)

			if qc.name == "T4_analytical_rollup" {
				if inlineSrc.coldGets.Load() != 0 || inlineSrc.coldBytes.Load() != 0 {
					t.Fatalf("T4 analytical query read %d cold bytes (%d GETs), want 0",
						inlineSrc.coldBytes.Load(), inlineSrc.coldGets.Load())
				}
			}

			for label, got := range map[string][]string{"inline": gotInline, "sidecar": gotSidecar} {
				if len(got) != len(want) {
					t.Fatalf("%s rows=%d want %d", label, len(got), len(want))
				}
				for i := range want {
					if got[i] != want[i] {
						t.Fatalf("%s row %d mismatch:\ngot:  %s\nwant: %s", label, i, got[i], want[i])
					}
				}
			}
		})
	}
}
