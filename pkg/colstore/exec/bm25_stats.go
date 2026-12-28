package exec

import (
	"context"
	"slices"

	"github.com/lynxbase/lynxdb/pkg/colstore"
	"github.com/lynxbase/lynxdb/pkg/colstore/part"
	"github.com/lynxbase/lynxdb/pkg/mem"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

var scoreBlocks = mem.Pool[part.Block]{Reset: func(b *part.Block) bool {
	b.Release()
	b.SetContext(context.Background())
	return true
}}

func hasScore(e *Expr) bool {
	return e != nil && (e.Op == opBM25 || slices.ContainsFunc(e.Args, hasScore))
}

func scoresCorpus(n Node) bool {
	named := func(a Named) bool { return hasScore(a.Expr) }
	agg := func(a Agg) bool { return hasScore(a.Arg) || hasScore(a.By) }
	switch x := n.(type) {
	case *Scan:
		return hasScore(x.Filter)
	case *Project:
		return slices.ContainsFunc(x.Exprs, named) || scoresCorpus(x.Input)
	case *Sort:
		return x.Dedup != nil && slices.ContainsFunc(x.Dedup.Keys, hasScore) || scoresCorpus(x.Input)
	case *Filter:
		return hasScore(x.Cond) || scoresCorpus(x.Input)
	case *Aggregate:
		return slices.ContainsFunc(x.Keys, named) || slices.ContainsFunc(x.Aggs, agg) || scoresCorpus(x.Input)
	case *StreamStats:
		return slices.ContainsFunc(x.Keys, named) || slices.ContainsFunc(x.Aggs, agg) || hasScore(x.PostFilter) || scoresCorpus(x.Input)
	}
	return false
}

type termImpact struct{ tf, norm byte }

// A partial word directory cannot prove absence. If any requested frequency
// is unknown, scan the field once for all terms, including unlisted ones.
func (p *scorePlan) localStats(ctx context.Context, snap *colstore.Snapshot, scanText bool, w *wandPlan, acct *mem.Account) (*CorpusStats, error) {
	stats := &CorpusStats{FieldDocs: map[string]uint64{}, FieldTokens: map[string]uint64{}, TermDF: map[TermKey]uint64{}}
	df := make([]uint64, len(p.terms))
	tf := make([]uint32, len(p.terms))
	b := scoreBlocks.Get()
	b.SetContext(ctx)
	defer scoreBlocks.Put(b)
	var col vec.Column
	var charged int64
	if w != nil {
		total := 0
		for _, h := range snap.Parts() {
			total += h.MetaNumBlocks()
		}
		if err := acct.ReserveNow(int64(total) * (32 + 2*int64(len(p.terms)))); err != nil {
			return nil, err
		}
		w.blocks = make([]scoredBlock, 0, total)
		w.bounds = make([]termImpact, total*len(p.terms))
	}
	for ord, h := range snap.Parts() {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		pt, lease, err := snap.PinPart(ctx, h)
		if err != nil {
			return nil, err
		}
		for f, field := range p.fields {
			path, ok := pt.PathID(field)
			if !ok {
				continue
			}
			if w != nil {
				used, err := w.remoteStats(ctx, pt, ord, path, stats, df, acct)
				if err != nil {
					lease.Release()
					return nil, err
				}
				if used {
					continue
				}
			}
			for block := range pt.NumBlocks() {
				if err := ctx.Err(); err != nil {
					lease.Release()
					return nil, err
				}
				if err := pt.OpenBlock(block, b); err != nil {
					lease.Release()
					return nil, err
				}
				for _, kind := range []vec.Kind{vec.KindString, vec.KindVariant} {
					ref, ok := b.Column(path, kind)
					if !ok {
						continue
					}
					var impacts []termImpact
					if w != nil {
						if kind == vec.KindVariant {
							w.variant = true
						} else {
							impacts = w.addBlock(ord, block)
						}
					}
					if !scanText {
						done, err := p.indexStats(b, ref, f, impacts, stats, df)
						if err != nil {
							b.Release()
							lease.Release()
							return nil, err
						}
						if done {
							continue
						}
					}
					if err := b.Decode(ref, &col); err != nil {
						b.Release()
						lease.Release()
						return nil, err
					}
					if size := int64(col.Retained()); size > charged {
						if err := acct.ReserveNow(size - charged); err != nil {
							b.Release()
							lease.Release()
							return nil, err
						}
						charged = size
					}
					stats.FieldDocs[field] += uint64(ref.Count)
					for row := range b.Rows {
						if !col.IsValid(row) {
							continue
						}
						clear(tf)
						dl := p.countValue(f, Value{Kind: kind, Bytes: col.Bytes(row)}, tf)
						stats.FieldTokens[field] += uint64(dl)
						for i, n := range tf {
							if n == 0 {
								continue
							}
							df[i]++
							if impacts != nil {
								bound := &impacts[i]
								if bound.tf == 0 {
									bound.norm = 255
								}
								bound.tf = max(bound.tf, byte(min(n, 255)))
								bound.norm = min(bound.norm, part.EncodeNorm(dl))
							}
						}
					}
				}
				b.Release()
			}
		}
		lease.Release()
	}
	for i := range p.terms {
		t := &p.terms[i]
		stats.TermDF[t.key] = df[i]
	}
	return stats, nil
}

func (p *scorePlan) indexStats(b *part.Block, ref *part.ColumnRef, f int, bounds []termImpact, stats *CorpusStats, df []uint64) (bool, error) {
	x, err := b.Words(ref)
	if err != nil || x == nil {
		return false, err
	}
	m, err := b.BM25(ref, x)
	if err != nil || m == nil {
		return false, err
	}
	var buf [16]int
	ids := fit(buf[:0], len(p.terms))
	for i := range p.terms {
		t := &p.terms[i]
		ids[i] = -1
		if t.field != f {
			continue
		}
		if !t.exact {
			return false, nil
		}
		if id, ok := x.Find(t.word); ok {
			ids[i] = id
		} else if !x.Complete() {
			maybe, err := b.MayContainTokenIn(ref.PathID, ref.Kind, t.hash)
			if err != nil || maybe {
				return false, err
			}
		}
	}
	stats.FieldDocs[p.fields[f]] += m.Docs
	stats.FieldTokens[p.fields[f]] += m.Tokens
	for i, id := range ids {
		if id < 0 {
			continue
		}
		df[i] += uint64(x.Rows(id))
		if bounds != nil {
			bounds[i].tf, bounds[i].norm = m.Impact(id)
		}
	}
	return true, nil
}

// Only use footer totals in isolation when every block is covered. Older
// parts and partially indexed fields can still contribute via indexStats.
func (w *wandPlan) remoteStats(ctx context.Context, h *part.Part, ord int, path uint32, stats *CorpusStats, df []uint64, acct *mem.Account) (bool, error) {
	totals, ok := h.BM25Stats(path)
	if !ok {
		return false, nil
	}
	idx, err := h.OpenImpacts(ctx)
	if err != nil || idx == nil {
		return false, err
	}
	// Retain the decoded hits only. Each directory pin and its decompressed
	// scratch must be released before opening the next part.
	defer idx.Close()
	size := 64 + int64(len(df))*(int64(h.NumBlocks())*40+24)
	if err = acct.ReserveNow(size); err != nil {
		return false, err
	}
	field := w.p.fields[0]
	words := make([]string, len(df))
	for i, t := range w.p.terms {
		words[i] = t.key.Term
	}
	runs, err := idx.LookupMany(ctx, field, words)
	if err != nil {
		return false, err
	}
	for _, run := range runs {
		for _, hit := range run {
			if !hit.Known {
				acct.Release(size)
				return false, nil
			}
		}
	}
	if w.remote == nil {
		w.remote = make(map[int][][]part.BlockImpact)
	}
	w.remote[ord] = runs
	stats.FieldDocs[field] += totals.Docs
	stats.FieldTokens[field] += totals.Tokens
	for block := range h.NumBlocks() {
		bounds := w.addBlock(ord, block)
		for i, run := range runs {
			hit := run[block]
			df[i] += uint64(hit.DF)
			bounds[i] = termImpact{hit.MaxTF, hit.MinNorm}
		}
	}
	return true, nil
}
