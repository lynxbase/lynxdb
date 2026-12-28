package exec

import (
	"context"
	"fmt"
	"maps"
	"math"
	"reflect"
	"slices"
	"strings"
	"unicode/utf8"

	"github.com/lynxbase/lynxdb/pkg/colstore"
	"github.com/lynxbase/lynxdb/pkg/colstore/part"
	"github.com/lynxbase/lynxdb/pkg/colstore/tokenfilter"
	"github.com/lynxbase/lynxdb/pkg/colstore/variant"
	"github.com/lynxbase/lynxdb/pkg/ir"
	"github.com/lynxbase/lynxdb/pkg/mem"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

// TermKey identifies a folded token within one field.
type TermKey struct{ Field, Term string }

// CorpusStats describes the corpus before applying query filters.
type CorpusStats struct {
	FieldDocs, FieldTokens map[string]uint64
	TermDF                 map[TermKey]uint64
}

// CorpusStatsProvider lets a distributed coordinator supply the same global
// document frequencies and average field lengths to each shard.
type CorpusStatsProvider interface {
	Stats(context.Context, []string, []TermKey) (*CorpusStats, error)
}

type termScorer struct {
	weight          float64
	normK, tf1Score [256]float64
}

func (s *termScorer) init(n, tokens, df uint64, boost, k1, b float64) {
	if n == 0 || tokens == 0 {
		return
	}
	s.weight = boost * (k1 + 1) * math.Log1p((float64(n-df)+0.5)/(float64(df)+0.5))
	avg := float64(tokens) / float64(n)
	for i := range s.normK {
		k := k1 * (1 - b + b*float64(part.DecodeNorm(uint8(i)))/avg)
		s.normK[i] = k
		s.tf1Score[i] = s.weight / (1 + k)
	}
}

func (s *termScorer) score(tf uint32, norm byte) float64 {
	if tf == 1 {
		return s.tf1Score[norm]
	}
	if tf == 0 {
		return 0
	}
	return s.weight * (float64(tf) / (float64(tf) + s.normK[norm]))
}

func (s *termScorer) upperBound(tf, norm byte) float64 {
	if tf == 255 {
		return s.weight
	}
	return s.score(uint32(tf), norm)
}

type scoreTerm struct {
	key     TermKey
	word    []byte
	hash    uint64
	pattern tokenfilter.Pattern
	exact   bool
	boost   float64
	field   int
}
type scoreClause struct {
	lo, hi        int
	must, exclude bool
	phrase        *tokenfilter.Pattern
}
type scorePlan struct {
	expr    *ir.BM25
	fields  []string
	terms   []scoreTerm
	clauses []scoreClause
	scorers []termScorer
}

func newScorePlan(e *ir.BM25) (*scorePlan, error) {
	if e == nil || len(e.Clauses) == 0 {
		return nil, unsupported("empty BM25 expression")
	}
	p := &scorePlan{expr: e}
	for _, cl := range e.Clauses {
		s := cl.Search
		if s == nil {
			return nil, unsupported("BM25 needs an explicit text field")
		}
		field := slices.Index(p.fields, s.Field)
		if field < 0 {
			field = len(p.fields)
			p.fields = append(p.fields, s.Field)
		}
		c := scoreClause{lo: len(p.terms), must: cl.Must || e.Op == ir.BM25And, exclude: cl.MustNot}
		tokens := []string{s.Pattern}
		if s.Mode == ir.SearchPhrase || s.Mode == ir.SearchPhrasePrefix || s.Mode == ir.SearchWord {
			tokens = strings.FieldsFunc(s.Pattern, func(r rune) bool { return !tokenfilter.IsTokenRune(r) })
			if s.Mode != ir.SearchWord {
				pat := tokenfilter.Phrase(s.Pattern, s.Slop)
				if s.Mode == ir.SearchPhrasePrefix {
					pat = tokenfilter.PhrasePrefix(s.Pattern, s.Slop)
				}
				c.phrase = &pat
			}
		}
		if len(tokens) == 0 {
			return nil, unsupported("empty BM25 term")
		}
		for j, token := range tokens {
			word := tokenfilter.AppendFolded(nil, []byte(token))
			t := scoreTerm{key: TermKey{s.Field, string(word)}, field: field, word: word, boost: cl.Boost}
			var err error
			switch s.Mode {
			case ir.SearchPhrasePrefix:
				if j == len(tokens)-1 {
					t.pattern = tokenfilter.Prefix(token).IgnoreCase()
					break
				}
				fallthrough
			case ir.SearchWord, ir.SearchPhrase:
				t.exact = true
				t.hash = tokenfilter.AppendHashes(nil, word)[0]
			case ir.SearchPrefix:
				t.pattern = tokenfilter.Prefix(token).IgnoreCase()
			case ir.SearchFuzzy:
				t.pattern = tokenfilter.Fuzzy(token, s.Edits, s.PrefixLength, !s.NoSwaps)
			case ir.SearchGlob:
				t.pattern, err = tokenfilter.Glob(token)
			case ir.SearchTokenRegex:
				t.pattern, err = tokenfilter.TokenRegexp(token)
			case ir.SearchSubstring:
				t.pattern = tokenfilter.Substring(token).IgnoreCase()
			case ir.SearchRegex:
				t.pattern, err = tokenfilter.Regexp("(?i)" + token)
			default:
				return nil, unsupported("BM25 search mode %v", s.Mode)
			}
			if err != nil {
				return nil, err
			}
			if !t.exact {
				t.key.Term = s.String()
			}
			p.terms = append(p.terms, t)
		}
		c.hi = len(p.terms)
		p.clauses = append(p.clauses, c)
	}
	return p, nil
}

func (p *scorePlan) freeze(stats *CorpusStats) error {
	if stats == nil {
		return unsupported("BM25 needs snapshot corpus statistics")
	}
	p.scorers = make([]termScorer, len(p.terms))
	for i := range p.terms {
		t := &p.terms[i]
		n, df := stats.FieldDocs[t.key.Field], stats.TermDF[t.key]
		if df > n {
			return fmt.Errorf("BM25: document frequency %d exceeds corpus of %d", df, n)
		}
		p.scorers[i].init(n, stats.FieldTokens[t.key.Field], df, t.boost, p.expr.K1, p.expr.B)
	}
	return nil
}

// BM25Expr creates a scalar that binds to the snapshot at query execution.
func BM25Expr(e *ir.BM25) (*Expr, error) {
	p, err := newScorePlan(e)
	if err != nil {
		return nil, err
	}
	x := &Expr{Op: opBM25, Kind: vec.KindFloat, score: p}
	for _, f := range p.fields {
		x.Args = append(x.Args, Col(f, KindAny))
	}
	return x, nil
}

// RowBM25 freezes statistics from the same snapshot as the input iterator.
// A row operator may see just a filtered subset of the original corpus.
func RowBM25(ctx context.Context, snap *colstore.Snapshot, e *ir.BM25, acct *mem.Account) (*Expr, error) {
	if snap == nil {
		return nil, unsupported("BM25 needs a single source snapshot")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if acct == nil {
		acct = &mem.Account{}
	}
	x, err := BM25Expr(e)
	if err != nil {
		return nil, err
	}
	prepared, owned, err := snap.PrepareTimeRange(ctx, 0, 0)
	if err != nil {
		return nil, err
	}
	if owned {
		defer prepared.Release()
	}
	q := query{snap: prepared}
	bound, err := q.bindScore(x)
	if err != nil {
		return nil, err
	}
	if err := q.prepareScores(ctx, prepared, Options{}, acct); err != nil {
		return nil, err
	}
	return bound, nil
}

type scoreScratch struct {
	tf    []uint32
	norms []byte
	sums  []float64
}

func (p *scorePlan) scratch() scoreScratch {
	return scoreScratch{make([]uint32, len(p.terms)), make([]byte, len(p.fields)), make([]float64, len(p.fields))}
}

// count checks token boundaries once per value. Comparing the folded bytes
// avoids relying on the absence of hash collisions for exact frequencies.
func (p *scorePlan) count(field int, text []byte, tf []uint32) uint32 {
	var dl uint32
	start := -1
	for i := 0; i <= len(text); {
		var token bool
		n := 1
		if i < len(text) {
			if b := text[i]; b < utf8.RuneSelf {
				token = b-'0' <= 9 || (b|32)-'a' <= 'z'-'a'
			} else {
				var r rune
				r, n = utf8.DecodeRune(text[i:])
				token = tokenfilter.IsTokenRune(r)
			}
		}
		if token {
			if start < 0 {
				start = i
			}
		} else if start >= 0 {
			token := text[start:i]
			dl++
			for j := range p.terms {
				t := &p.terms[j]
				if t.field == field && (t.exact && tokenfilter.FoldsTo(token, t.word) || !t.exact && t.pattern.Match(token)) {
					tf[j]++
				}
			}
			start = -1
		}
		i += n
	}
	return dl
}

func (p *scorePlan) countValue(field int, v Value, tf []uint32) uint32 {
	if v.Kind == vec.KindString {
		return p.count(field, v.Bytes, tf)
	}
	var dl uint32
	if v.Kind == vec.KindVariant {
		variant.ForEachString(v.Bytes, func(text []byte) { dl += p.count(field, text, tf) })
	}
	return dl
}

func (p *scorePlan) value(s *scoreScratch, args []Value) float64 {
	clear(s.sums)
	should := 0
	for _, c := range p.clauses {
		f := p.terms[c.lo].field
		hit := true
		sum := 0.0
		for i := c.lo; i < c.hi; i++ {
			if s.tf[i] == 0 {
				hit = false
				break
			}
			sum += p.scorers[i].score(s.tf[i], s.norms[f])
		}
		if hit && c.phrase != nil {
			if args[f].Kind == vec.KindVariant {
				hit = false
				variant.ForEachString(args[f].Bytes, func(text []byte) { hit = hit || c.phrase.Match(text) })
			} else {
				hit = c.phrase.Match(args[f].Bytes)
			}
		}
		if c.exclude {
			if hit {
				return 0
			}
		} else if hit {
			if !c.must {
				should++
			}
			s.sums[f] += sum
		} else if c.must {
			return 0
		}
	}
	if should < p.expr.MinShouldMatch {
		return 0
	}
	var best, total float64
	for _, v := range s.sums {
		total += v
		best = max(best, v)
	}
	return best + (total-best)*p.expr.TieBreaker
}

func (p *scorePlan) function() Func {
	s := p.scratch()
	return func(args []Value, buf []byte) (Value, []byte) {
		clear(s.tf)
		for f, a := range args {
			s.norms[f] = part.EncodeNorm(p.countValue(f, a, s.tf))
		}
		return Value{Kind: vec.KindFloat, Float: p.value(&s, args)}, buf
	}
}

const scoreName = "\x00bm25"

// Bind each query to its own scorer, even when a plan is reused concurrently.
func (q *query) bindScore(e *Expr) (*Expr, error) {
	if q.snap == nil {
		return nil, unsupported("BM25 requires a snapshot or frozen row statistics")
	}
	if slices.Contains(e.score.fields, "") {
		// A fieldless search uses the same visible paths as MatchAny. The
		// original predicate still enforces the boolean structure across paths.
		fields := map[string]bool{}
		for _, h := range q.snap.Parts() {
			for id, name := range h.MetaPaths() {
				if kinds, ok := h.MetaCachedKinds(uint32(id)); ok && kinds&(kindBit(vec.KindString)|kindBit(vec.KindVariant)) == 0 {
					continue
				}
				if name != "" && !q.excluded.Hides(name) && !q.excluded.Partial(name) {
					fields[name] = true
				}
			}
		}
		names := slices.Sorted(maps.Keys(fields))
		expanded := *e.score.expr
		expanded.Clauses = nil
		expanded.Op, expanded.MinShouldMatch = ir.BM25Or, 0
		for _, c := range e.score.expr.Clauses {
			if c.Search.Field != "" {
				expanded.Clauses = append(expanded.Clauses, c)
				continue
			}
			for _, name := range names {
				s := *c.Search
				s.Field = name
				c.Search = &s
				c.Must = false
				expanded.Clauses = append(expanded.Clauses, c)
			}
		}
		if len(expanded.Clauses) == 0 {
			return Float(0), nil
		}
		var err error
		e, err = BM25Expr(&expanded)
		if err != nil {
			return nil, err
		}
	}
	var plan *scorePlan
	for _, p := range q.scores {
		if reflect.DeepEqual(p.expr, e.score.expr) {
			plan = p
			break
		}
	}
	if plan == nil {
		p := *e.score
		plan = &p
		q.scores = append(q.scores, plan)
	}
	x := *e
	x.Op, x.NewFunc = OpFunc, plan.function
	if plan == q.scores[0] {
		x.Name = scoreName
	}
	return &x, nil
}

func (q *query) prepareScores(ctx context.Context, snap *colstore.Snapshot, opts Options, acct *mem.Account) error {
	if opts.ScanText || opts.Corpus != nil {
		q.wand = nil
	}
	for _, p := range q.scores {
		if err := acct.ReserveNow(int64(len(p.terms)) * 4200); err != nil {
			return err
		}
		var stats *CorpusStats
		var err error
		if opts.Corpus != nil {
			keys := make([]TermKey, len(p.terms))
			for i := range p.terms {
				t := &p.terms[i]
				keys[i] = t.key
			}
			stats, err = opts.Corpus.Stats(ctx, p.fields, keys)
		} else {
			stats, err = p.localStats(ctx, snap, opts.ScanText, q.wand, acct)
			if q.wand != nil && q.wand.variant {
				q.wand = nil
			}
		}
		if err != nil {
			return err
		}
		if err = p.freeze(stats); err != nil {
			return err
		}
	}
	return nil
}
