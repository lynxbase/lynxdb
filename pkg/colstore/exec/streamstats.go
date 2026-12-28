package exec

import (
	"bytes"
	"context"
	"math"
	"slices"
	"unsafe"

	"github.com/lynxbase/lynxdb/pkg/colstore"
	"github.com/lynxbase/lynxdb/pkg/colstore/part"
	"github.com/lynxbase/lynxdb/pkg/mem"
	"github.com/lynxbase/lynxdb/pkg/querysort"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

// maxStreamWindow caps the per-group sliding window size handled by the
// parallel-prefix columnar StreamStats engine.
const maxStreamWindow = 4096

// StreamColKinds returns the output vec.Kind bitmask produced by fn.
func StreamColKinds(fn AggFunc) uint8 {
	switch fn {
	case Count:
		return kindBit(vec.KindInt)
	case Avg, Var, Stdev, VarPop, StdevPop:
		return kindBit(vec.KindFloat)
	case Sum:
		return kindBit(vec.KindInt) | kindBit(vec.KindFloat)
	case Min, Max:
		return kindBit(vec.KindInt) | kindBit(vec.KindFloat) | kindBit(vec.KindString)
	default:
		return allKinds
	}
}

type streamArg struct {
	expr    *sexpr
	kinds   uint8
	words   []int
	strExts []int // indices into streamPlan.strExts
	numbers bool
}

type streamStrExt struct {
	arg      int
	greatest bool // false = min, true = max
}

type streamOut struct {
	fn         AggFunc
	arg        int
	rows       int
	count      int
	countInt   int
	countFloat int
	ints       int
	floats     int
	spread     int
	strExt     int // index into streamPlan.strExts, or -1
}

type streamPlan struct {
	keys           []*sexpr
	args           []streamArg
	words          []wordSpec
	init           []int64
	strExts        []streamStrExt
	outs           []streamOut
	window         int
	excludeCurrent bool
	postFilter     *sexpr
	rowsOnly       bool // true when Window == 0 and every output only counts rows (count())
	countOnly      bool // true when Window == 0 and single count() output
	intOnlySum     bool // true when Window > 0 and all outs are Count/Sum/Avg on numeric args
}

func (sp *streamPlan) arg(e *sexpr) int {
	for i := range sp.args {
		if sameExpr(sp.args[i].expr, e) {
			return i
		}
	}
	sp.args = append(sp.args, streamArg{expr: e, kinds: e.kinds &^ nullBit})

	return len(sp.args) - 1
}

func (sp *streamPlan) word(op wordOp, arg int) int {
	for i, w := range sp.words {
		if w.op == op && w.arg == arg {
			return i
		}
	}
	sp.words = append(sp.words, wordSpec{op: op, arg: arg})
	i := len(sp.words) - 1
	if arg >= 0 {
		sp.args[arg].words = append(sp.args[arg].words, i)
	}

	return i
}

func (sp *streamPlan) sumIntWord(arg int) int {
	for i, w := range sp.words {
		if w.op == wordSumInt && w.arg == arg {
			return i
		}
	}
	sp.words = append(sp.words, wordSpec{op: wordSumInt, arg: arg}, wordSpec{op: wordSumIntHi, arg: -1})
	i := len(sp.words) - 2
	sp.args[arg].words = append(sp.args[arg].words, i)

	return i
}

func (sp *streamPlan) strExt(arg int, greatest bool) int {
	for i, s := range sp.strExts {
		if s.arg == arg && s.greatest == greatest {
			return i
		}
	}
	i := len(sp.strExts)
	sp.strExts = append(sp.strExts, streamStrExt{arg: arg, greatest: greatest})
	sp.args[arg].strExts = append(sp.args[arg].strExts, i)

	return i
}

func (q *query) planStreamStats(ss *StreamStats) error {
	if len(ss.Aggs) == 0 {
		return unsupported("streamstats needs at least one aggregate")
	}
	if ss.Window < 0 || ss.Window > maxStreamWindow {
		return unsupported("streamstats window %d out of range", ss.Window)
	}
	sp := &streamPlan{
		window:         ss.Window,
		excludeCurrent: ss.ExcludeCurrent,
	}
	for _, k := range ss.Keys {
		ke, err := q.scanExpr(k.Expr, 0, true)
		if err != nil {
			return err
		}
		if ke.op == OpColumn && len(ke.members) != 0 {
			return unsupported("streamstats by shredded object")
		}
		if ke.op == OpColumn && ke.kind == KindAny {
			ke.kinds |= nullBit
		}
		sp.keys = append(sp.keys, ke)
	}

	for _, g := range ss.Aggs {
		out := streamOut{
			fn:         g.Func,
			arg:        -1,
			rows:       -1,
			count:      -1,
			countInt:   -1,
			countFloat: -1,
			ints:       -1,
			floats:     -1,
			spread:     -1,
			strExt:     -1,
		}
		if g.Arg == nil {
			if g.Func != Count {
				return unsupported("streamstats aggregate %q needs an argument", g.Name)
			}
			out.rows = sp.word(wordRows, -1)
			sp.outs = append(sp.outs, out)

			continue
		}
		arg := g.Arg
		if g.Func == Count {
			arg = q.countArg(arg)
		}
		e, err := q.scanExpr(arg, 0, g.Func == Count)
		if err != nil {
			return err
		}
		if e.op == OpColumn && len(e.members) != 0 {
			return unsupported("streamstats aggregate %q over shredded object", g.Name)
		}
		out.arg = sp.arg(e)
		switch g.Func {
		case Count:
			out.count = sp.word(wordCount, out.arg)
		case Sum, Avg:
			sp.args[out.arg].numbers = true
			out.countInt = sp.word(wordCountInt, out.arg)
			out.ints = sp.sumIntWord(out.arg)
			out.countFloat = sp.word(wordCountFloat, out.arg)
			out.floats = sp.word(wordSumFloat, out.arg)
		case Min:
			sp.args[out.arg].numbers = true
			out.countInt = sp.word(wordCountInt, out.arg)
			out.ints = sp.word(wordMinInt, out.arg)
			out.countFloat = sp.word(wordCountFloat, out.arg)
			out.floats = sp.word(wordMinFloat, out.arg)
			if sp.args[out.arg].kinds&kindBit(vec.KindString) != 0 {
				out.strExt = sp.strExt(out.arg, false)
			}
		case Max:
			sp.args[out.arg].numbers = true
			out.countInt = sp.word(wordCountInt, out.arg)
			out.ints = sp.word(wordMaxInt, out.arg)
			out.countFloat = sp.word(wordCountFloat, out.arg)
			out.floats = sp.word(wordMaxFloat, out.arg)
			if sp.args[out.arg].kinds&kindBit(vec.KindString) != 0 {
				out.strExt = sp.strExt(out.arg, true)
			}
		case Var, Stdev, VarPop, StdevPop:
			sp.args[out.arg].numbers = true
			out.spread = sp.word(wordVarN, out.arg)
			sp.word(wordVarMean, out.arg)
			sp.word(wordVarM2, out.arg)
		default:
			return unsupported("streamstats aggregate %q", g.Name)
		}
		sp.outs = append(sp.outs, out)
	}

	sp.init = make([]int64, len(sp.words))
	for i, w := range sp.words {
		switch w.op {
		case wordMinInt:
			sp.init[i] = math.MaxInt64
		case wordMaxInt:
			sp.init[i] = math.MinInt64
		case wordMinFloat:
			sp.init[i] = int64(math.Float64bits(math.Inf(1)))
		case wordMaxFloat:
			sp.init[i] = int64(math.Float64bits(math.Inf(-1)))
		}
	}
	sp.rowsOnly = sp.window == 0 && len(sp.words) == 1 && sp.words[0].op == wordRows && len(sp.strExts) == 0
	sp.countOnly = sp.rowsOnly && len(sp.outs) == 1 && sp.outs[0].fn == Count && sp.outs[0].rows == 0
	if sp.window > 0 {
		sp.intOnlySum = true
		for _, o := range sp.outs {
			if o.fn != Count && o.fn != Sum && o.fn != Avg {
				sp.intOnlySum = false

				break
			}
		}
	}

	q.stream = sp
	q.places = true

	if ss.PostFilter != nil {
		pf, err := q.scanExpr(ss.PostFilter, 0, false)
		if err != nil {
			return err
		}
		sp.postFilter = pf
	}

	return nil
}

// streamOutBuf holds reusable block-row-indexed output buffers for one
// StreamStats output column on a worker.
type streamOutBuf struct {
	ints       []int64
	floats     []float64
	intValid   vec.Bitmap
	floatValid vec.Bitmap
	strValid   vec.Bitmap
	strOffs    []uint32
	strData    []byte
	intCol     vec.Column
	floatCol   vec.Column
	strCol     vec.Column
	hasInt     bool
	hasFloat   bool
	hasStr     bool
	allInt     bool
	allFloat   bool
}

func (b *streamOutBuf) reset(rows int, pureInt, pureFloat bool) {
	b.hasInt, b.hasFloat, b.hasStr = false, false, false
	b.allInt, b.allFloat = pureInt, pureFloat
	if pureInt {
		b.ints = sized(b.ints, rows)
	}
	if pureFloat {
		b.floats = sized(b.floats, rows)
	}
	b.strValid = b.strValid[:0]
	b.strOffs = b.strOffs[:0]
	b.strData = b.strData[:0]
}

func (b *streamOutBuf) initInt(rows int) {
	b.hasInt = true
	if len(b.ints) < rows {
		b.ints = sized(b.ints, rows)
	}
	if !b.allInt {
		b.intValid = sized(b.intValid, vec.BitmapWords(rows))
		clear(b.intValid)
	}
}

func (b *streamOutBuf) initFloat(rows int) {
	b.hasFloat = true
	if len(b.floats) < rows {
		b.floats = sized(b.floats, rows)
	}
	if !b.allFloat {
		b.floatValid = sized(b.floatValid, vec.BitmapWords(rows))
		clear(b.floatValid)
	}
}

func (b *streamOutBuf) ensureStr(rows int) {
	if len(b.strOffs) < rows+1 {
		b.strOffs = sized(b.strOffs, rows+1)
		clear(b.strOffs)
		b.strValid = sized(b.strValid, vec.BitmapWords(rows))
		clear(b.strValid)
	}
}

func (b *streamOutBuf) putInt(r int, v int64, rows int) {
	if !b.hasInt {
		b.initInt(rows)
	}
	b.ints[r] = v
	if !b.allInt {
		b.intValid.Set(r)
	}
}

func (b *streamOutBuf) putFloat(r int, v float64, rows int) {
	if !b.hasFloat {
		b.initFloat(rows)
	}
	b.floats[r] = v
	if !b.allFloat {
		b.floatValid.Set(r)
	}
}

func (b *streamOutBuf) putStr(r int, s []byte, rows int) {
	if !b.hasStr {
		b.ensureStr(rows)
		b.hasStr = true
	}
	// Str columns are filled in ascending row order r; track per-row slice via
	// flat array of offsets. To support sparse writes safely without touching
	// skipped rows, store start/end sequentially and seal offsets in finish().
	start := uint32(len(b.strData))
	b.strData = append(b.strData, s...)
	end := uint32(len(b.strData))
	// Encode length in strOffs[r] during build, reconstruct monotonic offsets in finish.
	b.strOffs[r] = end - start
	b.strValid.Set(r)
}

func (b *streamOutBuf) finish(rows int) operand {
	var o operand
	o.computed = true
	if b.hasInt {
		b.intCol = vec.Column{Kind: vec.KindInt, Layout: vec.Flat, Rows: rows, Ints: b.ints[:rows]}
		if !b.allInt {
			b.intCol.Valid = b.intValid
		}
		o.cols[vec.KindInt] = &b.intCol
	}
	if b.hasFloat {
		b.floatCol = vec.Column{Kind: vec.KindFloat, Layout: vec.Flat, Rows: rows, Floats: b.floats[:rows]}
		if !b.allFloat {
			b.floatCol.Valid = b.floatValid
		}
		o.cols[vec.KindFloat] = &b.floatCol
	}
	if b.hasStr {
		// Convert per-row lengths stored in strOffs[0..rows-1] into cumulative offsets[0..rows].
		var pos uint32
		for r := 0; r < rows; r++ {
			ln := b.strOffs[r]
			b.strOffs[r] = pos
			pos += ln
		}
		b.strOffs[rows] = pos
		b.strCol = vec.Column{
			Kind:    vec.KindString,
			Layout:  vec.Flat,
			Rows:    rows,
			Valid:   b.strValid,
			Offsets: b.strOffs[:rows+1],
			Data:    b.strData,
		}
		o.cols[vec.KindString] = &b.strCol
	}

	return o
}

var streamScratchPool = mem.Pool[streamWorkerScratch]{Reset: func(s *streamWorkerScratch) bool {
	s.blk.Release()
	s.blk.SetContext(context.Background())
	s.release()

	return s.held() <= poolScratchCap
}}

// streamWorkerScratch holds reusable per-worker buffers for StreamStats phases.
type streamWorkerScratch struct {
	blk       part.Block
	keyOpers  []operand
	argOpers  []operand
	keyBuf    []byte
	codeMap   []int32
	codeWords []int64
	codeCnt   []int64
	postIdx   []uint32
	outs      []streamOutBuf
	vals      []Value
	localGids []uint32
	seedInts  []int64
}

func (s *streamWorkerScratch) empty() {
	s.keyOpers = s.keyOpers[:0]
	s.argOpers = s.argOpers[:0]
	s.keyBuf = s.keyBuf[:0]
	s.codeMap = s.codeMap[:0]
	s.codeWords = s.codeWords[:0]
	s.codeCnt = s.codeCnt[:0]
	s.postIdx = s.postIdx[:0]
	s.vals = s.vals[:0]
	s.localGids = s.localGids[:0]
	s.seedInts = s.seedInts[:0]
}

func (s *streamWorkerScratch) release() {
	clear(s.keyOpers[:cap(s.keyOpers)])
	clear(s.argOpers[:cap(s.argOpers)])
	for i := range s.outs {
		s.outs[i].intCol = vec.Column{}
		s.outs[i].floatCol = vec.Column{}
		s.outs[i].strCol = vec.Column{}
	}
}

func (s *streamWorkerScratch) held() int {
	n := used(s.keyBuf) + 4*used(s.codeMap) + 8*used(s.codeWords) + 8*used(s.codeCnt) +
		4*used(s.postIdx) + 4*used(s.localGids) + 8*used(s.seedInts)
	for i := range s.outs {
		o := &s.outs[i]
		n += 8*cap(o.ints) + 8*cap(o.floats) + 8*cap(o.intValid) + 8*cap(o.floatValid) +
			8*cap(o.strValid) + 4*cap(o.strOffs) + cap(o.strData)
	}

	return n
}

// streamBlockSummary holds the Phase 1 per-block summary and Phase 2 prefix
// state needed by Phase 3 to evaluate the block independently in parallel.
type streamBlockSummary struct {
	orderKey  uint64 // (partOrd << 32) | blockIdx
	partIdx   int32
	blockIdx  int
	allRows   bool
	idx       []uint32
	rows      int
	limitRows int // > 0 caps rows emitted from this block when no postFilter/order is set

	// Unbounded mode (Window == 0):
	blockFloats []bool
	floatBefore []bool
	// Grouped keys (empty when len(sp.keys) == 0).
	keyOffs   []uint32
	keyData   []byte
	keyHashes []uint64
	// dictCodes maps local group index -> dict code (or dictLen for NULL) when
	// Phase 1 summarized a single dict-encoded key column, letting Phase 3
	// rebuild codeToLocal without hashing or allocating a ByteTable.
	dictCodes []int32
	// Per-group block delta words (released after Phase 2) and prefix words
	// before this block. For ungrouped mode, len = stride.
	words       []int64
	prefixWords []int64
	// Optional string min/max states (numGroups * len(sp.strExts)).
	strExts       [][]byte
	prefixStrExts [][]byte

	// Sliding window mode (Window > 0):
	// tailRows[lg] holds up to Window trailing rows (each row = len(sp.args) Values)
	// for local group lg (lg = 0 when ungrouped).
	tailRows   [][][]Value
	prefixTail [][][]Value
}

func (s *streamBlockSummary) numGroups() int {
	if len(s.keyHashes) == 0 {
		return 1
	}

	return len(s.keyHashes)
}

func (s *streamBlockSummary) bytes() int64 {
	n := int64(unsafe.Sizeof(*s)) +
		4*int64(len(s.idx)) +
		4*int64(len(s.keyOffs)) +
		int64(len(s.keyData)) +
		8*int64(len(s.keyHashes)) +
		8*int64(len(s.words)) +
		8*int64(len(s.prefixWords))
	for _, b := range s.strExts {
		n += int64(len(b)) + 24
	}
	for _, b := range s.prefixStrExts {
		n += int64(len(b)) + 24
	}

	return n
}

// streamFeedValue updates one group's words/strExts with value v on argIdx.
func streamFeedValue(sp *streamPlan, argIdx int, w []int64, strExts [][]byte, v Value, seenFloat *bool) {
	if v.IsNull() {
		return
	}
	arg := &sp.args[argIdx]
	switch v.Kind {
	case vec.KindInt:
		streamFeedNumber(sp, arg, w, v.Int, 0, true, false)
	case vec.KindFloat:
		*seenFloat = true
		streamFeedNumber(sp, arg, w, 0, v.Float, false, false)
	default:
		for _, wi := range arg.words {
			if sp.words[wi].op == wordCount {
				w[wi]++
			}
		}
		textNum := false
		if v.Kind == vec.KindString && arg.numbers {
			if nv, ok := numberText(v.Bytes); ok {
				textNum = true
				if nv.Kind == vec.KindInt {
					streamFeedNumber(sp, arg, w, nv.Int, 0, true, true)
				} else {
					*seenFloat = true
					streamFeedNumber(sp, arg, w, 0, nv.Float, false, true)
				}
			}
		}
		if v.Kind == vec.KindString && !textNum && len(arg.strExts) > 0 {
			for _, si := range arg.strExts {
				cur := strExts[si]
				if cur == nil {
					strExts[si] = append([]byte(nil), v.Bytes...)

					continue
				}
				cmp := bytes.Compare(v.Bytes, cur)
				if cmp != 0 && (cmp > 0) == sp.strExts[si].greatest {
					strExts[si] = append(cur[:0], v.Bytes...)
				}
			}
		}
	}
}

func streamFeedNumber(sp *streamPlan, arg *streamArg, w []int64, iv int64, fv float64, isInt, fromText bool) {
	x := fv
	if isInt {
		x = float64(iv)
	}
	for _, wi := range arg.words {
		switch sp.words[wi].op {
		case wordCount:
			if !fromText {
				w[wi]++
			}
		case wordVarN:
			addSpread(w[wi:wi+3], x)
		case wordCountInt:
			if isInt {
				w[wi]++
			}
		case wordSumInt:
			if isInt {
				addInt64Words(w[wi:wi+2], iv)
			}
		case wordMinInt:
			if isInt {
				w[wi] = min(w[wi], iv)
			}
		case wordMaxInt:
			if isInt {
				w[wi] = max(w[wi], iv)
			}
		case wordCountFloat:
			if !isInt {
				w[wi]++
			}
		case wordSumFloat:
			if !isInt {
				w[wi] = floatWord(wordFloat(w[wi]) + fv)
			}
		case wordMinFloat:
			if !isInt {
				w[wi] = floatWord(min(wordFloat(w[wi]), fv))
			}
		case wordMaxFloat:
			if !isInt {
				w[wi] = floatWord(max(wordFloat(w[wi]), fv))
			}
		}
	}
}

func streamMergeWords(sp *streamPlan, dst, src []int64) {
	for i, w := range sp.words {
		switch w.op {
		case wordSumInt:
			addInt128Words(dst[i:i+2], src[i], src[i+1])
		case wordMinInt:
			dst[i] = min(dst[i], src[i])
		case wordMaxInt:
			dst[i] = max(dst[i], src[i])
		case wordSumFloat:
			dst[i] = floatWord(wordFloat(dst[i]) + wordFloat(src[i]))
		case wordMinFloat:
			dst[i] = floatWord(min(wordFloat(dst[i]), wordFloat(src[i])))
		case wordMaxFloat:
			dst[i] = floatWord(max(wordFloat(dst[i]), wordFloat(src[i])))
		case wordVarN:
			mergeSpread(dst[i:i+3], src[i:i+3])
		case wordSumIntHi, wordVarMean, wordVarM2:
		default:
			dst[i] += src[i]
		}
	}
}

func streamMergeStrExts(sp *streamPlan, dst, src [][]byte) {
	for i, st := range sp.strExts {
		if src[i] == nil {
			continue
		}
		if dst[i] == nil {
			dst[i] = append([]byte(nil), src[i]...)

			continue
		}
		cmp := bytes.Compare(src[i], dst[i])
		if cmp != 0 && (cmp > 0) == st.greatest {
			dst[i] = append(dst[i][:0], src[i]...)
		}
	}
}

// streamEmitOut writes one output column's value at block row r from group state.
func streamEmitOut(sp *streamPlan, o *streamOut, w []int64, strExts [][]byte, seenFloats []bool, out *streamOutBuf, r, rows int) {
	switch o.fn {
	case Count:
		i := o.rows
		if i < 0 {
			i = o.count
		}
		out.putInt(r, w[i], rows)

		return
	case Var, Stdev, VarPop, StdevPop:
		if v, ok := spreadValue(o.fn, w[o.spread:o.spread+3]); ok {
			out.putFloat(r, v, rows)
		}

		return
	}
	ni := w[o.countInt]
	nf := w[o.countFloat]
	// String extremes for Min/Max (numbers sort before strings).
	if o.strExt >= 0 && strExts[o.strExt] != nil && (o.fn == Max || ni+nf == 0) {
		out.putStr(r, strExts[o.strExt], rows)

		return
	}
	if ni+nf == 0 {
		return
	}
	isFloat := seenFloats[o.arg] && nf > 0
	switch o.fn {
	case Sum:
		s := vec.Int128{Lo: uint64(w[o.ints]), Hi: w[o.ints+1]}
		if !isFloat {
			if iv, ok := s.Int64(); ok {
				out.putInt(r, iv, rows)

				return
			}
		}
		out.putFloat(r, s.Float64()+wordFloat(w[o.floats]), rows)
	case Avg:
		s := vec.Int128{Lo: uint64(w[o.ints]), Hi: w[o.ints+1]}
		out.putFloat(r, (s.Float64()+wordFloat(w[o.floats]))/float64(ni+nf), rows)
	case Min:
		if !isFloat {
			out.putInt(r, w[o.ints], rows)

			return
		}
		f := wordFloat(w[o.floats])
		if ni > 0 && intWinsExtremeExact(false, w[o.ints], f) {
			out.putInt(r, w[o.ints], rows)

			return
		}
		var v float64
		switch {
		case ni == 0:
			v = f
		default:
			v = min(float64(w[o.ints]), f)
		}
		out.putFloat(r, v, rows)
	case Max:
		if !isFloat {
			out.putInt(r, w[o.ints], rows)

			return
		}
		f := wordFloat(w[o.floats])
		if ni > 0 && intWinsExtremeExact(true, w[o.ints], f) {
			out.putInt(r, w[o.ints], rows)

			return
		}
		var v float64
		switch {
		case ni == 0:
			v = f
		default:
			v = max(float64(w[o.ints]), f)
		}
		out.putFloat(r, v, rows)
	}
}

// runStreamStats executes a 3-phase parallel-prefix StreamStats plan over snap.
func (x *execution) runStreamStats(ctx context.Context, snap *colstore.Snapshot, scan colstore.ScanOptions, workers int) (colstore.ScanStats, error) {
	sp := x.q.stream
	summaryLists := make([][]*streamBlockSummary, workers)
	summaryAccts := make([]mem.Account, workers)
	for i := range summaryAccts {
		summaryAccts[i].Init(x.budget, x.op)
	}
	defer func() {
		for i := range summaryAccts {
			summaryAccts[i].ReleaseAll()
		}
	}()
	var prefixAcct mem.Account
	prefixAcct.Init(x.budget, x.op)
	defer prefixAcct.ReleaseAll()

	// Phase 1: Parallel scan computing per-block partial summaries.
	scanStats, err := snap.Scan(ctx, scan, func(slot int, p *part.Part, b *part.Block) error {
		if err := x.check(); err != nil {
			return err
		}
		w := x.workers[slot]
		if w == nil {
			w = newWorker(x)
			x.workers[slot] = w
		}
		w.open(p, b)
		if w.early > 0 {
			w.aheadEarly(false)
			if err := w.faulted(nil); err != nil {
				return err
			}
		}
		count, idx := w.rows, []uint32(nil)
		if x.q.filter != nil {
			v, _, err := w.evalBlock()
			if err != nil {
				return err
			}
			if v == none {
				return nil
			}
			if v == some {
				idx = w.toIndexes(&w.sels[0])
				count = len(idx)
				if count == 0 {
					return nil
				}
				if count == w.rows {
					idx = nil
				}
			}
		}
		if count == 0 {
			return nil
		}
		if w.filtered < len(w.wants) {
			b.Ahead(w.wants[w.filtered:])
		}
		sum, err := x.streamSummarizeBlock(w, p, b, count, idx)
		if err != nil {
			return err
		}
		summaryLists[slot] = append(summaryLists[slot], sum)

		return summaryAccts[slot].Add(sum.bytes())
	})
	if err != nil {
		return scanStats, err
	}
	if err := x.check(); err != nil {
		return scanStats, err
	}

	// Flatten and sort block summaries by deterministic snapshot order.
	totalBlocks := 0
	for _, list := range summaryLists {
		totalBlocks += len(list)
	}
	if totalBlocks == 0 {
		return scanStats, nil
	}
	summaries := make([]*streamBlockSummary, 0, totalBlocks)
	for _, list := range summaryLists {
		summaries = append(summaries, list...)
	}
	if err := querysort.Sort(ctx, summaries, func(a, b *streamBlockSummary) int {
		switch {
		case a.orderKey < b.orderKey:
			return -1
		case a.orderKey > b.orderKey:
			return 1
		default:
			return 0
		}
	}); err != nil {
		return scanStats, err
	}

	// Phase 2: Sequential prefix propagation over the sorted block summaries.
	if err := x.streamPrefixSummaries(sp, summaries, &prefixAcct); err != nil {
		return scanStats, err
	}

	// When no PostFilter and no Order and a Limit is set on a non-aggregate plan,
	// truncate summaries to the exact prefix of blocks reaching q.limit and cap
	// the last block deterministically so Phase 3 stays lock-free and ordered.
	if x.q.agg == nil && len(x.q.order) == 0 && x.q.limit > 0 && sp.postFilter == nil {
		var accRows int
		cut := len(summaries)
		for i, s := range summaries {
			rem := x.q.limit - accRows
			if s.rows >= rem {
				s.limitRows = rem
				cut = i + 1

				break
			}
			accRows += s.rows
		}
		summaries = summaries[:cut]
	}

	// Phase 3: Parallel evaluation + downstream fusion.
	// Assign contiguous block ranges to x.workers[i] (indexed by range i, not
	// goroutine slot) so non-aggregate, unordered results concatenate in exact
	// snapshot order. When PostFilter + Limit is active on an unordered non-agg
	// plan, run sequentially so Limit stops at the exact first q.limit matches.
	nWorkers := min(workers, len(summaries))
	if x.q.agg == nil && len(x.q.order) == 0 && x.q.limit > 0 && sp.postFilter != nil {
		nWorkers = 1
	}
	parts := snap.Parts()
	err = forEachChecked(ctx, x.budget, nWorkers, nWorkers, func(_, i int) error {
		start := i * len(summaries) / nWorkers
		end := (i + 1) * len(summaries) / nWorkers
		if start >= end {
			return nil
		}
		w := x.workers[i]
		if w == nil {
			w = newWorker(x)
			x.workers[i] = w
		}
		blk := &w.stream.blk
		blk.SetContext(ctx)
		defer blk.Release()
		var lastIdx int32 = -1
		var lastPart *part.Part
		var lastLease colstore.PartLease
		defer func() { lastLease.Release() }()
		for bi := start; bi < end; bi++ {
			if err := x.check(); err != nil {
				return err
			}
			sum := summaries[bi]
			if sum.partIdx != lastIdx {
				blk.Release()
				lastLease.Release()
				p, lease, perr := snap.PinPart(ctx, parts[sum.partIdx])
				if perr != nil {
					return perr
				}
				lastIdx = sum.partIdx
				lastPart = p
				lastLease = lease
			}
			if err := lastPart.OpenBlock(sum.blockIdx, blk); err != nil {
				return err
			}
			w.open(lastPart, blk)
			if w.filtered < len(w.wants) {
				blk.Ahead(w.wants[w.filtered:])
			}
			if err := x.streamEvalBlock(w, sum); err != nil {
				return err
			}
			// Release block summary slices immediately after evaluation.
			summaries[bi] = nil
		}

		return nil
	})

	return scanStats, err
}

func (x *execution) streamSummarizeBlock(w *worker, p *part.Part, b *part.Block, count int, idx []uint32) (*streamBlockSummary, error) {
	sp := x.q.stream
	partOrd := x.ords[p.CacheID()]
	sum := &streamBlockSummary{
		orderKey: uint64(partOrd)<<32 | uint64(b.Index()),
		partIdx:  int32(partOrd),
		blockIdx: b.Index(),
		allRows:  idx == nil,
		rows:     count,
	}
	if idx != nil {
		sum.idx = make([]uint32, len(idx))
		copy(sum.idx, idx)
	}

	if sp.window > 0 {
		return sum, x.streamSummarizeWindow(w, sum, count, idx)
	}

	stride := len(sp.words)
	numArgs := len(sp.args)
	numStr := len(sp.strExts)
	sum.blockFloats = make([]bool, numArgs)

	// Fast path 1: ungrouped count() only.
	if len(sp.keys) == 0 && sp.rowsOnly {
		sum.words = []int64{int64(count)}

		return sum, nil
	}

	s := w.stream
	s.argOpers = fit(s.argOpers, numArgs)
	for i := range sp.args {
		op, err := w.operand(sp.args[i].expr, count, idx)
		if err != nil {
			return nil, err
		}
		s.argOpers[i] = op
	}

	// Fast path 2: ungrouped general running aggregates.
	if len(sp.keys) == 0 {
		words := make([]int64, stride)
		copy(words, sp.init)
		var strExts [][]byte
		if numStr > 0 {
			strExts = make([][]byte, numStr)
		}
		for i, wspec := range sp.words {
			if wspec.op == wordRows {
				words[i] = int64(count)
			}
		}
		for ai := range sp.args {
			op := &s.argOpers[ai]
			seenFloat := false
			for j := 0; j < count; j++ {
				at := j
				if !op.dense && idx != nil {
					at = int(idx[j])
				}
				streamFeedValue(sp, ai, words, strExts, op.at(at), &seenFloat)
			}
			sum.blockFloats[ai] = seenFloat
		}
		sum.words = words
		sum.strExts = strExts

		return sum, nil
	}

	// Evaluate key operands.
	s.keyOpers = fit(s.keyOpers, len(sp.keys))
	for i, ke := range sp.keys {
		op, err := w.operand(ke, count, idx)
		if err != nil {
			return nil, err
		}
		s.keyOpers[i] = op
	}

	// Fast path 3: single dict-encoded string/variant key column (zero per-row hashing).
	if len(sp.keys) == 1 && !s.keyOpers[0].dense {
		if only := s.keyOpers[0].onlyNonNull(); only != nil && only.Layout == vec.Dict && (only.Kind == vec.KindString || only.Kind == vec.KindVariant) {
			return sum, x.streamSummarizeSingleDict(w, sum, only, count, idx)
		}
	}

	// General grouped summary via block-local ByteTable.
	arena := mem.NewArenaWithBudget(x.budget, x.op)
	defer arena.Free()
	tbl := vec.NewByteTable(arena)
	defer tbl.Release()
	var words []int64
	var strExts [][]byte
	keyBuf := s.keyBuf[:0]
	for j := 0; j < count; j++ {
		if j&1023 == 0 {
			if err := x.check(); err != nil {
				return nil, err
			}
		}
		r := j
		if idx != nil {
			r = int(idx[j])
		}
		keyBuf = keyBuf[:0]
		for ki := range sp.keys {
			kop := &s.keyOpers[ki]
			at := r
			if kop.dense {
				at = j
			}
			keyBuf = AppendKey(keyBuf, kop.at(at))
		}
		h := keyHash(keyBuf)
		g := tbl.IDHashed(keyBuf, h)
		if g*stride == len(words) {
			words = append(words, sp.init...)
			if numStr > 0 {
				strExts = append(strExts, make([][]byte, numStr)...)
			}
		}
		gw := words[g*stride : (g+1)*stride]
		for wi, wspec := range sp.words {
			if wspec.op == wordRows {
				gw[wi]++
			}
		}
		var gs [][]byte
		if numStr > 0 {
			gs = strExts[g*numStr : (g+1)*numStr]
		}
		for ai := range sp.args {
			aop := &s.argOpers[ai]
			at := r
			if aop.dense {
				at = j
			}
			streamFeedValue(sp, ai, gw, gs, aop.at(at), &sum.blockFloats[ai])
		}
	}
	s.keyBuf = keyBuf

	nGroups := tbl.Len()
	sum.keyOffs = make([]uint32, 1, nGroups+1)
	sum.keyHashes = make([]uint64, nGroups)
	for g := 0; g < nGroups; g++ {
		k := tbl.Key(g)
		sum.keyData = append(sum.keyData, k...)
		sum.keyOffs = append(sum.keyOffs, uint32(len(sum.keyData)))
		sum.keyHashes[g] = tbl.KeyHash(g)
	}
	sum.words = words
	sum.strExts = strExts

	return sum, nil
}

func (x *execution) streamSummarizeSingleDict(w *worker, sum *streamBlockSummary, only *vec.Column, count int, idx []uint32) error {
	sp := x.q.stream
	s := w.stream
	dictLen := only.DictLen()
	slots := dictLen + 1 // slot dictLen represents NULL/missing keys
	stride := len(sp.words)
	numStr := len(sp.strExts)

	if sp.rowsOnly {
		s.codeCnt = fit(s.codeCnt, slots)
		cnts := s.codeCnt[:slots]
		clear(cnts)
		if idx == nil && only.Valid == nil && len(only.Codes8) >= count {
			codes := only.Codes8[:count]
			for _, c := range codes {
				cnts[c]++
			}
		} else {
			for j := 0; j < count; j++ {
				r := j
				if idx != nil {
					r = int(idx[j])
				}
				if !only.IsValid(r) {
					cnts[dictLen]++
				} else {
					cnts[only.Code(r)]++
				}
			}
		}
		nGroups := 0
		for _, c := range cnts {
			if c > 0 {
				nGroups++
			}
		}
		sum.keyOffs = make([]uint32, 1, nGroups+1)
		sum.keyHashes = make([]uint64, 0, nGroups)
		sum.dictCodes = make([]int32, 0, nGroups)
		sum.words = make([]int64, 0, nGroups)
		tag := bytesTag(only.Kind)
		for code := 0; code < slots; code++ {
			if cnts[code] == 0 {
				continue
			}
			start := len(sum.keyData)
			if code == dictLen {
				sum.keyData = append(sum.keyData, tagNull)
			} else {
				sum.keyData = appendKeyBytes(sum.keyData, tag, only.DictValue(code), false)
			}
			sum.keyOffs = append(sum.keyOffs, uint32(len(sum.keyData)))
			sum.keyHashes = append(sum.keyHashes, keyHash(sum.keyData[start:]))
			sum.dictCodes = append(sum.dictCodes, int32(code))
			sum.words = append(sum.words, cnts[code])
		}

		return nil
	}

	s.codeMap = fit(s.codeMap, slots)
	codeToLocal := s.codeMap[:slots]
	for i := range codeToLocal {
		codeToLocal[i] = -1
	}
	var seenCodes []int32
	var words []int64
	var strExts [][]byte

	// Fast path: single flat non-null KindInt argument without spread/string words.
	if len(sp.args) == 1 && numStr == 0 && !s.argOpers[0].dense {
		if ac := s.argOpers[0].onlyNonNull(); ac != nil && ac.Kind == vec.KindInt && ac.Layout == vec.Flat && ac.Valid == nil && streamWordsPureInt(sp) {
			vals := ac.Ints[:w.rows]
			for j := 0; j < count; j++ {
				r := j
				if idx != nil {
					r = int(idx[j])
				}
				code := dictLen
				if only.IsValid(r) {
					code = only.Code(r)
				}
				lg := int(codeToLocal[code])
				if lg < 0 {
					lg = len(seenCodes)
					codeToLocal[code] = int32(lg)
					seenCodes = append(seenCodes, int32(code))
					words = append(words, sp.init...)
				}
				gw := words[lg*stride : (lg+1)*stride]
				v := vals[r]
				for wi, wspec := range sp.words {
					switch wspec.op {
					case wordRows, wordCount, wordCountInt:
						gw[wi]++
					case wordSumInt:
						addInt64Words(gw[wi:wi+2], v)
					case wordMinInt:
						gw[wi] = min(gw[wi], v)
					case wordMaxInt:
						gw[wi] = max(gw[wi], v)
					}
				}
			}
			goto emitSummary
		}
	}

	for j := 0; j < count; j++ {
		if j&1023 == 0 {
			if err := x.check(); err != nil {
				return err
			}
		}
		r := j
		if idx != nil {
			r = int(idx[j])
		}
		code := dictLen
		if only.IsValid(r) {
			code = only.Code(r)
		}
		lg := int(codeToLocal[code])
		if lg < 0 {
			lg = len(seenCodes)
			codeToLocal[code] = int32(lg)
			seenCodes = append(seenCodes, int32(code))
			words = append(words, sp.init...)
			if numStr > 0 {
				strExts = append(strExts, make([][]byte, numStr)...)
			}
		}
		gw := words[lg*stride : (lg+1)*stride]
		for wi, wspec := range sp.words {
			if wspec.op == wordRows {
				gw[wi]++
			}
		}
		var gs [][]byte
		if numStr > 0 {
			gs = strExts[lg*numStr : (lg+1)*numStr]
		}
		for ai := range sp.args {
			aop := &s.argOpers[ai]
			at := r
			if aop.dense {
				at = j
			}
			streamFeedValue(sp, ai, gw, gs, aop.at(at), &sum.blockFloats[ai])
		}
	}

emitSummary:
	nGroups := len(seenCodes)
	sum.keyOffs = make([]uint32, 1, nGroups+1)
	sum.keyHashes = make([]uint64, nGroups)
	sum.dictCodes = seenCodes
	tag := bytesTag(only.Kind)
	for lg, code := range seenCodes {
		start := len(sum.keyData)
		if int(code) == dictLen {
			sum.keyData = append(sum.keyData, tagNull)
		} else {
			sum.keyData = appendKeyBytes(sum.keyData, tag, only.DictValue(int(code)), false)
		}
		sum.keyOffs = append(sum.keyOffs, uint32(len(sum.keyData)))
		sum.keyHashes[lg] = keyHash(sum.keyData[start:])
	}
	sum.words = words
	sum.strExts = strExts

	return nil
}

func streamWordsPureInt(sp *streamPlan) bool {
	for _, w := range sp.words {
		if w.op == wordVarN {
			return false
		}
	}

	return true
}

func (x *execution) streamSummarizeWindow(w *worker, sum *streamBlockSummary, count int, idx []uint32) error {
	sp := x.q.stream
	s := w.stream
	win := sp.window
	numArgs := len(sp.args)
	sum.blockFloats = make([]bool, numArgs)

	s.argOpers = fit(s.argOpers, numArgs)
	for i := range sp.args {
		op, err := w.operand(sp.args[i].expr, count, idx)
		if err != nil {
			return err
		}
		s.argOpers[i] = op
	}

	cloneRowVals := func(j, r int) []Value {
		row := make([]Value, numArgs)
		for ai := range sp.args {
			aop := &s.argOpers[ai]
			at := r
			if aop.dense {
				at = j
			}
			v := aop.at(at)
			if v.Kind == vec.KindFloat {
				sum.blockFloats[ai] = true
			} else if v.Kind == vec.KindString && sp.args[ai].numbers {
				if nv, ok := numberText(v.Bytes); ok && nv.Kind == vec.KindFloat {
					sum.blockFloats[ai] = true
				}
			}
			if len(v.Bytes) > 0 {
				v.Bytes = slices.Clone(v.Bytes)
			}
			row[ai] = v
		}

		return row
	}

	// Ungrouped sliding window: only the last min(count, win) rows matter for
	// following blocks (plus float-seen scan on earlier rows when needed).
	if len(sp.keys) == 0 {
		for ai := range sp.args {
			if s.argOpers[ai].cols[vec.KindFloat] != nil {
				sum.blockFloats[ai] = true
			} else if s.argOpers[ai].cols[vec.KindString] != nil && sp.args[ai].numbers {
				for j := 0; j < count; j++ {
					at := j
					if !s.argOpers[ai].dense && idx != nil {
						at = int(idx[j])
					}
					v := s.argOpers[ai].at(at)
					if v.Kind == vec.KindString {
						if nv, ok := numberText(v.Bytes); ok && nv.Kind == vec.KindFloat {
							sum.blockFloats[ai] = true

							break
						}
					}
				}
			}
		}
		start := max(0, count-win)
		tail := make([][]Value, 0, count-start)
		for j := start; j < count; j++ {
			r := j
			if idx != nil {
				r = int(idx[j])
			}
			tail = append(tail, cloneRowVals(j, r))
		}
		sum.tailRows = [][][]Value{tail}

		return nil
	}

	// Grouped sliding window: keep last <= win rows per distinct key in block.
	s.keyOpers = fit(s.keyOpers, len(sp.keys))
	for i, ke := range sp.keys {
		op, err := w.operand(ke, count, idx)
		if err != nil {
			return err
		}
		s.keyOpers[i] = op
	}
	arena := mem.NewArenaWithBudget(x.budget, x.op)
	defer arena.Free()
	tbl := vec.NewByteTable(arena)
	defer tbl.Release()
	var tails [][][]Value
	keyBuf := s.keyBuf[:0]
	for j := 0; j < count; j++ {
		if j&1023 == 0 {
			if err := x.check(); err != nil {
				return err
			}
		}
		r := j
		if idx != nil {
			r = int(idx[j])
		}
		keyBuf = keyBuf[:0]
		for ki := range sp.keys {
			kop := &s.keyOpers[ki]
			at := r
			if kop.dense {
				at = j
			}
			keyBuf = AppendKey(keyBuf, kop.at(at))
		}
		h := keyHash(keyBuf)
		g := tbl.IDHashed(keyBuf, h)
		if g == len(tails) {
			tails = append(tails, nil)
		}
		row := cloneRowVals(j, r)
		t := tails[g]
		if len(t) == win {
			copy(t, t[1:])
			t[win-1] = row
		} else {
			t = append(t, row)
		}
		tails[g] = t
	}
	s.keyBuf = keyBuf
	nGroups := tbl.Len()
	sum.keyOffs = make([]uint32, 1, nGroups+1)
	sum.keyHashes = make([]uint64, nGroups)
	for g := 0; g < nGroups; g++ {
		k := tbl.Key(g)
		sum.keyData = append(sum.keyData, k...)
		sum.keyOffs = append(sum.keyOffs, uint32(len(sum.keyData)))
		sum.keyHashes[g] = tbl.KeyHash(g)
	}
	sum.tailRows = tails

	return nil
}

func (x *execution) streamPrefixSummaries(sp *streamPlan, summaries []*streamBlockSummary, acct *mem.Account) error {
	numArgs := len(sp.args)
	runningFloats := make([]bool, numArgs)
	for _, s := range summaries {
		s.floatBefore = slices.Clone(runningFloats)
		for ai := 0; ai < numArgs; ai++ {
			runningFloats[ai] = runningFloats[ai] || s.blockFloats[ai]
		}
	}

	if sp.window > 0 {
		return x.streamPrefixWindow(sp, summaries)
	}

	stride := len(sp.words)
	numStr := len(sp.strExts)

	// Ungrouped prefix propagation.
	if len(sp.keys) == 0 {
		prefixWords := slices.Clone(sp.init)
		var prefixStr [][]byte
		if numStr > 0 {
			prefixStr = make([][]byte, numStr)
		}
		for _, s := range summaries {
			s.prefixWords = slices.Clone(prefixWords)
			if numStr > 0 {
				s.prefixStrExts = make([][]byte, numStr)
				for i, b := range prefixStr {
					if b != nil {
						s.prefixStrExts[i] = slices.Clone(b)
					}
				}
			}
			streamMergeWords(sp, prefixWords, s.words)
			if numStr > 0 {
				streamMergeStrExts(sp, prefixStr, s.strExts)
			}
			s.words = nil
			s.strExts = nil
		}

		return nil
	}

	// Grouped prefix propagation via pointer-free ByteTable.
	arena := mem.NewArenaWithBudget(x.budget, x.op)
	defer arena.Free()
	tbl := vec.NewByteTable(arena)
	defer tbl.Release()
	var prefixWords []int64
	var prefixStr [][]byte

	for _, s := range summaries {
		if err := x.check(); err != nil {
			return err
		}
		ng := s.numGroups()
		s.prefixWords = make([]int64, ng*stride)
		if numStr > 0 {
			s.prefixStrExts = make([][]byte, ng*numStr)
		}
		for lg := 0; lg < ng; lg++ {
			k := s.keyData[s.keyOffs[lg]:s.keyOffs[lg+1]]
			gid := tbl.IDHashed(k, s.keyHashes[lg])
			if gid*stride == len(prefixWords) {
				prefixWords = append(prefixWords, sp.init...)
				if numStr > 0 {
					prefixStr = append(prefixStr, make([][]byte, numStr)...)
				}
			}
			copy(s.prefixWords[lg*stride:(lg+1)*stride], prefixWords[gid*stride:(gid+1)*stride])
			streamMergeWords(sp, prefixWords[gid*stride:(gid+1)*stride], s.words[lg*stride:(lg+1)*stride])
			if numStr > 0 {
				for si := 0; si < numStr; si++ {
					if b := prefixStr[gid*numStr+si]; b != nil {
						s.prefixStrExts[lg*numStr+si] = slices.Clone(b)
					}
				}
				streamMergeStrExts(sp, prefixStr[gid*numStr:(gid+1)*numStr], s.strExts[lg*numStr:(lg+1)*numStr])
			}
		}
		s.words = nil
		s.strExts = nil
		if err := acct.Set(int64(tbl.Retained()) + 8*int64(cap(prefixWords))); err != nil {
			return err
		}
	}

	return nil
}

func (x *execution) streamPrefixWindow(sp *streamPlan, summaries []*streamBlockSummary) error {
	win := sp.window
	appendTail := func(dst, add [][]Value) [][]Value {
		if len(add) >= win {
			return slices.Clone(add[len(add)-win:])
		}
		need := len(dst) + len(add)
		if need > win {
			drop := need - win
			dst = append(dst[:0], dst[drop:]...)
		}

		return append(dst, add...)
	}

	if len(sp.keys) == 0 {
		var cur [][]Value
		for _, s := range summaries {
			s.prefixTail = [][][]Value{slices.Clone(cur)}
			cur = appendTail(cur, s.tailRows[0])
			s.tailRows = nil
		}

		return nil
	}

	arena := mem.NewArenaWithBudget(x.budget, x.op)
	defer arena.Free()
	tbl := vec.NewByteTable(arena)
	defer tbl.Release()
	var tails [][][]Value

	for _, s := range summaries {
		if err := x.check(); err != nil {
			return err
		}
		ng := s.numGroups()
		s.prefixTail = make([][][]Value, ng)
		for lg := 0; lg < ng; lg++ {
			k := s.keyData[s.keyOffs[lg]:s.keyOffs[lg+1]]
			gid := tbl.IDHashed(k, s.keyHashes[lg])
			if gid == len(tails) {
				tails = append(tails, nil)
			}
			s.prefixTail[lg] = slices.Clone(tails[gid])
			tails[gid] = appendTail(tails[gid], s.tailRows[lg])
		}
		s.tailRows = nil
	}

	return nil
}

func (x *execution) streamEvalBlock(w *worker, sum *streamBlockSummary) error {
	sp := x.q.stream
	s := w.stream
	count := sum.rows
	var idx []uint32
	if !sum.allRows {
		idx = sum.idx
	}

	numOuts := len(sp.outs)
	s.outs = fit(s.outs, numOuts)
	for i, o := range sp.outs {
		pureInt := o.fn == Count && sum.allRows
		s.outs[i].reset(w.rows, pureInt, false)
	}

	if sp.window > 0 {
		if err := x.streamEvalWindowBlock(w, sum, count, idx); err != nil {
			return err
		}
	} else {
		if err := x.streamEvalRunningBlock(w, sum, count, idx); err != nil {
			return err
		}
	}

	w.streamCols = fit(w.streamCols, numOuts)
	for i := range sp.outs {
		w.streamCols[i] = s.outs[i].finish(w.rows)
	}

	// Optional post-streamstats filter.
	if sp.postFilter != nil {
		op, err := w.operand(sp.postFilter, count, idx)
		if err != nil {
			return err
		}
		bc := op.cols[vec.KindBool]
		if bc == nil {
			return nil
		}
		if bc.Layout == vec.Const && bc.Valid == nil {
			if !bc.Bool(0) {
				return nil
			}
		} else {
			post := s.postIdx[:0]
			for j := 0; j < count; j++ {
				r := uint32(j)
				if idx != nil {
					r = idx[j]
				}
				at := int(r)
				if op.dense {
					at = j
				}
				if bc.IsValid(at) && bc.Bool(at) {
					post = append(post, r)
				}
			}
			s.postIdx = post
			count = len(post)
			if count == 0 {
				return nil
			}
			if count == w.rows {
				idx = nil
			} else {
				idx = post
			}
		}
	}

	w.blocks++
	w.matched += int64(count)
	if x.q.agg != nil {
		return w.agg.block(count, idx)
	}

	if sum.limitRows > 0 && count > sum.limitRows {
		if idx == nil {
			post := s.postIdx[:0]
			for j := 0; j < sum.limitRows; j++ {
				post = append(post, uint32(j))
			}
			s.postIdx = post
			idx = post
		} else {
			idx = idx[:sum.limitRows]
		}
		count = sum.limitRows
	}

	limitedPost := x.q.limit > 0 && len(x.q.order) == 0 && sp.postFilter != nil
	if limitedPost {
		rem := int64(x.q.limit) - x.taken.Load()
		if rem <= 0 {
			return errEnough
		}
		if int64(count) > rem {
			if idx == nil {
				post := s.postIdx[:0]
				for j := 0; j < int(rem); j++ {
					post = append(post, uint32(j))
				}
				s.postIdx = post
				idx = post
			} else {
				idx = idx[:rem]
			}
			count = int(rem)
		}
	}
	if err := w.project(count, idx); err != nil {
		return err
	}
	if limitedPost && x.taken.Add(int64(count)) >= int64(x.q.limit) {
		return errEnough
	}

	return nil
}

func (x *execution) streamEvalRunningBlock(w *worker, sum *streamBlockSummary, count int, idx []uint32) error {
	sp := x.q.stream
	s := w.stream
	stride := len(sp.words)
	numArgs := len(sp.args)
	numStr := len(sp.strExts)
	seenFloats := slices.Clone(sum.floatBefore)

	// Fast path 1: ungrouped count() only.
	if len(sp.keys) == 0 && sp.countOnly {
		cnt := sum.prefixWords[0]
		out := &s.outs[0]
		if sum.allRows {
			out.hasInt = true
			dst := out.ints[:count]
			if sp.excludeCurrent {
				for j := range dst {
					dst[j] = cnt
					cnt++
				}
			} else {
				for j := range dst {
					cnt++
					dst[j] = cnt
				}
			}

			return nil
		}
		if sp.excludeCurrent {
			for j := 0; j < count; j++ {
				out.putInt(int(idx[j]), cnt, w.rows)
				cnt++
			}
		} else {
			for j := 0; j < count; j++ {
				cnt++
				out.putInt(int(idx[j]), cnt, w.rows)
			}
		}

		return nil
	}

	s.argOpers = fit(s.argOpers, numArgs)
	for i := range sp.args {
		op, err := w.operand(sp.args[i].expr, count, idx)
		if err != nil {
			return err
		}
		s.argOpers[i] = op
	}

	// Fast path 2: ungrouped general running aggregates.
	if len(sp.keys) == 0 {
		words := sum.prefixWords
		strExts := sum.prefixStrExts
		for j := 0; j < count; j++ {
			r := j
			if idx != nil {
				r = int(idx[j])
			}
			if sp.excludeCurrent {
				for oi := range sp.outs {
					streamEmitOut(sp, &sp.outs[oi], words, strExts, seenFloats, &s.outs[oi], r, w.rows)
				}
			}
			for wi, wspec := range sp.words {
				if wspec.op == wordRows {
					words[wi]++
				}
			}
			for ai := range sp.args {
				aop := &s.argOpers[ai]
				at := r
				if aop.dense {
					at = j
				}
				streamFeedValue(sp, ai, words, strExts, aop.at(at), &seenFloats[ai])
			}
			if !sp.excludeCurrent {
				for oi := range sp.outs {
					streamEmitOut(sp, &sp.outs[oi], words, strExts, seenFloats, &s.outs[oi], r, w.rows)
				}
			}
		}

		return nil
	}

	// Evaluate key operands.
	s.keyOpers = fit(s.keyOpers, len(sp.keys))
	for i, ke := range sp.keys {
		op, err := w.operand(ke, count, idx)
		if err != nil {
			return err
		}
		s.keyOpers[i] = op
	}

	// Fast path 3: single dict-encoded string/variant key column (zero per-row hashing).
	if len(sp.keys) == 1 && !s.keyOpers[0].dense {
		if only := s.keyOpers[0].onlyNonNull(); only != nil && only.Layout == vec.Dict && (only.Kind == vec.KindString || only.Kind == vec.KindVariant) {
			return x.streamEvalSingleDict(w, sum, only, count, idx, seenFloats)
		}
	}

	// General grouped running evaluation: rebuild lookup table from sum.keyData.
	arena := mem.NewArenaWithBudget(x.budget, x.op)
	defer arena.Free()
	tbl := vec.NewByteTable(arena)
	defer tbl.Release()
	ng := sum.numGroups()
	for lg := 0; lg < ng; lg++ {
		tbl.IDHashed(sum.keyData[sum.keyOffs[lg]:sum.keyOffs[lg+1]], sum.keyHashes[lg])
	}
	words := sum.prefixWords
	strExts := sum.prefixStrExts
	keyBuf := s.keyBuf[:0]
	for j := 0; j < count; j++ {
		if j&1023 == 0 {
			if err := x.check(); err != nil {
				return err
			}
		}
		r := j
		if idx != nil {
			r = int(idx[j])
		}
		keyBuf = keyBuf[:0]
		for ki := range sp.keys {
			kop := &s.keyOpers[ki]
			at := r
			if kop.dense {
				at = j
			}
			keyBuf = AppendKey(keyBuf, kop.at(at))
		}
		lg, ok := tbl.LookupHashed(keyBuf, keyHash(keyBuf))
		if !ok {
			continue
		}
		gw := words[lg*stride : (lg+1)*stride]
		var gs [][]byte
		if numStr > 0 {
			gs = strExts[lg*numStr : (lg+1)*numStr]
		}
		if sp.excludeCurrent {
			for oi := range sp.outs {
				streamEmitOut(sp, &sp.outs[oi], gw, gs, seenFloats, &s.outs[oi], r, w.rows)
			}
		}
		for wi, wspec := range sp.words {
			if wspec.op == wordRows {
				gw[wi]++
			}
		}
		for ai := range sp.args {
			aop := &s.argOpers[ai]
			at := r
			if aop.dense {
				at = j
			}
			streamFeedValue(sp, ai, gw, gs, aop.at(at), &seenFloats[ai])
		}
		if !sp.excludeCurrent {
			for oi := range sp.outs {
				streamEmitOut(sp, &sp.outs[oi], gw, gs, seenFloats, &s.outs[oi], r, w.rows)
			}
		}
	}
	s.keyBuf = keyBuf

	return nil
}

func (x *execution) streamEvalSingleDict(w *worker, sum *streamBlockSummary, only *vec.Column, count int, idx []uint32, seenFloats []bool) error {
	sp := x.q.stream
	s := w.stream
	dictLen := only.DictLen()
	slots := dictLen + 1
	stride := len(sp.words)
	numStr := len(sp.strExts)

	// Map each dict code (and dictLen for NULL) directly to its local group index
	// in sum.prefixWords using sum.dictCodes recorded during Phase 1 (zero hashing
	// and zero allocations).
	s.codeMap = fit(s.codeMap, slots)
	codeToLocal := s.codeMap[:slots]
	for i := range codeToLocal {
		codeToLocal[i] = -1
	}
	for lg, code := range sum.dictCodes {
		codeToLocal[code] = int32(lg)
	}

	// Ultra-hot inner loop: single count() by dict-encoded key.
	if sp.countOnly {
		s.codeCnt = fit(s.codeCnt, slots)
		state := s.codeCnt[:slots]
		for code := 0; code < slots; code++ {
			if lg := codeToLocal[code]; lg >= 0 {
				state[code] = sum.prefixWords[lg]
			} else {
				state[code] = 0
			}
		}
		out := &s.outs[0]
		if sum.allRows && only.Valid == nil && len(only.Codes8) >= count {
			out.hasInt = true
			dst := out.ints[:count]
			codes := only.Codes8[:count]
			if sp.excludeCurrent {
				for j, c := range codes {
					cnt := state[c]
					state[c] = cnt + 1
					dst[j] = cnt
				}
			} else {
				for j, c := range codes {
					cnt := state[c] + 1
					state[c] = cnt
					dst[j] = cnt
				}
			}

			return nil
		}
		if sum.allRows {
			out.hasInt = true
			dst := out.ints[:count]
			if sp.excludeCurrent {
				for r := 0; r < count; r++ {
					code := dictLen
					if only.IsValid(r) {
						code = only.Code(r)
					}
					cnt := state[code]
					state[code] = cnt + 1
					dst[r] = cnt
				}
			} else {
				for r := 0; r < count; r++ {
					code := dictLen
					if only.IsValid(r) {
						code = only.Code(r)
					}
					cnt := state[code] + 1
					state[code] = cnt
					dst[r] = cnt
				}
			}

			return nil
		}
		if sp.excludeCurrent {
			for j := 0; j < count; j++ {
				r := int(idx[j])
				code := dictLen
				if only.IsValid(r) {
					code = only.Code(r)
				}
				cnt := state[code]
				state[code] = cnt + 1
				out.putInt(r, cnt, w.rows)
			}
		} else {
			for j := 0; j < count; j++ {
				r := int(idx[j])
				code := dictLen
				if only.IsValid(r) {
					code = only.Code(r)
				}
				cnt := state[code] + 1
				state[code] = cnt
				out.putInt(r, cnt, w.rows)
			}
		}

		return nil
	}

	words := sum.prefixWords
	strExts := sum.prefixStrExts

	// Fast path: single flat non-null KindInt argument, no float seen yet,
	// no string extremes or spread words.
	if len(sp.args) == 1 && numStr == 0 && !seenFloats[0] && !s.argOpers[0].dense && streamWordsPureInt(sp) {
		if ac := s.argOpers[0].onlyNonNull(); ac != nil && ac.Kind == vec.KindInt && ac.Layout == vec.Flat && ac.Valid == nil {
			vals := ac.Ints[:w.rows]
			for j := 0; j < count; j++ {
				r := j
				if idx != nil {
					r = int(idx[j])
				}
				code := dictLen
				if only.IsValid(r) {
					code = only.Code(r)
				}
				lg := int(codeToLocal[code])
				if lg < 0 {
					continue
				}
				gw := words[lg*stride : (lg+1)*stride]
				if sp.excludeCurrent {
					streamEmitPureIntOuts(sp, gw, s.outs, r, w.rows)
				}
				v := vals[r]
				for wi, wspec := range sp.words {
					switch wspec.op {
					case wordRows, wordCount, wordCountInt:
						gw[wi]++
					case wordSumInt:
						addInt64Words(gw[wi:wi+2], v)
					case wordMinInt:
						gw[wi] = min(gw[wi], v)
					case wordMaxInt:
						gw[wi] = max(gw[wi], v)
					}
				}
				if !sp.excludeCurrent {
					streamEmitPureIntOuts(sp, gw, s.outs, r, w.rows)
				}
			}

			return nil
		}
	}

	for j := 0; j < count; j++ {
		if j&1023 == 0 {
			if err := x.check(); err != nil {
				return err
			}
		}
		r := j
		if idx != nil {
			r = int(idx[j])
		}
		code := dictLen
		if only.IsValid(r) {
			code = only.Code(r)
		}
		lg := int(codeToLocal[code])
		if lg < 0 {
			continue
		}
		gw := words[lg*stride : (lg+1)*stride]
		var gs [][]byte
		if numStr > 0 {
			gs = strExts[lg*numStr : (lg+1)*numStr]
		}
		if sp.excludeCurrent {
			for oi := range sp.outs {
				streamEmitOut(sp, &sp.outs[oi], gw, gs, seenFloats, &s.outs[oi], r, w.rows)
			}
		}
		for wi, wspec := range sp.words {
			if wspec.op == wordRows {
				gw[wi]++
			}
		}
		for ai := range sp.args {
			aop := &s.argOpers[ai]
			at := r
			if aop.dense {
				at = j
			}
			streamFeedValue(sp, ai, gw, gs, aop.at(at), &seenFloats[ai])
		}
		if !sp.excludeCurrent {
			for oi := range sp.outs {
				streamEmitOut(sp, &sp.outs[oi], gw, gs, seenFloats, &s.outs[oi], r, w.rows)
			}
		}
	}

	return nil
}

// streamWinRing is a per-group circular buffer of up to Window rows with an
// O(1) incremental fast path for Count and pure-integer Sum/Avg.
type streamWinRing struct {
	buf      [][]Value
	head     int
	size     int
	cap      int
	intCnt   []int64
	intSum   []vec.Int128
	floatCnt []int64
	valCnt   []int64
}

func newStreamWinRing(win, numArgs int, seed [][]Value, sp *streamPlan) *streamWinRing {
	r := &streamWinRing{
		buf:      make([][]Value, win),
		cap:      win,
		intCnt:   make([]int64, numArgs),
		intSum:   make([]vec.Int128, numArgs),
		floatCnt: make([]int64, numArgs),
		valCnt:   make([]int64, numArgs),
	}
	for _, row := range seed {
		r.push(row, sp)
	}

	return r
}

func (r *streamWinRing) adjustArg(ai int, v Value, sp *streamPlan, add bool) {
	if v.IsNull() {
		return
	}
	sign := int64(1)
	if !add {
		sign = -1
	}
	r.valCnt[ai] += sign
	switch v.Kind {
	case vec.KindInt:
		r.intCnt[ai] += sign
		if add {
			r.intSum[ai].AddInt64(v.Int)
		} else {
			r.intSum[ai] = subInt64FromInt128(r.intSum[ai], v.Int)
		}
	case vec.KindFloat:
		r.floatCnt[ai] += sign
	case vec.KindString:
		if sp.args[ai].numbers {
			if nv, ok := numberText(v.Bytes); ok {
				if nv.Kind == vec.KindInt {
					r.intCnt[ai] += sign
					if add {
						r.intSum[ai].AddInt64(nv.Int)
					} else {
						r.intSum[ai] = subInt64FromInt128(r.intSum[ai], nv.Int)
					}
				} else {
					r.floatCnt[ai] += sign
				}
			}
		}
	}
}

func subInt64FromInt128(dst vec.Int128, v int64) vec.Int128 {
	// dst -= v: handle MinInt64 safely using unsigned subtraction with borrow.
	uv := uint64(v)
	var hi int64
	if v < 0 {
		hi = -1
	}
	borrow := uint64(0)
	if dst.Lo < uv {
		borrow = 1
	}
	dst.Lo -= uv
	dst.Hi -= hi + int64(borrow)

	return dst
}

func (r *streamWinRing) push(row []Value, sp *streamPlan) {
	var slot int
	if r.size == r.cap {
		slot = r.head
		old := r.buf[slot]
		for ai, ov := range old {
			r.adjustArg(ai, ov, sp, false)
		}
		r.head++
		if r.head == r.cap {
			r.head = 0
		}
	} else {
		slot = r.head + r.size
		if slot >= r.cap {
			slot -= r.cap
		}
		r.size++
	}
	r.buf[slot] = row
	for ai, nv := range row {
		r.adjustArg(ai, nv, sp, true)
	}
}

func (r *streamWinRing) emit(sp *streamPlan, seenFloats []bool, outs []streamOutBuf, rowIdx, blockRows int, tmpWords []int64, tmpStrs [][]byte) {
	// O(1) fast path when every output is Count/Sum/Avg and no floats are inside the ring.
	if sp.intOnlySum {
		allPureInt := true
		for ai := range sp.args {
			if r.floatCnt[ai] != 0 {
				allPureInt = false

				break
			}
		}
		if allPureInt {
			for oi := range sp.outs {
				o := &sp.outs[oi]
				out := &outs[oi]
				switch o.fn {
				case Count:
					if o.arg < 0 {
						out.putInt(rowIdx, int64(r.size), blockRows)
					} else {
						out.putInt(rowIdx, r.valCnt[o.arg], blockRows)
					}
				case Sum:
					ni := r.intCnt[o.arg]
					if ni == 0 {
						continue
					}
					s := r.intSum[o.arg]
					if iv, ok := s.Int64(); ok {
						out.putInt(rowIdx, iv, blockRows)

						continue
					}
					out.putFloat(rowIdx, s.Float64(), blockRows)
				case Avg:
					ni := r.intCnt[o.arg]
					if ni == 0 {
						continue
					}
					out.putFloat(rowIdx, r.intSum[o.arg].Float64()/float64(ni), blockRows)
				}
			}

			return
		}
	}

	// General exact window recomputation over the <= Window entries in ring.
	copy(tmpWords, sp.init)
	for i := range tmpStrs {
		tmpStrs[i] = nil
	}
	for wi, wspec := range sp.words {
		if wspec.op == wordRows {
			tmpWords[wi] = int64(r.size)
		}
	}
	for k := 0; k < r.size; k++ {
		slot := r.head + k
		if slot >= r.cap {
			slot -= r.cap
		}
		vals := r.buf[slot]
		for ai, v := range vals {
			var dummy bool
			streamFeedValue(sp, ai, tmpWords, tmpStrs, v, &dummy)
		}
	}
	for oi := range sp.outs {
		streamEmitOut(sp, &sp.outs[oi], tmpWords, tmpStrs, seenFloats, &outs[oi], rowIdx, blockRows)
	}
}

func streamEmitPureIntOuts(sp *streamPlan, gw []int64, outs []streamOutBuf, r, rows int) {
	for oi := range sp.outs {
		o := &sp.outs[oi]
		out := &outs[oi]
		switch o.fn {
		case Count:
			i := o.rows
			if i < 0 {
				i = o.count
			}
			out.putInt(r, gw[i], rows)
		case Sum:
			if gw[o.countInt] == 0 {
				continue
			}
			s := vec.Int128{Lo: uint64(gw[o.ints]), Hi: gw[o.ints+1]}
			if iv, ok := s.Int64(); ok {
				out.putInt(r, iv, rows)
			} else {
				out.putFloat(r, s.Float64(), rows)
			}
		case Avg:
			ni := gw[o.countInt]
			if ni == 0 {
				continue
			}
			s := vec.Int128{Lo: uint64(gw[o.ints]), Hi: gw[o.ints+1]}
			out.putFloat(r, s.Float64()/float64(ni), rows)
		case Min, Max:
			if gw[o.countInt] == 0 {
				continue
			}
			out.putInt(r, gw[o.ints], rows)
		}
	}
}

func (x *execution) streamEvalWindowBlock(w *worker, sum *streamBlockSummary, count int, idx []uint32) error {
	sp := x.q.stream
	s := w.stream
	win := sp.window
	numArgs := len(sp.args)
	seenFloats := slices.Clone(sum.floatBefore)

	s.argOpers = fit(s.argOpers, numArgs)
	for i := range sp.args {
		op, err := w.operand(sp.args[i].expr, count, idx)
		if err != nil {
			return err
		}
		s.argOpers[i] = op
	}

	// Fast path: ungrouped sliding window Sum/Avg/Count over a single flat
	// non-null KindInt column with no prior floats and all rows selected.
	if len(sp.keys) == 0 && numArgs == 1 && len(sp.outs) == 1 && !seenFloats[0] && sum.allRows && !s.argOpers[0].dense {
		o := &sp.outs[0]
		if o.fn == Sum || o.fn == Avg || o.fn == Count {
			if ac := s.argOpers[0].onlyNonNull(); ac != nil && ac.Kind == vec.KindInt && ac.Layout == vec.Flat && ac.Valid == nil {
				if x.streamEvalWindowFlatInt(w, sum, ac.Ints[:count], o) {
					return nil
				}
			}
		}
	}

	tmpWords := make([]int64, len(sp.words))
	var tmpStrs [][]byte
	if len(sp.strExts) > 0 {
		tmpStrs = make([][]byte, len(sp.strExts))
	}

	readRow := func(j, r int, dst []Value) []Value {
		if len(dst) < numArgs {
			dst = make([]Value, numArgs)
		}
		for ai := range sp.args {
			aop := &s.argOpers[ai]
			at := r
			if aop.dense {
				at = j
			}
			dst[ai] = aop.at(at)
		}

		return dst
	}
	markFloats := func(row []Value) {
		for ai, v := range row {
			if seenFloats[ai] {
				continue
			}
			if v.Kind == vec.KindFloat {
				seenFloats[ai] = true
			} else if v.Kind == vec.KindString && sp.args[ai].numbers {
				if nv, ok := numberText(v.Bytes); ok && nv.Kind == vec.KindFloat {
					seenFloats[ai] = true
				}
			}
		}
	}

	// Ungrouped sliding window.
	if len(sp.keys) == 0 {
		ring := newStreamWinRing(win, numArgs, sum.prefixTail[0], sp)
		// Reuse a ring of value slices to keep per-row allocations at zero.
		valRing := make([][]Value, win+1)
		for i := range valRing {
			valRing[i] = make([]Value, numArgs)
		}
		vpos := 0
		for j := 0; j < count; j++ {
			r := j
			if idx != nil {
				r = int(idx[j])
			}
			row := readRow(j, r, valRing[vpos])
			vpos++
			if vpos == len(valRing) {
				vpos = 0
			}
			if sp.excludeCurrent {
				ring.emit(sp, seenFloats, s.outs, r, w.rows, tmpWords, tmpStrs)
				markFloats(row)
				ring.push(row, sp)
			} else {
				markFloats(row)
				ring.push(row, sp)
				ring.emit(sp, seenFloats, s.outs, r, w.rows, tmpWords, tmpStrs)
			}
		}

		return nil
	}

	// Grouped sliding window.
	s.keyOpers = fit(s.keyOpers, len(sp.keys))
	for i, ke := range sp.keys {
		op, err := w.operand(ke, count, idx)
		if err != nil {
			return err
		}
		s.keyOpers[i] = op
	}
	arena := mem.NewArenaWithBudget(x.budget, x.op)
	defer arena.Free()
	tbl := vec.NewByteTable(arena)
	defer tbl.Release()
	ng := sum.numGroups()
	rings := make([]*streamWinRing, ng)
	for lg := 0; lg < ng; lg++ {
		tbl.IDHashed(sum.keyData[sum.keyOffs[lg]:sum.keyOffs[lg+1]], sum.keyHashes[lg])
		rings[lg] = newStreamWinRing(win, numArgs, sum.prefixTail[lg], sp)
	}
	keyBuf := s.keyBuf[:0]
	for j := 0; j < count; j++ {
		if j&1023 == 0 {
			if err := x.check(); err != nil {
				return err
			}
		}
		r := j
		if idx != nil {
			r = int(idx[j])
		}
		keyBuf = keyBuf[:0]
		for ki := range sp.keys {
			kop := &s.keyOpers[ki]
			at := r
			if kop.dense {
				at = j
			}
			keyBuf = AppendKey(keyBuf, kop.at(at))
		}
		lg, ok := tbl.LookupHashed(keyBuf, keyHash(keyBuf))
		if !ok {
			continue
		}
		row := readRow(j, r, nil)
		ring := rings[lg]
		if sp.excludeCurrent {
			ring.emit(sp, seenFloats, s.outs, r, w.rows, tmpWords, tmpStrs)
			markFloats(row)
			ring.push(row, sp)
		} else {
			markFloats(row)
			ring.push(row, sp)
			ring.emit(sp, seenFloats, s.outs, r, w.rows, tmpWords, tmpStrs)
		}
	}
	s.keyBuf = keyBuf

	return nil
}

// streamEvalWindowFlatInt evaluates an ungrouped sliding window Sum/Avg/Count
// directly over a flat non-null int64 column without per-row Value/ring overhead.
// Returns false if any prefix element is non-int or a Sum overflows int64,
// falling back to the general streamWinRing path.
func (x *execution) streamEvalWindowFlatInt(w *worker, sum *streamBlockSummary, src []int64, o *streamOut) bool {
	sp := x.q.stream
	s := w.stream
	win := sp.window
	count := len(src)
	seed := sum.prefixTail[0]
	seedLen := len(seed)
	if seedLen > win {
		return false
	}

	s.seedInts = fit(s.seedInts, seedLen)
	seedInts := s.seedInts[:seedLen]
	var acc vec.Int128
	for i, row := range seed {
		if len(row) == 0 || row[0].Kind != vec.KindInt {
			return false
		}
		v := row[0].Int
		seedInts[i] = v
		acc.AddInt64(v)
	}

	out := &s.outs[0]
	switch o.fn {
	case Count:
		out.allInt = true
		out.hasInt = true
		out.ints = sized(out.ints, count)
		dst := out.ints[:count]
		if sp.excludeCurrent {
			for j := range dst {
				n := seedLen + j
				if n > win {
					n = win
				}
				dst[j] = int64(n)
			}
		} else {
			for j := range dst {
				n := seedLen + j + 1
				if n > win {
					n = win
				}
				dst[j] = int64(n)
			}
		}

		return true

	case Sum:
		allValid := !sp.excludeCurrent || seedLen > 0
		out.allInt = allValid
		out.initInt(count)
		dst := out.ints[:count]
		if !allValid && count > 1 {
			// Every row except row 0 has at least 1 element in its window.
			setValidFromOne(out.intValid, count)
		}
		warm := min(count, win)
		if sp.excludeCurrent {
			for j := 0; j < warm; j++ {
				if seedLen+j > 0 {
					iv, ok := acc.Int64()
					if !ok {
						out.reset(w.rows, false, false)

						return false
					}
					dst[j] = iv
				}
				acc.AddInt64(src[j])
				if ev := seedLen + j - win; ev >= 0 {
					if ev < seedLen {
						acc = subInt64FromInt128(acc, seedInts[ev])
					} else {
						acc = subInt64FromInt128(acc, src[ev-seedLen])
					}
				}
			}
			if count > win {
				tailDst := dst[win:count]
				curSrc := src[win:count]
				prevSrc := src[:count-win]
				_ = prevSrc[len(tailDst)-1]
				_ = curSrc[len(tailDst)-1]
				for k := range tailDst {
					iv, ok := acc.Int64()
					if !ok {
						out.reset(w.rows, false, false)

						return false
					}
					tailDst[k] = iv
					acc.AddInt64(curSrc[k])
					acc = subInt64FromInt128(acc, prevSrc[k])
				}
			}
		} else {
			for j := 0; j < warm; j++ {
				acc.AddInt64(src[j])
				if ev := seedLen + j - win; ev >= 0 {
					if ev < seedLen {
						acc = subInt64FromInt128(acc, seedInts[ev])
					} else {
						acc = subInt64FromInt128(acc, src[ev-seedLen])
					}
				}
				iv, ok := acc.Int64()
				if !ok {
					out.reset(w.rows, false, false)

					return false
				}
				dst[j] = iv
			}
			if count > win {
				tailDst := dst[win:count]
				curSrc := src[win:count]
				prevSrc := src[:count-win]
				_ = prevSrc[len(tailDst)-1]
				_ = curSrc[len(tailDst)-1]
				for k := range tailDst {
					acc.AddInt64(curSrc[k])
					acc = subInt64FromInt128(acc, prevSrc[k])
					iv, ok := acc.Int64()
					if !ok {
						out.reset(w.rows, false, false)

						return false
					}
					tailDst[k] = iv
				}
			}
		}

		return true

	case Avg:
		allValid := !sp.excludeCurrent || seedLen > 0
		out.allFloat = allValid
		out.initFloat(count)
		dst := out.floats[:count]
		if !allValid && count > 1 {
			setValidFromOne(out.floatValid, count)
		}
		warm := min(count, win)
		fwin := float64(win)
		if sp.excludeCurrent {
			for j := 0; j < warm; j++ {
				if n := seedLen + j; n > 0 {
					if n > win {
						n = win
					}
					dst[j] = acc.Float64() / float64(n)
				}
				acc.AddInt64(src[j])
				if ev := seedLen + j - win; ev >= 0 {
					if ev < seedLen {
						acc = subInt64FromInt128(acc, seedInts[ev])
					} else {
						acc = subInt64FromInt128(acc, src[ev-seedLen])
					}
				}
			}
			if count > win {
				tailDst := dst[win:count]
				curSrc := src[win:count]
				prevSrc := src[:count-win]
				_ = prevSrc[len(tailDst)-1]
				_ = curSrc[len(tailDst)-1]
				for k := range tailDst {
					tailDst[k] = acc.Float64() / fwin
					acc.AddInt64(curSrc[k])
					acc = subInt64FromInt128(acc, prevSrc[k])
				}
			}
		} else {
			for j := 0; j < warm; j++ {
				acc.AddInt64(src[j])
				if ev := seedLen + j - win; ev >= 0 {
					if ev < seedLen {
						acc = subInt64FromInt128(acc, seedInts[ev])
					} else {
						acc = subInt64FromInt128(acc, src[ev-seedLen])
					}
				}
				n := seedLen + j + 1
				if n > win {
					n = win
				}
				dst[j] = acc.Float64() / float64(n)
			}
			if count > win {
				tailDst := dst[win:count]
				curSrc := src[win:count]
				prevSrc := src[:count-win]
				_ = prevSrc[len(tailDst)-1]
				_ = curSrc[len(tailDst)-1]
				for k := range tailDst {
					acc.AddInt64(curSrc[k])
					acc = subInt64FromInt128(acc, prevSrc[k])
					tailDst[k] = acc.Float64() / fwin
				}
			}
		}

		return true
	}

	return false
}

// setValidFromOne marks bits [1, n) valid in bm (leaving bit 0 clear).
func setValidFromOne(bm vec.Bitmap, n int) {
	words := vec.BitmapWords(n)
	for i := 0; i < words; i++ {
		bm[i] = ^uint64(0)
	}
	bm[0] &^= 1
	if rem := uint(n & 63); rem != 0 {
		bm[words-1] &= (uint64(1) << rem) - 1
	}
}
