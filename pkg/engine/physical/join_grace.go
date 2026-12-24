package physical

import (
	"context"
	"encoding/binary"
	"errors"
	"math"
	"time"

	"github.com/lynxbase/lynxdb/pkg/colstore/exec"
	"github.com/lynxbase/lynxdb/pkg/engine/pipeline"
	"github.com/lynxbase/lynxdb/pkg/event"
	"github.com/lynxbase/lynxdb/pkg/ir"
	"github.com/lynxbase/lynxdb/pkg/mem"
	"github.com/lynxbase/lynxdb/pkg/spill"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

const (
	joinAbsentType uint8 = 0xFF
	joinMaxDepth   int   = 3
	joinSubParts   int   = 16
)

var joinDepthSalts = [joinMaxDepth]uint64{
	0x9e3779b97f4a7c15,
	0xbf58476d1ce4e5b9,
	0x94d049bb133111eb,
}

// joinCol stores one column of a join build table in completely pointer-free
// flat slices (~64-96 B/row across typical schemas, zero GC pointer scan).
type joinCol struct {
	types   []uint8  // 0xFF = absent; otherwise event.FieldType
	nums    []int64  // lazily allocated for Int, Float(bits), Bool(0/1), Timestamp(ns), Duration(ns)
	strOffs []uint32 // len = rows+1 when strings/arrays/objects exist
	strData []byte   // raw string bytes or binary-encoded Array/Object bytes
}

func (c *joinCol) ensureLen(rows int) {
	if len(c.types) < rows {
		pad := rows - len(c.types)
		for range pad {
			c.types = append(c.types, joinAbsentType)
		}
		if len(c.nums) != 0 {
			c.nums = append(c.nums, make([]int64, pad)...)
		}
		if len(c.strOffs) != 0 {
			end := uint32(len(c.strData))
			for range pad {
				c.strOffs = append(c.strOffs, end)
			}
		}
	}
}

func (c *joinCol) appendAbsent() {
	c.types = append(c.types, joinAbsentType)
	if len(c.nums) != 0 {
		c.nums = append(c.nums, 0)
	}
	if len(c.strOffs) != 0 {
		c.strOffs = append(c.strOffs, uint32(len(c.strData)))
	}
}

func (c *joinCol) appendValue(v event.Value) {
	typ := v.Type()
	c.types = append(c.types, uint8(typ))
	row := len(c.types) - 1
	switch typ {
	case event.FieldTypeNull:
		if len(c.nums) != 0 {
			c.nums = append(c.nums, 0)
		}
		if len(c.strOffs) != 0 {
			c.strOffs = append(c.strOffs, uint32(len(c.strData)))
		}
	case event.FieldTypeInt, event.FieldTypeFloat, event.FieldTypeBool, event.FieldTypeTimestamp, event.FieldTypeDuration:
		if len(c.nums) == 0 {
			c.nums = make([]int64, row+1)
		} else {
			c.nums = append(c.nums, 0)
		}
		switch typ {
		case event.FieldTypeInt:
			c.nums[row] = v.AsInt()
		case event.FieldTypeFloat:
			c.nums[row] = int64(math.Float64bits(v.AsFloat()))
		case event.FieldTypeBool:
			if v.AsBool() {
				c.nums[row] = 1
			}
		case event.FieldTypeTimestamp:
			c.nums[row] = v.AsTimestamp().UnixNano()
		case event.FieldTypeDuration:
			c.nums[row] = int64(v.AsDuration())
		}
		if len(c.strOffs) != 0 {
			c.strOffs = append(c.strOffs, uint32(len(c.strData)))
		}
	case event.FieldTypeString, event.FieldTypeArray, event.FieldTypeObject:
		if len(c.nums) != 0 {
			c.nums = append(c.nums, 0)
		}
		if len(c.strOffs) == 0 {
			c.strOffs = make([]uint32, row+1)
		}
		if typ == event.FieldTypeString {
			c.strData = append(c.strData, v.AsString()...)
		} else {
			c.strData = pipeline.AppendEventValue(c.strData, v)
		}
		c.strOffs = append(c.strOffs, uint32(len(c.strData)))
	default:
		if len(c.nums) != 0 {
			c.nums = append(c.nums, 0)
		}
		if len(c.strOffs) != 0 {
			c.strOffs = append(c.strOffs, uint32(len(c.strData)))
		}
	}
}

func (c *joinCol) valueAt(row int) (event.Value, bool) {
	if row >= len(c.types) {
		return event.Value{}, false
	}
	t := c.types[row]
	if t == joinAbsentType {
		return event.Value{}, false
	}
	switch event.FieldType(t) {
	case event.FieldTypeNull:
		return event.NullValue(), true
	case event.FieldTypeInt:
		return event.IntValue(c.nums[row]), true
	case event.FieldTypeFloat:
		return event.FloatValue(math.Float64frombits(uint64(c.nums[row]))), true
	case event.FieldTypeBool:
		return event.BoolValue(c.nums[row] != 0), true
	case event.FieldTypeTimestamp:
		return event.TimestampValue(time.Unix(0, c.nums[row]).UTC()), true
	case event.FieldTypeDuration:
		return event.DurationValue(time.Duration(c.nums[row])), true
	case event.FieldTypeString:
		s, e := c.strOffs[row], c.strOffs[row+1]
		return event.StringValue(string(c.strData[s:e])), true
	case event.FieldTypeArray, event.FieldTypeObject:
		s, e := c.strOffs[row], c.strOffs[row+1]
		v, _, err := pipeline.DecodeEventValue(c.strData[s:e], 0)
		if err != nil {
			return event.NullValue(), true
		}
		return v, true
	default:
		return event.NullValue(), true
	}
}

func (c *joinCol) heldBytes() int64 {
	return int64(cap(c.types)) + int64(cap(c.nums))*8 + int64(cap(c.strOffs))*4 + int64(cap(c.strData))
}

// joinColTable stores build rows in columnar pointer-free slices.
type joinColTable struct {
	colNames []string
	colIdx   map[string]int
	cols     []joinCol
	rows     int
}

func (t *joinColTable) init() {
	t.colIdx = make(map[string]int)
}

func (t *joinColTable) colFor(name string) int {
	if idx, ok := t.colIdx[name]; ok {
		return idx
	}
	idx := len(t.colNames)
	t.colNames = append(t.colNames, name)
	if t.colIdx == nil {
		t.colIdx = make(map[string]int)
	}
	t.colIdx[name] = idx
	t.cols = append(t.cols, joinCol{})
	t.cols[idx].ensureLen(t.rows)
	return idx
}

func (t *joinColTable) appendRowMap(row map[string]event.Value) int {
	// Ensure new columns exist first.
	for k := range row {
		if _, ok := t.colIdx[k]; !ok {
			t.colFor(k)
		}
	}
	for i, name := range t.colNames {
		if v, ok := row[name]; ok {
			t.cols[i].appendValue(v)
		} else {
			t.cols[i].appendAbsent()
		}
	}
	id := t.rows
	t.rows++
	return id
}

func (t *joinColTable) decodeRowInto(rowID int, dst map[string]event.Value) {
	clear(dst)
	for i, name := range t.colNames {
		if v, ok := t.cols[i].valueAt(rowID); ok {
			dst[name] = v
		}
	}
}

func (t *joinColTable) heldBytes() int64 {
	var n int64
	for i := range t.cols {
		n += t.cols[i].heldBytes()
	}
	return n
}

func (t *joinColTable) reset() {
	t.colNames = nil
	t.colIdx = nil
	t.cols = nil
	t.rows = 0
}

// joinHashTable pairs a pointer-free joinColTable with a SIMD SwissTable
// (vec.ByteTable) and flat open-addressed chaining arrays (head/tail/next int32)
// plus a bit-packed matched bitset (1 bit/row).
type joinHashTable struct {
	rows    joinColTable
	arena   *mem.Arena
	keys    *vec.ByteTable
	head    []int32  // head[keyID] = first rowID
	tail    []int32  // tail[keyID] = last rowID (preserves arrival order)
	next    []int32  // next[rowID] = next rowID with same key (-1 = end)
	matched []uint64 // bit-packed matched flag per rowID
	// rowHashes and rowKeyIDs allow fast re-partitioning during adaptive spill
	// without re-evaluating key expressions.
	rowHash  []uint64
	rowKeyID []int32 // -1 for NULL-key rows retained for RIGHT/FULL outer
	indexed  bool
}

func newJoinHashTable(budget *mem.Budget, indexed bool) *joinHashTable {
	t := &joinHashTable{indexed: indexed}
	t.rows.init()
	if indexed {
		t.arena = mem.NewArenaWithBudget(budget, "join")
		t.keys = vec.NewByteTable(t.arena)
	}
	return t
}

func (t *joinHashTable) insert(row map[string]event.Value, key []byte, h uint64, isNull bool) int {
	rowID := t.rows.appendRowMap(row)
	// Grow matched bitset if needed.
	needWords := (rowID + 64) >> 6
	for len(t.matched) < needWords {
		t.matched = append(t.matched, 0)
	}
	if !t.indexed {
		return rowID
	}
	t.next = append(t.next, -1)
	if isNull {
		t.rowHash = append(t.rowHash, 0)
		t.rowKeyID = append(t.rowKeyID, -1)
		return rowID
	}
	before := t.keys.Len()
	kid := t.keys.IDHashed(key, h)
	if kid == before {
		t.head = append(t.head, int32(rowID))
		t.tail = append(t.tail, int32(rowID))
	} else {
		prevTail := t.tail[kid]
		t.next[prevTail] = int32(rowID)
		t.tail[kid] = int32(rowID)
	}
	t.rowHash = append(t.rowHash, h)
	t.rowKeyID = append(t.rowKeyID, int32(kid))
	return rowID
}

func (t *joinHashTable) probeFirst(key []byte, h uint64) int32 {
	if t == nil || !t.indexed || t.keys == nil || t.keys.Len() == 0 {
		return -1
	}
	kid, ok := t.keys.LookupHashed(key, h)
	if !ok {
		return -1
	}
	return t.head[kid]
}

func (t *joinHashTable) markMatched(rowID int32) {
	t.matched[rowID>>6] |= 1 << (uint(rowID) & 63)
}

func (t *joinHashTable) isMatched(rowID int) bool {
	return (t.matched[rowID>>6]>>(uint(rowID)&63))&1 != 0
}

func (t *joinHashTable) heldBytes() int64 {
	if t == nil {
		return 0
	}
	n := t.rows.heldBytes() +
		int64(cap(t.head)+cap(t.tail)+cap(t.next)+cap(t.rowKeyID))*4 +
		int64(cap(t.matched)+cap(t.rowHash))*8
	if t.keys != nil {
		n += int64(t.keys.Retained())
	}
	if t.arena != nil {
		n += int64(t.arena.Size())
	}
	return n
}

func (t *joinHashTable) release() {
	if t == nil {
		return
	}
	if t.keys != nil {
		t.keys.Release()
		t.keys = nil
	}
	if t.arena != nil {
		t.arena.Free()
		t.arena = nil
	}
	t.rows.reset()
	t.head, t.tail, t.next, t.matched = nil, nil, nil, nil
	t.rowHash, t.rowKeyID = nil, nil
}

// joinRecord format inside .lxsp KindJoinPartition frames:
//
//	[8B hash][4B keyLen][keyBytes][4B rowLen][encodedRow]
func appendJoinRecord(dst []byte, h uint64, key, rowBytes []byte) []byte {
	dst = binary.LittleEndian.AppendUint64(dst, h)
	dst = binary.LittleEndian.AppendUint32(dst, uint32(len(key)))
	dst = append(dst, key...)
	dst = binary.LittleEndian.AppendUint32(dst, uint32(len(rowBytes)))
	dst = append(dst, rowBytes...)
	return dst
}

func readJoinRecord(buf []byte, at int) (h uint64, key, rowBytes []byte, next int) {
	h = binary.LittleEndian.Uint64(buf[at:])
	kLen := int(binary.LittleEndian.Uint32(buf[at+8:]))
	key = buf[at+12 : at+12+kLen]
	rOff := at + 12 + kLen
	rLen := int(binary.LittleEndian.Uint32(buf[rOff:]))
	rowBytes = buf[rOff+4 : rOff+4+rLen]
	return h, key, rowBytes, rOff + 4 + rLen
}

// joinPartTask represents one spilled partition pair (left, right) to join.
type joinPartTask struct {
	leftFile   spill.File
	rightFile  spill.File
	leftRefs   []spill.ChunkRef
	rightRefs  []spill.ChunkRef
	leftRows   int64
	rightRows  int64
	leftBytes  int64
	rightBytes int64
	depth      int
	// Owned temporary files created by recursive skew splitting; closed when
	// the last sub-task sharing them finishes (ref-counted via *int).
	ownedFiles []spill.File
	ownedRef   *int
}

type joinPhase uint8

const (
	joinPhaseInit joinPhase = iota
	joinPhaseInMemProbe
	joinPhaseInMemTail
	joinPhaseGraceProbeLeft
	joinPhaseGraceResTail
	joinPhaseGraceNullRightTail
	joinPhaseGracePopTask
	joinPhaseGraceStreamUnmatchedLeft
	joinPhaseGraceStreamUnmatchedRight
	joinPhaseGracePartProbe
	joinPhaseGracePartTail
	joinPhaseGraceBNLProbe
	joinPhaseGraceBNLRightTail
	joinPhaseGraceBNLLeftTail
	joinPhaseDone
)

// joinIterator executes a pointer-free columnar hash join that adaptively
// switches to Hybrid Grace Hash Join on disk (50% SoftLimit halving safeguard,
// INNER role swap, 3-level recursive skew split, and BNL fallback) when the
// build side outgrows RAM.
type joinIterator struct {
	left, right         pipeline.Iterator
	spec                *ir.Join
	leftKeys, rightKeys []*pipeline.Expr
	cond                *pipeline.Expr
	batch               int

	budget  *mem.Budget
	acct    mem.Account
	store   spill.Store
	queryID string

	phase joinPhase

	// Reusable row maps & scratch slices.
	leftRow, rightRow, scratch map[string]event.Value
	keyBuf, rowBuf             []byte

	// In-RAM fast-path state (also used for Cross join when not spilled).
	inMem       *joinHashTable
	input       *pipeline.Batch
	pos         int
	curCand     int32 // current rowID in chain (or cross-join index)
	hits        int64
	tail        int
	leftDone    bool
	buildBytes  int64
	probeBytes  int64

	// Hybrid Grace Hash Join state (only allocated when build spills).
	spilled       bool
	partBits      int
	numParts      int
	resCount      int
	resParts      []*joinHashTable
	activeRes     *joinHashTable // resident partition currently being probed for current leftRow
	resTailPart   int
	resTailRow    int
	leftSchema    *pipeline.RowSchema
	rightSchema   *pipeline.RowSchema
	rightSpill    spill.File
	leftSpill     spill.File
	rightDir      [][]spill.ChunkRef
	rightRows     []int64
	rightBytes    []int64
	leftDir       [][]spill.ChunkRef
	leftRows      []int64
	leftBytes     []int64
	leftBufs      [][]byte
	nullRightRefs []spill.ChunkRef
	nullRightIdx  int
	nullRightBuf  []byte
	nullRightAt   int

	// Partition-pair execution stack (Phase 2).
	partStack []joinPartTask
	curTask   joinPartTask
	partTable *joinHashTable
	swapped   bool // true when INNER role swap built on left and probes right
	probeRefs []spill.ChunkRef
	probeFile spill.File
	probeIdx  int
	probeBuf  []byte
	probeAt   int
	probeRow  int64 // 0-based index of current probe row (for BNL leftMatched)
	inRow     bool  // true while iterating candidate chain of current probe row

	// BNL skew fallback state for un-splittable single-key partitions.
	bnlRightIdx  int
	bnlRightBuf  []byte
	bnlRightAt   int
	bnlLeftMatch []uint64
	bnlLeftHits  []int32

	readStored []byte
	readScr    []byte
}

func (j *joinIterator) Init(ctx context.Context) error {
	budget := mem.BudgetFrom(ctx)
	j.acct.Init(budget, "join")
	if err := j.left.Init(ctx); err != nil {
		j.acct.ReleaseAll()
		return err
	}
	if err := j.right.Init(ctx); err != nil {
		_ = j.left.Close()
		j.acct.ReleaseAll()
		return err
	}
	j.budget = budget
	j.budget.RegisterSpillable()
	j.store = spill.StoreFrom(ctx)
	j.queryID = spill.QueryIDFrom(ctx)
	j.leftRow = make(map[string]event.Value)
	j.rightRow = make(map[string]event.Value)
	j.scratch = make(map[string]event.Value)
	j.phase = joinPhaseInit
	return nil
}

func (j *joinIterator) Close() error {
	j.input, j.leftRow, j.rightRow, j.scratch = nil, nil, nil, nil
	j.inMem.release()
	j.inMem = nil
	j.partTable.release()
	j.partTable = nil
	for i := range j.resParts {
		j.resParts[i].release()
		j.resParts[i] = nil
	}
	j.resParts = nil
	var spillErr error
	if j.rightSpill != nil {
		spillErr = errors.Join(spillErr, j.rightSpill.Close())
		j.rightSpill = nil
	}
	if j.leftSpill != nil {
		spillErr = errors.Join(spillErr, j.leftSpill.Close())
		j.leftSpill = nil
	}
	spillErr = errors.Join(spillErr, j.releaseTaskFiles(&j.curTask))
	for i := range j.partStack {
		spillErr = errors.Join(spillErr, j.releaseTaskFiles(&j.partStack[i]))
	}
	j.partStack = nil
	j.leftBufs = nil
	j.bnlLeftMatch = nil
	j.bnlLeftHits = nil
	j.acct.ReleaseAll()
	if j.budget != nil {
		j.budget.UnregisterSpillable()
		j.budget = nil
	}
	return errors.Join(spillErr, j.left.Close(), j.right.Close())
}

func (j *joinIterator) releaseTaskFiles(t *joinPartTask) error {
	if t.ownedRef == nil {
		return nil
	}
	*t.ownedRef--
	if *t.ownedRef > 0 {
		t.ownedRef = nil
		t.ownedFiles = nil
		return nil
	}
	var err error
	for _, f := range t.ownedFiles {
		if f != nil {
			err = errors.Join(err, f.Close())
		}
	}
	t.ownedRef = nil
	t.ownedFiles = nil
	return err
}

func (j *joinIterator) keyBytesOf(exprs []*pipeline.Expr, row map[string]event.Value) ([]byte, uint64, bool) {
	b := j.keyBuf[:0]
	null := false
	for _, e := range exprs {
		v := e.Exec(row)
		null = null || v.IsNull()
		b = exec.AppendKey(b, v)
	}
	j.keyBuf = b
	if null {
		return nil, 0, true
	}
	return b, vec.Hash(b), false
}

func (j *joinIterator) combine(l, r map[string]event.Value) map[string]event.Value {
	out := j.scratch
	clear(out)
	for k, v := range l {
		out[k] = v
	}
	for k, v := range r {
		if _, dup := out[k]; dup && j.spec.Collision == ir.CollisionLeft {
			continue
		}
		out[k] = v
	}
	if q := j.spec.LeftQualifier; q != "" {
		for k, v := range l {
			out[q+"."+k] = v
		}
	}
	if q := j.spec.RightQualifier; q != "" {
		for k, v := range r {
			out[q+"."+k] = v
		}
	}
	return out
}

func (j *joinIterator) condTrue(row map[string]event.Value) bool {
	if j.cond == nil {
		return true
	}
	return j.cond.True(row)
}

func (j *joinIterator) shouldSpillBuild(held int64) bool {
	if j.store == nil || j.budget == nil {
		return false
	}
	if j.budget.ShouldSpill() {
		return true
	}
	// ClickHouse 50% halving safeguard for hash join build side.
	if soft := j.budget.SoftLimit(); soft > 0 && held >= soft/2 {
		return true
	}
	return false
}

func (j *joinIterator) spillChunkTarget() int {
	chunk := spill.DefaultChunkBytes
	if j.budget != nil {
		if soft := j.budget.SoftLimit(); soft > 0 && soft < 8<<20 {
			chunk = min(chunk, 16<<10)
		}
	}
	return chunk
}

func (j *joinIterator) maxPartBuildBytes() int64 {
	if j.budget == nil {
		return 0
	}
	soft := j.budget.SoftLimit()
	if soft <= 0 {
		return 0
	}
	return max(int64(256<<10), (soft*7)/10)
}

func (j *joinIterator) build(ctx context.Context) error {
	budget := j.budget
	indexed := len(j.leftKeys) > 0
	j.inMem = newJoinHashTable(budget, indexed)
	keepNullRight := j.spec.Kind == ir.JoinRight || j.spec.Kind == ir.JoinFull

	for {
		if err := budget.Check(ctx.Err()); err != nil {
			return err
		}
		batch, err := j.right.Next(ctx)
		if err != nil {
			return budget.Check(err)
		}
		if batch == nil {
			break
		}
		for i := 0; i < batch.Len; i++ {
			if i&255 == 0 {
				if err := budget.Check(ctx.Err()); err != nil {
					return err
				}
				held := j.inMem.heldBytes()
				if err := j.acct.Set(held); err != nil {
					return err
				}
				if indexed && j.inMem.rows.rows > 0 && j.shouldSpillBuild(held) {
					return j.transitionToGraceBuild(ctx, batch, i)
				}
			}
			batch.RowInto(i, j.rightRow)
			if !indexed {
				j.inMem.insert(j.rightRow, nil, 0, false)
				continue
			}
			key, h, isNull := j.keyBytesOf(j.rightKeys, j.rightRow)
			if isNull && !keepNullRight {
				continue
			}
			j.inMem.insert(j.rightRow, key, h, isNull)
		}
		held := j.inMem.heldBytes()
		if err := j.acct.SetNow(held); err != nil {
			return err
		}
		if indexed && j.inMem.rows.rows > 0 && j.shouldSpillBuild(held) {
			return j.transitionToGraceBuild(ctx, nil, 0)
		}
	}

	j.buildBytes = j.inMem.heldBytes()
	if err := j.acct.SetNow(j.buildBytes); err != nil {
		return err
	}
	j.phase = joinPhaseInMemProbe
	return nil
}

// transitionToGraceBuild partitions already-buffered right rows into P = 64
// (or 128 under SoftLimit < 256 MiB) radix partitions, keeps R partitions
// resident within <= 0.30*SoftLimit, spills P-R partitions to .lxsp, and
// finishes streaming the remaining right input.
func (j *joinIterator) transitionToGraceBuild(ctx context.Context, curBatch *pipeline.Batch, curPos int) error {
	budget := j.budget
	j.spilled = true
	j.leftSchema = pipeline.NewRowSchema()
	j.rightSchema = pipeline.NewRowSchema()

	j.partBits = 6 // P = 64
	if soft := budget.SoftLimit(); soft > 0 && soft < 256<<20 {
		j.partBits = 7 // P = 128
	}
	j.numParts = 1 << j.partBits

	// Choose R resident partitions within <= 0.30 * SoftLimit (R=0 under tight
	// budgets < 8 MiB so partition-at-a-time join has full headroom).
	j.resCount = 0
	if soft := budget.SoftLimit(); soft >= 8<<20 {
		resBudget := (soft * 3) / 10
		estPart := max(int64(256<<10), (j.inMem.heldBytes()/int64(j.numParts))*2)
		j.resCount = min(j.numParts/2, int(resBudget/estPart))
	}
	if j.resCount > 0 {
		j.resParts = make([]*joinHashTable, j.resCount)
		for p := range j.resCount {
			j.resParts[p] = newJoinHashTable(budget, true)
		}
	}

	rf, err := j.store.Create(j.queryID, spill.OpJoin)
	if err != nil {
		return err
	}
	if err := rf.InitHeader(spill.KindJoinPartition); err != nil {
		_ = rf.Close()
		return err
	}
	j.rightSpill = rf
	if budget != nil {
		budget.AddSpilled(spill.FileHeaderSize)
	}

	j.rightDir = make([][]spill.ChunkRef, j.numParts)
	j.rightRows = make([]int64, j.numParts)
	j.rightBytes = make([]int64, j.numParts)
	j.leftDir = make([][]spill.ChunkRef, j.numParts)
	j.leftRows = make([]int64, j.numParts)
	j.leftBytes = make([]int64, j.numParts)
	j.leftBufs = make([][]byte, j.numParts)

	rightBufs := make([][]byte, j.numParts)
	var nullRightBuf []byte
	targetChunk := j.spillChunkTarget()

	flushRightPart := func(p int) error {
		if len(rightBufs[p]) == 0 {
			return nil
		}
		off, fb, err := j.rightSpill.WriteFrame(uint32(p), 1, rightBufs[p])
		if err != nil {
			return err
		}
		if budget != nil {
			budget.AddSpilled(int64(fb))
		}
		j.rightDir[p] = append(j.rightDir[p], spill.ChunkRef{Offset: off, RowCount: 1})
		j.rightBytes[p] += int64(len(rightBufs[p]))
		rightBufs[p] = rightBufs[p][:0]
		return nil
	}
	flushNullRight := func() error {
		if len(nullRightBuf) == 0 {
			return nil
		}
		off, fb, err := j.rightSpill.WriteFrame(uint32(j.numParts), 1, nullRightBuf)
		if err != nil {
			return err
		}
		if budget != nil {
			budget.AddSpilled(int64(fb))
		}
		j.nullRightRefs = append(j.nullRightRefs, spill.ChunkRef{Offset: off, RowCount: 1})
		nullRightBuf = nullRightBuf[:0]
		return nil
	}

	routeRight := func(row map[string]event.Value, key []byte, h uint64, isNull bool) error {
		if isNull {
			if j.spec.Kind != ir.JoinRight && j.spec.Kind != ir.JoinFull {
				return nil
			}
			j.rowBuf = j.rightSchema.EncodeRowMap(j.rowBuf[:0], row)
			nullRightBuf = appendJoinRecord(nullRightBuf, 0, nil, j.rowBuf)
			if len(nullRightBuf) >= targetChunk {
				return flushNullRight()
			}
			return nil
		}
		p := vec.PartitionOf(h, j.partBits)
		if p < j.resCount {
			j.resParts[p].insert(row, key, h, false)
			return nil
		}
		j.rowBuf = j.rightSchema.EncodeRowMap(j.rowBuf[:0], row)
		rightBufs[p] = appendJoinRecord(rightBufs[p], h, key, j.rowBuf)
		j.rightRows[p]++
		if len(rightBufs[p]) >= targetChunk {
			return flushRightPart(p)
		}
		return nil
	}

	// 1. Re-partition already-buffered rows from j.inMem and free j.inMem!
	for r := 0; r < j.inMem.rows.rows; r++ {
		if r&1023 == 0 {
			if err := budget.Check(ctx.Err()); err != nil {
				return err
			}
		}
		j.inMem.rows.decodeRowInto(r, j.rightRow)
		kid := j.inMem.rowKeyID[r]
		if kid < 0 {
			if err := routeRight(j.rightRow, nil, 0, true); err != nil {
				return err
			}
		} else {
			key := j.inMem.keys.Key(int(kid))
			h := j.inMem.rowHash[r]
			if err := routeRight(j.rightRow, key, h, false); err != nil {
				return err
			}
		}
	}
	j.inMem.release()
	j.inMem = nil
	if err := j.acct.SetNow(j.residentHeldBytes()); err != nil {
		return err
	}

	// 2. Finish draining current batch + all remaining right batches.
	drainBatch := func(b *pipeline.Batch, start int) error {
		for i := start; i < b.Len; i++ {
			if i&255 == 0 {
				if err := budget.Check(ctx.Err()); err != nil {
					return err
				}
			}
			b.RowInto(i, j.rightRow)
			key, h, isNull := j.keyBytesOf(j.rightKeys, j.rightRow)
			if err := routeRight(j.rightRow, key, h, isNull); err != nil {
				return err
			}
		}
		return nil
	}
	if curBatch != nil {
		if err := drainBatch(curBatch, curPos); err != nil {
			return err
		}
	}
	for {
		if err := budget.Check(ctx.Err()); err != nil {
			return err
		}
		batch, err := j.right.Next(ctx)
		if err != nil {
			return budget.Check(err)
		}
		if batch == nil {
			break
		}
		if err := drainBatch(batch, 0); err != nil {
			return err
		}
	}

	// 3. Flush all right partition buffers and finish rightSpill for reading.
	for p := j.resCount; p < j.numParts; p++ {
		if err := flushRightPart(p); err != nil {
			return err
		}
	}
	if err := flushNullRight(); err != nil {
		return err
	}
	before := j.rightSpill.BytesWritten()
	if err := j.rightSpill.FinishWrite(); err != nil {
		return err
	}
	if budget != nil {
		budget.AddSpilled(j.rightSpill.BytesWritten() - before)
	}
	j.buildBytes = j.residentHeldBytes()
	if err := j.acct.SetNow(j.buildBytes); err != nil {
		return err
	}
	j.phase = joinPhaseGraceProbeLeft
	return nil
}

func (j *joinIterator) residentHeldBytes() int64 {
	var n int64
	for _, rp := range j.resParts {
		n += rp.heldBytes()
	}
	return n
}

func (j *joinIterator) flushLeftPart(p int) error {
	if len(j.leftBufs[p]) == 0 {
		return nil
	}
	if j.leftSpill == nil {
		lf, err := j.store.Create(j.queryID, spill.OpJoin)
		if err != nil {
			return err
		}
		if err := lf.InitHeader(spill.KindJoinPartition); err != nil {
			_ = lf.Close()
			return err
		}
		j.leftSpill = lf
		if j.budget != nil {
			j.budget.AddSpilled(spill.FileHeaderSize)
		}
	}
	off, fb, err := j.leftSpill.WriteFrame(uint32(p), 1, j.leftBufs[p])
	if err != nil {
		return err
	}
	if j.budget != nil {
		j.budget.AddSpilled(int64(fb))
	}
	j.leftDir[p] = append(j.leftDir[p], spill.ChunkRef{Offset: off, RowCount: 1})
	j.leftBytes[p] += int64(len(j.leftBufs[p]))
	j.leftBufs[p] = j.leftBufs[p][:0]
	return nil
}

func (j *joinIterator) Next(ctx context.Context) (*pipeline.Batch, error) {
	budget := j.budget
	if err := budget.Check(ctx.Err()); err != nil {
		return nil, err
	}
	if j.phase == joinPhaseInit {
		if err := j.build(ctx); err != nil {
			return nil, err
		}
	}
	if j.phase == joinPhaseDone {
		return nil, nil
	}

	out := pipeline.NewBatch(j.batch)
	kind := j.spec.Kind

	for steps := 0; out.Len < j.batch && j.phase != joinPhaseDone; steps++ {
		if steps&255 == 0 {
			if err := budget.Check(ctx.Err()); err != nil {
				return nil, err
			}
		}

		switch j.phase {
		case joinPhaseInMemProbe:
			if err := j.stepInMemProbe(ctx, out, kind); err != nil {
				return nil, err
			}
		case joinPhaseInMemTail:
			if (kind != ir.JoinRight && kind != ir.JoinFull) || j.tail >= j.inMem.rows.rows {
				j.phase = joinPhaseDone
				continue
			}
			i := j.tail
			j.tail++
			if !j.inMem.isMatched(i) {
				j.inMem.rows.decodeRowInto(i, j.rightRow)
				out.AddRow(j.combine(nil, j.rightRow))
			}

		case joinPhaseGraceProbeLeft:
			if err := j.stepGraceProbeLeft(ctx, out, kind); err != nil {
				return nil, err
			}

		case joinPhaseGraceResTail:
			if kind != ir.JoinRight && kind != ir.JoinFull {
				j.freeResidentParts()
				j.phase = joinPhaseGraceNullRightTail
				continue
			}
			for j.resTailPart < j.resCount && (j.resParts[j.resTailPart] == nil || j.resTailRow >= j.resParts[j.resTailPart].rows.rows) {
				j.resParts[j.resTailPart].release()
				j.resParts[j.resTailPart] = nil
				j.resTailPart++
				j.resTailRow = 0
			}
			if j.resTailPart >= j.resCount {
				j.freeResidentParts()
				j.phase = joinPhaseGraceNullRightTail
				continue
			}
			rp := j.resParts[j.resTailPart]
			r := j.resTailRow
			j.resTailRow++
			if !rp.isMatched(r) {
				rp.rows.decodeRowInto(r, j.rightRow)
				out.AddRow(j.combine(nil, j.rightRow))
			}

		case joinPhaseGraceNullRightTail:
			if (kind != ir.JoinRight && kind != ir.JoinFull) || len(j.nullRightRefs) == 0 {
				j.pushInitialSpillTasks()
				j.phase = joinPhaseGracePopTask
				continue
			}
			if err := j.stepStreamNullRight(out); err != nil {
				return nil, err
			}

		case joinPhaseGracePopTask:
			if err := j.popAndPrepareNextTask(ctx, kind); err != nil {
				return nil, err
			}

		case joinPhaseGraceStreamUnmatchedLeft:
			if err := j.stepStreamUnmatchedLeft(out, kind); err != nil {
				return nil, err
			}

		case joinPhaseGraceStreamUnmatchedRight:
			if err := j.stepStreamUnmatchedRight(out); err != nil {
				return nil, err
			}

		case joinPhaseGracePartProbe:
			if err := j.stepGracePartProbe(out, kind); err != nil {
				return nil, err
			}

		case joinPhaseGracePartTail:
			if (kind != ir.JoinRight && kind != ir.JoinFull) || j.swapped || j.partTable == nil || j.tail >= j.partTable.rows.rows {
				j.finishCurrentTask()
				continue
			}
			i := j.tail
			j.tail++
			if !j.partTable.isMatched(i) {
				j.partTable.rows.decodeRowInto(i, j.rightRow)
				out.AddRow(j.combine(nil, j.rightRow))
			}

		case joinPhaseGraceBNLProbe:
			if err := j.stepBNLProbe(out, kind); err != nil {
				return nil, err
			}

		case joinPhaseGraceBNLRightTail:
			if err := j.stepBNLRightTail(ctx, out, kind); err != nil {
				return nil, err
			}

		case joinPhaseGraceBNLLeftTail:
			if err := j.stepBNLLeftTail(out, kind); err != nil {
				return nil, err
			}
		}
	}

	if out.Len == 0 {
		return nil, nil
	}
	return out, nil
}

func (j *joinIterator) stepInMemProbe(ctx context.Context, out *pipeline.Batch, kind ir.JoinKind) error {
	if !j.inRow {
		if j.input == nil || j.pos == j.input.Len {
			in, err := j.left.Next(ctx)
			if err != nil {
				return j.budget.Check(err)
			}
			j.input, j.pos = in, 0
			if in == nil {
				j.phase = joinPhaseInMemTail
				j.tail = 0
				return nil
			}
			j.probeBytes = pipeline.BatchBytes(in)
			return nil
		}
		j.input.RowInto(j.pos, j.leftRow)
		j.pos++
		j.hits = 0
		if len(j.leftKeys) == 0 {
			if j.inMem.rows.rows > 0 {
				j.curCand = 0
			} else {
				j.curCand = -1
			}
		} else {
			key, h, isNull := j.keyBytesOf(j.leftKeys, j.leftRow)
			if isNull {
				j.curCand = -1
			} else {
				j.curCand = j.inMem.probeFirst(key, h)
			}
		}
		j.inRow = true
	}

	if j.curCand >= 0 {
		ri := j.curCand
		if len(j.leftKeys) == 0 {
			if int(ri+1) < j.inMem.rows.rows {
				j.curCand = ri + 1
			} else {
				j.curCand = -1
			}
		} else {
			j.curCand = j.inMem.next[ri]
		}
		j.inMem.rows.decodeRowInto(int(ri), j.rightRow)
		combined := j.combine(j.leftRow, j.rightRow)
		if j.condTrue(combined) {
			j.inMem.markMatched(ri)
			j.hits++
			switch kind {
			case ir.JoinSemi, ir.JoinAnti:
				j.curCand = -1
			default:
				out.AddRow(combined)
				if j.spec.MaxMatches > 0 && j.hits >= j.spec.MaxMatches {
					j.curCand = -1
				}
			}
		}
	}

	if j.curCand < 0 {
		j.inRow = false
		switch {
		case kind == ir.JoinSemi && j.hits > 0, kind == ir.JoinAnti && j.hits == 0:
			out.AddRow(j.leftRow)
		case j.hits == 0 && (kind == ir.JoinLeft || kind == ir.JoinFull):
			out.AddRow(j.combine(j.leftRow, nil))
		}
	}
	return nil
}

func (j *joinIterator) stepGraceProbeLeft(ctx context.Context, out *pipeline.Batch, kind ir.JoinKind) error {
	if !j.inRow {
		if j.input == nil || j.pos == j.input.Len {
			in, err := j.left.Next(ctx)
			if err != nil {
				return j.budget.Check(err)
			}
			j.input, j.pos = in, 0
			if in == nil {
				// Flush all spilled left partition buffers and finish leftSpill.
				for p := j.resCount; p < j.numParts; p++ {
					if err := j.flushLeftPart(p); err != nil {
						return err
					}
				}
				j.leftBufs = nil
				if j.leftSpill != nil {
					before := j.leftSpill.BytesWritten()
					if err := j.leftSpill.FinishWrite(); err != nil {
						return err
					}
					if j.budget != nil {
						j.budget.AddSpilled(j.leftSpill.BytesWritten() - before)
					}
				}
				j.resTailPart = 0
				j.resTailRow = 0
				j.phase = joinPhaseGraceResTail
				return nil
			}
			return nil
		}
		j.input.RowInto(j.pos, j.leftRow)
		j.pos++
		key, h, isNull := j.keyBytesOf(j.leftKeys, j.leftRow)
		if isNull {
			// Emit NULL join keys immediately without spilling.
			switch kind {
			case ir.JoinLeft, ir.JoinFull:
				out.AddRow(j.combine(j.leftRow, nil))
			case ir.JoinAnti:
				out.AddRow(j.leftRow)
			}
			return nil
		}
		p := vec.PartitionOf(h, j.partBits)
		if p >= j.resCount {
			// Spill to left partition p.
			j.rowBuf = j.leftSchema.EncodeRowMap(j.rowBuf[:0], j.leftRow)
			j.leftBufs[p] = appendJoinRecord(j.leftBufs[p], h, key, j.rowBuf)
			j.leftRows[p]++
			if len(j.leftBufs[p]) >= j.spillChunkTarget() {
				return j.flushLeftPart(p)
			}
			return nil
		}
		// Probe resident partition p immediately!
		j.activeRes = j.resParts[p]
		j.hits = 0
		j.curCand = j.activeRes.probeFirst(key, h)
		j.inRow = true
	}

	if j.curCand >= 0 {
		ri := j.curCand
		j.curCand = j.activeRes.next[ri]
		j.activeRes.rows.decodeRowInto(int(ri), j.rightRow)
		combined := j.combine(j.leftRow, j.rightRow)
		if j.condTrue(combined) {
			j.activeRes.markMatched(ri)
			j.hits++
			switch kind {
			case ir.JoinSemi, ir.JoinAnti:
				j.curCand = -1
			default:
				out.AddRow(combined)
				if j.spec.MaxMatches > 0 && j.hits >= j.spec.MaxMatches {
					j.curCand = -1
				}
			}
		}
	}

	if j.curCand < 0 {
		j.inRow = false
		switch {
		case kind == ir.JoinSemi && j.hits > 0, kind == ir.JoinAnti && j.hits == 0:
			out.AddRow(j.leftRow)
		case j.hits == 0 && (kind == ir.JoinLeft || kind == ir.JoinFull):
			out.AddRow(j.combine(j.leftRow, nil))
		}
	}
	return nil
}

func (j *joinIterator) freeResidentParts() {
	for i := range j.resParts {
		j.resParts[i].release()
		j.resParts[i] = nil
	}
	j.resParts = nil
	j.activeRes = nil
	j.buildBytes = 0
	_ = j.acct.SetNow(0)
}

func (j *joinIterator) stepStreamNullRight(out *pipeline.Batch) error {
	for j.nullRightAt >= len(j.nullRightBuf) {
		if j.nullRightIdx >= len(j.nullRightRefs) {
			j.nullRightBuf = nil
			j.pushInitialSpillTasks()
			j.phase = joinPhaseGracePopTask
			return nil
		}
		ref := j.nullRightRefs[j.nullRightIdx]
		j.nullRightIdx++
		var err error
		_, j.nullRightBuf, j.readStored, j.readScr, err = spill.ReadFrameAtScratch(
			j.rightSpill, ref.Offset, j.nullRightBuf, j.readStored, j.readScr,
		)
		if err != nil {
			return err
		}
		j.nullRightAt = 0
	}
	_, _, rowBytes, next := readJoinRecord(j.nullRightBuf, j.nullRightAt)
	j.nullRightAt = next
	if err := j.rightSchema.DecodeRowInto(rowBytes, j.rightRow); err != nil {
		return err
	}
	out.AddRow(j.combine(nil, j.rightRow))
	return nil
}

func (j *joinIterator) pushInitialSpillTasks() {
	// Push in reverse order so partition R is popped first.
	for p := j.numParts - 1; p >= j.resCount; p-- {
		if j.leftRows[p] == 0 && j.rightRows[p] == 0 {
			continue
		}
		j.partStack = append(j.partStack, joinPartTask{
			leftFile:   j.leftSpill,
			rightFile:  j.rightSpill,
			leftRefs:   j.leftDir[p],
			rightRefs:  j.rightDir[p],
			leftRows:   j.leftRows[p],
			rightRows:  j.rightRows[p],
			leftBytes:  j.leftBytes[p],
			rightBytes: j.rightBytes[p],
			depth:      0,
		})
	}
}

func (j *joinIterator) finishCurrentTask() {
	j.partTable.release()
	j.partTable = nil
	j.probeBuf = nil
	j.bnlRightBuf = nil
	j.bnlLeftMatch = nil
	j.bnlLeftHits = nil
	_ = j.releaseTaskFiles(&j.curTask)
	j.curTask = joinPartTask{}
	_ = j.acct.SetNow(0)
	j.phase = joinPhaseGracePopTask
}

func (j *joinIterator) popAndPrepareNextTask(ctx context.Context, kind ir.JoinKind) error {
	for len(j.partStack) > 0 {
		t := j.partStack[len(j.partStack)-1]
		j.partStack = j.partStack[:len(j.partStack)-1]
		j.curTask = t

		if t.leftRows == 0 {
			if kind == ir.JoinRight || kind == ir.JoinFull {
				j.probeRefs = t.rightRefs
				j.probeFile = t.rightFile
				j.probeIdx = 0
				j.probeBuf = nil
				j.probeAt = 0
				j.phase = joinPhaseGraceStreamUnmatchedRight
				return nil
			}
			_ = j.releaseTaskFiles(&j.curTask)
			continue
		}
		if t.rightRows == 0 {
			if kind == ir.JoinLeft || kind == ir.JoinFull || kind == ir.JoinAnti {
				j.probeRefs = t.leftRefs
				j.probeFile = t.leftFile
				j.probeIdx = 0
				j.probeBuf = nil
				j.probeAt = 0
				j.phase = joinPhaseGraceStreamUnmatchedLeft
				return nil
			}
			_ = j.releaseTaskFiles(&j.curTask)
			continue
		}

		// Role swap on INNER join (when MaxMatches == 0) if left side is smaller.
		j.swapped = kind == ir.JoinInner && j.spec.MaxMatches == 0 && t.leftBytes < t.rightBytes
		buildFile, buildRefs, buildSchema := t.rightFile, t.rightRefs, j.rightSchema
		j.probeFile, j.probeRefs = t.leftFile, t.leftRefs
		if j.swapped {
			buildFile, buildRefs, buildSchema = t.leftFile, t.leftRefs, j.leftSchema
			j.probeFile, j.probeRefs = t.rightFile, t.rightRefs
		}

		maxBuild := j.maxPartBuildBytes()
		j.partTable = newJoinHashTable(j.budget, true)
		var buf []byte
		skewed := false
		skewRefIdx := 0
		skewAt := 0

		for idx, ref := range buildRefs {
			if err := j.budget.Check(ctx.Err()); err != nil {
				return err
			}
			var err error
			_, buf, j.readStored, j.readScr, err = spill.ReadFrameAtScratch(buildFile, ref.Offset, buf, j.readStored, j.readScr)
			if err != nil {
				return err
			}
			for at := 0; at < len(buf); {
				h, key, rowBytes, next := readJoinRecord(buf, at)
				if err := buildSchema.DecodeRowInto(rowBytes, j.rightRow); err != nil {
					return err
				}
				j.partTable.insert(j.rightRow, key, h, false)
				at = next
				if maxBuild > 0 && j.partTable.rows.rows&127 == 0 && j.partTable.heldBytes() > maxBuild {
					if idx+1 < len(buildRefs) || at < len(buf) {
						skewed = true
						skewRefIdx = idx
						skewAt = at
						break
					}
				}
			}
			if skewed {
				break
			}
		}

		if skewed {
			// If keys are diverse and recursion depth allows, recursively
			// sub-partition both sides into 16 sub-partitions on disk.
			if t.depth < joinMaxDepth && j.partTable.keys.Len() > 1 {
				j.partTable.release()
				j.partTable = nil
				if err := j.subPartitionSkewTask(ctx, t); err != nil {
					return err
				}
				_ = j.releaseTaskFiles(&j.curTask)
				j.curTask = joinPartTask{}
				continue
			}
			// Un-splittable single-key skew (or max depth): fall back to
			// Block-Nested Loop over build chunks!
			// Never use role swap under BNL (keep right as outer block loop).
			if j.swapped {
				j.swapped = false
				j.partTable.release()
				j.partTable = nil
				return j.startBNLFromBeginning(ctx)
			}
			j.bnlRightIdx = skewRefIdx + 1
			j.bnlRightBuf = append(j.bnlRightBuf[:0], buf...)
			j.bnlRightAt = skewAt
			j.initBNLLeftTrackers()
			j.resetProbeStream()
			j.phase = joinPhaseGraceBNLProbe
			return nil
		}

		if err := j.acct.SetNow(j.partTable.heldBytes()); err != nil {
			return err
		}
		j.resetProbeStream()
		j.tail = 0
		j.phase = joinPhaseGracePartProbe
		return nil
	}
	j.phase = joinPhaseDone
	return nil
}

func (j *joinIterator) resetProbeStream() {
	j.probeIdx = 0
	j.probeBuf = nil
	j.probeAt = 0
	j.probeRow = 0
	j.inRow = false
	j.curCand = -1
	j.hits = 0
}

func (j *joinIterator) subPartitionSkewTask(ctx context.Context, t joinPartTask) error {
	salt := joinDepthSalts[t.depth]
	lf, err := j.store.Create(j.queryID, spill.OpJoin)
	if err != nil {
		return err
	}
	if err := lf.InitHeader(spill.KindJoinPartition); err != nil {
		_ = lf.Close()
		return err
	}
	rf, err := j.store.Create(j.queryID, spill.OpJoin)
	if err != nil {
		_ = lf.Close()
		return err
	}
	if err := rf.InitHeader(spill.KindJoinPartition); err != nil {
		_ = lf.Close()
		_ = rf.Close()
		return err
	}
	if j.budget != nil {
		j.budget.AddSpilled(2 * spill.FileHeaderSize)
	}

	targetChunk := j.spillChunkTarget()
	splitSide := func(srcFile spill.File, srcRefs []spill.ChunkRef, dstFile spill.File) ([joinSubParts][]spill.ChunkRef, [joinSubParts]int64, [joinSubParts]int64, error) {
		var dirs [joinSubParts][]spill.ChunkRef
		var counts [joinSubParts]int64
		var sizes [joinSubParts]int64
		var bufs [joinSubParts][]byte
		flush := func(sp int) error {
			if len(bufs[sp]) == 0 {
				return nil
			}
			off, fb, err := dstFile.WriteFrame(uint32(sp), 1, bufs[sp])
			if err != nil {
				return err
			}
			if j.budget != nil {
				j.budget.AddSpilled(int64(fb))
			}
			dirs[sp] = append(dirs[sp], spill.ChunkRef{Offset: off, RowCount: 1})
			sizes[sp] += int64(len(bufs[sp]))
			bufs[sp] = bufs[sp][:0]
			return nil
		}
		var dst []byte
		for _, ref := range srcRefs {
			if err := j.budget.Check(ctx.Err()); err != nil {
				return dirs, counts, sizes, err
			}
			var err error
			_, dst, j.readStored, j.readScr, err = spill.ReadFrameAtScratch(srcFile, ref.Offset, dst, j.readStored, j.readScr)
			if err != nil {
				return dirs, counts, sizes, err
			}
			for at := 0; at < len(dst); {
				h, _, _, next := readJoinRecord(dst, at)
				sp := int(vec.Mix64(h^salt) & uint64(joinSubParts-1))
				bufs[sp] = append(bufs[sp], dst[at:next]...)
				counts[sp]++
				at = next
				if len(bufs[sp]) >= targetChunk {
					if err := flush(sp); err != nil {
						return dirs, counts, sizes, err
					}
				}
			}
		}
		for sp := range joinSubParts {
			if err := flush(sp); err != nil {
				return dirs, counts, sizes, err
			}
		}
		before := dstFile.BytesWritten()
		if err := dstFile.FinishWrite(); err != nil {
			return dirs, counts, sizes, err
		}
		if j.budget != nil {
			j.budget.AddSpilled(dstFile.BytesWritten() - before)
		}
		return dirs, counts, sizes, nil
	}

	lDirs, lCounts, lSizes, err := splitSide(t.leftFile, t.leftRefs, lf)
	if err != nil {
		_ = lf.Close()
		_ = rf.Close()
		return err
	}
	rDirs, rCounts, rSizes, err := splitSide(t.rightFile, t.rightRefs, rf)
	if err != nil {
		_ = lf.Close()
		_ = rf.Close()
		return err
	}

	refCount := new(int)
	owned := []spill.File{lf, rf}
	for sp := joinSubParts - 1; sp >= 0; sp-- {
		if lCounts[sp] == 0 && rCounts[sp] == 0 {
			continue
		}
		*refCount++
		j.partStack = append(j.partStack, joinPartTask{
			leftFile:   lf,
			rightFile:  rf,
			leftRefs:   lDirs[sp],
			rightRefs:  rDirs[sp],
			leftRows:   lCounts[sp],
			rightRows:  rCounts[sp],
			leftBytes:  lSizes[sp],
			rightBytes: rSizes[sp],
			depth:      t.depth + 1,
			ownedFiles: owned,
			ownedRef:   refCount,
		})
	}
	if *refCount == 0 {
		_ = lf.Close()
		_ = rf.Close()
	}
	return nil
}

func (j *joinIterator) initBNLLeftTrackers() {
	kind := j.spec.Kind
	if kind == ir.JoinLeft || kind == ir.JoinFull || kind == ir.JoinSemi || kind == ir.JoinAnti {
		words := (int(j.curTask.leftRows) + 63) >> 6
		j.bnlLeftMatch = make([]uint64, words)
	} else {
		j.bnlLeftMatch = nil
	}
	if j.spec.MaxMatches > 0 {
		j.bnlLeftHits = make([]int32, int(j.curTask.leftRows))
	} else {
		j.bnlLeftHits = nil
	}
}

func (j *joinIterator) startBNLFromBeginning(ctx context.Context) error {
	j.bnlRightIdx = 0
	j.bnlRightBuf = nil
	j.bnlRightAt = 0
	j.initBNLLeftTrackers()
	ok, err := j.loadNextBNLRightChunk(ctx)
	if err != nil {
		return err
	}
	if !ok {
		j.finishCurrentTask()
		return nil
	}
	j.resetProbeStream()
	j.phase = joinPhaseGraceBNLProbe
	return nil
}

func (j *joinIterator) loadNextBNLRightChunk(ctx context.Context) (bool, error) {
	j.partTable.release()
	j.partTable = newJoinHashTable(j.budget, true)
	maxBuild := j.maxPartBuildBytes()
	t := &j.curTask

	for {
		for j.bnlRightAt >= len(j.bnlRightBuf) {
			if j.bnlRightIdx >= len(t.rightRefs) {
				if j.partTable.rows.rows == 0 {
					j.partTable.release()
					j.partTable = nil
					return false, nil
				}
				return true, nil
			}
			if err := j.budget.Check(ctx.Err()); err != nil {
				return false, err
			}
			ref := t.rightRefs[j.bnlRightIdx]
			j.bnlRightIdx++
			var err error
			_, j.bnlRightBuf, j.readStored, j.readScr, err = spill.ReadFrameAtScratch(
				t.rightFile, ref.Offset, j.bnlRightBuf, j.readStored, j.readScr,
			)
			if err != nil {
				return false, err
			}
			j.bnlRightAt = 0
		}
		h, key, rowBytes, next := readJoinRecord(j.bnlRightBuf, j.bnlRightAt)
		j.bnlRightAt = next
		if err := j.rightSchema.DecodeRowInto(rowBytes, j.rightRow); err != nil {
			return false, err
		}
		j.partTable.insert(j.rightRow, key, h, false)
		if maxBuild > 0 && j.partTable.rows.rows&127 == 0 && j.partTable.heldBytes() > maxBuild {
			return true, nil
		}
	}
}

func (j *joinIterator) stepStreamUnmatchedLeft(out *pipeline.Batch, kind ir.JoinKind) error {
	for j.probeAt >= len(j.probeBuf) {
		if j.probeIdx >= len(j.probeRefs) {
			j.finishCurrentTask()
			return nil
		}
		ref := j.probeRefs[j.probeIdx]
		j.probeIdx++
		var err error
		_, j.probeBuf, j.readStored, j.readScr, err = spill.ReadFrameAtScratch(
			j.probeFile, ref.Offset, j.probeBuf, j.readStored, j.readScr,
		)
		if err != nil {
			return err
		}
		j.probeAt = 0
	}
	_, _, rowBytes, next := readJoinRecord(j.probeBuf, j.probeAt)
	j.probeAt = next
	if err := j.leftSchema.DecodeRowInto(rowBytes, j.leftRow); err != nil {
		return err
	}
	if kind == ir.JoinAnti {
		out.AddRow(j.leftRow)
	} else {
		out.AddRow(j.combine(j.leftRow, nil))
	}
	return nil
}

func (j *joinIterator) stepStreamUnmatchedRight(out *pipeline.Batch) error {
	for j.probeAt >= len(j.probeBuf) {
		if j.probeIdx >= len(j.probeRefs) {
			j.finishCurrentTask()
			return nil
		}
		ref := j.probeRefs[j.probeIdx]
		j.probeIdx++
		var err error
		_, j.probeBuf, j.readStored, j.readScr, err = spill.ReadFrameAtScratch(
			j.probeFile, ref.Offset, j.probeBuf, j.readStored, j.readScr,
		)
		if err != nil {
			return err
		}
		j.probeAt = 0
	}
	_, _, rowBytes, next := readJoinRecord(j.probeBuf, j.probeAt)
	j.probeAt = next
	if err := j.rightSchema.DecodeRowInto(rowBytes, j.rightRow); err != nil {
		return err
	}
	out.AddRow(j.combine(nil, j.rightRow))
	return nil
}

func (j *joinIterator) stepGracePartProbe(out *pipeline.Batch, kind ir.JoinKind) error {
	if !j.inRow {
		for j.probeAt >= len(j.probeBuf) {
			if j.probeIdx >= len(j.probeRefs) {
				j.tail = 0
				j.phase = joinPhaseGracePartTail
				return nil
			}
			ref := j.probeRefs[j.probeIdx]
			j.probeIdx++
			var err error
			_, j.probeBuf, j.readStored, j.readScr, err = spill.ReadFrameAtScratch(
				j.probeFile, ref.Offset, j.probeBuf, j.readStored, j.readScr,
			)
			if err != nil {
				return err
			}
			j.probeAt = 0
		}
		h, key, rowBytes, next := readJoinRecord(j.probeBuf, j.probeAt)
		j.probeAt = next
		if j.swapped {
			if err := j.rightSchema.DecodeRowInto(rowBytes, j.rightRow); err != nil {
				return err
			}
		} else {
			if err := j.leftSchema.DecodeRowInto(rowBytes, j.leftRow); err != nil {
				return err
			}
		}
		j.hits = 0
		j.curCand = j.partTable.probeFirst(key, h)
		j.inRow = true
	}

	if j.curCand >= 0 {
		bi := j.curCand
		j.curCand = j.partTable.next[bi]
		var combined map[string]event.Value
		if j.swapped {
			j.partTable.rows.decodeRowInto(int(bi), j.leftRow)
			combined = j.combine(j.leftRow, j.rightRow)
		} else {
			j.partTable.rows.decodeRowInto(int(bi), j.rightRow)
			combined = j.combine(j.leftRow, j.rightRow)
		}
		if j.condTrue(combined) {
			j.partTable.markMatched(bi)
			j.hits++
			switch kind {
			case ir.JoinSemi, ir.JoinAnti:
				j.curCand = -1
			default:
				out.AddRow(combined)
				if j.spec.MaxMatches > 0 && j.hits >= j.spec.MaxMatches {
					j.curCand = -1
				}
			}
		}
	}

	if j.curCand < 0 {
		j.inRow = false
		if !j.swapped {
			switch {
			case kind == ir.JoinSemi && j.hits > 0, kind == ir.JoinAnti && j.hits == 0:
				out.AddRow(j.leftRow)
			case j.hits == 0 && (kind == ir.JoinLeft || kind == ir.JoinFull):
				out.AddRow(j.combine(j.leftRow, nil))
			}
		}
	}
	return nil
}

func (j *joinIterator) stepBNLProbe(out *pipeline.Batch, kind ir.JoinKind) error {
	if !j.inRow {
		for j.probeAt >= len(j.probeBuf) {
			if j.probeIdx >= len(j.probeRefs) {
				j.tail = 0
				j.phase = joinPhaseGraceBNLRightTail
				return nil
			}
			ref := j.probeRefs[j.probeIdx]
			j.probeIdx++
			var err error
			_, j.probeBuf, j.readStored, j.readScr, err = spill.ReadFrameAtScratch(
				j.probeFile, ref.Offset, j.probeBuf, j.readStored, j.readScr,
			)
			if err != nil {
				return err
			}
			j.probeAt = 0
		}
		h, key, rowBytes, next := readJoinRecord(j.probeBuf, j.probeAt)
		j.probeAt = next
		li := j.probeRow
		j.probeRow++
		// If SEMI/ANTI already matched on a previous right chunk, or MaxMatches
		// already reached, skip probing this left row.
		if (kind == ir.JoinSemi || kind == ir.JoinAnti) && j.bnlLeftMatch != nil &&
			(j.bnlLeftMatch[li>>6]>>(uint(li)&63))&1 != 0 {
			return nil
		}
		if j.bnlLeftHits != nil && int64(j.bnlLeftHits[li]) >= j.spec.MaxMatches {
			return nil
		}
		if err := j.leftSchema.DecodeRowInto(rowBytes, j.leftRow); err != nil {
			return err
		}
		j.curCand = j.partTable.probeFirst(key, h)
		if j.curCand >= 0 {
			j.inRow = true
		}
		return nil
	}

	li := j.probeRow - 1
	ri := j.curCand
	j.curCand = j.partTable.next[ri]
	j.partTable.rows.decodeRowInto(int(ri), j.rightRow)
	combined := j.combine(j.leftRow, j.rightRow)
	if j.condTrue(combined) {
		j.partTable.markMatched(ri)
		wasMatched := false
		if j.bnlLeftMatch != nil {
			wasMatched = (j.bnlLeftMatch[li>>6]>>(uint(li)&63))&1 != 0
			j.bnlLeftMatch[li>>6] |= 1 << (uint(li) & 63)
		}
		switch kind {
		case ir.JoinSemi:
			if !wasMatched {
				out.AddRow(j.leftRow)
			}
			j.curCand = -1
		case ir.JoinAnti:
			j.curCand = -1
		default:
			out.AddRow(combined)
			if j.bnlLeftHits != nil {
				j.bnlLeftHits[li]++
				if int64(j.bnlLeftHits[li]) >= j.spec.MaxMatches {
					j.curCand = -1
				}
			}
		}
	}
	if j.curCand < 0 {
		j.inRow = false
	}
	return nil
}

func (j *joinIterator) stepBNLRightTail(ctx context.Context, out *pipeline.Batch, kind ir.JoinKind) error {
	if (kind == ir.JoinRight || kind == ir.JoinFull) && j.partTable != nil && j.tail < j.partTable.rows.rows {
		i := j.tail
		j.tail++
		if !j.partTable.isMatched(i) {
			j.partTable.rows.decodeRowInto(i, j.rightRow)
			out.AddRow(j.combine(nil, j.rightRow))
		}
		return nil
	}
	// Load next right chunk for BNL, or move to unmatched-left tail.
	ok, err := j.loadNextBNLRightChunk(ctx)
	if err != nil {
		return err
	}
	if ok {
		j.resetProbeStream()
		j.phase = joinPhaseGraceBNLProbe
		return nil
	}
	if kind == ir.JoinLeft || kind == ir.JoinFull || kind == ir.JoinAnti {
		j.resetProbeStream()
		j.phase = joinPhaseGraceBNLLeftTail
		return nil
	}
	j.finishCurrentTask()
	return nil
}

func (j *joinIterator) stepBNLLeftTail(out *pipeline.Batch, kind ir.JoinKind) error {
	for j.probeAt >= len(j.probeBuf) {
		if j.probeIdx >= len(j.probeRefs) {
			j.finishCurrentTask()
			return nil
		}
		ref := j.probeRefs[j.probeIdx]
		j.probeIdx++
		var err error
		_, j.probeBuf, j.readStored, j.readScr, err = spill.ReadFrameAtScratch(
			j.probeFile, ref.Offset, j.probeBuf, j.readStored, j.readScr,
		)
		if err != nil {
			return err
		}
		j.probeAt = 0
	}
	_, _, rowBytes, next := readJoinRecord(j.probeBuf, j.probeAt)
	j.probeAt = next
	li := j.probeRow
	j.probeRow++
	if j.bnlLeftMatch != nil && (j.bnlLeftMatch[li>>6]>>(uint(li)&63))&1 != 0 {
		return nil
	}
	if err := j.leftSchema.DecodeRowInto(rowBytes, j.leftRow); err != nil {
		return err
	}
	if kind == ir.JoinAnti {
		out.AddRow(j.leftRow)
	} else {
		out.AddRow(j.combine(j.leftRow, nil))
	}
	return nil
}
