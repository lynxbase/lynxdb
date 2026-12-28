package otlpcommon

import (
	"context"
	"encoding/hex"
	"errors"
	"math"
	"strings"
	"sync"
	"time"

	"github.com/lynxbase/lynxdb/pkg/colstore/shred"
	"github.com/lynxbase/lynxdb/pkg/colstore/variant"
	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	logspb "go.opentelemetry.io/proto/otlp/logs/v1"
)

const (
	// DefaultIndex is the destination index for OTLP log records.
	DefaultIndex = DefaultLogsIndex

	// DefaultMaxSpanBytes caps the payload size of a single OTLP trace span
	// before copying into a shredded batch.
	DefaultMaxSpanBytes = 16 << 20

	maxFlattenDepth       = 64
	maxVariantDepth       = 256
	maxPooledScratchBytes = 4 << 20
	maxPooledExtraTargets = 16
	smallAttrCap          = 16
)

var (
	errNestingTooDeep = errors.New("otlp: value nested too deeply")
	emptyVariantObj   = func() []byte {
		dst, mark := variant.BeginObject(nil)
		return variant.End(dst, mark)
	}()
)

// SubmitBatchResult reports per-batch acceptance and storage-level refusals
// (such as retention-expired records).
type SubmitBatchResult struct {
	Accepted int
	Refused  int // e.g. older than index retention
	Reason   string
}

// SubmitBatchFunc writes a pre-shredded columnar batch to destination index.
// Callers retain ownership of b and return it to shred.Put after SubmitBatchFunc returns.
type SubmitBatchFunc func(ctx context.Context, index string, b *shred.Batch) (SubmitBatchResult, error)

type signalContextKey struct{}

// WithSignal attaches the OTLP signal name (SignalLogs or SignalTraces) to ctx.
func WithSignal(ctx context.Context, signal string) context.Context {
	if signal == "" {
		return ctx
	}
	return context.WithValue(ctx, signalContextKey{}, signal)
}

// SignalFromContext returns the OTLP signal attached to ctx, or "".
func SignalFromContext(ctx context.Context) string {
	if ctx == nil {
		return ""
	}
	s, _ := ctx.Value(signalContextKey{}).(string)
	return s
}

// MapOptions configures OTLP batch mapping, index routing, and per-request bounds.
type MapOptions struct {
	Shred                shred.Options
	Router               *Router
	HeaderIndex          string
	MaxIndexesPerRequest int
	// MaxSpanBytes caps a single trace span's payload size before copying into
	// *shred.Batch. Zero uses DefaultMaxSpanBytes (16 MiB); negative disables
	// the per-span size cap.
	MaxSpanBytes int
	// FoldIndexedAttributes folds flattened numbered-array attribute keys
	// (such as OpenInference llm.input_messages.0.*) into KindVariant arrays.
	FoldIndexedAttributes bool
	// AuthorizeIndex, when non-nil, checks whether the caller may write to a
	// resolved destination index (extension hook for index-scoped API keys, #175).
	// Unauthorized resources are rejected in PartialSuccess.
	AuthorizeIndex func(index string) bool
}

// MapStats summarizes how MapLogsToBatches or MapTracesToBatches classified
// incoming OTLP records.
type MapStats struct {
	Accepted            int
	Rejected            int
	EmptyRecords        int
	InvalidRecords      int
	OversizedRecords    int
	InvalidIndexRecords int
	IndexLimitRecords   int
	UnauthorizedRecords int
	ErrorMessage        string
}

// IndexBatch pairs a destination index with its pooled shredded batch.
type IndexBatch struct {
	Index string
	Batch *shred.Batch
}

// ReleaseBatches returns every batch in batches to shred.Put.
func ReleaseBatches(batches []IndexBatch) {
	for i := range batches {
		if batches[i].Batch != nil {
			shred.Put(batches[i].Batch)
			batches[i].Batch = nil
		}
	}
}

// JoinRejectionReason combines two optional PartialSuccess error messages.
func JoinRejectionReason(a, b string) string {
	switch {
	case a == "":
		return b
	case b == "" || a == b:
		return a
	default:
		return a + "; " + b
	}
}

type resKind uint8

const (
	resNull resKind = iota
	resString
	resInt
	resFloat
	resBool
	resBytesHex
	resVariant
)

type resEntry struct {
	field    *shred.Field
	path     string
	kind     resKind
	i        int64
	f        float64
	b        bool
	s        string
	bufStart int
	bufEnd   int
}

type fieldHint struct {
	key   string
	field *shred.Field
}

type batchTarget struct {
	index      string
	batch      *shred.Batch
	times      []int64
	row        int
	totalBytes int
}

func (t *batchTarget) ensureBatch(opts shred.Options) *shred.Batch {
	if t.batch == nil {
		t.batch = shred.Get(opts)
	}
	return t.batch
}

func (t *batchTarget) reset(keepTimes bool) {
	t.index = ""
	t.batch = nil
	t.row = 0
	t.totalBytes = 0
	if !keepTimes || cap(t.times) > maxPooledScratchBytes/8 {
		t.times = nil
	} else {
		t.times = t.times[:0]
	}
}

type batchMapper struct {
	// Primary single-index fast path target lives inline to avoid map/slice
	// allocations when a request targets one destination index.
	primary     batchTarget
	hasPrimary  bool
	extra       []batchTarget
	extraUsed   int
	targetIdx   map[string]int
	activeBatch *shred.Batch

	variantBuf []byte
	pathBuf    []byte
	hexBuf     []byte

	attrSmall  []string
	attrMap    map[string]struct{}
	useAttrMap bool

	// Positional field caches avoid per-record map hashing when records in a
	// ScopeLogs batch share attribute or structured-body layouts.
	attrHints   []fieldHint
	nestedHints []fieldHint
	nestedIdx   int

	resEntries   []resEntry
	resBuf       []byte
	scopeEntries []resEntry
	scopeBuf     []byte
	folder       shred.IndexedFolder

	// Cached canonical folded trace target fields for activeBatch.
	fTraceInputMsgs  *shred.Field
	fTraceOutputMsgs *shred.Field
	fTraceToolDefs   *shred.Field
}

var mapperPool = sync.Pool{
	New: func() any {
		return &batchMapper{
			primary:     batchTarget{times: make([]int64, 0, 64)},
			variantBuf:  make([]byte, 0, 1024),
			pathBuf:     make([]byte, 0, 128),
			hexBuf:      make([]byte, 0, 128),
			attrSmall:   make([]string, 0, smallAttrCap),
			attrHints:   make([]fieldHint, 0, 16),
			nestedHints: make([]fieldHint, 0, 16),
			resEntries:  make([]resEntry, 0, 16),
			resBuf:      make([]byte, 0, 256),
		}
	},
}

func getMapper() *batchMapper {
	return mapperPool.Get().(*batchMapper)
}

func putMapper(m *batchMapper) {
	// Drop oversized buffers back to GC so a single multi-MiB record does not
	// pin large backing arrays in the pool.
	m.primary.reset(true)
	m.hasPrimary = false
	for i := 0; i < m.extraUsed; i++ {
		m.extra[i].reset(i < maxPooledExtraTargets)
	}
	if len(m.extra) > maxPooledExtraTargets {
		clear(m.extra[maxPooledExtraTargets:])
		m.extra = m.extra[:maxPooledExtraTargets]
	}
	m.extraUsed = 0
	if m.targetIdx != nil {
		if len(m.targetIdx) > 128 {
			m.targetIdx = nil
		} else {
			clear(m.targetIdx)
		}
	}
	m.activeBatch = nil
	m.fTraceInputMsgs = nil
	m.fTraceOutputMsgs = nil
	m.fTraceToolDefs = nil

	if cap(m.variantBuf) > maxPooledScratchBytes {
		m.variantBuf = nil
	} else {
		m.variantBuf = m.variantBuf[:0]
	}
	if cap(m.pathBuf) > maxPooledScratchBytes {
		m.pathBuf = nil
	} else {
		m.pathBuf = m.pathBuf[:0]
	}
	if cap(m.hexBuf) > maxPooledScratchBytes {
		m.hexBuf = nil
	} else {
		m.hexBuf = m.hexBuf[:0]
	}
	if cap(m.resBuf) > maxPooledScratchBytes {
		m.resBuf = nil
	} else {
		m.resBuf = m.resBuf[:0]
	}
	if cap(m.scopeBuf) > maxPooledScratchBytes {
		m.scopeBuf = nil
	} else {
		m.scopeBuf = m.scopeBuf[:0]
	}
	clear(m.attrSmall)
	m.attrSmall = m.attrSmall[:0]
	if m.attrMap != nil {
		if len(m.attrMap) > 1024 {
			m.attrMap = nil
		} else {
			clear(m.attrMap)
		}
	}
	m.useAttrMap = false
	clear(m.attrHints)
	m.attrHints = m.attrHints[:0]
	clear(m.nestedHints)
	m.nestedHints = m.nestedHints[:0]
	m.nestedIdx = 0
	if m.folder.Retained() > maxPooledScratchBytes {
		m.folder = shred.IndexedFolder{}
	} else {
		m.folder.Reset()
	}
	clear(m.resEntries)
	m.resEntries = m.resEntries[:0]
	clear(m.scopeEntries)
	m.scopeEntries = m.scopeEntries[:0]
	mapperPool.Put(m)
}

func (m *batchMapper) canAcceptIndex(index string, maxIndexes int) bool {
	if !m.hasPrimary || m.primary.index == index {
		return maxIndexes > 0
	}
	if m.extraUsed > 0 {
		if _, exists := m.targetIdx[index]; exists {
			return true
		}
	}
	return 1+m.extraUsed < maxIndexes
}

func (m *batchMapper) getTarget(index string, maxIndexes int) (*batchTarget, bool) {
	if !m.hasPrimary {
		if maxIndexes <= 0 {
			return nil, false
		}
		m.hasPrimary = true
		m.primary.index = index
		return &m.primary, true
	}
	if m.primary.index == index {
		return &m.primary, true
	}
	if m.extraUsed == 0 {
		if maxIndexes <= 1 {
			return nil, false
		}
		if m.targetIdx == nil {
			m.targetIdx = make(map[string]int, 8)
		}
		m.targetIdx[m.primary.index] = 0
	} else if slot, ok := m.targetIdx[index]; ok {
		if slot == 0 {
			return &m.primary, true
		}
		return &m.extra[slot-1], true
	}
	if 1+m.extraUsed >= maxIndexes {
		return nil, false
	}
	slot := m.extraUsed
	m.extraUsed++
	if slot >= len(m.extra) {
		m.extra = append(m.extra, batchTarget{times: make([]int64, 0, 16)})
	}
	t := &m.extra[slot]
	t.index = index
	m.targetIdx[index] = slot + 1
	return t, true
}

func (m *batchMapper) switchBatch(batch *shred.Batch) {
	if m.activeBatch == batch {
		return
	}
	if m.activeBatch != nil {
		clear(m.attrHints)
		m.attrHints = m.attrHints[:0]
		clear(m.nestedHints)
		m.nestedHints = m.nestedHints[:0]
		m.fTraceInputMsgs = nil
		m.fTraceOutputMsgs = nil
		m.fTraceToolDefs = nil
	}
	m.activeBatch = batch
}

func (m *batchMapper) releaseTargets() {
	if m.primary.batch != nil {
		shred.Put(m.primary.batch)
		m.primary.batch = nil
	}
	for i := 0; i < m.extraUsed; i++ {
		if m.extra[i].batch != nil {
			shred.Put(m.extra[i].batch)
			m.extra[i].batch = nil
		}
	}
}

func (m *batchMapper) fieldStrHint(b *shred.Batch, slot int, key string) *shred.Field {
	if uint(slot) < uint(len(m.attrHints)) {
		if h := m.attrHints[slot]; h.key == key {
			return h.field
		}
		f := b.FieldOfString(key)
		if f != nil {
			m.attrHints[slot] = fieldHint{key: f.Path(), field: f}
		}
		return f
	}
	f := b.FieldOfString(key)
	if f != nil && slot == len(m.attrHints) && slot < 64 {
		m.attrHints = append(m.attrHints, fieldHint{key: f.Path(), field: f})
	}
	return f
}

func (m *batchMapper) fieldBytesHint(b *shred.Batch, path []byte) *shred.Field {
	slot := m.nestedIdx
	m.nestedIdx++
	if uint(slot) < uint(len(m.nestedHints)) {
		if h := m.nestedHints[slot]; len(h.key) == len(path) && h.key == string(path) {
			return h.field
		}
		f := b.FieldOf(path)
		if f != nil {
			m.nestedHints[slot] = fieldHint{key: f.Path(), field: f}
		}
		return f
	}
	f := b.FieldOf(path)
	if f != nil && slot == len(m.nestedHints) && slot < 64 {
		m.nestedHints = append(m.nestedHints, fieldHint{key: f.Path(), field: f})
	}
	return f
}

func (m *batchMapper) resetAttrKeys() {
	clear(m.attrSmall)
	m.attrSmall = m.attrSmall[:0]
	if m.useAttrMap {
		clear(m.attrMap)
		m.useAttrMap = false
	}
}

func (m *batchMapper) addAttrKeyStr(k string) {
	if !m.useAttrMap {
		if len(m.attrSmall) < smallAttrCap {
			m.attrSmall = append(m.attrSmall, k)
			return
		}
		if m.attrMap == nil {
			m.attrMap = make(map[string]struct{}, 32)
		}
		for _, existing := range m.attrSmall {
			m.attrMap[existing] = struct{}{}
		}
		clear(m.attrSmall)
		m.attrSmall = m.attrSmall[:0]
		m.useAttrMap = true
	}
	m.attrMap[k] = struct{}{}
}

func (m *batchMapper) addAttrKey(f *shred.Field, path []byte) {
	if f != nil {
		m.addAttrKeyStr(f.Path())
		return
	}
	m.addAttrKeyStr(string(path))
}

func (m *batchMapper) hasAttrKeyStr(k string) bool {
	if m.useAttrMap {
		_, ok := m.attrMap[k]
		return ok
	}
	for _, s := range m.attrSmall {
		if s == k {
			return true
		}
	}
	return false
}

func (m *batchMapper) hasAttrKeyBytes(k []byte) bool {
	if m.useAttrMap {
		_, ok := m.attrMap[string(k)]
		return ok
	}
	for _, s := range m.attrSmall {
		if len(s) == len(k) && s == string(k) {
			return true
		}
	}
	return false
}

func (m *batchMapper) encodeHex(src []byte) []byte {
	need := hex.EncodedLen(len(src))
	if cap(m.hexBuf) < need {
		m.hexBuf = make([]byte, need)
	}
	dst := m.hexBuf[:need]
	hex.Encode(dst, src)
	return dst
}

// MapLogsToBatches converts OTLP ResourceLogs directly into pooled typed
// shred.Batch values without intermediate event.Event or NDJSON serialization.
// Callers must release returned batches via ReleaseBatches (or shred.Put).
func MapLogsToBatches(resourceLogs []*logspb.ResourceLogs, opts shred.Options) ([]IndexBatch, MapStats) {
	return MapLogsToBatchesInto(nil, resourceLogs, opts)
}

// MapLogsToBatchesInto appends mapped batches to dst (allowing callers to
// supply a stack-backed [1]IndexBatch slice for zero-allocation mapping).
func MapLogsToBatchesInto(dst []IndexBatch, resourceLogs []*logspb.ResourceLogs, opts shred.Options) (batches []IndexBatch, stats MapStats) {
	return MapLogsToBatchesWithOptions(dst, resourceLogs, MapOptions{Shred: opts})
}

// MapLogsToBatchesWithOptions partitions OTLP ResourceLogs by resolved
// destination index into pooled typed shred.Batch buffers.
// Callers must release returned batches via ReleaseBatches (or shred.Put).
func MapLogsToBatchesWithOptions(dst []IndexBatch, resourceLogs []*logspb.ResourceLogs, opts MapOptions) (batches []IndexBatch, stats MapStats) {
	if len(resourceLogs) == 0 {
		return nil, MapStats{}
	}

	router := opts.Router
	if router == nil {
		router = defaultRouter
	}
	maxIndexes := opts.MaxIndexesPerRequest
	if maxIndexes <= 0 {
		maxIndexes = DefaultMaxIndexesPerRequest
	}

	// Level 1 header override applies uniformly to the entire request.
	fixedHeaderIdx := opts.HeaderIndex
	if fixedHeaderIdx != "" {
		if !router.ValidateIndex(fixedHeaderIdx) {
			n := CountLogRecords(resourceLogs)
			stats.InvalidIndexRecords = n
			stats.Rejected = n
			stats.ErrorMessage = "rejected records with invalid destination index"
			return nil, stats
		}
		if opts.AuthorizeIndex != nil && !opts.AuthorizeIndex(fixedHeaderIdx) {
			n := CountLogRecords(resourceLogs)
			stats.UnauthorizedRecords = n
			stats.Rejected = n
			stats.ErrorMessage = "unauthorized destination index"
			return nil, stats
		}
	}

	m := getMapper()
	ok := false
	defer func() {
		if !ok {
			m.releaseTargets()
		}
		putMapper(m)
	}()

	now := time.Now().UnixNano()
	hasScopeRules := fixedHeaderIdx == "" && router.HasScopeRules(SignalLogs)

	for _, rl := range resourceLogs {
		if rl == nil {
			continue
		}
		scopeLogs := rl.GetScopeLogs()
		if len(scopeLogs) == 0 {
			continue
		}

		resAttrs := rl.GetResource().GetAttributes()
		var resIndex string
		if !hasScopeRules {
			if fixedHeaderIdx != "" {
				resIndex = fixedHeaderIdx
			} else {
				var err error
				resIndex, err = router.Resolve(SignalLogs, "", resAttrs, "")
				if err != nil {
					n := countScopeLogRecords(scopeLogs)
					stats.InvalidIndexRecords += n
					stats.Rejected += n
					continue
				}
			}
			if fixedHeaderIdx == "" && opts.AuthorizeIndex != nil && !opts.AuthorizeIndex(resIndex) {
				n := countScopeLogRecords(scopeLogs)
				stats.UnauthorizedRecords += n
				stats.Rejected += n
				continue
			}
			if !m.canAcceptIndex(resIndex, maxIndexes) {
				n := countScopeLogRecords(scopeLogs)
				stats.IndexLimitRecords += n
				stats.Rejected += n
				continue
			}
		}

		var resResolvedBatch *shred.Batch
		var source, host string

		for _, sl := range scopeLogs {
			if sl == nil {
				continue
			}
			records := sl.GetLogRecords()
			if len(records) == 0 {
				continue
			}
			scope := sl.GetScope()
			scopeName := scope.GetName()
			scopeVersion := scope.GetVersion()

			targetIdx := resIndex
			if hasScopeRules {
				var err error
				targetIdx, err = router.Resolve(SignalLogs, "", resAttrs, scopeName)
				if err != nil {
					stats.InvalidIndexRecords += len(records)
					stats.Rejected += len(records)
					continue
				}
				if opts.AuthorizeIndex != nil && !opts.AuthorizeIndex(targetIdx) {
					stats.UnauthorizedRecords += len(records)
					stats.Rejected += len(records)
					continue
				}
				if !m.canAcceptIndex(targetIdx, maxIndexes) {
					stats.IndexLimitRecords += len(records)
					stats.Rejected += len(records)
					continue
				}
			}

			// Skip leading vacuous or out-of-range-timestamp records before acquiring
			// a batch target so empty/invalid-only scopes do not consume pooled batches
			// or index slots.
			first := 0
			for first < len(records) {
				rec := records[first]
				if !isNonVacuous(rec) {
					stats.EmptyRecords++
					stats.Rejected++
					first++
					continue
				}
				if !logRecordHasValidTime(rec) {
					stats.InvalidRecords++
					stats.Rejected++
					first++
					continue
				}
				break
			}
			if first == len(records) {
				continue
			}

			t, accepted := m.getTarget(targetIdx, maxIndexes)
			if !accepted {
				rem := len(records) - first
				stats.IndexLimitRecords += rem
				stats.Rejected += rem
				continue
			}
			batch := t.ensureBatch(opts.Shred)
			m.switchBatch(batch)
			if resResolvedBatch != batch {
				source, host, _ = m.resolveResource(batch, resAttrs)
				resResolvedBatch = batch
			}
			m.resolveScopeAttributes(batch, scope.GetAttributes())
			m.appendScopeRecords(t, batch, records[first:], source, host, scopeName, scopeVersion, now, opts.FoldIndexedAttributes || opts.Shred.FoldIndexedAttributes, &stats)
		}
	}

	var reason string
	if stats.EmptyRecords > 0 && stats.InvalidRecords > 0 {
		reason = "dropped empty and invalid log records"
	} else if stats.EmptyRecords > 0 {
		reason = "dropped empty log records"
	} else if stats.InvalidRecords > 0 {
		reason = "dropped invalid log records"
	}
	if stats.InvalidIndexRecords > 0 {
		reason = JoinRejectionReason(reason, "rejected records with invalid destination index")
	}
	if stats.IndexLimitRecords > 0 {
		reason = JoinRejectionReason(reason, "exceeded max indexes per request")
	}
	if stats.UnauthorizedRecords > 0 {
		reason = JoinRejectionReason(reason, "unauthorized destination index")
	}
	stats.ErrorMessage = reason

	batches = dst
	if m.hasPrimary && m.primary.batch != nil {
		if m.primary.row > 0 {
			m.primary.batch.AppendRows(m.primary.times, m.primary.totalBytes)
			batches = append(batches, IndexBatch{Index: m.primary.index, Batch: m.primary.batch})
			m.primary.batch = nil
		} else {
			shred.Put(m.primary.batch)
			m.primary.batch = nil
		}
	}
	for i := 0; i < m.extraUsed; i++ {
		t := &m.extra[i]
		if t.batch == nil {
			continue
		}
		if t.row > 0 {
			t.batch.AppendRows(t.times, t.totalBytes)
			batches = append(batches, IndexBatch{Index: t.index, Batch: t.batch})
			t.batch = nil
		} else {
			shred.Put(t.batch)
			t.batch = nil
		}
	}
	ok = true
	return batches, stats
}

// lookupFieldCold keeps FieldOfString's slow allocation/map-insert codegen out
// of the per-record hot loop so the loop stays compact in L1 I-cache.
//
//go:noinline
func lookupFieldCold(b *shred.Batch, name string) *shred.Field {
	return b.FieldOfString(name)
}

// appendScopeRecords encodes records into batch with all cached *shred.Field
// pointers and counters held in local variables to keep the per-record loop
// compact and register-resident.
func (m *batchMapper) appendScopeRecords(t *batchTarget, batch *shred.Batch, records []*logspb.LogRecord, source, host, scopeName, scopeVersion string, now int64, fold bool, stats *MapStats) {
	var (
		startRow      = t.row
		row           = t.row
		totalBytes    = t.totalBytes
		times         = t.times
		fSource       = lookupFieldCold(batch, "source")
		fSourceType   = lookupFieldCold(batch, "sourcetype")
		fHost         *shred.Field
		fScopeName    *shred.Field
		fScopeVersion *shred.Field
		fEventName    *shred.Field
		fRecordType   *shred.Field
		fScoreName    *shred.Field
		fScoreValue   *shred.Field
		fLevel        *shred.Field
		fTraceID      *shred.Field
		fSpanID       *shred.Field
		fRaw          *shred.Field
		emptyCount    int
		invalidCount  int
		idBuf         [64]byte
		sevBuf        [32]byte
	)

	for _, rec := range records {
		if !isNonVacuous(rec) {
			emptyCount++
			continue
		}
		if !logRecordHasValidTime(rec) {
			invalidCount++
			continue
		}

		batch.NextRow()
		rowBytes := 16 // base envelope & timestamp accounting

		body := rec.GetBody()
		kvBody, isKvlistBody := kvlistOf(body)
		trackAttrs := isKvlistBody && len(rec.Attributes) > 0
		if trackAttrs {
			m.resetAttrKeys()
		}

		var err error
		m.nestedIdx = 0
		if fold {
			m.folder.Reset()
		}
		// 1. Emit LogRecord.Attributes first so explicit OTel attributes take
		// precedence over KvlistValue body members sharing the same path.
		for ai, attr := range rec.Attributes {
			if attr == nil {
				continue
			}
			if fold {
				if prefix, arrIdx, suffix, ok := shred.SplitIndexedPath(attr.Key); ok {
					m.variantBuf, err = m.appendVariantAnyValue(m.variantBuf[:0], attr.Value, 0)
					if err != nil {
						break
					}
					m.folder.Add(prefix, arrIdx, suffix, m.variantBuf)
					if trackAttrs {
						m.addAttrKeyStr(prefix)
					}

					continue
				}
			}
			var n int
			n, err = m.emitTopAttr(batch, row, ai, attr.Key, attr.Value, trackAttrs)
			if err != nil {
				break
			}
			rowBytes += n
		}
		if err == nil && fold && m.folder.HasEntries() {
			rowBytes += m.folder.FlushToBatch(batch, row)
		}

		// 2. Emit LogRecord.Body (omitting _raw when body is nil, "", or KvlistValue).
		if err == nil && body != nil && body.Value != nil {
			if isKvlistBody {
				var n int
				n, err = m.emitBodyKvlist(batch, row, kvBody, trackAttrs)
				rowBytes += n
			} else {
				var n int
				n, err = m.emitBodyScalarOrArray(batch, row, &fRaw, body)
				rowBytes += n
			}
		}

		if err != nil {
			if fold {
				m.folder.Reset()
			}
			batch.RollbackRow(row)
			invalidCount++
			continue
		}

		// 3. Emit envelope metadata and resource attributes (without clobbering
		// or gathering onto explicit attributes/body fields).
		if eventName := rec.GetEventName(); eventName != "" {
			if fEventName == nil {
				fEventName = lookupFieldCold(batch, "event.name")
			}
			if fEventName != nil && !batch.Holds(fEventName, row) {
				batch.PutStr(fEventName, row, eventName)
				rowBytes += len("event.name") + len(eventName)
			}
			if eventName == "gen_ai.evaluation.result" {
				if fRecordType == nil {
					fRecordType = lookupFieldCold(batch, "record_type")
				}
				if fRecordType != nil && !batch.Holds(fRecordType, row) {
					batch.PutStr(fRecordType, row, "score")
					rowBytes += len("record_type") + len("score")
				}
				rowBytes += m.projectEvalLogAttributes(batch, row, rec.Attributes, &fScoreName, &fScoreValue)
			}
		}

		if sevNum, sevText := rec.GetSeverityNumber(), rec.GetSeverityText(); sevNum != 0 || sevText != "" {
			if fLevel == nil {
				fLevel = lookupFieldCold(batch, "level")
			}
			if fLevel != nil && !batch.Holds(fLevel, row) {
				rowBytes += m.putSeverity(batch, fLevel, row, sevNum, sevText, &sevBuf)
			}
		}

		if tid := rec.GetTraceId(); len(tid) == 16 {
			if fTraceID == nil {
				fTraceID = lookupFieldCold(batch, "trace_id")
			}
			if fTraceID != nil && !batch.Holds(fTraceID, row) {
				hexBytes := m.encodeIDHex(tid, &idBuf)
				batch.PutString(fTraceID, row, hexBytes)
				rowBytes += len("trace_id") + len(hexBytes)
			}
		}

		if sid := rec.GetSpanId(); len(sid) == 8 {
			if fSpanID == nil {
				fSpanID = lookupFieldCold(batch, "span_id")
			}
			if fSpanID != nil && !batch.Holds(fSpanID, row) {
				hexBytes := m.encodeIDHex(sid, &idBuf)
				batch.PutString(fSpanID, row, hexBytes)
				rowBytes += len("span_id") + len(hexBytes)
			}
		}

		if scopeName != "" {
			if fScopeName == nil {
				fScopeName = lookupFieldCold(batch, "scope.name")
			}
			if fScopeName != nil && !batch.Holds(fScopeName, row) {
				batch.PutStr(fScopeName, row, scopeName)
				rowBytes += len("scope.name") + len(scopeName)
			}
		}

		if scopeVersion != "" {
			if fScopeVersion == nil {
				fScopeVersion = lookupFieldCold(batch, "scope.version")
			}
			if fScopeVersion != nil && !batch.Holds(fScopeVersion, row) {
				batch.PutStr(fScopeVersion, row, scopeVersion)
				rowBytes += len("scope.version") + len(scopeVersion)
			}
		}

		rowBytes += m.emitScopeEntries(batch, row)

		if fSource != nil && !batch.Holds(fSource, row) {
			batch.PutStr(fSource, row, source)
			rowBytes += len("source") + len(source)
		}
		if fSourceType != nil && !batch.Holds(fSourceType, row) {
			batch.PutStr(fSourceType, row, "otlp")
			rowBytes += len("sourcetype") + 4
		}
		if host != "" {
			if fHost == nil {
				fHost = lookupFieldCold(batch, "host")
			}
			if fHost != nil && !batch.Holds(fHost, row) {
				batch.PutStr(fHost, row, host)
				rowBytes += len("host") + len(host)
			}
		}

		rowBytes += m.emitResourceEntries(batch, row)

		ts := now
		if tm := rec.GetTimeUnixNano(); tm != 0 {
			ts = int64(tm)
		} else if tm := rec.GetObservedTimeUnixNano(); tm != 0 {
			ts = int64(tm)
		}
		times = append(times, ts)
		totalBytes += rowBytes
		row++
	}

	t.row = row
	t.totalBytes = totalBytes
	t.times = times
	stats.Accepted += row - startRow
	if emptyCount > 0 {
		stats.EmptyRecords += emptyCount
		stats.Rejected += emptyCount
	}
	if invalidCount > 0 {
		stats.InvalidRecords += invalidCount
		stats.Rejected += invalidCount
	}
}

func countScopeLogRecords(scopeLogs []*logspb.ScopeLogs) int {
	total := 0
	for _, sl := range scopeLogs {
		total += len(sl.GetLogRecords())
	}
	return total
}

func isNonVacuous(rec *logspb.LogRecord) bool {
	if rec == nil {
		return false
	}
	return hasBodyValue(rec.GetBody()) ||
		len(rec.GetAttributes()) > 0 ||
		rec.GetEventName() != "" ||
		len(rec.GetTraceId()) == 16 ||
		len(rec.GetSpanId()) == 8 ||
		rec.GetSeverityNumber() != 0 ||
		rec.GetSeverityText() != ""
}

func hasBodyValue(v *commonpb.AnyValue) bool {
	if v == nil || v.Value == nil {
		return false
	}
	switch x := v.Value.(type) {
	case *commonpb.AnyValue_StringValue:
		return x.StringValue != ""
	case *commonpb.AnyValue_IntValue, *commonpb.AnyValue_DoubleValue, *commonpb.AnyValue_BoolValue:
		return true
	case *commonpb.AnyValue_BytesValue:
		return len(x.BytesValue) > 0
	case *commonpb.AnyValue_ArrayValue:
		return x.ArrayValue != nil
	case *commonpb.AnyValue_KvlistValue:
		return x.KvlistValue != nil && len(x.KvlistValue.Values) > 0
	default:
		return false
	}
}

func kvlistOf(v *commonpb.AnyValue) (*commonpb.KeyValueList, bool) {
	if v == nil {
		return nil, false
	}
	kv, ok := v.Value.(*commonpb.AnyValue_KvlistValue)
	if !ok || kv.KvlistValue == nil || len(kv.KvlistValue.Values) == 0 {
		return nil, false
	}
	return kv.KvlistValue, true
}

func (m *batchMapper) encodeIDHex(id []byte, stackBuf *[64]byte) []byte {
	need := hex.EncodedLen(len(id))
	if need <= len(stackBuf) {
		hex.Encode(stackBuf[:need], id)
		return stackBuf[:need]
	}
	return m.encodeHex(id)
}

func (m *batchMapper) putSeverity(b *shred.Batch, f *shred.Field, row int, num logspb.SeverityNumber, text string, stackBuf *[32]byte) int {
	if text != "" {
		switch text {
		case "INFO", "info":
			b.PutStr(f, row, "info")
			return len("level") + 4
		case "WARN", "warn":
			b.PutStr(f, row, "warn")
			return len("level") + 4
		case "ERROR", "error":
			b.PutStr(f, row, "error")
			return len("level") + 5
		case "DEBUG", "debug":
			b.PutStr(f, row, "debug")
			return len("level") + 5
		case "TRACE", "trace":
			b.PutStr(f, row, "trace")
			return len("level") + 5
		case "FATAL", "fatal":
			b.PutStr(f, row, "fatal")
			return len("level") + 5
		case "WARNING", "warning":
			b.PutStr(f, row, "warning")
			return len("level") + 7
		}
		if len(text) <= len(stackBuf) {
			ascii := true
			for i := 0; i < len(text); i++ {
				c := text[i]
				if c >= 0x80 {
					ascii = false
					break
				}
				if c >= 'A' && c <= 'Z' {
					c += 'a' - 'A'
				}
				stackBuf[i] = c
			}
			if ascii {
				b.PutString(f, row, stackBuf[:len(text)])
				return len("level") + len(text)
			}
		}
		lower := strings.ToLower(text)
		b.PutStr(f, row, lower)
		return len("level") + len(lower)
	}
	if level := severityText(num, ""); level != "" {
		b.PutStr(f, row, level)
		return len("level") + len(level)
	}
	return 0
}

func (m *batchMapper) emitTopAttr(b *shred.Batch, row, slot int, key string, val *commonpb.AnyValue, track bool) (int, error) {
	lookupField := func() *shred.Field {
		if slot >= 0 {
			return m.fieldStrHint(b, slot, key)
		}
		return b.FieldOfString(key)
	}
	if val == nil || val.Value == nil {
		f := lookupField()
		if track {
			m.addAttrKeyStr(key)
		}
		if f != nil {
			b.PutNull(f, row)
		} else {
			m.variantBuf = variant.AppendNull(m.variantBuf[:0])
			b.PutRestStr(row, key, m.variantBuf)
		}
		return len(key) + 1, nil
	}
	switch x := val.Value.(type) {
	case *commonpb.AnyValue_StringValue:
		f := lookupField()
		if track {
			m.addAttrKeyStr(key)
		}
		if f != nil {
			b.PutStr(f, row, x.StringValue)
		} else {
			m.variantBuf = variant.AppendStr(m.variantBuf[:0], x.StringValue)
			b.PutRestStr(row, key, m.variantBuf)
		}
		return len(key) + len(x.StringValue), nil
	case *commonpb.AnyValue_IntValue:
		f := lookupField()
		if track {
			m.addAttrKeyStr(key)
		}
		if f != nil {
			b.PutInt(f, row, x.IntValue)
		} else {
			m.variantBuf = variant.AppendInt(m.variantBuf[:0], x.IntValue)
			b.PutRestStr(row, key, m.variantBuf)
		}
		return len(key) + 8, nil
	case *commonpb.AnyValue_DoubleValue:
		f := lookupField()
		if track {
			m.addAttrKeyStr(key)
		}
		if f != nil {
			b.PutFloat(f, row, x.DoubleValue)
		} else {
			m.variantBuf = variant.AppendFloat(m.variantBuf[:0], x.DoubleValue)
			b.PutRestStr(row, key, m.variantBuf)
		}
		return len(key) + 8, nil
	case *commonpb.AnyValue_BoolValue:
		f := lookupField()
		if track {
			m.addAttrKeyStr(key)
		}
		if f != nil {
			b.PutBool(f, row, x.BoolValue)
		} else {
			m.variantBuf = variant.AppendBool(m.variantBuf[:0], x.BoolValue)
			b.PutRestStr(row, key, m.variantBuf)
		}
		return len(key) + 1, nil
	case *commonpb.AnyValue_BytesValue:
		f := lookupField()
		if track {
			m.addAttrKeyStr(key)
		}
		hexBytes := m.encodeHex(x.BytesValue)
		if f != nil {
			b.PutString(f, row, hexBytes)
		} else {
			m.variantBuf = variant.AppendString(m.variantBuf[:0], hexBytes)
			b.PutRestStr(row, key, m.variantBuf)
		}
		return len(key) + len(hexBytes), nil
	case *commonpb.AnyValue_ArrayValue:
		var err error
		m.variantBuf, err = m.appendVariantAnyValue(m.variantBuf[:0], val, 0)
		if err != nil {
			return 0, err
		}
		f := lookupField()
		if track {
			m.addAttrKeyStr(key)
		}
		if f != nil {
			b.PutVariant(f, row, m.variantBuf)
		} else {
			b.PutRestStr(row, key, m.variantBuf)
		}
		return len(key) + len(m.variantBuf), nil
	case *commonpb.AnyValue_KvlistValue:
		if x.KvlistValue == nil || len(x.KvlistValue.Values) == 0 {
			f := lookupField()
			if track {
				m.addAttrKeyStr(key)
			}
			if f != nil {
				b.PutVariant(f, row, emptyVariantObj)
			} else {
				b.PutRestStr(row, key, emptyVariantObj)
			}
			return len(key) + len(emptyVariantObj), nil
		}
		m.pathBuf = append(m.pathBuf[:0], key...)
		return m.emitNestedKvlist(b, row, x.KvlistValue, 1, track, false)
	default:
		return 0, nil
	}
}

func (m *batchMapper) emitBodyKvlist(b *shred.Batch, row int, kvlist *commonpb.KeyValueList, skipAttrs bool) (int, error) {
	total := 0
	for _, kv := range kvlist.Values {
		if kv == nil {
			continue
		}
		val := kv.Value
		if val != nil {
			if sub, ok := val.Value.(*commonpb.AnyValue_KvlistValue); ok && sub.KvlistValue != nil && len(sub.KvlistValue.Values) > 0 {
				m.pathBuf = append(m.pathBuf[:0], kv.Key...)
				n, err := m.emitNestedKvlist(b, row, sub.KvlistValue, 1, false, skipAttrs)
				if err != nil {
					return 0, err
				}
				total += n
				continue
			}
		}
		if skipAttrs && m.hasAttrKeyStr(kv.Key) {
			continue
		}
		n, err := m.emitTopAttr(b, row, -1, kv.Key, val, false)
		if err != nil {
			return 0, err
		}
		total += n
	}
	return total, nil
}

func (m *batchMapper) emitNestedKvlist(b *shred.Batch, row int, kvlist *commonpb.KeyValueList, depth int, track, skipAttrs bool) (int, error) {
	total := 0
	baseLen := len(m.pathBuf)
	for _, kv := range kvlist.Values {
		if kv == nil {
			continue
		}
		m.pathBuf = m.pathBuf[:baseLen]
		if baseLen > 0 {
			m.pathBuf = append(m.pathBuf, '.')
		}
		m.pathBuf = append(m.pathBuf, kv.Key...)
		n, err := m.emitPathValue(b, row, kv.Value, depth+1, track, skipAttrs)
		if err != nil {
			m.pathBuf = m.pathBuf[:baseLen]
			return 0, err
		}
		total += n
	}
	m.pathBuf = m.pathBuf[:baseLen]
	return total, nil
}

func (m *batchMapper) emitPathValue(b *shred.Batch, row int, val *commonpb.AnyValue, depth int, track, skipAttrs bool) (int, error) {
	if val != nil {
		if sub, ok := val.Value.(*commonpb.AnyValue_KvlistValue); ok {
			if sub.KvlistValue != nil && len(sub.KvlistValue.Values) > 0 && depth < maxFlattenDepth {
				return m.emitNestedKvlist(b, row, sub.KvlistValue, depth, track, skipAttrs)
			}
			if skipAttrs && m.hasAttrKeyBytes(m.pathBuf) {
				return 0, nil
			}
			var vbytes []byte
			if sub.KvlistValue == nil || len(sub.KvlistValue.Values) == 0 {
				vbytes = emptyVariantObj
			} else {
				var err error
				m.variantBuf, err = m.appendVariantAnyValue(m.variantBuf[:0], val, 0)
				if err != nil {
					return 0, err
				}
				vbytes = m.variantBuf
			}
			f := m.fieldBytesHint(b, m.pathBuf)
			if track {
				m.addAttrKey(f, m.pathBuf)
			}
			if f != nil {
				b.PutVariant(f, row, vbytes)
			} else {
				b.PutRest(row, m.pathBuf, vbytes)
			}
			return len(m.pathBuf) + len(vbytes), nil
		}
	}

	if skipAttrs && m.hasAttrKeyBytes(m.pathBuf) {
		return 0, nil
	}

	if val == nil || val.Value == nil {
		f := m.fieldBytesHint(b, m.pathBuf)
		if track {
			m.addAttrKey(f, m.pathBuf)
		}
		if f != nil {
			b.PutNull(f, row)
		} else {
			m.variantBuf = variant.AppendNull(m.variantBuf[:0])
			b.PutRest(row, m.pathBuf, m.variantBuf)
		}
		return len(m.pathBuf) + 1, nil
	}

	switch x := val.Value.(type) {
	case *commonpb.AnyValue_StringValue:
		f := m.fieldBytesHint(b, m.pathBuf)
		if track {
			m.addAttrKey(f, m.pathBuf)
		}
		if f != nil {
			b.PutStr(f, row, x.StringValue)
		} else {
			m.variantBuf = variant.AppendStr(m.variantBuf[:0], x.StringValue)
			b.PutRest(row, m.pathBuf, m.variantBuf)
		}
		return len(m.pathBuf) + len(x.StringValue), nil
	case *commonpb.AnyValue_IntValue:
		f := m.fieldBytesHint(b, m.pathBuf)
		if track {
			m.addAttrKey(f, m.pathBuf)
		}
		if f != nil {
			b.PutInt(f, row, x.IntValue)
		} else {
			m.variantBuf = variant.AppendInt(m.variantBuf[:0], x.IntValue)
			b.PutRest(row, m.pathBuf, m.variantBuf)
		}
		return len(m.pathBuf) + 8, nil
	case *commonpb.AnyValue_DoubleValue:
		f := m.fieldBytesHint(b, m.pathBuf)
		if track {
			m.addAttrKey(f, m.pathBuf)
		}
		if f != nil {
			b.PutFloat(f, row, x.DoubleValue)
		} else {
			m.variantBuf = variant.AppendFloat(m.variantBuf[:0], x.DoubleValue)
			b.PutRest(row, m.pathBuf, m.variantBuf)
		}
		return len(m.pathBuf) + 8, nil
	case *commonpb.AnyValue_BoolValue:
		f := m.fieldBytesHint(b, m.pathBuf)
		if track {
			m.addAttrKey(f, m.pathBuf)
		}
		if f != nil {
			b.PutBool(f, row, x.BoolValue)
		} else {
			m.variantBuf = variant.AppendBool(m.variantBuf[:0], x.BoolValue)
			b.PutRest(row, m.pathBuf, m.variantBuf)
		}
		return len(m.pathBuf) + 1, nil
	case *commonpb.AnyValue_BytesValue:
		f := m.fieldBytesHint(b, m.pathBuf)
		if track {
			m.addAttrKey(f, m.pathBuf)
		}
		hexBytes := m.encodeHex(x.BytesValue)
		if f != nil {
			b.PutString(f, row, hexBytes)
		} else {
			m.variantBuf = variant.AppendString(m.variantBuf[:0], hexBytes)
			b.PutRest(row, m.pathBuf, m.variantBuf)
		}
		return len(m.pathBuf) + len(hexBytes), nil
	case *commonpb.AnyValue_ArrayValue:
		var err error
		m.variantBuf, err = m.appendVariantAnyValue(m.variantBuf[:0], val, 0)
		if err != nil {
			return 0, err
		}
		f := m.fieldBytesHint(b, m.pathBuf)
		if track {
			m.addAttrKey(f, m.pathBuf)
		}
		if f != nil {
			b.PutVariant(f, row, m.variantBuf)
		} else {
			b.PutRest(row, m.pathBuf, m.variantBuf)
		}
		return len(m.pathBuf) + len(m.variantBuf), nil
	default:
		return 0, nil
	}
}

func (m *batchMapper) emitBodyScalarOrArray(b *shred.Batch, row int, fRaw **shred.Field, body *commonpb.AnyValue) (int, error) {
	switch x := body.Value.(type) {
	case *commonpb.AnyValue_StringValue:
		if x.StringValue == "" {
			return 0, nil
		}
		if *fRaw == nil {
			*fRaw = b.FieldOfString(shred.RawPath)
		}
		if *fRaw != nil && !b.Holds(*fRaw, row) {
			b.PutStr(*fRaw, row, x.StringValue)
			return len(shred.RawPath) + len(x.StringValue), nil
		}
		return 0, nil
	case *commonpb.AnyValue_IntValue:
		if *fRaw == nil {
			*fRaw = b.FieldOfString(shred.RawPath)
		}
		if *fRaw != nil && !b.Holds(*fRaw, row) {
			b.PutInt(*fRaw, row, x.IntValue)
			return len(shred.RawPath) + 8, nil
		}
		return 0, nil
	case *commonpb.AnyValue_DoubleValue:
		if *fRaw == nil {
			*fRaw = b.FieldOfString(shred.RawPath)
		}
		if *fRaw != nil && !b.Holds(*fRaw, row) {
			b.PutFloat(*fRaw, row, x.DoubleValue)
			return len(shred.RawPath) + 8, nil
		}
		return 0, nil
	case *commonpb.AnyValue_BoolValue:
		if *fRaw == nil {
			*fRaw = b.FieldOfString(shred.RawPath)
		}
		if *fRaw != nil && !b.Holds(*fRaw, row) {
			b.PutBool(*fRaw, row, x.BoolValue)
			return len(shred.RawPath) + 1, nil
		}
		return 0, nil
	case *commonpb.AnyValue_BytesValue:
		if len(x.BytesValue) == 0 {
			return 0, nil
		}
		if *fRaw == nil {
			*fRaw = b.FieldOfString(shred.RawPath)
		}
		if *fRaw != nil && !b.Holds(*fRaw, row) {
			hexBytes := m.encodeHex(x.BytesValue)
			b.PutString(*fRaw, row, hexBytes)
			return len(shred.RawPath) + len(hexBytes), nil
		}
		return 0, nil
	case *commonpb.AnyValue_ArrayValue:
		if x.ArrayValue == nil {
			return 0, nil
		}
		var err error
		m.variantBuf, err = m.appendVariantAnyValue(m.variantBuf[:0], body, 0)
		if err != nil {
			return 0, err
		}
		if *fRaw == nil {
			*fRaw = b.FieldOfString(shred.RawPath)
		}
		if *fRaw != nil && !b.Holds(*fRaw, row) {
			b.PutVariant(*fRaw, row, m.variantBuf)
			return len(shred.RawPath) + len(m.variantBuf), nil
		}
		return 0, nil
	default:
		return 0, nil
	}
}

func (m *batchMapper) appendVariantAnyValue(dst []byte, v *commonpb.AnyValue, depth int) ([]byte, error) {
	if depth > maxVariantDepth {
		return dst, errNestingTooDeep
	}
	if v == nil || v.Value == nil {
		return variant.AppendNull(dst), nil
	}
	switch x := v.Value.(type) {
	case *commonpb.AnyValue_StringValue:
		return variant.AppendStr(dst, x.StringValue), nil
	case *commonpb.AnyValue_IntValue:
		return variant.AppendInt(dst, x.IntValue), nil
	case *commonpb.AnyValue_DoubleValue:
		return variant.AppendFloat(dst, x.DoubleValue), nil
	case *commonpb.AnyValue_BoolValue:
		return variant.AppendBool(dst, x.BoolValue), nil
	case *commonpb.AnyValue_BytesValue:
		return variant.AppendString(dst, m.encodeHex(x.BytesValue)), nil
	case *commonpb.AnyValue_ArrayValue:
		dst, mark := variant.BeginArray(dst)
		if x.ArrayValue != nil {
			var err error
			for _, elem := range x.ArrayValue.Values {
				dst, err = m.appendVariantAnyValue(dst, elem, depth+1)
				if err != nil {
					return dst, err
				}
			}
		}
		return variant.End(dst, mark), nil
	case *commonpb.AnyValue_KvlistValue:
		dst, mark := variant.BeginObject(dst)
		if x.KvlistValue != nil {
			var err error
			for _, kv := range x.KvlistValue.Values {
				if kv == nil {
					continue
				}
				dst = variant.AppendKeyStr(dst, kv.Key)
				dst, err = m.appendVariantAnyValue(dst, kv.Value, depth+1)
				if err != nil {
					return dst, err
				}
			}
		}
		return variant.End(dst, mark), nil
	default:
		return variant.AppendNull(dst), nil
	}
}

func logRecordHasValidTime(rec *logspb.LogRecord) bool {
	if rec == nil {
		return false
	}
	return rec.GetTimeUnixNano() <= math.MaxInt64 && rec.GetObservedTimeUnixNano() <= math.MaxInt64
}

func (m *batchMapper) resolveResource(b *shred.Batch, attrs []*commonpb.KeyValue) (source, host, serviceName string) {
	clear(m.resEntries)
	m.resEntries = m.resEntries[:0]
	m.resBuf = m.resBuf[:0]

	for _, attr := range attrs {
		if attr == nil {
			continue
		}
		if attr.Key == "service.name" {
			serviceName = anyValueScalarString(attr.Value)
		} else if attr.Key == "host.name" {
			host = anyValueScalarString(attr.Value)
		}
		m.pathBuf = append(m.pathBuf[:0], "resource."...)
		m.pathBuf = append(m.pathBuf, attr.Key...)
		m.collectPrefixedValue(b, &m.resEntries, &m.resBuf, attr.Value, 1)
	}
	source = firstNonEmpty(serviceName, host, "otlp")
	return source, host, serviceName
}

func (m *batchMapper) resolveScopeAttributes(b *shred.Batch, attrs []*commonpb.KeyValue) {
	clear(m.scopeEntries)
	m.scopeEntries = m.scopeEntries[:0]
	m.scopeBuf = m.scopeBuf[:0]
	if len(attrs) == 0 {
		return
	}
	for _, attr := range attrs {
		if attr == nil {
			continue
		}
		m.pathBuf = append(m.pathBuf[:0], "scope.attributes."...)
		m.pathBuf = append(m.pathBuf, attr.Key...)
		m.collectPrefixedValue(b, &m.scopeEntries, &m.scopeBuf, attr.Value, 1)
	}
}

func (m *batchMapper) collectPrefixedValue(b *shred.Batch, entries *[]resEntry, buf *[]byte, val *commonpb.AnyValue, depth int) {
	if val != nil {
		if sub, ok := val.Value.(*commonpb.AnyValue_KvlistValue); ok && sub.KvlistValue != nil && len(sub.KvlistValue.Values) > 0 && depth < maxFlattenDepth {
			baseLen := len(m.pathBuf)
			for _, kv := range sub.KvlistValue.Values {
				if kv == nil {
					continue
				}
				m.pathBuf = m.pathBuf[:baseLen]
				m.pathBuf = append(m.pathBuf, '.')
				m.pathBuf = append(m.pathBuf, kv.Key...)
				m.collectPrefixedValue(b, entries, buf, kv.Value, depth+1)
			}
			m.pathBuf = m.pathBuf[:baseLen]
			return
		}
	}

	f := b.FieldOf(m.pathBuf)
	var pathStr string
	if f != nil {
		pathStr = f.Path()
	} else {
		pathStr = string(m.pathBuf)
	}

	if val == nil || val.Value == nil {
		if f != nil {
			*entries = append(*entries, resEntry{field: f, path: pathStr, kind: resNull})
		} else {
			start := len(*buf)
			*buf = variant.AppendNull(*buf)
			*entries = append(*entries, resEntry{path: pathStr, kind: resVariant, bufStart: start, bufEnd: len(*buf)})
		}
		return
	}

	switch x := val.Value.(type) {
	case *commonpb.AnyValue_StringValue:
		if f != nil {
			*entries = append(*entries, resEntry{field: f, path: pathStr, kind: resString, s: x.StringValue})
		} else {
			start := len(*buf)
			*buf = variant.AppendStr(*buf, x.StringValue)
			*entries = append(*entries, resEntry{path: pathStr, kind: resVariant, bufStart: start, bufEnd: len(*buf)})
		}
	case *commonpb.AnyValue_IntValue:
		if f != nil {
			*entries = append(*entries, resEntry{field: f, path: pathStr, kind: resInt, i: x.IntValue})
		} else {
			start := len(*buf)
			*buf = variant.AppendInt(*buf, x.IntValue)
			*entries = append(*entries, resEntry{path: pathStr, kind: resVariant, bufStart: start, bufEnd: len(*buf)})
		}
	case *commonpb.AnyValue_DoubleValue:
		if f != nil {
			*entries = append(*entries, resEntry{field: f, path: pathStr, kind: resFloat, f: x.DoubleValue})
		} else {
			start := len(*buf)
			*buf = variant.AppendFloat(*buf, x.DoubleValue)
			*entries = append(*entries, resEntry{path: pathStr, kind: resVariant, bufStart: start, bufEnd: len(*buf)})
		}
	case *commonpb.AnyValue_BoolValue:
		if f != nil {
			*entries = append(*entries, resEntry{field: f, path: pathStr, kind: resBool, b: x.BoolValue})
		} else {
			start := len(*buf)
			*buf = variant.AppendBool(*buf, x.BoolValue)
			*entries = append(*entries, resEntry{path: pathStr, kind: resVariant, bufStart: start, bufEnd: len(*buf)})
		}
	case *commonpb.AnyValue_BytesValue:
		hexBytes := m.encodeHex(x.BytesValue)
		start := len(*buf)
		if f != nil {
			*buf = append(*buf, hexBytes...)
			*entries = append(*entries, resEntry{field: f, path: pathStr, kind: resBytesHex, bufStart: start, bufEnd: len(*buf)})
		} else {
			*buf = variant.AppendString(*buf, hexBytes)
			*entries = append(*entries, resEntry{path: pathStr, kind: resVariant, bufStart: start, bufEnd: len(*buf)})
		}
	case *commonpb.AnyValue_ArrayValue, *commonpb.AnyValue_KvlistValue:
		start := len(*buf)
		var err error
		*buf, err = m.appendVariantAnyValue(*buf, val, 0)
		if err != nil {
			*buf = (*buf)[:start]
			return
		}
		*entries = append(*entries, resEntry{field: f, path: pathStr, kind: resVariant, bufStart: start, bufEnd: len(*buf)})
	}
}

func (m *batchMapper) emitResourceEntries(b *shred.Batch, row int) int {
	return emitPrefixedEntries(b, row, m.resEntries, m.resBuf)
}

func (m *batchMapper) emitScopeEntries(b *shred.Batch, row int) int {
	if len(m.scopeEntries) == 0 {
		return 0
	}
	return emitPrefixedEntries(b, row, m.scopeEntries, m.scopeBuf)
}

func emitPrefixedEntries(b *shred.Batch, row int, entries []resEntry, buf []byte) int {
	total := 0
	for i := range entries {
		e := &entries[i]
		if e.field != nil {
			if b.Holds(e.field, row) {
				continue
			}
			switch e.kind {
			case resNull:
				b.PutNull(e.field, row)
				total += len(e.path) + 1
			case resString:
				b.PutStr(e.field, row, e.s)
				total += len(e.path) + len(e.s)
			case resInt:
				b.PutInt(e.field, row, e.i)
				total += len(e.path) + 8
			case resFloat:
				b.PutFloat(e.field, row, e.f)
				total += len(e.path) + 8
			case resBool:
				b.PutBool(e.field, row, e.b)
				total += len(e.path) + 1
			case resBytesHex:
				raw := buf[e.bufStart:e.bufEnd]
				b.PutString(e.field, row, raw)
				total += len(e.path) + len(raw)
			case resVariant:
				raw := buf[e.bufStart:e.bufEnd]
				b.PutVariant(e.field, row, raw)
				total += len(e.path) + len(raw)
			}
		} else {
			raw := buf[e.bufStart:e.bufEnd]
			b.PutRestStr(row, e.path, raw)
			total += len(e.path) + len(raw)
		}
	}
	return total
}

func anyValueScalarString(v *commonpb.AnyValue) string {
	if v == nil || v.Value == nil {
		return ""
	}
	if s, ok := v.Value.(*commonpb.AnyValue_StringValue); ok {
		return s.StringValue
	}
	return anyValueString(v)
}
