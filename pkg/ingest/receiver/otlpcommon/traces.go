package otlpcommon

import (
	"math"
	"strings"
	"time"

	"github.com/lynxbase/lynxdb/pkg/colstore/shred"
	"github.com/lynxbase/lynxdb/pkg/colstore/variant"
	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	tracepb "go.opentelemetry.io/proto/otlp/trace/v1"
)

// CountSpans returns the total number of OTLP spans in resourceSpans.
func CountSpans(resourceSpans []*tracepb.ResourceSpans) int {
	total := 0
	for _, rs := range resourceSpans {
		for _, ss := range rs.GetScopeSpans() {
			total += len(ss.GetSpans())
		}
	}
	return total
}

func countScopeSpans(scopeSpans []*tracepb.ScopeSpans) int {
	total := 0
	for _, ss := range scopeSpans {
		total += len(ss.GetSpans())
	}
	return total
}

// MapTracesToBatches converts OTLP ResourceSpans directly into pooled typed
// shred.Batch values without intermediate event.Event or NDJSON serialization.
// Callers must release returned batches via ReleaseBatches (or shred.Put).
func MapTracesToBatches(resourceSpans []*tracepb.ResourceSpans, opts shred.Options) ([]IndexBatch, MapStats) {
	return MapTracesToBatchesInto(nil, resourceSpans, opts)
}

// MapTracesToBatchesInto appends mapped trace batches to dst (allowing callers
// to supply a stack-backed [1]IndexBatch slice for zero-allocation mapping).
func MapTracesToBatchesInto(dst []IndexBatch, resourceSpans []*tracepb.ResourceSpans, opts shred.Options) ([]IndexBatch, MapStats) {
	return MapTracesToBatchesWithOptions(dst, resourceSpans, MapOptions{Shred: opts})
}

// MapTracesToBatchesWithOptions partitions OTLP ResourceSpans by resolved
// destination index into pooled typed shred.Batch buffers, projecting canonical
// OpenTelemetry GenAI and OpenInference columns alongside preserved original
// attributes. Callers must release returned batches via ReleaseBatches.
func MapTracesToBatchesWithOptions(dst []IndexBatch, resourceSpans []*tracepb.ResourceSpans, opts MapOptions) (batches []IndexBatch, stats MapStats) {
	if len(resourceSpans) == 0 {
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
	maxSpanBytes := opts.MaxSpanBytes
	if maxSpanBytes == 0 {
		maxSpanBytes = DefaultMaxSpanBytes
	}

	// Level 1 header override applies uniformly to the entire request.
	fixedHeaderIdx := opts.HeaderIndex
	if fixedHeaderIdx != "" {
		if !router.ValidateIndex(fixedHeaderIdx) {
			n := CountSpans(resourceSpans)
			stats.InvalidIndexRecords = n
			stats.Rejected = n
			stats.ErrorMessage = "rejected spans with invalid destination index"
			return nil, stats
		}
		if opts.AuthorizeIndex != nil && !opts.AuthorizeIndex(fixedHeaderIdx) {
			n := CountSpans(resourceSpans)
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
	hasScopeRules := fixedHeaderIdx == "" && router.HasScopeRules(SignalTraces)

	for _, rs := range resourceSpans {
		if rs == nil {
			continue
		}
		scopeSpans := rs.GetScopeSpans()
		if len(scopeSpans) == 0 {
			continue
		}

		resAttrs := rs.GetResource().GetAttributes()
		var resIndex string
		if !hasScopeRules {
			if fixedHeaderIdx != "" {
				resIndex = fixedHeaderIdx
			} else {
				var err error
				resIndex, err = router.Resolve(SignalTraces, "", resAttrs, "")
				if err != nil {
					n := countScopeSpans(scopeSpans)
					stats.InvalidIndexRecords += n
					stats.Rejected += n
					continue
				}
			}
			if fixedHeaderIdx == "" && opts.AuthorizeIndex != nil && !opts.AuthorizeIndex(resIndex) {
				n := countScopeSpans(scopeSpans)
				stats.UnauthorizedRecords += n
				stats.Rejected += n
				continue
			}
			if !m.canAcceptIndex(resIndex, maxIndexes) {
				n := countScopeSpans(scopeSpans)
				stats.IndexLimitRecords += n
				stats.Rejected += n
				continue
			}
		}

		var resResolvedBatch *shred.Batch
		var source, host, serviceName string

		for _, ss := range scopeSpans {
			if ss == nil {
				continue
			}
			spans := ss.GetSpans()
			if len(spans) == 0 {
				continue
			}
			scope := ss.GetScope()
			scopeName := scope.GetName()
			scopeVersion := scope.GetVersion()

			targetIdx := resIndex
			if hasScopeRules {
				var err error
				targetIdx, err = router.Resolve(SignalTraces, "", resAttrs, scopeName)
				if err != nil {
					stats.InvalidIndexRecords += len(spans)
					stats.Rejected += len(spans)
					continue
				}
				if opts.AuthorizeIndex != nil && !opts.AuthorizeIndex(targetIdx) {
					stats.UnauthorizedRecords += len(spans)
					stats.Rejected += len(spans)
					continue
				}
				if !m.canAcceptIndex(targetIdx, maxIndexes) {
					stats.IndexLimitRecords += len(spans)
					stats.Rejected += len(spans)
					continue
				}
			}

			// Skip leading vacuous, oversized, or out-of-range-timestamp spans before
			// acquiring a pooled batch or consuming a destination index slot.
			first := 0
			for first < len(spans) {
				sp := spans[first]
				if !isNonVacuousSpan(sp) {
					stats.EmptyRecords++
					stats.Rejected++
					first++
					continue
				}
				if !spanHasValidTime(sp) {
					stats.InvalidRecords++
					stats.Rejected++
					first++
					continue
				}
				if maxSpanBytes > 0 && spanExceedsBytes(sp, maxSpanBytes) {
					stats.OversizedRecords++
					stats.Rejected++
					first++
					continue
				}
				break
			}
			if first == len(spans) {
				continue
			}

			t, accepted := m.getTarget(targetIdx, maxIndexes)
			if !accepted {
				rem := len(spans) - first
				stats.IndexLimitRecords += rem
				stats.Rejected += rem
				continue
			}
			batch := t.ensureBatch(opts.Shred)
			m.switchBatch(batch)
			if resResolvedBatch != batch {
				source, host, serviceName = m.resolveResource(batch, resAttrs)
				resResolvedBatch = batch
			}
			m.resolveScopeAttributes(batch, scope.GetAttributes())
			m.appendScopeSpans(t, batch, spans[first:], source, host, serviceName, scopeName, scopeVersion, now, maxSpanBytes, &stats)
		}
	}

	var reason string
	if stats.EmptyRecords > 0 && stats.InvalidRecords > 0 {
		reason = "dropped empty and invalid spans"
	} else if stats.EmptyRecords > 0 {
		reason = "dropped empty spans"
	} else if stats.InvalidRecords > 0 {
		reason = "dropped invalid spans"
	}
	if stats.OversizedRecords > 0 {
		reason = JoinRejectionReason(reason, "dropped oversized spans")
	}
	if stats.InvalidIndexRecords > 0 {
		reason = JoinRejectionReason(reason, "rejected spans with invalid destination index")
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

type spanCanon struct {
	userID        string
	userIDPrio    uint8
	sessionID     string
	sessionIDPrio uint8
	provider      string
	providerPrio  uint8
	opKindRaw     string
	model         string
	modelPrio     uint8
	agentName     string
	toolName      string
	scoreName     string
	outputVal     string
	hasOutputVal  bool
	inTokens      int64
	inTokensPrio  uint8
	outTokens     int64
	outTokensPrio uint8
	cacheRead     int64
	cacheReadPrio uint8
	costUSD       float64
	costUSDPrio   uint8
	scoreVal      float64
	scoreValPrio  uint8
}

func (c *spanCanon) observe(key string, val *commonpb.AnyValue) {
	if val == nil || val.Value == nil {
		return
	}
	switch key {
	case "gen_ai.user.id":
		if s := anyValueScalarString(val); s != "" && c.userIDPrio < 3 {
			c.userID = s
			c.userIDPrio = 3
		}
	case "user.id":
		if s := anyValueScalarString(val); s != "" && c.userIDPrio < 2 {
			c.userID = s
			c.userIDPrio = 2
		}
	case "langfuse.user.id":
		if s := anyValueScalarString(val); s != "" && c.userIDPrio < 1 {
			c.userID = s
			c.userIDPrio = 1
		}
	case "gen_ai.conversation.id":
		if s := anyValueScalarString(val); s != "" && c.sessionIDPrio < 3 {
			c.sessionID = s
			c.sessionIDPrio = 3
		}
	case "session.id":
		if s := anyValueScalarString(val); s != "" && c.sessionIDPrio < 2 {
			c.sessionID = s
			c.sessionIDPrio = 2
		}
	case "langfuse.session.id":
		if s := anyValueScalarString(val); s != "" && c.sessionIDPrio < 1 {
			c.sessionID = s
			c.sessionIDPrio = 1
		}
	case "gen_ai.system":
		if s := anyValueScalarString(val); s != "" && c.providerPrio < 3 {
			c.provider = s
			c.providerPrio = 3
		}
	case "llm.provider":
		if s := anyValueScalarString(val); s != "" && c.providerPrio < 2 {
			c.provider = s
			c.providerPrio = 2
		}
	case "llm.system":
		if s := anyValueScalarString(val); s != "" && c.providerPrio < 1 {
			c.provider = s
			c.providerPrio = 1
		}
	case "openinference.span.kind":
		if s := anyValueScalarString(val); s != "" {
			c.opKindRaw = s
		}
	case "llm.model_name":
		if s := anyValueScalarString(val); s != "" && c.modelPrio < 2 {
			c.model = s
			c.modelPrio = 2
		}
	case "embedding.model_name":
		if s := anyValueScalarString(val); s != "" && c.modelPrio < 1 {
			c.model = s
			c.modelPrio = 1
		}
	case "agent.name":
		if s := anyValueScalarString(val); s != "" && c.agentName == "" {
			c.agentName = s
		}
	case "tool.name":
		if s := anyValueScalarString(val); s != "" && c.toolName == "" {
			c.toolName = s
		}
	case "output.value":
		if s := anyValueScalarString(val); s != "" {
			c.outputVal = s
			c.hasOutputVal = true
		}
	case "llm.token_count.prompt":
		if v, ok := anyValueInt64(val); ok && c.inTokensPrio < 2 {
			c.inTokens = v
			c.inTokensPrio = 2
		}
	case "gen_ai.usage.prompt_tokens":
		if v, ok := anyValueInt64(val); ok && c.inTokensPrio < 1 {
			c.inTokens = v
			c.inTokensPrio = 1
		}
	case "llm.token_count.completion":
		if v, ok := anyValueInt64(val); ok && c.outTokensPrio < 2 {
			c.outTokens = v
			c.outTokensPrio = 2
		}
	case "gen_ai.usage.completion_tokens":
		if v, ok := anyValueInt64(val); ok && c.outTokensPrio < 1 {
			c.outTokens = v
			c.outTokensPrio = 1
		}
	case "gen_ai.usage.cache_read.input_tokens":
		if v, ok := anyValueInt64(val); ok && c.cacheReadPrio < 2 {
			c.cacheRead = v
			c.cacheReadPrio = 2
		}
	case "llm.token_count.prompt_details.cache_read":
		if v, ok := anyValueInt64(val); ok && c.cacheReadPrio < 1 {
			c.cacheRead = v
			c.cacheReadPrio = 1
		}
	case "llm.cost.total":
		if v, ok := anyValueFloat64(val); ok && c.costUSDPrio < 3 {
			c.costUSD = v
			c.costUSDPrio = 3
		}
	case "gen_ai.usage.cost":
		if v, ok := anyValueFloat64(val); ok && c.costUSDPrio < 2 {
			c.costUSD = v
			c.costUSDPrio = 2
		}
	case "cost_usd":
		if v, ok := anyValueFloat64(val); ok && c.costUSDPrio < 1 {
			c.costUSD = v
			c.costUSDPrio = 1
		}
	case "gen_ai.evaluation.name":
		if s := anyValueScalarString(val); s != "" && c.scoreName == "" {
			c.scoreName = s
		}
	case "gen_ai.evaluation.score.value":
		if v, ok := anyValueFloat64(val); ok && c.scoreValPrio < 1 {
			c.scoreVal = v
			c.scoreValPrio = 1
		}
	}
}

func (m *batchMapper) appendScopeSpans(
	t *batchTarget,
	batch *shred.Batch,
	spans []*tracepb.Span,
	source, host, serviceName, scopeName, scopeVersion string,
	now int64,
	maxSpanBytes int,
	stats *MapStats,
) {
	var (
		startRow         = t.row
		row              = t.row
		totalBytes       = t.totalBytes
		times            = t.times
		fTraceID         = lookupFieldCold(batch, "trace_id")
		fSpanID          = lookupFieldCold(batch, "span_id")
		fRecordType      = lookupFieldCold(batch, "record_type")
		fName            = lookupFieldCold(batch, "name")
		fSpanKind        = lookupFieldCold(batch, "span.kind")
		fStatusCode      = lookupFieldCold(batch, "status.code")
		fDurationNS      = lookupFieldCold(batch, "duration_ns")
		fSource          = lookupFieldCold(batch, "source")
		fSourceType      = lookupFieldCold(batch, "sourcetype")
		fParentSpanID    *shred.Field
		fTraceState      *shred.Field
		fStatusMessage   *shred.Field
		fEndTimeNS       *shred.Field
		fHost            *shred.Field
		fServiceName     *shred.Field
		fScopeName       *shred.Field
		fScopeVersion    *shred.Field
		fSpanEvents      *shred.Field
		fSpanLinks       *shred.Field
		fUserID          *shred.Field
		fSessionID       *shred.Field
		fGenAIProvider   *shred.Field
		fGenAIOperation  *shred.Field
		fGenAIModel      *shred.Field
		fGenAIAgent      *shred.Field
		fGenAIToolName   *shred.Field
		fGenAIToolResult *shred.Field
		fGenAIInTokens   *shred.Field
		fGenAIOutTokens  *shred.Field
		fGenAICacheRead  *shred.Field
		fGenAICostUSD    *shred.Field
		fScoreName       *shred.Field
		fScoreValue      *shred.Field
		emptyCount       int
		invalidCount     int
		oversizedCount   int
		idBuf            [64]byte
		opBuf            [32]byte
	)

	for _, span := range spans {
		if !isNonVacuousSpan(span) {
			emptyCount++
			continue
		}
		if !spanHasValidTime(span) {
			invalidCount++
			continue
		}
		if maxSpanBytes > 0 && spanExceedsBytes(span, maxSpanBytes) {
			oversizedCount++
			continue
		}

		batch.NextRow()
		rowBytes := 24 // base span envelope & timestamp accounting

		var err error
		var canon spanCanon
		m.nestedIdx = 0
		m.folder.Reset()

		// 1. Emit original span attributes verbatim while folding OpenInference
		// indexed keys and collecting canonical GenAI/OpenInference aliases.
		for ai, attr := range span.Attributes {
			if attr == nil {
				continue
			}
			// Fast path: positional field cache hits guarantee attr.Key is a
			// known non-indexed column (indexed keys are routed to m.folder
			// and never enter attrHints), skipping SplitIndexedPath and map lookup.
			if uint(ai) < uint(len(m.attrHints)) {
				if h := m.attrHints[ai]; h.key == attr.Key {
					var n int
					n, err = m.emitTopAttrWithField(batch, row, h.field, attr.Key, attr.Value)
					if err != nil {
						break
					}
					rowBytes += n
					canon.observe(attr.Key, attr.Value)
					continue
				}
			}
			if prefix, arrIdx, suffix, ok := shred.SplitIndexedPath(attr.Key); ok {
				if attr.Value != nil {
					if sv, ok := attr.Value.Value.(*commonpb.AnyValue_StringValue); ok {
						m.folder.AddStr(prefix, arrIdx, suffix, sv.StringValue)
						continue
					}
				}
				m.variantBuf, err = m.appendVariantAnyValue(m.variantBuf[:0], attr.Value, 0)
				if err != nil {
					break
				}
				m.folder.Add(prefix, arrIdx, suffix, m.variantBuf)
				continue
			}
			var n int
			n, err = m.emitTopAttr(batch, row, ai, attr.Key, attr.Value, false)
			if err != nil {
				break
			}
			rowBytes += n
			canon.observe(attr.Key, attr.Value)
		}

		if err == nil && m.folder.HasEntries() {
			rowBytes += m.flushFoldedTraceGroups(batch, row)
		}

		// 2. Encode Span.Events and Span.Links into binary Variant columns.
		if err == nil && len(span.Events) > 0 {
			m.variantBuf, err = m.appendVariantSpanEvents(m.variantBuf[:0], span.Events)
			if err == nil {
				if fSpanEvents == nil {
					fSpanEvents = lookupFieldCold(batch, "span.events")
				}
				if fSpanEvents != nil {
					if !batch.Holds(fSpanEvents, row) {
						batch.PutVariant(fSpanEvents, row, m.variantBuf)
						rowBytes += len("span.events") + len(m.variantBuf)
					}
				} else {
					batch.PutRestStr(row, "span.events", m.variantBuf)
					rowBytes += len("span.events") + len(m.variantBuf)
				}
			}
		}
		if err == nil && len(span.Links) > 0 {
			m.variantBuf, err = m.appendVariantSpanLinks(m.variantBuf[:0], span.Links, &idBuf)
			if err == nil {
				if fSpanLinks == nil {
					fSpanLinks = lookupFieldCold(batch, "span.links")
				}
				if fSpanLinks != nil {
					if !batch.Holds(fSpanLinks, row) {
						batch.PutVariant(fSpanLinks, row, m.variantBuf)
						rowBytes += len("span.links") + len(m.variantBuf)
					}
				} else {
					batch.PutRestStr(row, "span.links", m.variantBuf)
					rowBytes += len("span.links") + len(m.variantBuf)
				}
			}
		}

		if err != nil {
			m.folder.Reset()
			batch.RollbackRow(row)
			invalidCount++
			continue
		}

		// 3. Emit canonical span envelope columns (without clobbering explicit attributes).
		if tid := span.GetTraceId(); len(tid) == 16 {
			if fTraceID != nil && !batch.Holds(fTraceID, row) {
				hexBytes := m.encodeIDHex(tid, &idBuf)
				batch.PutString(fTraceID, row, hexBytes)
				rowBytes += len("trace_id") + len(hexBytes)
			}
		}
		if sid := span.GetSpanId(); len(sid) == 8 {
			if fSpanID != nil && !batch.Holds(fSpanID, row) {
				hexBytes := m.encodeIDHex(sid, &idBuf)
				batch.PutString(fSpanID, row, hexBytes)
				rowBytes += len("span_id") + len(hexBytes)
			}
		}
		if pid := span.GetParentSpanId(); len(pid) == 8 {
			if fParentSpanID == nil {
				fParentSpanID = lookupFieldCold(batch, "parent_span_id")
			}
			if fParentSpanID != nil && !batch.Holds(fParentSpanID, row) {
				hexBytes := m.encodeIDHex(pid, &idBuf)
				batch.PutString(fParentSpanID, row, hexBytes)
				rowBytes += len("parent_span_id") + len(hexBytes)
			}
		}
		if tsStr := span.GetTraceState(); tsStr != "" {
			if fTraceState == nil {
				fTraceState = lookupFieldCold(batch, "trace_state")
			}
			if fTraceState != nil && !batch.Holds(fTraceState, row) {
				batch.PutStr(fTraceState, row, tsStr)
				rowBytes += len("trace_state") + len(tsStr)
			}
		}
		if fRecordType != nil && !batch.Holds(fRecordType, row) {
			batch.PutStr(fRecordType, row, "span")
			rowBytes += len("record_type") + len("span")
		}
		if name := span.GetName(); name != "" {
			if fName != nil && !batch.Holds(fName, row) {
				batch.PutStr(fName, row, name)
				rowBytes += len("name") + len(name)
			}
		}
		if fSpanKind != nil && !batch.Holds(fSpanKind, row) {
			sk := spanKindString(span.GetKind())
			batch.PutStr(fSpanKind, row, sk)
			rowBytes += len("span.kind") + len(sk)
		}
		st := span.GetStatus()
		if fStatusCode != nil && !batch.Holds(fStatusCode, row) {
			sc := statusCodeString(st.GetCode())
			batch.PutStr(fStatusCode, row, sc)
			rowBytes += len("status.code") + len(sc)
		}
		if msg := st.GetMessage(); msg != "" {
			if fStatusMessage == nil {
				fStatusMessage = lookupFieldCold(batch, "status.message")
			}
			if fStatusMessage != nil && !batch.Holds(fStatusMessage, row) {
				batch.PutStr(fStatusMessage, row, msg)
				rowBytes += len("status.message") + len(msg)
			}
		}

		startNS := span.GetStartTimeUnixNano()
		endNS := span.GetEndTimeUnixNano()
		var durNS int64
		if startNS != 0 && endNS >= startNS {
			durNS = int64(endNS - startNS)
		}
		if fDurationNS != nil && !batch.Holds(fDurationNS, row) {
			batch.PutInt(fDurationNS, row, durNS)
			rowBytes += len("duration_ns") + 8
		}
		if endNS != 0 {
			if fEndTimeNS == nil {
				fEndTimeNS = lookupFieldCold(batch, "end_time_ns")
			}
			if fEndTimeNS != nil && !batch.Holds(fEndTimeNS, row) {
				batch.PutInt(fEndTimeNS, row, int64(endNS))
				rowBytes += len("end_time_ns") + 8
			}
		}

		// 4. Project canonical GenAI / OpenInference analytical columns if absent.
		if canon.userIDPrio > 0 {
			if fUserID == nil {
				fUserID = lookupFieldCold(batch, "user_id")
			}
			if fUserID != nil && !batch.Holds(fUserID, row) {
				batch.PutStr(fUserID, row, canon.userID)
				rowBytes += len("user_id") + len(canon.userID)
			}
		}
		if canon.sessionIDPrio > 0 {
			if fSessionID == nil {
				fSessionID = lookupFieldCold(batch, "session_id")
			}
			if fSessionID != nil && !batch.Holds(fSessionID, row) {
				batch.PutStr(fSessionID, row, canon.sessionID)
				rowBytes += len("session_id") + len(canon.sessionID)
			}
		}
		if canon.providerPrio > 0 {
			if fGenAIProvider == nil {
				fGenAIProvider = lookupFieldCold(batch, "gen_ai.provider.name")
			}
			if fGenAIProvider != nil && !batch.Holds(fGenAIProvider, row) {
				batch.PutStr(fGenAIProvider, row, canon.provider)
				rowBytes += len("gen_ai.provider.name") + len(canon.provider)
			}
		}
		if canon.opKindRaw != "" {
			if fGenAIOperation == nil {
				fGenAIOperation = lookupFieldCold(batch, "gen_ai.operation.name")
			}
			if fGenAIOperation != nil && !batch.Holds(fGenAIOperation, row) {
				rowBytes += putNormalizedOpenInferenceOp(batch, fGenAIOperation, row, canon.opKindRaw, &opBuf)
			}
			if canon.hasOutputVal && strings.EqualFold(canon.opKindRaw, "TOOL") {
				if fGenAIToolResult == nil {
					fGenAIToolResult = lookupFieldCold(batch, "gen_ai.tool.result")
				}
				if fGenAIToolResult != nil && !batch.Holds(fGenAIToolResult, row) {
					batch.PutStr(fGenAIToolResult, row, canon.outputVal)
					rowBytes += len("gen_ai.tool.result") + len(canon.outputVal)
				}
			}
		}
		if canon.modelPrio > 0 {
			if fGenAIModel == nil {
				fGenAIModel = lookupFieldCold(batch, "gen_ai.request.model")
			}
			if fGenAIModel != nil && !batch.Holds(fGenAIModel, row) {
				batch.PutStr(fGenAIModel, row, canon.model)
				rowBytes += len("gen_ai.request.model") + len(canon.model)
			}
		}
		if canon.agentName != "" {
			if fGenAIAgent == nil {
				fGenAIAgent = lookupFieldCold(batch, "gen_ai.agent.name")
			}
			if fGenAIAgent != nil && !batch.Holds(fGenAIAgent, row) {
				batch.PutStr(fGenAIAgent, row, canon.agentName)
				rowBytes += len("gen_ai.agent.name") + len(canon.agentName)
			}
		}
		if canon.toolName != "" {
			if fGenAIToolName == nil {
				fGenAIToolName = lookupFieldCold(batch, "gen_ai.tool.name")
			}
			if fGenAIToolName != nil && !batch.Holds(fGenAIToolName, row) {
				batch.PutStr(fGenAIToolName, row, canon.toolName)
				rowBytes += len("gen_ai.tool.name") + len(canon.toolName)
			}
		}
		if canon.inTokensPrio > 0 {
			if fGenAIInTokens == nil {
				fGenAIInTokens = lookupFieldCold(batch, "gen_ai.usage.input_tokens")
			}
			if fGenAIInTokens != nil && !batch.Holds(fGenAIInTokens, row) {
				batch.PutInt(fGenAIInTokens, row, canon.inTokens)
				rowBytes += len("gen_ai.usage.input_tokens") + 8
			}
		}
		if canon.outTokensPrio > 0 {
			if fGenAIOutTokens == nil {
				fGenAIOutTokens = lookupFieldCold(batch, "gen_ai.usage.output_tokens")
			}
			if fGenAIOutTokens != nil && !batch.Holds(fGenAIOutTokens, row) {
				batch.PutInt(fGenAIOutTokens, row, canon.outTokens)
				rowBytes += len("gen_ai.usage.output_tokens") + 8
			}
		}
		if canon.cacheReadPrio > 0 {
			if fGenAICacheRead == nil {
				fGenAICacheRead = lookupFieldCold(batch, "gen_ai.usage.cache_read_tokens")
			}
			if fGenAICacheRead != nil && !batch.Holds(fGenAICacheRead, row) {
				batch.PutInt(fGenAICacheRead, row, canon.cacheRead)
				rowBytes += len("gen_ai.usage.cache_read_tokens") + 8
			}
		}
		if canon.costUSDPrio > 0 {
			if fGenAICostUSD == nil {
				fGenAICostUSD = lookupFieldCold(batch, "gen_ai.cost_usd")
			}
			if fGenAICostUSD != nil && !batch.Holds(fGenAICostUSD, row) {
				batch.PutFloat(fGenAICostUSD, row, canon.costUSD)
				rowBytes += len("gen_ai.cost_usd") + 8
			}
		}
		if canon.scoreName != "" {
			if fScoreName == nil {
				fScoreName = lookupFieldCold(batch, "score.name")
			}
			if fScoreName != nil && !batch.Holds(fScoreName, row) {
				batch.PutStr(fScoreName, row, canon.scoreName)
				rowBytes += len("score.name") + len(canon.scoreName)
			}
		}
		if canon.scoreValPrio > 0 {
			if fScoreValue == nil {
				fScoreValue = lookupFieldCold(batch, "score.value")
			}
			if fScoreValue != nil && !batch.Holds(fScoreValue, row) {
				batch.PutFloat(fScoreValue, row, canon.scoreVal)
				rowBytes += len("score.value") + 8
			}
		}

		// 5. Emit scope, service.name, source, host, and resource attributes.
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
		if serviceName != "" {
			if fServiceName == nil {
				fServiceName = lookupFieldCold(batch, "service.name")
			}
			if fServiceName != nil && !batch.Holds(fServiceName, row) {
				batch.PutStr(fServiceName, row, serviceName)
				rowBytes += len("service.name") + len(serviceName)
			}
		}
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
		if startNS != 0 {
			ts = int64(startNS)
		} else if endNS != 0 {
			ts = int64(endNS)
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
	if oversizedCount > 0 {
		stats.OversizedRecords += oversizedCount
		stats.Rejected += oversizedCount
	}
}

// emitTopAttrWithField emits attr into a pre-resolved non-nil *shred.Field on
// the span attribute hot path without repeating field hint or map lookups.
func (m *batchMapper) emitTopAttrWithField(b *shred.Batch, row int, f *shred.Field, key string, val *commonpb.AnyValue) (int, error) {
	if val == nil || val.Value == nil {
		b.PutNull(f, row)
		return len(key) + 1, nil
	}
	switch x := val.Value.(type) {
	case *commonpb.AnyValue_StringValue:
		b.PutStr(f, row, x.StringValue)
		return len(key) + len(x.StringValue), nil
	case *commonpb.AnyValue_IntValue:
		b.PutInt(f, row, x.IntValue)
		return len(key) + 8, nil
	case *commonpb.AnyValue_DoubleValue:
		b.PutFloat(f, row, x.DoubleValue)
		return len(key) + 8, nil
	case *commonpb.AnyValue_BoolValue:
		b.PutBool(f, row, x.BoolValue)
		return len(key) + 1, nil
	case *commonpb.AnyValue_BytesValue:
		hexBytes := m.encodeHex(x.BytesValue)
		b.PutString(f, row, hexBytes)
		return len(key) + len(hexBytes), nil
	case *commonpb.AnyValue_ArrayValue:
		var err error
		m.variantBuf, err = m.appendVariantAnyValue(m.variantBuf[:0], val, 0)
		if err != nil {
			return 0, err
		}
		b.PutVariant(f, row, m.variantBuf)
		return len(key) + len(m.variantBuf), nil
	case *commonpb.AnyValue_KvlistValue:
		if x.KvlistValue == nil || len(x.KvlistValue.Values) == 0 {
			b.PutVariant(f, row, emptyVariantObj)
			return len(key) + len(emptyVariantObj), nil
		}
		m.pathBuf = append(m.pathBuf[:0], key...)
		return m.emitNestedKvlist(b, row, x.KvlistValue, 1, false, false)
	default:
		return 0, nil
	}
}

// flushFoldedTraceGroups flushes folded OpenInference numbered-array attributes
// to batch and projects canonical gen_ai.* array columns directly from the
// already-encoded binary variant bytes with zero re-encoding.
func (m *batchMapper) flushFoldedTraceGroups(batch *shred.Batch, row int) int {
	return m.folder.FlushToBatchWithCallback(batch, row, func(prefix, variantVal []byte) int {
		var target string
		var fld *shred.Field
		switch string(prefix) {
		case "llm.input_messages":
			target = "gen_ai.input.messages"
			if m.fTraceInputMsgs == nil {
				m.fTraceInputMsgs = lookupFieldCold(batch, target)
			}
			fld = m.fTraceInputMsgs
		case "llm.output_messages":
			target = "gen_ai.output.messages"
			if m.fTraceOutputMsgs == nil {
				m.fTraceOutputMsgs = lookupFieldCold(batch, target)
			}
			fld = m.fTraceOutputMsgs
		case "llm.tools":
			target = "gen_ai.tool.definitions"
			if m.fTraceToolDefs == nil {
				m.fTraceToolDefs = lookupFieldCold(batch, target)
			}
			fld = m.fTraceToolDefs
		default:
			return 0
		}
		if fld != nil {
			if batch.Holds(fld, row) {
				return 0
			}
			batch.PutVariant(fld, row, variantVal)
		} else {
			batch.PutRestStr(row, target, variantVal)
		}
		return len(target) + len(variantVal)
	})
}

// projectEvalLogAttributes projects OTel GenAI evaluation log event attributes
// (gen_ai.evaluation.name, gen_ai.evaluation.score.value) into canonical
// score.name / score.value columns when absent.
func (m *batchMapper) projectEvalLogAttributes(
	batch *shred.Batch,
	row int,
	attrs []*commonpb.KeyValue,
	fScoreName, fScoreValue **shred.Field,
) int {
	var scoreName string
	var scoreVal float64
	var hasScoreVal bool
	for _, attr := range attrs {
		if attr == nil || attr.Value == nil {
			continue
		}
		switch attr.Key {
		case "gen_ai.evaluation.name":
			if s := anyValueScalarString(attr.Value); s != "" {
				scoreName = s
			}
		case "gen_ai.evaluation.score.value":
			if v, ok := anyValueFloat64(attr.Value); ok {
				scoreVal = v
				hasScoreVal = true
			}
		}
	}
	total := 0
	if scoreName != "" {
		if *fScoreName == nil {
			*fScoreName = lookupFieldCold(batch, "score.name")
		}
		if *fScoreName != nil && !batch.Holds(*fScoreName, row) {
			batch.PutStr(*fScoreName, row, scoreName)
			total += len("score.name") + len(scoreName)
		}
	}
	if hasScoreVal {
		if *fScoreValue == nil {
			*fScoreValue = lookupFieldCold(batch, "score.value")
		}
		if *fScoreValue != nil && !batch.Holds(*fScoreValue, row) {
			batch.PutFloat(*fScoreValue, row, scoreVal)
			total += len("score.value") + 8
		}
	}
	return total
}

func spanHasValidTime(sp *tracepb.Span) bool {
	if sp == nil {
		return false
	}
	if sp.GetStartTimeUnixNano() > math.MaxInt64 || sp.GetEndTimeUnixNano() > math.MaxInt64 {
		return false
	}
	for _, ev := range sp.GetEvents() {
		if ev != nil && ev.GetTimeUnixNano() > math.MaxInt64 {
			return false
		}
	}
	return true
}

func (m *batchMapper) appendVariantSpanEvents(dst []byte, events []*tracepb.Span_Event) ([]byte, error) {
	dst, arrMark := variant.BeginArray(dst)
	for _, ev := range events {
		if ev == nil {
			dst = variant.AppendNull(dst)
			continue
		}
		var objMark int
		dst, objMark = variant.BeginObject(dst)
		if ev.TimeUnixNano != 0 {
			dst = variant.AppendKeyStr(dst, "time_unix_nano")
			dst = variant.AppendInt(dst, int64(ev.TimeUnixNano))
		}
		if ev.Name != "" {
			dst = variant.AppendKeyStr(dst, "name")
			dst = variant.AppendStr(dst, ev.Name)
		}
		if len(ev.Attributes) > 0 {
			dst = variant.AppendKeyStr(dst, "attributes")
			var attrMark int
			dst, attrMark = variant.BeginObject(dst)
			var err error
			for _, kv := range ev.Attributes {
				if kv == nil {
					continue
				}
				dst = variant.AppendKeyStr(dst, kv.Key)
				dst, err = m.appendVariantAnyValue(dst, kv.Value, 1)
				if err != nil {
					return dst, err
				}
			}
			dst = variant.End(dst, attrMark)
		}
		if ev.DroppedAttributesCount != 0 {
			dst = variant.AppendKeyStr(dst, "dropped_attributes_count")
			dst = variant.AppendInt(dst, int64(ev.DroppedAttributesCount))
		}
		dst = variant.End(dst, objMark)
	}
	return variant.End(dst, arrMark), nil
}

func (m *batchMapper) appendVariantSpanLinks(dst []byte, links []*tracepb.Span_Link, idBuf *[64]byte) ([]byte, error) {
	dst, arrMark := variant.BeginArray(dst)
	for _, lk := range links {
		if lk == nil {
			dst = variant.AppendNull(dst)
			continue
		}
		var objMark int
		dst, objMark = variant.BeginObject(dst)
		if len(lk.TraceId) == 16 {
			dst = variant.AppendKeyStr(dst, "trace_id")
			dst = variant.AppendString(dst, m.encodeIDHex(lk.TraceId, idBuf))
		}
		if len(lk.SpanId) == 8 {
			dst = variant.AppendKeyStr(dst, "span_id")
			dst = variant.AppendString(dst, m.encodeIDHex(lk.SpanId, idBuf))
		}
		if lk.TraceState != "" {
			dst = variant.AppendKeyStr(dst, "trace_state")
			dst = variant.AppendStr(dst, lk.TraceState)
		}
		if len(lk.Attributes) > 0 {
			dst = variant.AppendKeyStr(dst, "attributes")
			var attrMark int
			dst, attrMark = variant.BeginObject(dst)
			var err error
			for _, kv := range lk.Attributes {
				if kv == nil {
					continue
				}
				dst = variant.AppendKeyStr(dst, kv.Key)
				dst, err = m.appendVariantAnyValue(dst, kv.Value, 1)
				if err != nil {
					return dst, err
				}
			}
			dst = variant.End(dst, attrMark)
		}
		if lk.DroppedAttributesCount != 0 {
			dst = variant.AppendKeyStr(dst, "dropped_attributes_count")
			dst = variant.AppendInt(dst, int64(lk.DroppedAttributesCount))
		}
		dst = variant.End(dst, objMark)
	}
	return variant.End(dst, arrMark), nil
}

func isNonVacuousSpan(sp *tracepb.Span) bool {
	if sp == nil {
		return false
	}
	return len(sp.TraceId) == 16 ||
		len(sp.SpanId) == 8 ||
		sp.Name != "" ||
		len(sp.Attributes) > 0 ||
		len(sp.Events) > 0 ||
		len(sp.Links) > 0
}

// spanExceedsBytes reports whether span's estimated payload byte size exceeds
// limit, stopping early as soon as limit is crossed so oversized spans are
// rejected before allocating or copying into a shredded batch.
func spanExceedsBytes(sp *tracepb.Span, limit int) bool {
	if sp == nil || limit <= 0 {
		return false
	}
	total := 64 + len(sp.TraceId) + len(sp.SpanId) + len(sp.ParentSpanId) +
		len(sp.TraceState) + len(sp.Name) + len(sp.GetStatus().GetMessage())
	if total > limit {
		return true
	}
	for _, attr := range sp.Attributes {
		if attr == nil {
			continue
		}
		total += len(attr.Key)
		if v := attr.Value; v != nil && v.Value != nil {
			switch x := v.Value.(type) {
			case *commonpb.AnyValue_StringValue:
				total += len(x.StringValue)
			case *commonpb.AnyValue_IntValue, *commonpb.AnyValue_DoubleValue:
				total += 8
			case *commonpb.AnyValue_BoolValue:
				total++
			case *commonpb.AnyValue_BytesValue:
				total += len(x.BytesValue)
			default:
				total += anyValueSizeCapped(v, limit-total, 0)
			}
		} else {
			total++
		}
		if total > limit {
			return true
		}
	}
	for _, ev := range sp.Events {
		if ev == nil {
			continue
		}
		total += 16 + len(ev.Name)
		if total > limit {
			return true
		}
		for _, attr := range ev.Attributes {
			if attr == nil {
				continue
			}
			total += len(attr.Key) + anyValueSizeCapped(attr.Value, limit-total, 0)
			if total > limit {
				return true
			}
		}
	}
	for _, lk := range sp.Links {
		if lk == nil {
			continue
		}
		total += 16 + len(lk.TraceId) + len(lk.SpanId) + len(lk.TraceState)
		if total > limit {
			return true
		}
		for _, attr := range lk.Attributes {
			if attr == nil {
				continue
			}
			total += len(attr.Key) + anyValueSizeCapped(attr.Value, limit-total, 0)
			if total > limit {
				return true
			}
		}
	}
	return false
}

func anyValueSizeCapped(v *commonpb.AnyValue, rem, depth int) int {
	if v == nil || v.Value == nil || depth > maxVariantDepth {
		return 1
	}
	switch x := v.Value.(type) {
	case *commonpb.AnyValue_StringValue:
		return len(x.StringValue)
	case *commonpb.AnyValue_BytesValue:
		return len(x.BytesValue)
	case *commonpb.AnyValue_IntValue, *commonpb.AnyValue_DoubleValue:
		return 8
	case *commonpb.AnyValue_BoolValue:
		return 1
	case *commonpb.AnyValue_ArrayValue:
		if x.ArrayValue == nil {
			return 1
		}
		total := 4
		for _, elem := range x.ArrayValue.Values {
			total += anyValueSizeCapped(elem, rem-total, depth+1)
			if total > rem {
				return total
			}
		}
		return total
	case *commonpb.AnyValue_KvlistValue:
		if x.KvlistValue == nil {
			return 1
		}
		total := 4
		for _, kv := range x.KvlistValue.Values {
			if kv == nil {
				continue
			}
			total += len(kv.Key) + anyValueSizeCapped(kv.Value, rem-total, depth+1)
			if total > rem {
				return total
			}
		}
		return total
	default:
		return 1
	}
}

func spanKindString(k tracepb.Span_SpanKind) string {
	switch k {
	case tracepb.Span_SPAN_KIND_INTERNAL:
		return "SPAN_KIND_INTERNAL"
	case tracepb.Span_SPAN_KIND_SERVER:
		return "SPAN_KIND_SERVER"
	case tracepb.Span_SPAN_KIND_CLIENT:
		return "SPAN_KIND_CLIENT"
	case tracepb.Span_SPAN_KIND_PRODUCER:
		return "SPAN_KIND_PRODUCER"
	case tracepb.Span_SPAN_KIND_CONSUMER:
		return "SPAN_KIND_CONSUMER"
	default:
		return "SPAN_KIND_UNSPECIFIED"
	}
}

func statusCodeString(c tracepb.Status_StatusCode) string {
	switch c {
	case tracepb.Status_STATUS_CODE_OK:
		return "STATUS_CODE_OK"
	case tracepb.Status_STATUS_CODE_ERROR:
		return "STATUS_CODE_ERROR"
	default:
		return "STATUS_CODE_UNSET"
	}
}

func putNormalizedOpenInferenceOp(b *shred.Batch, f *shred.Field, row int, raw string, stackBuf *[32]byte) int {
	switch raw {
	case "LLM", "llm":
		b.PutStr(f, row, "chat")
		return len("gen_ai.operation.name") + len("chat")
	case "TOOL", "tool":
		b.PutStr(f, row, "execute_tool")
		return len("gen_ai.operation.name") + len("execute_tool")
	case "AGENT", "agent":
		b.PutStr(f, row, "invoke_agent")
		return len("gen_ai.operation.name") + len("invoke_agent")
	case "RETRIEVER", "retriever":
		b.PutStr(f, row, "retrieve")
		return len("gen_ai.operation.name") + len("retrieve")
	case "EMBEDDING", "embedding":
		b.PutStr(f, row, "embeddings")
		return len("gen_ai.operation.name") + len("embeddings")
	}
	if len(raw) <= len(stackBuf) {
		ascii := true
		for i := 0; i < len(raw); i++ {
			c := raw[i]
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
			b.PutString(f, row, stackBuf[:len(raw)])
			return len("gen_ai.operation.name") + len(raw)
		}
	}
	lower := strings.ToLower(raw)
	b.PutStr(f, row, lower)
	return len("gen_ai.operation.name") + len(lower)
}

func anyValueInt64(v *commonpb.AnyValue) (int64, bool) {
	if v == nil || v.Value == nil {
		return 0, false
	}
	switch x := v.Value.(type) {
	case *commonpb.AnyValue_IntValue:
		return x.IntValue, true
	case *commonpb.AnyValue_DoubleValue:
		if math.IsNaN(x.DoubleValue) || math.IsInf(x.DoubleValue, 0) {
			return 0, false
		}
		if math.Trunc(x.DoubleValue) == x.DoubleValue && x.DoubleValue >= math.MinInt64 && x.DoubleValue <= math.MaxInt64 {
			return int64(x.DoubleValue), true
		}
		return 0, false
	default:
		return 0, false
	}
}

func anyValueFloat64(v *commonpb.AnyValue) (float64, bool) {
	if v == nil || v.Value == nil {
		return 0, false
	}
	switch x := v.Value.(type) {
	case *commonpb.AnyValue_DoubleValue:
		if math.IsNaN(x.DoubleValue) || math.IsInf(x.DoubleValue, 0) {
			return 0, false
		}
		return x.DoubleValue, true
	case *commonpb.AnyValue_IntValue:
		return float64(x.IntValue), true
	default:
		return 0, false
	}
}
