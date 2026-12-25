package rest

import (
	"context"
	"log/slog"
	"net/http"
	"slices"
	"sort"
	"strings"
	"time"

	dto "github.com/prometheus/client_model/go"

	"github.com/lynxbase/lynxdb/pkg/auth"
	"github.com/lynxbase/lynxdb/pkg/colstore"
	"github.com/lynxbase/lynxdb/pkg/config"
	"github.com/lynxbase/lynxdb/pkg/database"
	"github.com/lynxbase/lynxdb/pkg/event"
	"github.com/lynxbase/lynxdb/pkg/lake/indexer"
	"github.com/lynxbase/lynxdb/pkg/load"
	"github.com/lynxbase/lynxdb/pkg/sysdb"
)

// serverErrorSlogHandler mirrors server-level Error structured logs (HTTP and
// OTLP recovered panics, receiver errors, reload failures) into the active
// database's system.error_log while delegating all records to inner unchanged.
type serverErrorSlogHandler struct {
	inner     slog.Handler
	srv       *Server
	component string
}

func (h *serverErrorSlogHandler) Enabled(ctx context.Context, level slog.Level) bool {
	return h.inner.Enabled(ctx, level)
}

func (h *serverErrorSlogHandler) Handle(ctx context.Context, r slog.Record) error {
	if r.Level >= slog.LevelError && h.srv != nil {
		if db := h.srv.activeDB.Load(); db != nil {
			lvl := "error"
			comp := h.component
			if comp == "" {
				comp = "http"
			}
			var code, panicVal, stackStr, errAttr string
			r.Attrs(func(a slog.Attr) bool {
				switch a.Key {
				case "panic":
					lvl = "panic"
					panicVal = a.Value.String()
				case "stack":
					stackStr = a.Value.String()
				case "error_code", "code":
					code = a.Value.String()
				case "component":
					comp = a.Value.String()
				case "error":
					errAttr = a.Value.String()
				}

				return true
			})
			if lvl == "panic" && code == "" {
				code = string(ErrCodeInternalError)
			}
			msg := r.Message
			if panicVal != "" {
				msg = msg + ": " + panicVal
			} else if errAttr != "" && !strings.Contains(msg, errAttr) {
				msg = msg + ": " + errAttr
			}
			db.RecordSystemError(lvl, comp, code, msg, []byte(stackStr))
		}
	}

	return h.inner.Handle(ctx, r)
}

func (h *serverErrorSlogHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	comp := h.component
	for _, a := range attrs {
		if a.Key == "component" {
			comp = a.Value.String()
		}
	}

	return &serverErrorSlogHandler{
		inner:     h.inner.WithAttrs(attrs),
		srv:       h.srv,
		component: comp,
	}
}

func (h *serverErrorSlogHandler) WithGroup(name string) slog.Handler {
	return &serverErrorSlogHandler{
		inner:     h.inner.WithGroup(name),
		srv:       h.srv,
		component: h.component,
	}
}

// handleFlushSystemLogs synchronously flushes all persisted system.* log sinks.
// POST /api/v1/system/flush-logs (requires admin scope).
func (s *Server) handleFlushSystemLogs(w http.ResponseWriter, r *http.Request) {
	if !s.requireScope(w, r, auth.ScopeAdmin) {
		return
	}
	db := s.activeDB.Load()
	if db == nil {
		respondError(w, ErrCodeStartingUp, http.StatusServiceUnavailable, "database is still opening")
		return
	}
	if err := db.FlushSystemLogs(r.Context()); err != nil {
		if respondIngestError(w, err) {
			return
		}
		respondInternalError(w, "failed to flush system logs")
		return
	}
	s.emitAudit(r.Context(), r, auth.AuditEvent{
		Action:     "system.flush_logs",
		Resource:   r.URL.Path,
		StatusCode: http.StatusOK,
	})
	respondData(w, http.StatusOK, map[string]any{
		"status":  "flushed",
		"flushed": true,
	})
}

func (s *Server) attachSystemHooks(db *database.DB) {
	if s == nil || db == nil {
		return
	}
	src := db.SystemDataSources()
	if src == nil {
		return
	}
	src.AttachServerHooks(sysdb.ServerHooks{
		Settings: func() []config.Entry {
			s.cfgMu.RLock()
			var snap config.Config
			if s.runtimeCfg != nil {
				snap = *s.runtimeCfg
			} else {
				snap = *config.DefaultConfig()
			}
			cfgPath := s.configPath
			cli := slices.Clone(s.cliOverrides)
			s.cfgMu.RUnlock()

			return config.EntriesForRuntime(&snap, cfgPath, cli)
		},
		ExtraProcesses: func() []sysdb.ProcessInfo {
			return s.extraSystemProcesses()
		},
		ExtraMetrics: func() []sysdb.MetricSample {
			return s.collectSystemMetrics(db)
		},
		LakeIndexers: func() []indexer.WorkerSnapshot {
			if s.lakeIndexerMgr == nil {
				return nil
			}

			return s.lakeIndexerMgr.List()
		},
	})
}

func (s *Server) extraSystemProcesses() []sysdb.ProcessInfo {
	now := time.Now()
	var out []sysdb.ProcessInfo

	if s.loadManager != nil {
		for _, snap := range s.loadManager.List("") {
			switch snap.Status {
			case load.StatusRunning, load.StatusCanceling:
			default:
				continue
			}
			out = append(out, sysdb.ProcessInfo{
				QueryID:   snap.ID,
				Kind:      "load",
				Dialect:   "internal",
				State:     string(snap.Status),
				KeyID:     snap.KeyID,
				StartedAt: snap.StartedAt,
				ElapsedMs: max(int64(0), now.Sub(snap.StartedAt).Milliseconds()),
				RowsRead:  snap.RowsLoaded,
				BytesRead: snap.BytesRead,
				Query:     "load " + snap.Index,
			})
		}
	}

	s.lakeJobsMu.RLock()
	for _, j := range s.lakeJobs {
		j.mu.Lock()
		st := j.state
		j.mu.Unlock()
		switch st {
		case database.JobQueued, database.JobRunning, database.JobCanceling:
		default:
			continue
		}
		out = append(out, sysdb.ProcessInfo{
			QueryID:   j.id,
			Kind:      "lake_index",
			Dialect:   "internal",
			State:     string(st),
			KeyID:     j.keyID,
			StartedAt: j.started,
			ElapsedMs: max(int64(0), now.Sub(j.started).Milliseconds()),
			Query:     j.query,
		})
	}
	s.lakeJobsMu.RUnlock()

	return out
}

func (s *Server) collectSystemMetrics(db *database.DB) []sysdb.MetricSample {
	if s.promMetrics == nil || s.promMetrics.registry == nil {
		return nil
	}
	families, err := s.promMetrics.registry.Gather()
	if err != nil {
		return nil
	}
	out := make([]sysdb.MetricSample, 0, len(families)+4)
	hasQueriesActive := false
	hasQueriesQueued := false

	for _, mf := range families {
		name := mf.GetName()
		if name == "lynxdb_queries_active" {
			hasQueriesActive = true
		} else if name == "lynxdb_queries_queued" {
			hasQueriesQueued = true
		}
		help := mf.GetHelp()
		unit := inferMetricUnit(name)

		switch mf.GetType() {
		case dto.MetricType_COUNTER:
			for _, m := range mf.GetMetric() {
				out = append(out, sysdb.MetricSample{
					Metric:      formatMetricNameWithLabels(name, m.GetLabel()),
					Value:       m.GetCounter().GetValue(),
					Type:        "counter",
					Unit:        unit,
					Description: help,
				})
			}
		case dto.MetricType_GAUGE:
			for _, m := range mf.GetMetric() {
				out = append(out, sysdb.MetricSample{
					Metric:      formatMetricNameWithLabels(name, m.GetLabel()),
					Value:       m.GetGauge().GetValue(),
					Type:        "gauge",
					Unit:        unit,
					Description: help,
				})
			}
		case dto.MetricType_UNTYPED:
			for _, m := range mf.GetMetric() {
				out = append(out, sysdb.MetricSample{
					Metric:      formatMetricNameWithLabels(name, m.GetLabel()),
					Value:       m.GetUntyped().GetValue(),
					Type:        "gauge",
					Unit:        unit,
					Description: help,
				})
			}
		case dto.MetricType_HISTOGRAM:
			for _, m := range mf.GetMetric() {
				h := m.GetHistogram()
				lbls := m.GetLabel()
				out = append(out,
					sysdb.MetricSample{
						Metric:      formatMetricNameWithLabels(name+"_count", lbls),
						Value:       float64(h.GetSampleCount()),
						Type:        "counter",
						Unit:        "count",
						Description: help,
					},
					sysdb.MetricSample{
						Metric:      formatMetricNameWithLabels(name+"_sum", lbls),
						Value:       h.GetSampleSum(),
						Type:        "counter",
						Unit:        unit,
						Description: help,
					},
				)
			}
		}
	}

	if db != nil {
		if !hasQueriesActive {
			out = append(out, sysdb.MetricSample{
				Metric:      "lynxdb_queries_active",
				Value:       float64(db.ActiveQueries()),
				Type:        "gauge",
				Unit:        "queries",
				Description: "Currently executing queries",
			})
		}
		if !hasQueriesQueued {
			out = append(out, sysdb.MetricSample{
				Metric:      "lynxdb_queries_queued",
				Value:       float64(db.QueuedQueries()),
				Type:        "gauge",
				Unit:        "queries",
				Description: "Queries waiting in admission queue",
			})
		}
	}

	sort.Slice(out, func(i, j int) bool {
		return out[i].Metric < out[j].Metric
	})

	return out
}

func formatMetricNameWithLabels(name string, labels []*dto.LabelPair) string {
	if len(labels) == 0 {
		return name
	}
	var b strings.Builder
	b.Grow(len(name) + len(labels)*20)
	b.WriteString(name)
	b.WriteByte('{')
	for i, lp := range labels {
		if i > 0 {
			b.WriteByte(',')
		}
		b.WriteString(lp.GetName())
		b.WriteString(`="`)
		b.WriteString(lp.GetValue())
		b.WriteByte('"')
	}
	b.WriteByte('}')

	return b.String()
}

func inferMetricUnit(name string) string {
	switch {
	case strings.HasSuffix(name, "_bytes") || strings.HasSuffix(name, "_bytes_total"):
		return "bytes"
	case strings.HasSuffix(name, "_seconds") || strings.HasSuffix(name, "_seconds_total"):
		return "seconds"
	case strings.HasSuffix(name, "_ratio"):
		return "ratio"
	case strings.HasSuffix(name, "_rows_total") || strings.HasSuffix(name, "_events_total") || strings.HasSuffix(name, "_records_total"):
		return "rows"
	default:
		return "count"
	}
}

func principalKeyID(ctx context.Context) string {
	if p := auth.PrincipalFromContext(ctx); p != nil {
		return p.ID
	}

	return ""
}

func (s *Server) recordIngestOutcome(
	ctx context.Context,
	protocol, table string,
	rows, bytes, rejected int64,
	elapsed time.Duration,
	err error,
) {
	if s == nil || auth.IsSystemIndex(table) {
		return
	}
	db := s.activeDB.Load()
	if db == nil {
		return
	}
	var errMsg string
	if err != nil {
		errMsg = err.Error()
	}
	db.RecordIngestLog(sysdb.IngestLogRow{
		Time:         time.Now().UTC(),
		Protocol:     protocol,
		Table:        table,
		KeyID:        principalKeyID(ctx),
		Rows:         rows,
		Bytes:        bytes,
		RejectedRows: rejected,
		DurationMs:   max(int64(0), elapsed.Milliseconds()),
		Error:        errMsg,
	})
}

func (s *Server) recordEventsIngestOutcome(
	ctx context.Context,
	protocol string,
	events []*event.Event,
	totals colstore.IngestTotals,
	elapsed time.Duration,
	err error,
) {
	if s == nil || s.activeDB.Load() == nil || len(events) == 0 {
		return
	}
	firstIdx := events[0].Index
	if firstIdx == "" {
		firstIdx = database.DefaultSource
	}
	sameIdx := true
	for i := 1; i < len(events); i++ {
		idx := events[i].Index
		if idx == "" {
			idx = database.DefaultSource
		}
		if idx != firstIdx {
			sameIdx = false
			break
		}
	}
	if sameIdx {
		s.recordIngestOutcome(ctx, protocol, firstIdx, totals.Events, totals.Bytes, totals.Refused, elapsed, err)
		return
	}

	type acc struct {
		rows  int64
		bytes int64
	}
	byIdx := make(map[string]*acc, 4)
	var order []string
	for _, ev := range events {
		idx := ev.Index
		if idx == "" {
			idx = database.DefaultSource
		}
		a := byIdx[idx]
		if a == nil {
			a = &acc{}
			byIdx[idx] = a
			order = append(order, idx)
		}
		a.rows++
		a.bytes += int64(len(ev.Raw))
	}
	for _, idx := range order {
		a := byIdx[idx]
		rows := a.rows
		var rejected int64
		if err != nil {
			rejected = rows
			rows = 0
		}
		s.recordIngestOutcome(ctx, protocol, idx, rows, a.bytes, rejected, elapsed, err)
	}
}
