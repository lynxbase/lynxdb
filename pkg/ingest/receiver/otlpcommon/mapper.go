// Package otlpcommon contains transport-independent OTLP mapping helpers.
package otlpcommon

import (
	"encoding/hex"
	"math"
	"strconv"
	"strings"
	"time"

	"github.com/lynxbase/lynxdb/pkg/colstore/variant"
	"github.com/lynxbase/lynxdb/pkg/event"
	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	logspb "go.opentelemetry.io/proto/otlp/logs/v1"
	resourcepb "go.opentelemetry.io/proto/otlp/resource/v1"
)

func LogsToEvents(resourceLogs []*logspb.ResourceLogs) []*event.Event {
	if len(resourceLogs) == 0 {
		return nil
	}

	var out []*event.Event
	now := time.Now()
	for _, rl := range resourceLogs {
		resourceAttrs := attrsToMap(rl.GetResource())
		source := firstNonEmpty(resourceAttrs["service.name"], resourceAttrs["host.name"], "otlp")
		host := resourceAttrs["host.name"]

		for _, sl := range rl.ScopeLogs {
			scope := sl.GetScope()
			for _, rec := range sl.LogRecords {
				if !isNonVacuous(rec) || !logRecordHasValidTime(rec) {
					continue
				}
				ts := now
				if t := rec.GetTimeUnixNano(); t != 0 && t <= math.MaxInt64 {
					ts = time.Unix(0, int64(t))
				} else if t := rec.GetObservedTimeUnixNano(); t != 0 && t <= math.MaxInt64 {
					ts = time.Unix(0, int64(t))
				}

				raw := ""
				if body := rec.GetBody(); body != nil {
					if _, isKv := kvlistOf(body); !isKv {
						raw = anyValueString(body)
					}
				}
				ev := event.NewEvent(ts, raw)
				ev.Source = source
				ev.SourceType = "otlp"
				ev.Host = host
				ev.Index = DefaultIndex

				for k, v := range resourceAttrs {
					ev.SetField("resource."+k, event.StringValue(v))
				}
				if scope.GetName() != "" {
					ev.SetField("scope.name", event.StringValue(scope.GetName()))
				}
				if scope.GetVersion() != "" {
					ev.SetField("scope.version", event.StringValue(scope.GetVersion()))
				}
				for _, attr := range scope.GetAttributes() {
					if attr == nil {
						continue
					}
					ev.SetField("scope.attributes."+attr.GetKey(), anyValueEventValue(attr.GetValue()))
				}
				if rec.GetEventName() != "" {
					ev.SetField("event.name", event.StringValue(rec.GetEventName()))
				}
				if level := severityText(rec.GetSeverityNumber(), rec.GetSeverityText()); level != "" {
					ev.SetField("level", event.StringValue(level))
				}
				if tid := rec.GetTraceId(); len(tid) == 16 {
					ev.SetField("trace_id", event.StringValue(hex.EncodeToString(tid)))
				}
				if sid := rec.GetSpanId(); len(sid) == 8 {
					ev.SetField("span_id", event.StringValue(hex.EncodeToString(sid)))
				}
				if kv, isKv := kvlistOf(rec.GetBody()); isKv {
					setKvlistEventFields(ev, "", kv, 0)
				}
				for _, attr := range rec.Attributes {
					ev.SetField(attr.GetKey(), anyValueEventValue(attr.GetValue()))
				}
				out = append(out, ev)
			}
		}
	}
	return out
}

func setKvlistEventFields(ev *event.Event, prefix string, kvlist *commonpb.KeyValueList, depth int) {
	if kvlist == nil {
		return
	}
	for _, kv := range kvlist.Values {
		if kv == nil {
			continue
		}
		path := kv.Key
		if prefix != "" {
			path = prefix + "." + kv.Key
		}
		if sub, isKv := kvlistOf(kv.Value); isKv && depth < maxFlattenDepth {
			setKvlistEventFields(ev, path, sub, depth+1)
			continue
		}
		ev.SetField(path, anyValueEventValue(kv.Value))
	}
}

func anyValueEventValue(v *commonpb.AnyValue) event.Value {
	if v == nil || v.Value == nil {
		return event.NullValue()
	}
	switch x := v.Value.(type) {
	case *commonpb.AnyValue_StringValue:
		return event.StringValue(x.StringValue)
	case *commonpb.AnyValue_IntValue:
		return event.IntValue(x.IntValue)
	case *commonpb.AnyValue_DoubleValue:
		return event.FloatValue(x.DoubleValue)
	case *commonpb.AnyValue_BoolValue:
		return event.BoolValue(x.BoolValue)
	case *commonpb.AnyValue_BytesValue:
		return event.StringValue(hex.EncodeToString(x.BytesValue))
	default:
		return event.StringValue(anyValueString(v))
	}
}

func CountLogRecords(resourceLogs []*logspb.ResourceLogs) int {
	total := 0
	for _, rl := range resourceLogs {
		for _, sl := range rl.GetScopeLogs() {
			total += len(sl.GetLogRecords())
		}
	}
	return total
}

func attrsToMap(res *resourcepb.Resource) map[string]string {
	out := make(map[string]string)
	if res == nil {
		return out
	}
	for _, attr := range res.Attributes {
		out[attr.GetKey()] = anyValueString(attr.GetValue())
	}
	return out
}

func anyValueString(v *commonpb.AnyValue) string {
	if v == nil {
		return ""
	}
	switch x := v.Value.(type) {
	case *commonpb.AnyValue_StringValue:
		return x.StringValue
	case *commonpb.AnyValue_IntValue:
		return strconv.FormatInt(x.IntValue, 10)
	case *commonpb.AnyValue_DoubleValue:
		return strconv.FormatFloat(x.DoubleValue, 'g', -1, 64)
	case *commonpb.AnyValue_BoolValue:
		return strconv.FormatBool(x.BoolValue)
	case *commonpb.AnyValue_BytesValue:
		return hex.EncodeToString(x.BytesValue)
	case *commonpb.AnyValue_ArrayValue, *commonpb.AnyValue_KvlistValue:
		m := getMapper()
		defer putMapper(m)
		var err error
		m.variantBuf, err = m.appendVariantAnyValue(m.variantBuf[:0], v, 0)
		if err != nil {
			return ""
		}
		out, err := variant.AppendJSON(nil, m.variantBuf)
		if err != nil {
			return ""
		}
		return string(out)
	default:
		return ""
	}
}

func severityText(num logspb.SeverityNumber, text string) string {
	if text != "" {
		return strings.ToLower(text)
	}
	switch {
	case num >= logspb.SeverityNumber_SEVERITY_NUMBER_TRACE && num <= logspb.SeverityNumber_SEVERITY_NUMBER_TRACE4:
		return "trace"
	case num >= logspb.SeverityNumber_SEVERITY_NUMBER_DEBUG && num <= logspb.SeverityNumber_SEVERITY_NUMBER_DEBUG4:
		return "debug"
	case num >= logspb.SeverityNumber_SEVERITY_NUMBER_INFO && num <= logspb.SeverityNumber_SEVERITY_NUMBER_INFO4:
		return "info"
	case num >= logspb.SeverityNumber_SEVERITY_NUMBER_WARN && num <= logspb.SeverityNumber_SEVERITY_NUMBER_WARN4:
		return "warn"
	case num >= logspb.SeverityNumber_SEVERITY_NUMBER_ERROR && num <= logspb.SeverityNumber_SEVERITY_NUMBER_ERROR4:
		return "error"
	case num >= logspb.SeverityNumber_SEVERITY_NUMBER_FATAL && num <= logspb.SeverityNumber_SEVERITY_NUMBER_FATAL4:
		return "fatal"
	default:
		return ""
	}
}

func firstNonEmpty(vals ...string) string {
	for _, v := range vals {
		if v != "" {
			return v
		}
	}
	return ""
}
