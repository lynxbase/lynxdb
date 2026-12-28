// Package splunkhec implements Splunk HTTP Event Collector-compatible ingest.
package splunkhec

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"

	"github.com/lynxbase/lynxdb/pkg/event"
)

var (
	errMissingEvent = errors.New("splunkhec: event field is required")
	errBlankEvent   = errors.New("splunkhec: event field cannot be blank")
)

// EpochSeconds is the time of a HEC event in seconds since the Unix epoch.
// Splunk takes it as a JSON number or as a string that holds one, which is
// what Docker's Splunk logging driver sends.
type EpochSeconds float64

func (t *EpochSeconds) UnmarshalJSON(b []byte) error {
	ns, err := parseHECTimeNanos(b)
	if err != nil {
		return err
	}
	*t = EpochSeconds(float64(ns) / 1e9)
	return nil
}

// epochTime preserves exact nanosecond timestamps from HEC JSON numbers or
// strings in seconds, milliseconds, microseconds, or nanoseconds.
type epochTime int64

func (t *epochTime) UnmarshalJSON(b []byte) error {
	ns, err := parseHECTimeNanos(b)
	if err != nil {
		return err
	}
	*t = epochTime(ns)
	return nil
}

// parseHECTimeNanos parses a HEC time value (JSON number or string holding a
// JSON number) into exact Unix nanoseconds, supporting fractional seconds and
// integer seconds, milliseconds, microseconds, and nanoseconds.
func parseHECTimeNanos(b []byte) (int64, error) {
	b = bytes.TrimSpace(b)
	if len(b) > 0 && b[0] == '"' {
		var s string
		if err := json.Unmarshal(b, &s); err != nil {
			return 0, err
		}
		if s == "" || (s[0] != '-' && (s[0] < '0' || s[0] > '9')) {
			return 0, fmt.Errorf("splunkhec: time %q is not a number of seconds", s)
		}
		b = []byte(s)
	}
	if !validJSONNumber(b) {
		return 0, fmt.Errorf("splunkhec: time %q is not a valid number", string(b))
	}
	if bytes.ContainsAny(b, "eE") {
		f, err := strconv.ParseFloat(string(b), 64)
		if err != nil || math.IsNaN(f) || math.IsInf(f, 0) {
			return 0, fmt.Errorf("splunkhec: time %q out of range", string(b))
		}
		return scaleEpochFloatNanos(f)
	}
	neg := b[0] == '-'
	digits := b
	if neg {
		digits = b[1:]
	}
	intPart := digits
	var fracPart []byte
	if dot := bytes.IndexByte(digits, '.'); dot >= 0 {
		intPart = digits[:dot]
		fracPart = digits[dot+1:]
	}
	absWhole, err := strconv.ParseUint(string(intPart), 10, 64)
	if err != nil {
		return 0, fmt.Errorf("splunkhec: time %q out of range", string(b))
	}

	var scale uint64
	var fracDigits int
	switch {
	case absWhole < 1e11:
		scale, fracDigits = 1_000_000_000, 9
	case absWhole < 1e14:
		scale, fracDigits = 1_000_000, 6
	case absWhole < 1e17:
		scale, fracDigits = 1_000, 3
	default:
		scale, fracDigits = 1, 0
	}

	var fracScaled uint64
	if len(fracPart) > 0 {
		for i := 0; i < fracDigits; i++ {
			fracScaled *= 10
			if i < len(fracPart) {
				fracScaled += uint64(fracPart[i] - '0')
			}
		}
		if len(fracPart) > fracDigits && fracPart[fracDigits] >= '5' {
			fracScaled++
			if fracScaled >= scale {
				fracScaled -= scale
				if absWhole == math.MaxUint64 {
					return 0, fmt.Errorf("splunkhec: time %q out of int64 nanosecond range", string(b))
				}
				absWhole++
			}
		}
	}

	const maxNegMag = uint64(math.MaxInt64) + 1
	maxMag := uint64(math.MaxInt64)
	if neg {
		maxMag = maxNegMag
	}
	if absWhole > maxMag/scale {
		return 0, fmt.Errorf("splunkhec: time %q out of int64 nanosecond range", string(b))
	}
	mag := absWhole * scale
	if fracScaled > maxMag-mag {
		return 0, fmt.Errorf("splunkhec: time %q out of int64 nanosecond range", string(b))
	}
	mag += fracScaled
	if neg {
		if mag == maxNegMag {
			return math.MinInt64, nil
		}
		return -int64(mag), nil
	}
	return int64(mag), nil
}

func scaleEpochFloatNanos(v float64) (int64, error) {
	if math.IsNaN(v) || math.IsInf(v, 0) {
		return 0, fmt.Errorf("splunkhec: time out of range")
	}
	abs := math.Abs(v)
	whole, frac := math.Modf(v)
	var scale int64
	switch {
	case abs < 1e11:
		scale = 1_000_000_000
	case abs < 1e14:
		scale = 1_000_000
	case abs < 1e17:
		scale = 1_000
	default:
		if v < float64(math.MinInt64) || v >= float64(math.MaxInt64) {
			return 0, fmt.Errorf("splunkhec: time out of int64 nanosecond range")
		}
		return int64(v), nil
	}
	if whole < float64(math.MinInt64) || whole >= float64(math.MaxInt64) {
		return 0, fmt.Errorf("splunkhec: time out of int64 nanosecond range")
	}
	w := int64(whole)
	if w > math.MaxInt64/scale || w < math.MinInt64/scale {
		return 0, fmt.Errorf("splunkhec: time out of int64 nanosecond range")
	}
	f := int64(math.Round(frac * float64(scale)))
	ns := w * scale
	if (f > 0 && ns > math.MaxInt64-f) || (f < 0 && ns < math.MinInt64-f) {
		return 0, fmt.Errorf("splunkhec: time out of int64 nanosecond range")
	}
	return ns + f, nil
}

func validJSONNumber(b []byte) bool {
	if len(b) == 0 {
		return false
	}
	i := 0
	if b[i] == '-' {
		i++
		if i >= len(b) {
			return false
		}
	}
	if b[i] == '0' {
		i++
	} else if b[i] >= '1' && b[i] <= '9' {
		for i < len(b) && b[i] >= '0' && b[i] <= '9' {
			i++
		}
	} else {
		return false
	}
	if i < len(b) && b[i] == '.' {
		i++
		if i >= len(b) || b[i] < '0' || b[i] > '9' {
			return false
		}
		for i < len(b) && b[i] >= '0' && b[i] <= '9' {
			i++
		}
	}
	if i < len(b) && (b[i] == 'e' || b[i] == 'E') {
		i++
		if i < len(b) && (b[i] == '+' || b[i] == '-') {
			i++
		}
		if i >= len(b) || b[i] < '0' || b[i] > '9' {
			return false
		}
		for i < len(b) && b[i] >= '0' && b[i] <= '9' {
			i++
		}
	}
	return i == len(b)
}

type Event struct {
	Time       *EpochSeconds          `json:"time,omitempty"`
	Event      interface{}            `json:"event"`
	Source     string                 `json:"source,omitempty"`
	SourceType string                 `json:"sourcetype,omitempty"`
	Host       string                 `json:"host,omitempty"`
	Index      string                 `json:"index,omitempty"`
	Fields     map[string]interface{} `json:"fields,omitempty"`
}

func (h Event) ToEvent() *event.Event {
	var ts time.Time
	if h.Time != nil {
		if ns, err := scaleEpochFloatNanos(float64(*h.Time)); err == nil {
			ts = time.Unix(0, ns).UTC()
		}
	}

	raw := rawString(h.Event)
	e := event.NewEvent(ts, raw)
	e.Source = h.Source
	if e.Source == "" {
		e.Source = h.Index
	} else if h.Index != "" {
		e.SetField("source_tag", event.StringValue(h.Index))
	}
	e.SourceType = h.SourceType
	e.Host = h.Host
	e.Index = "main"
	for k, v := range h.Fields {
		e.SetField(k, event.ValueFromInterface(v))
	}
	return e
}

// wireEvent decodes HEC JSON payloads without converting untyped numbers to
// float64 or collapsing repeated keys in maps.
type wireEvent struct {
	Time       *epochTime      `json:"time,omitempty"`
	Event      json.RawMessage `json:"event"`
	Source     string          `json:"source,omitempty"`
	SourceType string          `json:"sourcetype,omitempty"`
	Host       string          `json:"host,omitempty"`
	Index      string          `json:"index,omitempty"`
	Fields     json.RawMessage `json:"fields,omitempty"`
}

func (h wireEvent) toEvent() (*event.Event, error) {
	evRaw := bytes.TrimSpace(h.Event)
	if len(evRaw) == 0 || bytes.Equal(evRaw, []byte("null")) {
		return nil, errMissingEvent
	}

	var raw string
	if evRaw[0] == '"' {
		if err := json.Unmarshal(evRaw, &raw); err != nil {
			return nil, err
		}
		if strings.TrimSpace(raw) == "" {
			return nil, errBlankEvent
		}
	} else {
		var buf bytes.Buffer
		if err := json.Compact(&buf, evRaw); err != nil {
			return nil, err
		}
		raw = buf.String()
	}

	var fieldsObj json.RawMessage
	if fRaw := bytes.TrimSpace(h.Fields); len(fRaw) > 0 && !bytes.Equal(fRaw, []byte("null")) {
		if fRaw[0] != '{' {
			return nil, fmt.Errorf("splunkhec: fields must be a JSON object")
		}
		var fBuf bytes.Buffer
		if err := json.Compact(&fBuf, fRaw); err != nil {
			return nil, err
		}
		fieldsObj = json.RawMessage(fBuf.Bytes())
	}

	var ts time.Time
	if h.Time != nil {
		ts = time.Unix(0, int64(*h.Time)).UTC()
	}

	e := event.NewEvent(ts, raw)
	e.Source = h.Source
	if e.Source == "" {
		e.Source = h.Index
	} else if h.Index != "" {
		e.SetField("source_tag", event.StringValue(h.Index))
	}
	e.SourceType = h.SourceType
	e.Host = h.Host
	e.Index = "main"
	if len(fieldsObj) > 0 {
		e.RawJSONObjects = append(e.RawJSONObjects, fieldsObj)
	}
	return e, nil
}

func RawEvent(raw, source, sourceType, host, index string) *event.Event {
	e := event.NewEvent(time.Time{}, raw)
	e.Source = source
	if e.Source == "" {
		e.Source = index
	}
	e.SourceType = sourceType
	e.Host = host
	e.Index = "main"
	return e
}

func rawString(v interface{}) string {
	switch v := v.(type) {
	case string:
		return v
	default:
		b, err := json.Marshal(v)
		if err != nil {
			return fmt.Sprint(v)
		}
		return string(b)
	}
}
