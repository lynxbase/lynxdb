package otlpcommon

import (
	"errors"
	"fmt"
	"math"
	"net/textproto"
	"strconv"
	"strings"

	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
)

const (
	// SignalLogs identifies the OTLP logs signal for routing rules and defaults.
	SignalLogs = "logs"
	// SignalTraces identifies the OTLP traces signal for routing rules and defaults.
	SignalTraces = "traces"

	// DefaultLogsIndex is the fallback destination index for OTLP log records.
	DefaultLogsIndex = "main"
	// DefaultTracesIndex is the fallback destination index for OTLP trace spans.
	DefaultTracesIndex = "traces"
	// DefaultHeaderName is the default HTTP header (lowercase for gRPC metadata)
	// carrying an explicit destination index override.
	DefaultHeaderName = "X-Lynx-Index"
	// FallbackHeaderName is accepted when HeaderName uses the default and the
	// primary header is absent.
	FallbackHeaderName = "X-Index"
	// DefaultResourceAttrKey is the default OTLP resource attribute key carrying
	// a destination index.
	DefaultResourceAttrKey = "lynx.index"

	// DefaultMaxIndexesPerRequest caps distinct destination indexes materialized
	// within a single OTLP request to bound pooled *shred.Batch memory.
	DefaultMaxIndexesPerRequest = 64

	scopeNameAttrKey = "scope.name"
)

// ErrInvalidIndex reports a destination index name that failed validation.
var ErrInvalidIndex = errors.New("otlp: invalid index name")

// RoutingConfig configures the 4-level OTLP destination index routing cascade:
// transport header/metadata > ordered attribute/scope rules > resource attribute > signal default.
type RoutingConfig struct {
	DefaultLogsIndex      string        `yaml:"default_logs_index" json:"default_logs_index"`           // default: "main"
	DefaultTracesIndex    string        `yaml:"default_traces_index" json:"default_traces_index"`       // default: "traces"
	HeaderName            string        `yaml:"header_name" json:"header_name"`                         // default: "X-Lynx-Index" (gRPC: lowercase)
	AllowAttributeRouting bool          `yaml:"allow_attribute_routing" json:"allow_attribute_routing"` // default: true
	ResourceAttrKey       string        `yaml:"resource_attr_key" json:"resource_attr_key"`             // default: "lynx.index"
	Rules                 []RoutingRule `yaml:"rules,omitempty" json:"rules,omitempty"`
}

// RoutingRule routes OTLP records matching a resource attribute or scope.name
// to a specific destination index.
type RoutingRule struct {
	Signal    string `yaml:"signal,omitempty" json:"signal,omitempty"` // "logs" | "traces" | ""
	AttrKey   string `yaml:"attr_key" json:"attr_key"`                 // e.g. "service.namespace", "gen_ai.agent.name", "scope.name"
	AttrValue string `yaml:"attr_value" json:"attr_value"`             // exact match or trailing "*" prefix
	Index     string `yaml:"index" json:"index"`
}

// DefaultRoutingConfig returns the default OTLP routing configuration.
func DefaultRoutingConfig() RoutingConfig {
	return RoutingConfig{
		DefaultLogsIndex:      DefaultLogsIndex,
		DefaultTracesIndex:    DefaultTracesIndex,
		HeaderName:            DefaultHeaderName,
		AllowAttributeRouting: true,
		ResourceAttrKey:       DefaultResourceAttrKey,
	}
}

// RouterOption customizes Router compilation.
type RouterOption func(*routerOptions)

type routerOptions struct {
	validIndex func(string) bool
}

// WithIndexValidator overrides the default ValidIndex predicate used to validate
// routing configuration targets, transport headers, and resource attributes.
func WithIndexValidator(fn func(string) bool) RouterOption {
	return func(o *routerOptions) {
		o.validIndex = fn
	}
}

type compiledExact struct {
	index string
	order int
}

type compiledExactKV struct {
	value string
	index string
	order int
}

type compiledPrefix struct {
	prefix string
	index  string
	order  int
}

const (
	smallExactCap = 4
	smallKeyCap   = 8
)

type attrMatcher struct {
	exactSmall []compiledExactKV
	exact      map[string]compiledExact // used when len(exact) > smallExactCap
	prefixes   []compiledPrefix         // ordered by ascending rule order
	minOrder   int
}

func (am *attrMatcher) matchString(val string, limit int) (index string, order int, ok bool) {
	bestOrder := limit
	if am.exact != nil {
		if ex, found := am.exact[val]; found && ex.order < bestOrder {
			bestOrder = ex.order
			index = ex.index
			ok = true
		}
	} else {
		for i := range am.exactSmall {
			ex := &am.exactSmall[i]
			if ex.order >= bestOrder {
				break
			}
			if ex.value == val {
				bestOrder = ex.order
				index = ex.index
				ok = true
				break
			}
		}
	}
	for i := range am.prefixes {
		p := &am.prefixes[i]
		if p.order >= bestOrder {
			break
		}
		if strings.HasPrefix(val, p.prefix) {
			bestOrder = p.order
			index = p.index
			ok = true
			break
		}
	}
	return index, bestOrder, ok
}

func (am *attrMatcher) matchBytes(val []byte, limit int) (index string, order int, ok bool) {
	bestOrder := limit
	if am.exact != nil {
		if ex, found := am.exact[string(val)]; found && ex.order < bestOrder {
			bestOrder = ex.order
			index = ex.index
			ok = true
		}
	} else {
		for i := range am.exactSmall {
			ex := &am.exactSmall[i]
			if ex.order >= bestOrder {
				break
			}
			if len(ex.value) == len(val) && ex.value == string(val) {
				bestOrder = ex.order
				index = ex.index
				ok = true
				break
			}
		}
	}
	for i := range am.prefixes {
		p := &am.prefixes[i]
		if p.order >= bestOrder {
			break
		}
		if len(val) >= len(p.prefix) && string(val[:len(p.prefix)]) == p.prefix {
			bestOrder = p.order
			index = p.index
			ok = true
			break
		}
	}
	return index, bestOrder, ok
}

type keyMatcher struct {
	key     string
	matcher *attrMatcher
}

type signalRules struct {
	hasRules  bool
	keysSmall []keyMatcher
	byKey     map[string]*attrMatcher // used when distinct attr_keys > smallKeyCap
	scopeName *attrMatcher
}

func (sr *signalRules) lookup(key string) *attrMatcher {
	if sr.byKey != nil {
		return sr.byKey[key]
	}
	for i := range sr.keysSmall {
		if sr.keysSmall[i].key == key {
			return sr.keysSmall[i].matcher
		}
	}
	return nil
}

func (sr *signalRules) addRule(attrKey, attrValue, index string, order int) {
	sr.hasRules = true
	var am *attrMatcher
	if attrKey == scopeNameAttrKey {
		if sr.scopeName == nil {
			sr.scopeName = &attrMatcher{minOrder: order}
		}
		am = sr.scopeName
	} else {
		am = sr.lookup(attrKey)
		if am == nil {
			am = &attrMatcher{minOrder: order}
			if sr.byKey != nil {
				sr.byKey[attrKey] = am
			} else if len(sr.keysSmall) < smallKeyCap {
				sr.keysSmall = append(sr.keysSmall, keyMatcher{key: attrKey, matcher: am})
			} else {
				sr.byKey = make(map[string]*attrMatcher, smallKeyCap*2)
				for _, km := range sr.keysSmall {
					sr.byKey[km.key] = km.matcher
				}
				sr.keysSmall = nil
				sr.byKey[attrKey] = am
			}
		}
	}
	if strings.HasSuffix(attrValue, "*") {
		prefix := attrValue[:len(attrValue)-1]
		am.prefixes = append(am.prefixes, compiledPrefix{
			prefix: prefix,
			index:  index,
			order:  order,
		})
		return
	}
	if am.exact != nil {
		if _, exists := am.exact[attrValue]; !exists {
			am.exact[attrValue] = compiledExact{index: index, order: order}
		}
		return
	}
	for i := range am.exactSmall {
		if am.exactSmall[i].value == attrValue {
			return
		}
	}
	if len(am.exactSmall) < smallExactCap {
		am.exactSmall = append(am.exactSmall, compiledExactKV{value: attrValue, index: index, order: order})
		return
	}
	am.exact = make(map[string]compiledExact, smallExactCap*2)
	for _, ex := range am.exactSmall {
		am.exact[ex.value] = compiledExact{index: ex.index, order: ex.order}
	}
	am.exactSmall = nil
	am.exact[attrValue] = compiledExact{index: index, order: order}
}

// Router resolves OTLP destination indexes using pre-compiled rules with zero
// heap allocations on the hot path.
type Router struct {
	defaultLogsIndex   string
	defaultTracesIndex string
	canonicalHeader    string
	grpcHeaderKey      string
	useFallbackHeader  bool
	allowAttrRouting   bool
	resourceAttrKey    string
	validIndexFn       func(string) bool
	logsRules          signalRules
	tracesRules        signalRules
}

var defaultRouter = mustCompileDefaultRouter()

func mustCompileDefaultRouter() *Router {
	r, err := NewRouter(DefaultRoutingConfig())
	if err != nil {
		panic(err)
	}
	return r
}

// DefaultRouter returns the immutable pre-compiled router for DefaultRoutingConfig.
func DefaultRouter() *Router {
	return defaultRouter
}

// validIndexChar classifies ASCII bytes for branch-light ValidIndex checks:
// 1 = lowercase letter or digit (valid anywhere including first byte)
// 2 = '-' or '_' (valid after first byte)
// 4 = '.' (valid after first byte, never consecutive or trailing)
var validIndexChar = func() [256]uint8 {
	var t [256]uint8
	for c := 'a'; c <= 'z'; c++ {
		t[c] = 1
	}
	for c := '0'; c <= '9'; c++ {
		t[c] = 1
	}
	t['-'] = 2
	t['_'] = 2
	t['.'] = 4
	return t
}()

// ValidIndex reports whether name is a valid OTLP destination index name.
// Names must be 1..255 bytes of lowercase ASCII letters, digits, '.', '-', or '_',
// start with a lowercase letter or digit, and contain no empty dot-separated
// segments (no leading '.', trailing '.', or consecutive "..").
func ValidIndex(name string) bool {
	n := len(name)
	if n == 0 || n > 255 || validIndexChar[name[0]] != 1 || name[n-1] == '.' {
		return false
	}
	prevDot := false
	for i := 1; i < n; i++ {
		cls := validIndexChar[name[i]]
		if cls == 0 || (cls == 4 && prevDot) {
			return false
		}
		prevDot = cls == 4
	}
	return true
}

func isReservedSystemIndex(name string) bool {
	return len(name) >= 7 && strings.EqualFold(name[:7], "system.")
}

func validHeaderName(name string) bool {
	if name == "" || len(name) > 128 {
		return false
	}
	for i := 0; i < len(name); i++ {
		c := name[i]
		if (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '-' || c == '_' {
			continue
		}
		return false
	}
	return true
}

// ValidateRoutingConfig validates cfg and its rules without keeping the
// compiled router.
func ValidateRoutingConfig(cfg RoutingConfig, opts ...RouterOption) error {
	_, err := NewRouter(cfg, opts...)
	return err
}

// NewRouter validates and compiles cfg into an immutable Router.
func NewRouter(cfg RoutingConfig, opts ...RouterOption) (*Router, error) {
	var ro routerOptions
	for _, opt := range opts {
		if opt != nil {
			opt(&ro)
		}
	}
	checkIndex := ValidIndex
	if ro.validIndex != nil {
		checkIndex = ro.validIndex
	}

	defaultLogs := cfg.DefaultLogsIndex
	if defaultLogs == "" {
		defaultLogs = DefaultLogsIndex
	}
	if !checkIndex(defaultLogs) || isReservedSystemIndex(defaultLogs) {
		return nil, fmt.Errorf("default_logs_index %q: %w", defaultLogs, ErrInvalidIndex)
	}

	defaultTraces := cfg.DefaultTracesIndex
	if defaultTraces == "" {
		defaultTraces = DefaultTracesIndex
	}
	if !checkIndex(defaultTraces) || isReservedSystemIndex(defaultTraces) {
		return nil, fmt.Errorf("default_traces_index %q: %w", defaultTraces, ErrInvalidIndex)
	}

	headerName := cfg.HeaderName
	useFallback := headerName == "" || strings.EqualFold(headerName, DefaultHeaderName)
	if headerName == "" {
		headerName = DefaultHeaderName
	}
	if !validHeaderName(headerName) {
		return nil, fmt.Errorf("header_name %q: must contain only ASCII letters, digits, '-' or '_'", headerName)
	}

	resAttrKey := cfg.ResourceAttrKey
	if resAttrKey == "" {
		resAttrKey = DefaultResourceAttrKey
	}
	if strings.TrimSpace(resAttrKey) != resAttrKey || resAttrKey == "" {
		return nil, fmt.Errorf("resource_attr_key %q: must not contain leading or trailing whitespace", resAttrKey)
	}

	r := &Router{
		defaultLogsIndex:   defaultLogs,
		defaultTracesIndex: defaultTraces,
		canonicalHeader:    textproto.CanonicalMIMEHeaderKey(headerName),
		grpcHeaderKey:      strings.ToLower(headerName),
		useFallbackHeader:  useFallback,
		allowAttrRouting:   cfg.AllowAttributeRouting,
		resourceAttrKey:    resAttrKey,
		validIndexFn:       ro.validIndex,
	}

	for i, rule := range cfg.Rules {
		switch rule.Signal {
		case "", SignalLogs, SignalTraces:
		default:
			return nil, fmt.Errorf("rules[%d].signal %q: must be \"\", \"logs\", or \"traces\"", i, rule.Signal)
		}
		if rule.AttrKey == "" {
			return nil, fmt.Errorf("rules[%d].attr_key: must not be empty", i)
		}
		if rule.AttrValue == "" {
			return nil, fmt.Errorf("rules[%d].attr_value: must not be empty", i)
		}
		checkPart := strings.TrimSuffix(rule.AttrValue, "*")
		if strings.Contains(checkPart, "*") {
			return nil, fmt.Errorf("rules[%d].attr_value %q: only a single trailing '*' prefix wildcard is supported", i, rule.AttrValue)
		}
		if !checkIndex(rule.Index) || isReservedSystemIndex(rule.Index) {
			return nil, fmt.Errorf("rules[%d].index %q: %w", i, rule.Index, ErrInvalidIndex)
		}
		switch rule.Signal {
		case "":
			r.logsRules.addRule(rule.AttrKey, rule.AttrValue, rule.Index, i)
			r.tracesRules.addRule(rule.AttrKey, rule.AttrValue, rule.Index, i)
		case SignalLogs:
			r.logsRules.addRule(rule.AttrKey, rule.AttrValue, rule.Index, i)
		case SignalTraces:
			r.tracesRules.addRule(rule.AttrKey, rule.AttrValue, rule.Index, i)
		}
	}

	return r, nil
}

// ValidateIndex reports whether name passes the router's index validator.
func (r *Router) ValidateIndex(name string) bool {
	if r != nil && r.validIndexFn != nil {
		return r.validIndexFn(name)
	}
	return ValidIndex(name)
}

// CanonicalHeaderName returns the canonical HTTP header key for Level 1 routing.
func (r *Router) CanonicalHeaderName() string {
	if r == nil {
		return DefaultHeaderName
	}
	return r.canonicalHeader
}

// GRPCHeaderKey returns the lowercase gRPC metadata key for Level 1 routing.
func (r *Router) GRPCHeaderKey() string {
	if r == nil {
		return "x-lynx-index"
	}
	return r.grpcHeaderKey
}

// UseFallbackHeader reports whether X-Index / x-index should be accepted when
// the primary routing header is absent.
func (r *Router) UseFallbackHeader() bool {
	if r == nil {
		return true
	}
	return r.useFallbackHeader
}

// DefaultIndex returns the Level 4 fallback index for signal.
func (r *Router) DefaultIndex(signal string) string {
	if r == nil {
		if signal == SignalTraces {
			return DefaultTracesIndex
		}
		return DefaultLogsIndex
	}
	if signal == SignalTraces {
		return r.defaultTracesIndex
	}
	return r.defaultLogsIndex
}

// HasScopeRules reports whether any Level 2 rule matches scope.name for signal.
func (r *Router) HasScopeRules(signal string) bool {
	if r == nil {
		return false
	}
	return r.rulesForSignal(signal).scopeName != nil
}

func (r *Router) rulesForSignal(signal string) *signalRules {
	if signal == SignalTraces {
		return &r.tracesRules
	}
	return &r.logsRules
}

// Resolve selects the destination index for a resource/scope using the 4-level
// routing cascade:
//  1. Explicit transport header/metadata (headerIdx)
//  2. First matching compiled RoutingRule on resource attributes or scopeName
//  3. Resource attribute (default "lynx.index") when AllowAttributeRouting is true
//  4. Signal-specific default index (DefaultLogsIndex or DefaultTracesIndex)
//
// Returns ErrInvalidIndex when headerIdx or the Level 3 resource attribute holds
// an invalid index name.
func (r *Router) Resolve(signal, headerIdx string, resAttrs []*commonpb.KeyValue, scopeName string) (string, error) {
	if r == nil {
		r = defaultRouter
	}

	// Level 1: explicit transport header/metadata overrides everything.
	if headerIdx != "" {
		if !r.ValidateIndex(headerIdx) {
			return "", ErrInvalidIndex
		}
		return headerIdx, nil
	}

	sr := r.rulesForSignal(signal)

	// Fast path: no Level 2 rules configured for this signal.
	if !sr.hasRules {
		if !r.allowAttrRouting {
			return r.DefaultIndex(signal), nil
		}
		var attrSeen, attrValid bool
		var attrIdx string
		resKey := r.resourceAttrKey
		for _, attr := range resAttrs {
			if attr != nil && attr.Key == resKey {
				attrSeen = true
				if attr.Value != nil {
					if sv, ok := attr.Value.Value.(*commonpb.AnyValue_StringValue); ok {
						attrIdx = sv.StringValue
						attrValid = true
						continue
					}
				}
				attrIdx = ""
				attrValid = false
			}
		}
		if attrSeen {
			if !attrValid || !r.ValidateIndex(attrIdx) {
				return "", ErrInvalidIndex
			}
			return attrIdx, nil
		}
		return r.DefaultIndex(signal), nil
	}

	// Level 2 (+ single-pass Level 3 extraction when allowAttrRouting is enabled).
	bestOrder := math.MaxInt
	var bestIndex string
	var attrSeen, attrValid bool
	var attrIdx string
	resKey := r.resourceAttrKey
	hasKeyRules := sr.byKey != nil || len(sr.keysSmall) > 0
	var intBuf [24]byte

	for _, attr := range resAttrs {
		if attr == nil {
			continue
		}
		k := attr.Key
		if r.allowAttrRouting && k == resKey {
			attrSeen = true
			if attr.Value != nil {
				if sv, ok := attr.Value.Value.(*commonpb.AnyValue_StringValue); ok {
					attrIdx = sv.StringValue
					attrValid = true
				} else {
					attrIdx = ""
					attrValid = false
				}
			} else {
				attrIdx = ""
				attrValid = false
			}
		}
		if hasKeyRules && bestOrder > 0 {
			if am := sr.lookup(k); am != nil && am.minOrder < bestOrder {
				if idx, ord, ok := matchAnyValue(am, attr.Value, bestOrder, &intBuf); ok {
					bestOrder = ord
					bestIndex = idx
					if bestOrder == 0 {
						return bestIndex, nil
					}
				}
			}
		}
	}

	if sr.scopeName != nil && scopeName != "" && sr.scopeName.minOrder < bestOrder {
		if idx, ord, ok := sr.scopeName.matchString(scopeName, bestOrder); ok {
			bestOrder = ord
			bestIndex = idx
		}
	}

	if bestOrder != math.MaxInt {
		return bestIndex, nil
	}

	// Level 3: resource attribute routing.
	if attrSeen {
		if !attrValid || !r.ValidateIndex(attrIdx) {
			return "", ErrInvalidIndex
		}
		return attrIdx, nil
	}

	// Level 4: signal default.
	return r.DefaultIndex(signal), nil
}

func matchAnyValue(am *attrMatcher, val *commonpb.AnyValue, limit int, intBuf *[24]byte) (string, int, bool) {
	if val == nil || val.Value == nil {
		return "", limit, false
	}
	switch x := val.Value.(type) {
	case *commonpb.AnyValue_StringValue:
		return am.matchString(x.StringValue, limit)
	case *commonpb.AnyValue_BoolValue:
		if x.BoolValue {
			return am.matchString("true", limit)
		}
		return am.matchString("false", limit)
	case *commonpb.AnyValue_IntValue:
		b := strconv.AppendInt(intBuf[:0], x.IntValue, 10)
		return am.matchBytes(b, limit)
	default:
		return "", limit, false
	}
}
