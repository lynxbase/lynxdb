package otlpcommon

import (
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/colstore/shred"
	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	logspb "go.opentelemetry.io/proto/otlp/logs/v1"
	resourcepb "go.opentelemetry.io/proto/otlp/resource/v1"
)

func TestValidIndex(t *testing.T) {
	valid := []string{
		"a",
		"0",
		"main",
		"traces",
		"web-staging",
		"prod.logs_01",
		"a.b.c-d_e",
		strings.Repeat("a", 255),
	}
	for _, name := range valid {
		if !ValidIndex(name) {
			t.Errorf("ValidIndex(%q) = false, want true", name)
		}
	}

	invalid := []string{
		"",
		strings.Repeat("a", 256),
		"../etc",
		"..",
		".",
		".hidden",
		"trailing.",
		"empty..segment",
		"BadName",
		"MAIN",
		"has space",
		"has/slash",
		`has\backslash`,
		"-leading-dash",
		"_leading_under",
		"tab\there",
	}
	for _, name := range invalid {
		if ValidIndex(name) {
			t.Errorf("ValidIndex(%q) = true, want false", name)
		}
	}
}

func TestNewRouterValidation(t *testing.T) {
	validCfg := DefaultRoutingConfig()
	validCfg.Rules = []RoutingRule{
		{Signal: SignalLogs, AttrKey: "service.namespace", AttrValue: "prod-*", Index: "prod-logs"},
		{Signal: SignalTraces, AttrKey: "scope.name", AttrValue: "gen_ai.*", Index: "genai-traces"},
		{AttrKey: "service.name", AttrValue: "checkout", Index: "checkout"},
	}
	if _, err := NewRouter(validCfg); err != nil {
		t.Fatalf("valid config rejected: %v", err)
	}

	badCases := []struct {
		name string
		mod  func(*RoutingConfig)
	}{
		{"invalid default_logs_index", func(c *RoutingConfig) { c.DefaultLogsIndex = "../bad" }},
		{"invalid default_traces_index", func(c *RoutingConfig) { c.DefaultTracesIndex = "BadTraces" }},
		{"invalid header_name", func(c *RoutingConfig) { c.HeaderName = "Bad Header" }},
		{"invalid resource_attr_key whitespace", func(c *RoutingConfig) { c.ResourceAttrKey = " lynx.index " }},
		{"invalid rule signal", func(c *RoutingConfig) {
			c.Rules = []RoutingRule{{Signal: "metrics", AttrKey: "a", AttrValue: "b", Index: "idx"}}
		}},
		{"empty rule attr_key", func(c *RoutingConfig) {
			c.Rules = []RoutingRule{{AttrKey: "", AttrValue: "b", Index: "idx"}}
		}},
		{"empty rule attr_value", func(c *RoutingConfig) {
			c.Rules = []RoutingRule{{AttrKey: "a", AttrValue: "", Index: "idx"}}
		}},
		{"mid-string wildcard", func(c *RoutingConfig) {
			c.Rules = []RoutingRule{{AttrKey: "a", AttrValue: "prod*eu", Index: "idx"}}
		}},
		{"double trailing wildcard", func(c *RoutingConfig) {
			c.Rules = []RoutingRule{{AttrKey: "a", AttrValue: "prod**", Index: "idx"}}
		}},
		{"invalid rule target index", func(c *RoutingConfig) {
			c.Rules = []RoutingRule{{AttrKey: "a", AttrValue: "b", Index: "BadIndex"}}
		}},
	}

	for _, tc := range badCases {
		t.Run(tc.name, func(t *testing.T) {
			cfg := DefaultRoutingConfig()
			tc.mod(&cfg)
			if _, err := NewRouter(cfg); err == nil {
				t.Fatalf("expected validation error for %s", tc.name)
			}
		})
	}
}

func TestRouterResolvePrecedenceMatrix(t *testing.T) {
	cfg := RoutingConfig{
		DefaultLogsIndex:      "logs-default",
		DefaultTracesIndex:    "traces-default",
		HeaderName:            DefaultHeaderName,
		AllowAttributeRouting: true,
		ResourceAttrKey:       DefaultResourceAttrKey,
		Rules: []RoutingRule{
			{Signal: SignalLogs, AttrKey: "service.namespace", AttrValue: "prod-*", Index: "prod-logs"},
			{Signal: SignalTraces, AttrKey: "service.namespace", AttrValue: "prod-*", Index: "prod-traces"},
			{AttrKey: "scope.name", AttrValue: "gen_ai.*", Index: "genai"},
			{AttrKey: "service.name", AttrValue: "payments", Index: "payments"},
			{AttrKey: "http.status_code", AttrValue: "500", Index: "errors-500"},
			{AttrKey: "debug", AttrValue: "true", Index: "debug-idx"},
		},
	}
	r, err := NewRouter(cfg)
	if err != nil {
		t.Fatalf("NewRouter: %v", err)
	}

	tests := []struct {
		name      string
		signal    string
		headerIdx string
		attrs     []*commonpb.KeyValue
		scopeName string
		want      string
		wantErr   error
	}{
		{
			name:      "level 1 header beats rules and resource attr",
			signal:    SignalLogs,
			headerIdx: "tenant-override",
			attrs: []*commonpb.KeyValue{
				kv("service.namespace", strVal("prod-eu")),
				kv("lynx.index", strVal("attr-idx")),
			},
			scopeName: "gen_ai.agent",
			want:      "tenant-override",
		},
		{
			name:      "level 1 invalid header fails",
			signal:    SignalLogs,
			headerIdx: "../escape",
			wantErr:   ErrInvalidIndex,
		},
		{
			name:   "level 2 rule order beats attribute order",
			signal: SignalLogs,
			// service.name appears before service.namespace in protobuf,
			// but rule 0 (service.namespace) must beat rule 3 (service.name).
			attrs: []*commonpb.KeyValue{
				kv("service.name", strVal("payments")),
				kv("service.namespace", strVal("prod-us")),
				kv("lynx.index", strVal("attr-idx")),
			},
			want: "prod-logs",
		},
		{
			name:   "level 2 signal-specific rule for traces",
			signal: SignalTraces,
			attrs: []*commonpb.KeyValue{
				kv("service.namespace", strVal("prod-us")),
			},
			want: "prod-traces",
		},
		{
			name:   "level 2 scope.name rule beats later resource rule",
			signal: SignalLogs,
			attrs: []*commonpb.KeyValue{
				kv("service.name", strVal("payments")),
				kv("lynx.index", strVal("attr-idx")),
			},
			scopeName: "gen_ai.openai",
			want:      "genai",
		},
		{
			name:   "level 2 int and bool resource attribute matching",
			signal: SignalLogs,
			attrs: []*commonpb.KeyValue{
				kv("debug", boolVal(true)),
				kv("http.status_code", intVal(500)),
			},
			want: "errors-500",
		},
		{
			name:   "level 3 lynx.index when no rule matches",
			signal: SignalLogs,
			attrs: []*commonpb.KeyValue{
				kv("service.name", strVal("web")),
				kv("lynx.index", strVal("web-staging")),
			},
			want: "web-staging",
		},
		{
			name:   "level 3 invalid lynx.index returns ErrInvalidIndex",
			signal: SignalLogs,
			attrs: []*commonpb.KeyValue{
				kv("lynx.index", strVal("Invalid_Upper")),
			},
			wantErr: ErrInvalidIndex,
		},
		{
			name:   "level 3 non-string lynx.index returns ErrInvalidIndex",
			signal: SignalLogs,
			attrs: []*commonpb.KeyValue{
				kv("lynx.index", intVal(42)),
			},
			wantErr: ErrInvalidIndex,
		},
		{
			name:   "level 4 default logs index",
			signal: SignalLogs,
			attrs:  []*commonpb.KeyValue{kv("service.name", strVal("other"))},
			want:   "logs-default",
		},
		{
			name:   "level 4 default traces index",
			signal: SignalTraces,
			attrs:  []*commonpb.KeyValue{kv("service.name", strVal("other"))},
			want:   "traces-default",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := r.Resolve(tc.signal, tc.headerIdx, tc.attrs, tc.scopeName)
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("Resolve err = %v, want %v", err, tc.wantErr)
			}
			if got != tc.want {
				t.Fatalf("Resolve = %q, want %q", got, tc.want)
			}
		})
	}
}

func TestRouterAllowAttributeRoutingDisabled(t *testing.T) {
	cfg := DefaultRoutingConfig()
	cfg.AllowAttributeRouting = false
	r, err := NewRouter(cfg)
	if err != nil {
		t.Fatal(err)
	}
	// Both valid and invalid lynx.index attributes must be ignored when disabled.
	for _, val := range []string{"tenant-a", "../bad"} {
		got, err := r.Resolve(SignalLogs, "", []*commonpb.KeyValue{kv("lynx.index", strVal(val))}, "")
		if err != nil {
			t.Fatalf("val=%q: unexpected err %v", val, err)
		}
		if got != DefaultLogsIndex {
			t.Fatalf("val=%q: got %q, want %q", val, got, DefaultLogsIndex)
		}
	}
}

func TestRouterCustomIndexValidatorHook(t *testing.T) {
	cfg := DefaultRoutingConfig()
	cfg.DefaultLogsIndex = "tenant_main"
	r, err := NewRouter(cfg, WithIndexValidator(func(name string) bool {
		return strings.HasPrefix(name, "tenant_") || name == DefaultTracesIndex
	}))
	if err != nil {
		t.Fatalf("NewRouter: %v", err)
	}
	if _, err := r.Resolve(SignalLogs, "other", nil, ""); !errors.Is(err, ErrInvalidIndex) {
		t.Fatalf("expected ErrInvalidIndex for custom validator rejection, got %v", err)
	}
	if got, err := r.Resolve(SignalLogs, "tenant_a", nil, ""); err != nil || got != "tenant_a" {
		t.Fatalf("got (%q, %v), want (tenant_a, nil)", got, err)
	}
}

func TestRouterResolveZeroAllocs(t *testing.T) {
	cfg := DefaultRoutingConfig()
	cfg.Rules = []RoutingRule{
		{Signal: SignalLogs, AttrKey: "service.namespace", AttrValue: "prod-*", Index: "prod-logs"},
		{Signal: SignalLogs, AttrKey: "service.name", AttrValue: "checkout", Index: "checkout"},
		{Signal: SignalLogs, AttrKey: "scope.name", AttrValue: "gen_ai.*", Index: "genai"},
	}
	r, err := NewRouter(cfg)
	if err != nil {
		t.Fatal(err)
	}
	attrsRule := []*commonpb.KeyValue{
		kv("service.name", strVal("api")),
		kv("service.namespace", strVal("prod-eu")),
	}
	attrsFallback := []*commonpb.KeyValue{
		kv("service.name", strVal("api")),
		kv("lynx.index", strVal("tenant-a")),
	}

	for _, tc := range []struct {
		name string
		fn   func()
	}{
		{"header", func() { _, _ = r.Resolve(SignalLogs, "tenant-hdr", attrsRule, "app") }},
		{"rule", func() { _, _ = r.Resolve(SignalLogs, "", attrsRule, "app") }},
		{"scope", func() { _, _ = r.Resolve(SignalLogs, "", attrsFallback, "gen_ai.chat") }},
		{"attr", func() { _, _ = r.Resolve(SignalLogs, "", attrsFallback, "app") }},
		{"default", func() { _, _ = r.Resolve(SignalLogs, "", nil, "app") }},
		{"no_rules_default", func() { _, _ = DefaultRouter().Resolve(SignalLogs, "", attrsRule, "app") }},
	} {
		allocs := testing.AllocsPerRun(100, tc.fn)
		if allocs != 0 {
			t.Errorf("%s: allocs/op = %v, want 0", tc.name, allocs)
		}
	}
}

func TestMapLogsToBatches_MixedPartitioningAndInvalidIndex(t *testing.T) {
	makeRL := func(idx string, n int, prefix string) *logspb.ResourceLogs {
		recs := make([]*logspb.LogRecord, n)
		for i := range n {
			recs[i] = &logspb.LogRecord{
				TimeUnixNano: uint64(1763370000000000000 + i),
				Body:         strVal(fmt.Sprintf("%s-%d", prefix, i)),
				Attributes:   []*commonpb.KeyValue{kv("msg_id", intVal(int64(i)))},
			}
		}
		var resAttrs []*commonpb.KeyValue
		if idx != "" {
			resAttrs = append(resAttrs, kv("lynx.index", strVal(idx)))
		}
		resAttrs = append(resAttrs, kv("service.name", strVal(prefix)))
		return &logspb.ResourceLogs{
			Resource:  &resourcepb.Resource{Attributes: resAttrs},
			ScopeLogs: []*logspb.ScopeLogs{{LogRecords: recs}},
		}
	}

	// 4 ResourceLogs: 3 valid indexes ("alpha", "beta", "main" via default) + 1 invalid ("../etc").
	rls := []*logspb.ResourceLogs{
		makeRL("alpha", 2, "svc-a"),
		makeRL("../etc", 3, "svc-bad"),
		makeRL("beta", 4, "svc-b"),
		makeRL("", 1, "svc-default"),
		makeRL("alpha", 1, "svc-a2"), // merges into existing "alpha" batch
	}

	batches, stats := MapLogsToBatchesWithOptions(nil, rls, MapOptions{})
	defer ReleaseBatches(batches)

	if stats.Accepted != 8 || stats.Rejected != 3 || stats.InvalidIndexRecords != 3 {
		t.Fatalf("stats = %+v, want Accepted=8 Rejected=3 InvalidIndexRecords=3", stats)
	}
	if !strings.Contains(stats.ErrorMessage, "invalid destination index") {
		t.Fatalf("ErrorMessage = %q", stats.ErrorMessage)
	}
	if len(batches) != 3 {
		t.Fatalf("len(batches) = %d, want 3", len(batches))
	}

	gotRows := make(map[string]int, len(batches))
	for _, ib := range batches {
		gotRows[ib.Index] = ib.Batch.Rows
		if ib.Index == "alpha" {
			if s := lookupString(t, ib.Batch, "source", 0); s != "svc-a" {
				t.Errorf("alpha row 0 source = %q, want svc-a", s)
			}
			if s := lookupString(t, ib.Batch, "source", 2); s != "svc-a2" {
				t.Errorf("alpha row 2 source = %q, want svc-a2", s)
			}
		}
	}
	wantRows := map[string]int{"alpha": 3, "beta": 4, "main": 1}
	for k, want := range wantRows {
		if gotRows[k] != want {
			t.Errorf("index %q rows = %d, want %d", k, gotRows[k], want)
		}
	}
}

func TestMapLogsToBatches_ScopeRoutingSplitsSameResourceCleanly(t *testing.T) {
	cfg := DefaultRoutingConfig()
	cfg.Rules = []RoutingRule{
		{Signal: SignalLogs, AttrKey: "scope.name", AttrValue: "gen_ai.*", Index: "genai"},
		{Signal: SignalLogs, AttrKey: "scope.name", AttrValue: "http.*", Index: "http-logs"},
	}
	router, err := NewRouter(cfg)
	if err != nil {
		t.Fatal(err)
	}

	// Single ResourceLogs with two ScopeLogs targeting different indexes.
	rls := []*logspb.ResourceLogs{{
		Resource: &resourcepb.Resource{Attributes: []*commonpb.KeyValue{
			kv("service.name", strVal("shared-svc")),
			kv("env", strVal("prod")),
		}},
		ScopeLogs: []*logspb.ScopeLogs{
			{
				Scope: &commonpb.InstrumentationScope{Name: "gen_ai.chat"},
				LogRecords: []*logspb.LogRecord{
					{Body: strVal("prompt"), Attributes: []*commonpb.KeyValue{kv("tokens", intVal(100))}},
				},
			},
			{
				Scope: &commonpb.InstrumentationScope{Name: "http.server"},
				LogRecords: []*logspb.LogRecord{
					{Body: strVal("GET /ok"), Attributes: []*commonpb.KeyValue{kv("status", intVal(200))}},
				},
			},
		},
	}}

	batches, stats := MapLogsToBatchesWithOptions(nil, rls, MapOptions{Router: router})
	defer ReleaseBatches(batches)

	if stats.Accepted != 2 || stats.Rejected != 0 || len(batches) != 2 {
		t.Fatalf("stats=%+v batches=%d", stats, len(batches))
	}
	for _, ib := range batches {
		if got := lookupString(t, ib.Batch, "resource.env", 0); got != "prod" {
			t.Errorf("index %q missing resource.env=prod, got %q", ib.Index, got)
		}
		if got := lookupString(t, ib.Batch, "source", 0); got != "shared-svc" {
			t.Errorf("index %q source=%q, want shared-svc", ib.Index, got)
		}
	}
}

func TestMapLogsToBatches_MaxIndexesPerRequestCap(t *testing.T) {
	rls := make([]*logspb.ResourceLogs, 0, 6)
	for i := range 5 {
		rls = append(rls, &logspb.ResourceLogs{
			Resource: &resourcepb.Resource{Attributes: []*commonpb.KeyValue{
				kv("lynx.index", strVal(fmt.Sprintf("tenant-%d", i))),
			}},
			ScopeLogs: []*logspb.ScopeLogs{{
				LogRecords: []*logspb.LogRecord{{Body: strVal("hello")}},
			}},
		})
	}
	// 6th resource targets tenant-0, which is already admitted and must still succeed.
	rls = append(rls, &logspb.ResourceLogs{
		Resource: &resourcepb.Resource{Attributes: []*commonpb.KeyValue{
			kv("lynx.index", strVal("tenant-0")),
		}},
		ScopeLogs: []*logspb.ScopeLogs{{
			LogRecords: []*logspb.LogRecord{{Body: strVal("second-for-0")}},
		}},
	})

	batches, stats := MapLogsToBatchesWithOptions(nil, rls, MapOptions{
		Shred:                shred.Options{},
		MaxIndexesPerRequest: 3,
	})
	defer ReleaseBatches(batches)

	if len(batches) != 3 {
		t.Fatalf("len(batches) = %d, want 3", len(batches))
	}
	if stats.Accepted != 4 || stats.IndexLimitRecords != 2 || stats.Rejected != 2 {
		t.Fatalf("stats = %+v, want Accepted=4 IndexLimitRecords=2 Rejected=2", stats)
	}
	if !strings.Contains(stats.ErrorMessage, "max indexes per request") {
		t.Fatalf("ErrorMessage = %q", stats.ErrorMessage)
	}
	if batches[0].Index != "tenant-0" || batches[0].Batch.Rows != 2 {
		t.Fatalf("tenant-0 batch = (%q, rows=%d), want (tenant-0, rows=2)", batches[0].Index, batches[0].Batch.Rows)
	}
}

func TestMapLogsToBatches_AuthorizeIndexMixedRejection(t *testing.T) {
	rls := []*logspb.ResourceLogs{
		{
			Resource: &resourcepb.Resource{Attributes: []*commonpb.KeyValue{kv("lynx.index", strVal("allowed"))}},
			ScopeLogs: []*logspb.ScopeLogs{{
				LogRecords: []*logspb.LogRecord{{Body: strVal("ok")}},
			}},
		},
		{
			Resource: &resourcepb.Resource{Attributes: []*commonpb.KeyValue{kv("lynx.index", strVal("denied"))}},
			ScopeLogs: []*logspb.ScopeLogs{{
				LogRecords: []*logspb.LogRecord{{Body: strVal("nope-1")}, {Body: strVal("nope-2")}},
			}},
		},
	}

	batches, stats := MapLogsToBatchesWithOptions(nil, rls, MapOptions{
		AuthorizeIndex: func(index string) bool { return index == "allowed" },
	})
	defer ReleaseBatches(batches)

	if len(batches) != 1 || batches[0].Index != "allowed" || batches[0].Batch.Rows != 1 {
		t.Fatalf("batches = %+v, want 1 batch for allowed", batches)
	}
	if stats.Accepted != 1 || stats.UnauthorizedRecords != 2 || stats.Rejected != 2 {
		t.Fatalf("stats = %+v, want Accepted=1 UnauthorizedRecords=2 Rejected=2", stats)
	}
}
