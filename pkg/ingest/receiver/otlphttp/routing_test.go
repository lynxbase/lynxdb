package otlphttp

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/colstore/shred"
	"github.com/lynxbase/lynxdb/pkg/ingest/receiver/otlpcommon"
	logscollector "go.opentelemetry.io/proto/otlp/collector/logs/v1"
	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	logspb "go.opentelemetry.io/proto/otlp/logs/v1"
	resourcepb "go.opentelemetry.io/proto/otlp/resource/v1"
	"google.golang.org/protobuf/proto"
)

type panicOnReadBody struct {
	read bool
}

func (p *panicOnReadBody) Read([]byte) (int, error) {
	p.read = true
	return 0, errors.New("body should not be read")
}

func (p *panicOnReadBody) Close() error { return nil }

func TestHandler_FastFailInvalidHeaderBeforeDecode(t *testing.T) {
	submitCalls := 0
	r, err := New(Config{Listen: "127.0.0.1:0"}, func(_ context.Context, _ string, b *shred.Batch) (otlpcommon.SubmitBatchResult, error) {
		submitCalls++
		return otlpcommon.SubmitBatchResult{Accepted: b.Rows}, nil
	}, nil, nil)
	if err != nil {
		t.Fatal(err)
	}

	badHeaders := []string{
		"../etc",
		"BadUpper",
		"has space",
		".leading",
		"trailing.",
		"empty..segment",
		"",
	}
	for _, hdr := range badHeaders {
		t.Run("X-Lynx-Index="+hdr, func(t *testing.T) {
			body := &panicOnReadBody{}
			req := httptest.NewRequest(http.MethodPost, "/v1/logs", body)
			req.Header.Set("Content-Type", "application/x-protobuf")
			req.Header["X-Lynx-Index"] = []string{hdr}
			rr := httptest.NewRecorder()
			r.server.Handler.ServeHTTP(rr, req)

			if rr.Code != http.StatusBadRequest {
				t.Fatalf("status = %d, want 400 (body=%q)", rr.Code, rr.Body.String())
			}
			if body.read {
				t.Fatalf("body was read despite invalid X-Lynx-Index %q", hdr)
			}
		})
	}
	if submitCalls != 0 {
		t.Fatalf("submitCalls = %d, want 0", submitCalls)
	}
}

func TestHandler_RoutingPrecedenceAndFallbackHeader(t *testing.T) {
	routing := otlpcommon.DefaultRoutingConfig()
	routing.DefaultLogsIndex = "logs-def"
	routing.Rules = []otlpcommon.RoutingRule{
		{Signal: otlpcommon.SignalLogs, AttrKey: "service.namespace", AttrValue: "prod-*", Index: "prod-logs"},
		{Signal: otlpcommon.SignalLogs, AttrKey: "scope.name", AttrValue: "gen_ai.*", Index: "genai"},
	}

	var gotIndexes []string
	r, err := New(Config{
		Listen:  "127.0.0.1:0",
		Routing: &routing,
	}, func(_ context.Context, index string, b *shred.Batch) (otlpcommon.SubmitBatchResult, error) {
		gotIndexes = append(gotIndexes, index)
		return otlpcommon.SubmitBatchResult{Accepted: b.Rows}, nil
	}, nil, nil)
	if err != nil {
		t.Fatal(err)
	}

	makeBody := func(resAttrs []*commonpb.KeyValue, scopeName string) []byte {
		b, err := proto.Marshal(&logscollector.ExportLogsServiceRequest{
			ResourceLogs: []*logspb.ResourceLogs{{
				Resource: &resourcepb.Resource{Attributes: resAttrs},
				ScopeLogs: []*logspb.ScopeLogs{{
					Scope: &commonpb.InstrumentationScope{Name: scopeName},
					LogRecords: []*logspb.LogRecord{{
						Body: &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: "hi"}},
					}},
				}},
			}},
		})
		if err != nil {
			t.Fatal(err)
		}
		return b
	}

	send := func(headers map[string]string, body []byte) *httptest.ResponseRecorder {
		req := httptest.NewRequest(http.MethodPost, "/v1/logs", bytes.NewReader(body))
		req.Header.Set("Content-Type", "application/x-protobuf")
		for k, v := range headers {
			req.Header.Set(k, v)
		}
		rr := httptest.NewRecorder()
		r.server.Handler.ServeHTTP(rr, req)
		return rr
	}

	prodAttrs := []*commonpb.KeyValue{
		{Key: "service.namespace", Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: "prod-eu"}}},
		{Key: "lynx.index", Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: "attr-idx"}}},
	}

	// 1. X-Lynx-Index overrides X-Index, rules, and resource attributes.
	if rr := send(map[string]string{"X-Lynx-Index": "hdr-primary", "X-Index": "hdr-fallback"}, makeBody(prodAttrs, "gen_ai.chat")); rr.Code != http.StatusOK {
		t.Fatalf("status = %d", rr.Code)
	}
	// 2. X-Index fallback when X-Lynx-Index is absent and HeaderName is default.
	if rr := send(map[string]string{"X-Index": "hdr-fallback"}, makeBody(prodAttrs, "app")); rr.Code != http.StatusOK {
		t.Fatalf("status = %d", rr.Code)
	}
	// 3. Rule match on resource attribute prefix.
	if rr := send(nil, makeBody(prodAttrs, "app")); rr.Code != http.StatusOK {
		t.Fatalf("status = %d", rr.Code)
	}
	// 4. Rule match on scope.name.
	if rr := send(nil, makeBody(nil, "gen_ai.agent")); rr.Code != http.StatusOK {
		t.Fatalf("status = %d", rr.Code)
	}
	// 5. Resource attribute lynx.index.
	attrOnly := []*commonpb.KeyValue{
		{Key: "lynx.index", Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: "attr-idx"}}},
	}
	if rr := send(nil, makeBody(attrOnly, "app")); rr.Code != http.StatusOK {
		t.Fatalf("status = %d", rr.Code)
	}
	// 6. Default fallback.
	if rr := send(nil, makeBody(nil, "app")); rr.Code != http.StatusOK {
		t.Fatalf("status = %d", rr.Code)
	}

	want := []string{"hdr-primary", "hdr-fallback", "prod-logs", "genai", "attr-idx", "logs-def"}
	if strings.Join(gotIndexes, ",") != strings.Join(want, ",") {
		t.Fatalf("indexes = %v, want %v", gotIndexes, want)
	}
}

func TestHandler_CustomHeaderDisablesXIndexFallback(t *testing.T) {
	routing := otlpcommon.DefaultRoutingConfig()
	routing.HeaderName = "X-Tenant-Index"

	var gotIndex string
	r, err := New(Config{
		Listen:  "127.0.0.1:0",
		Routing: &routing,
	}, func(_ context.Context, index string, b *shred.Batch) (otlpcommon.SubmitBatchResult, error) {
		gotIndex = index
		return otlpcommon.SubmitBatchResult{Accepted: b.Rows}, nil
	}, nil, nil)
	if err != nil {
		t.Fatal(err)
	}

	req := httptest.NewRequest(http.MethodPost, "/v1/logs", strings.NewReader(`{"resourceLogs":[{"scopeLogs":[{"logRecords":[{"body":{"stringValue":"hi"}}]}]}]}`))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Index", "should-be-ignored")
	rr := httptest.NewRecorder()
	r.server.Handler.ServeHTTP(rr, req)
	if rr.Code != http.StatusOK || gotIndex != "main" {
		t.Fatalf("status=%d index=%q, want 200 and main", rr.Code, gotIndex)
	}
}

func TestHandler_AuthorizeIndexHeaderAndMixedResource(t *testing.T) {
	var submitted []string
	r, err := New(Config{
		Listen: "127.0.0.1:0",
		AuthorizeIndex: func(_ context.Context, index string) bool {
			return index == "allowed"
		},
	}, func(_ context.Context, index string, b *shred.Batch) (otlpcommon.SubmitBatchResult, error) {
		submitted = append(submitted, index)
		return otlpcommon.SubmitBatchResult{Accepted: b.Rows}, nil
	}, nil, nil)
	if err != nil {
		t.Fatal(err)
	}

	// Header-routed unauthorized fails with 403 before reading body.
	body := &panicOnReadBody{}
	req := httptest.NewRequest(http.MethodPost, "/v1/logs", body)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Lynx-Index", "denied")
	rr := httptest.NewRecorder()
	r.server.Handler.ServeHTTP(rr, req)
	if rr.Code != http.StatusForbidden || body.read {
		t.Fatalf("header authz: code=%d bodyRead=%v, want 403 and false", rr.Code, body.read)
	}

	// Mixed attribute-routed rejects unauthorized resource in PartialSuccess.
	mixed := `{"resourceLogs":[
		{"resource":{"attributes":[{"key":"lynx.index","value":{"stringValue":"allowed"}}]},"scopeLogs":[{"logRecords":[{"body":{"stringValue":"ok"}}]}]},
		{"resource":{"attributes":[{"key":"lynx.index","value":{"stringValue":"denied"}}]},"scopeLogs":[{"logRecords":[{"body":{"stringValue":"no1"}},{"body":{"stringValue":"no2"}}]}]}
	]}`
	req = httptest.NewRequest(http.MethodPost, "/v1/logs", io.NopCloser(strings.NewReader(mixed)))
	req.Header.Set("Content-Type", "application/json")
	rr = httptest.NewRecorder()
	r.server.Handler.ServeHTTP(rr, req)
	if rr.Code != http.StatusOK {
		t.Fatalf("mixed authz status = %d: %s", rr.Code, rr.Body.String())
	}
	if len(submitted) != 1 || submitted[0] != "allowed" {
		t.Fatalf("submitted = %v, want [allowed]", submitted)
	}
	if !strings.Contains(rr.Body.String(), `"rejectedLogRecords":"2"`) {
		t.Fatalf("expected 2 rejected records in PartialSuccess, got %s", rr.Body.String())
	}
}
