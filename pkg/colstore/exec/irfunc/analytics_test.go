package irfunc_test

import (
	"testing"

	"github.com/lynxbase/lynxdb/pkg/colstore/exec"
	"github.com/lynxbase/lynxdb/pkg/colstore/exec/irfunc"
	"github.com/lynxbase/lynxdb/pkg/ir"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

func evalIRFunc(t *testing.T, name string, args ...ir.Expr) exec.Value {
	t.Helper()
	f := ir.MustFunc(name)
	types := make([]ir.Type, len(args))
	for i, a := range args {
		types[i] = a.Type()
	}
	resType, err := f.Check(types)
	if err != nil {
		t.Fatalf("%s.Check failed: %v", name, err)
	}
	call := &ir.Call{Func: f, Args: args, T: resType}
	builder, ok := irfunc.Lookup(name)
	if !ok {
		t.Fatalf("irfunc.Lookup(%q) not found", name)
	}
	mk, err := builder(call, irfunc.Env{})
	if err != nil {
		t.Fatalf("builder(%q) failed: %v", name, err)
	}
	fn := mk()
	vals := make([]exec.Value, len(args))
	for i, a := range args {
		lit, ok := a.(*ir.Literal)
		if !ok {
			t.Fatalf("arg %d must be literal", i)
		}
		switch v := lit.V.(type) {
		case nil:
			vals[i] = exec.Value{Kind: vec.KindNull}
		case string:
			vals[i] = exec.Value{Kind: vec.KindString, Bytes: []byte(v)}
		case int64:
			vals[i] = exec.Value{Kind: vec.KindInt, Int: v}
		case float64:
			vals[i] = exec.Value{Kind: vec.KindFloat, Float: v}
		case bool:
			vals[i] = exec.Value{Kind: vec.KindBool, Bool: v}
		}
	}
	out, _ := fn(vals, nil)
	return out
}

func TestAnalyticsIRFuncs(t *testing.T) {
	if got := evalIRFunc(t, "starts_with", ir.StringLit("/api/v2/users"), ir.StringLit("/api/")); !got.Bool {
		t.Fatalf("starts_with = %+v, want true", got)
	}
	if got := evalIRFunc(t, "ends_with", ir.StringLit("app.example.com"), ir.StringLit(".com")); !got.Bool {
		t.Fatalf("ends_with = %+v, want true", got)
	}
	if got := evalIRFunc(t, "split_part", ir.StringLit("/api/v2/users"), ir.StringLit("/"), ir.IntLit(3)); string(got.Bytes) != "v2" {
		t.Fatalf("split_part(3) = %q, want v2", string(got.Bytes))
	}
	if got := evalIRFunc(t, "split_part", ir.StringLit("/api/v2/users"), ir.StringLit("/"), ir.IntLit(-1)); string(got.Bytes) != "users" {
		t.Fatalf("split_part(-1) = %q, want users", string(got.Bytes))
	}
	if got := evalIRFunc(t, "lpad", ir.StringLit("42"), ir.IntLit(5), ir.StringLit("0")); string(got.Bytes) != "00042" {
		t.Fatalf("lpad = %q, want 00042", string(got.Bytes))
	}
	if got := evalIRFunc(t, "lpad", ir.StringLit("42"), ir.IntLit(1<<62), ir.StringLit("0")); got.Kind != vec.KindNull {
		t.Fatalf("lpad overflow = %+v, want null", got)
	}
	if got := evalIRFunc(t, "rpad", ir.StringLit("hi"), ir.IntLit(5), ir.StringLit(".")); string(got.Bytes) != "hi..." {
		t.Fatalf("rpad = %q, want hi...", string(got.Bytes))
	}
	if got := evalIRFunc(t, "repeat", ir.StringLit("ab"), ir.IntLit(3)); string(got.Bytes) != "ababab" {
		t.Fatalf("repeat = %q, want ababab", string(got.Bytes))
	}
	if got := evalIRFunc(t, "repeat", ir.StringLit("ab"), ir.IntLit(1<<62)); got.Kind != vec.KindNull {
		t.Fatalf("repeat overflow = %+v, want null", got)
	}
	if got := evalIRFunc(t, "url_protocol", ir.StringLit("https://app.example.com:8443/v1/logs?k=v&x=2")); string(got.Bytes) != "https" {
		t.Fatalf("url_protocol = %q", string(got.Bytes))
	}
	if got := evalIRFunc(t, "url_host", ir.StringLit("https://app.example.com:8443/v1/logs?k=v")); string(got.Bytes) != "app.example.com" {
		t.Fatalf("url_host = %q", string(got.Bytes))
	}
	if got := evalIRFunc(t, "url_path", ir.StringLit("https://app.example.com:8443/v1/logs?k=v")); string(got.Bytes) != "/v1/logs" {
		t.Fatalf("url_path = %q", string(got.Bytes))
	}
	if got := evalIRFunc(t, "url_query", ir.StringLit("https://app.example.com/v1/logs?k=v&x=2")); string(got.Bytes) != "k=v&x=2" {
		t.Fatalf("url_query = %q", string(got.Bytes))
	}
	if got := evalIRFunc(t, "url_param", ir.StringLit("https://app.example.com/v1/logs?k=v&x=2"), ir.StringLit("x")); string(got.Bytes) != "2" {
		t.Fatalf("url_param = %q", string(got.Bytes))
	}
	if got := evalIRFunc(t, "is_ipv4", ir.StringLit("10.0.0.1")); !got.Bool {
		t.Fatalf("is_ipv4 = %+v", got)
	}
	if got := evalIRFunc(t, "is_ipv6", ir.StringLit("2001:db8::1")); !got.Bool {
		t.Fatalf("is_ipv6 = %+v", got)
	}
	if got := evalIRFunc(t, "is_private_ip", ir.StringLit("10.0.0.1")); !got.Bool {
		t.Fatalf("is_private_ip(10.0.0.1) = %+v", got)
	}
	if got := evalIRFunc(t, "is_private_ip", ir.StringLit("8.8.8.8")); got.Bool {
		t.Fatalf("is_private_ip(8.8.8.8) = %+v", got)
	}
	ipInt := evalIRFunc(t, "ipv4_to_int", ir.StringLit("192.168.1.1"))
	if ipInt.Int != 3232235777 {
		t.Fatalf("ipv4_to_int = %d, want 3232235777", ipInt.Int)
	}
	if got := evalIRFunc(t, "int_to_ipv4", ir.IntLit(ipInt.Int)); string(got.Bytes) != "192.168.1.1" {
		t.Fatalf("int_to_ipv4 = %q", string(got.Bytes))
	}
	if got := evalIRFunc(t, "width_bucket", ir.FloatLit(250), ir.FloatLit(0), ir.FloatLit(1000), ir.IntLit(4)); got.Int != 2 {
		t.Fatalf("width_bucket(250) = %d, want 2", got.Int)
	}
	if got := evalIRFunc(t, "width_bucket", ir.FloatLit(-5), ir.FloatLit(0), ir.FloatLit(1000), ir.IntLit(4)); got.Int != 0 {
		t.Fatalf("width_bucket(-5) = %d, want 0", got.Int)
	}
	if got := evalIRFunc(t, "width_bucket", ir.FloatLit(1000), ir.FloatLit(0), ir.FloatLit(1000), ir.IntLit(4)); got.Int != 5 {
		t.Fatalf("width_bucket(1000) = %d, want 5", got.Int)
	}
	if got := evalIRFunc(t, "format_bytes", ir.IntLit(1536*1024)); string(got.Bytes) != "1.50 MiB" {
		t.Fatalf("format_bytes = %q, want 1.50 MiB", string(got.Bytes))
	}
}
