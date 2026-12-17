package exec

import (
	"bytes"
	"encoding/json"
	"math"
	"strings"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/colstore/variant"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

func encodeTestVariant(t testing.TB, raw string) []byte {
	t.Helper()
	var x any
	dec := json.NewDecoder(strings.NewReader(raw))
	dec.UseNumber()
	if err := dec.Decode(&x); err != nil {
		t.Fatalf("decode %s: %v", raw, err)
	}
	var dst []byte
	var enc func(v any)
	enc = func(v any) {
		switch tv := v.(type) {
		case nil:
			dst = variant.AppendNull(dst)
		case bool:
			dst = variant.AppendBool(dst, tv)
		case string:
			dst = variant.AppendString(dst, []byte(tv))
		case json.Number:
			if n, err := tv.Int64(); err == nil {
				dst = variant.AppendInt(dst, n)
			} else {
				f, _ := tv.Float64()
				dst = variant.AppendFloat(dst, f)
			}
		case []any:
			var mark int
			dst, mark = variant.BeginArray(dst)
			for _, e := range tv {
				enc(e)
			}
			dst = variant.End(dst, mark)
		case map[string]any:
			var mark int
			dst, mark = variant.BeginObject(dst)
			for k, e := range tv {
				dst = variant.AppendKey(dst, []byte(k))
				enc(e)
			}
			dst = variant.End(dst, mark)
		}
	}
	enc(x)

	return dst
}

func assertValEq(t *testing.T, label string, got, want Value) {
	t.Helper()
	if got.Kind != want.Kind {
		t.Fatalf("%s: kind = %v, want %v (got=%+v want=%+v)", label, got.Kind, want.Kind, got, want)
	}
	switch got.Kind {
	case vec.KindBool:
		if got.Bool != want.Bool {
			t.Fatalf("%s: bool = %v, want %v", label, got.Bool, want.Bool)
		}
	case vec.KindInt:
		if got.Int != want.Int {
			t.Fatalf("%s: int = %d, want %d", label, got.Int, want.Int)
		}
	case vec.KindFloat:
		if math.Float64bits(got.Float) != math.Float64bits(want.Float) {
			t.Fatalf("%s: float = %v, want %v", label, got.Float, want.Float)
		}
	case vec.KindString, vec.KindVariant:
		if !bytes.Equal(got.Bytes, want.Bytes) {
			t.Fatalf("%s: bytes = %q, want %q", label, got.Bytes, want.Bytes)
		}
	}
}

func TestParseJSONPath(t *testing.T) {
	t.Parallel()
	valid := []struct {
		raw   string
		steps []JSONPathStep
		wild  bool
	}{
		{"$", nil, false},
		{"", nil, false},
		{"$.a", []JSONPathStep{{Key: "a", IsKey: true}}, false},
		{"a", []JSONPathStep{{Key: "a", IsKey: true}}, false},
		{"$.commit.operation", []JSONPathStep{{Key: "commit", IsKey: true}, {Key: "operation", IsKey: true}}, false},
		{"$.b[1]", []JSONPathStep{{Key: "b", IsKey: true}, {Index: 1}}, false},
		{"$.b[-1].c", []JSONPathStep{{Key: "b", IsKey: true}, {Index: -1}, {Key: "c", IsKey: true}}, false},
		{"$.b[*]", []JSONPathStep{{Key: "b", IsKey: true}, {All: true}}, true},
		{"$.*", []JSONPathStep{{All: true}}, true},
		{"$['a.b']", []JSONPathStep{{Key: "a.b", IsKey: true}}, false},
		{`$["a fancy field"]`, []JSONPathStep{{Key: "a fancy field", IsKey: true}}, false},
		{"$.['a fancy field name']", []JSONPathStep{{Key: "a fancy field name", IsKey: true}}, false},
		{"$.['a.b.c']", []JSONPathStep{{Key: "a.b.c", IsKey: true}}, false},
		{"$.[0]", []JSONPathStep{{Index: 0}}, false},
		{"$.[*]", []JSONPathStep{{All: true}}, true},
		// Splunk SPL2 & spath curly-brace syntax
		{"{}", []JSONPathStep{{All: true}}, true},
		{"{0}", []JSONPathStep{{Index: 0}}, false},
		{"{2}", []JSONPathStep{{Index: 2}}, false},
		{"{-1}", []JSONPathStep{{Index: -1}}, false},
		{"{}.name", []JSONPathStep{{All: true}, {Key: "name", IsKey: true}}, true},
		{"{}.Bridges{}", []JSONPathStep{{All: true}, {Key: "Bridges", IsKey: true}, {All: true}}, true},
		{"{}.Bridges{}.name", []JSONPathStep{{All: true}, {Key: "Bridges", IsKey: true}, {All: true}, {Key: "name", IsKey: true}}, true},
		{"{2}.Bridges{0}", []JSONPathStep{{Index: 2}, {Key: "Bridges", IsKey: true}, {Index: 0}}, false},
		{"{2}.Bridges{0}.length", []JSONPathStep{{Index: 2}, {Key: "Bridges", IsKey: true}, {Index: 0}, {Key: "length", IsKey: true}}, false},
		{"a{}.b", []JSONPathStep{{Key: "a", IsKey: true}, {All: true}, {Key: "b", IsKey: true}}, true},
		{"a{0}.b", []JSONPathStep{{Key: "a", IsKey: true}, {Index: 0}, {Key: "b", IsKey: true}}, false},
		{"a{-1}.b", []JSONPathStep{{Key: "a", IsKey: true}, {Index: -1}, {Key: "b", IsKey: true}}, false},
	}
	for _, tc := range valid {
		got, ok := ParseJSONPath(tc.raw)
		if !ok {
			t.Fatalf("ParseJSONPath(%q) failed, want ok", tc.raw)
		}
		if got.Wildcard != tc.wild {
			t.Fatalf("ParseJSONPath(%q).Wildcard = %v, want %v", tc.raw, got.Wildcard, tc.wild)
		}
		if len(got.Steps) != len(tc.steps) {
			t.Fatalf("ParseJSONPath(%q).Steps = %+v, want %+v", tc.raw, got.Steps, tc.steps)
		}
		for i := range tc.steps {
			if got.Steps[i] != tc.steps[i] {
				t.Fatalf("ParseJSONPath(%q).Steps[%d] = %+v, want %+v", tc.raw, i, got.Steps[i], tc.steps[i])
			}
		}
	}

	invalid := []string{".", "$.", "$.a.", "$.a..b", "$.a[", "$.a[abc]", "{abc}", "{+1}", "[+1]", "$.a{0}b", "$['unclosed"}
	for _, raw := range invalid {
		if p, ok := ParseJSONPath(raw); ok {
			t.Fatalf("ParseJSONPath(%q) succeeded with %+v, want false", raw, p)
		}
	}
}

func TestScanJSONSplunkExamples(t *testing.T) {
	t.Parallel()
	// Splunk SPL2 json_extract documentation examples (cities array).
	cities := `[
		{"name": "London", "Bridges": [
			{"name": "Tower Bridge", "length": 801},
			{"name": "Millennium Bridge", "length": 1066}
		]},
		{"name": "Venice", "Bridges": [
			{"name": "Rialto Bridge", "length": 157},
			{"name": "Bridge of Sighs", "length": 36},
			{"name": "Ponte della Paglia"}
		]},
		{"name": "San Francisco", "Bridges": [
			{"name": "Golden Gate Bridge", "length": 8981},
			{"name": "Bay Bridge", "length": 23556}
		]}
	]`

	cases := []struct {
		paths []string
		want  Value
	}{
		{
			[]string{"{}"},
			Value{Kind: vec.KindString, Bytes: []byte(`[{"Bridges":[{"length":801,"name":"Tower Bridge"},{"length":1066,"name":"Millennium Bridge"}],"name":"London"},{"Bridges":[{"length":157,"name":"Rialto Bridge"},{"length":36,"name":"Bridge of Sighs"},{"name":"Ponte della Paglia"}],"name":"Venice"},{"Bridges":[{"length":8981,"name":"Golden Gate Bridge"},{"length":23556,"name":"Bay Bridge"}],"name":"San Francisco"}]`)},
		},
		{
			[]string{"{0}"},
			Value{Kind: vec.KindString, Bytes: []byte(`{"Bridges":[{"length":801,"name":"Tower Bridge"},{"length":1066,"name":"Millennium Bridge"}],"name":"London"}`)},
		},
		{
			[]string{"{2}"},
			Value{Kind: vec.KindString, Bytes: []byte(`{"Bridges":[{"length":8981,"name":"Golden Gate Bridge"},{"length":23556,"name":"Bay Bridge"}],"name":"San Francisco"}`)},
		},
		{
			[]string{"{}.name"},
			Value{Kind: vec.KindString, Bytes: []byte(`["London","Venice","San Francisco"]`)},
		},
		{
			[]string{"{}.Bridges{}"},
			Value{Kind: vec.KindString, Bytes: []byte(`[{"length":801,"name":"Tower Bridge"},{"length":1066,"name":"Millennium Bridge"},{"length":157,"name":"Rialto Bridge"},{"length":36,"name":"Bridge of Sighs"},{"name":"Ponte della Paglia"},{"length":8981,"name":"Golden Gate Bridge"},{"length":23556,"name":"Bay Bridge"}]`)},
		},
		{
			[]string{"{}.Bridges{}.name"},
			Value{Kind: vec.KindString, Bytes: []byte(`["Tower Bridge","Millennium Bridge","Rialto Bridge","Bridge of Sighs","Ponte della Paglia","Golden Gate Bridge","Bay Bridge"]`)},
		},
		{
			[]string{"{2}.Bridges{0}"},
			Value{Kind: vec.KindString, Bytes: []byte(`{"length":8981,"name":"Golden Gate Bridge"}`)},
		},
		{
			[]string{"{2}.Bridges{0}.length"},
			Value{Kind: vec.KindInt, Int: 8981},
		},
		{
			[]string{"{-1}.Bridges{-1}.name"},
			Value{Kind: vec.KindString, Bytes: []byte("Bay Bridge")},
		},
		{
			[]string{"{0}.name", "{2}.Bridges{0}.length", "{1}.Bridges{2}.length"},
			Value{Kind: vec.KindString, Bytes: []byte(`["London",8981,null]`)},
		},
	}

	varBuf := encodeTestVariant(t, cities)
	var ev JSONEvaluator
	for _, tc := range cases {
		spec := CompileJSONSpec(tc.paths, false)
		gotJSON, _ := ev.EvalSpec(spec, Value{Kind: vec.KindString, Bytes: []byte(cities)}, nil)
		assertValEq(t, "json "+strings.Join(tc.paths, ","), gotJSON, tc.want)

		gotVar, _ := ev.EvalSpec(spec, Value{Kind: vec.KindVariant, Bytes: varBuf}, nil)
		assertValEq(t, "variant "+strings.Join(tc.paths, ","), gotVar, tc.want)
	}

	// OpenSearch PPL examples: multi-path with wildcards.
	doc := `{"a": [{"b": 1}, {"b": 2}]}`
	for _, tc := range []struct {
		paths []string
		want  string
	}{
		{[]string{"a{}.b"}, `[1,2]`},
		{[]string{"a{}.b", "a{}"}, `[[1,2],[{"b":1},{"b":2}]]`},
		{[]string{"a{}.missing", "a{0}.b"}, `[null,1]`},
	} {
		spec := CompileJSONSpec(tc.paths, false)
		got, _ := ev.EvalSpec(spec, Value{Kind: vec.KindString, Bytes: []byte(doc)}, nil)
		assertValEq(t, strings.Join(tc.paths, ","), got, Value{Kind: vec.KindString, Bytes: []byte(tc.want)})
	}

	// Zero-path json_extract(json): converts JSON scalar to native type.
	zeroSpec := CompileJSONSpec(nil, false)
	for _, tc := range []struct {
		in   string
		want Value
	}{
		{`"hello"`, Value{Kind: vec.KindString, Bytes: []byte("hello")}},
		{`42`, Value{Kind: vec.KindInt, Int: 42}},
		{`3.5`, Value{Kind: vec.KindFloat, Float: 3.5}},
		{`true`, Value{Kind: vec.KindBool, Bool: true}},
		{`false`, Value{Kind: vec.KindBool, Bool: false}},
		{`null`, Value{Kind: vec.KindNull}},
		{`[1, 2]`, Value{Kind: vec.KindString, Bytes: []byte(`[1,2]`)}},
		{`{"b": 1, "a": 2}`, Value{Kind: vec.KindString, Bytes: []byte(`{"a":2,"b":1}`)}},
	} {
		got, _ := ev.EvalSpec(zeroSpec, Value{Kind: vec.KindString, Bytes: []byte(tc.in)}, nil)
		assertValEq(t, "zero-path "+tc.in, got, tc.want)
	}
}

func TestScanJSONEdgeCasesAndParity(t *testing.T) {
	t.Parallel()
	// Duplicate keys (top-level, nested, and wildcard), escapes, surrogates,
	// numbers, trailing syntax validation, and AsVariant mode.
	t.Run("duplicate_keys_last_wins", func(t *testing.T) {
		specs := []*JSONSpec{
			CompileJSONSpec([]string{"$.a"}, false),
			CompileJSONSpec([]string{"$.commit.op"}, false),
			CompileJSONSpec([]string{"$.commit.coll"}, false),
			CompileJSONSpec([]string{"$.commit"}, false),
		}
		trie := compileJSONTrie(specs)
		var sc jsonScratch
		doc := `{"a":1,"a":2,"commit":{"op":"create"},"commit":{"coll":"post"}}`
		vals, ok := sc.scanJSONPaths([]byte(doc), trie)
		if !ok {
			t.Fatal("scan failed")
		}
		assertValEq(t, "a", vals[0], Value{Kind: vec.KindInt, Int: 2})
		assertValEq(t, "commit.op", vals[1], Value{})
		assertValEq(t, "commit.coll", vals[2], Value{Kind: vec.KindString, Bytes: []byte("post")})
		assertValEq(t, "commit", vals[3], Value{Kind: vec.KindString, Bytes: []byte(`{"coll":"post"}`)})
	})

	t.Run("escapes_and_surrogates", func(t *testing.T) {
		doc := `{"k\u0065y":"line1\nline2\t\"quoted\"\\slash\/\u0041\uD83D\uDE00\uD800"}`
		specs := []*JSONSpec{
			CompileJSONSpec([]string{"$.key"}, false),
		}
		trie := compileJSONTrie(specs)
		var sc jsonScratch
		vals, ok := sc.scanJSONPaths([]byte(doc), trie)
		if !ok {
			t.Fatal("scan failed")
		}
		want := "line1\nline2\t\"quoted\"\\slash/A😀\uFFFD"
		assertValEq(t, "escaped", vals[0], Value{Kind: vec.KindString, Bytes: []byte(want)})
	})

	t.Run("numbers", func(t *testing.T) {
		doc := `{"i0":0,"neg":-9223372036854775808,"max":9223372036854775807,"big":9223372036854775808,"flt":1.0,"sci":1e3}`
		specs := []*JSONSpec{
			CompileJSONSpec([]string{"$.i0"}, false),
			CompileJSONSpec([]string{"$.neg"}, false),
			CompileJSONSpec([]string{"$.max"}, false),
			CompileJSONSpec([]string{"$.big"}, false),
			CompileJSONSpec([]string{"$.flt"}, false),
			CompileJSONSpec([]string{"$.sci"}, false),
		}
		trie := compileJSONTrie(specs)
		var sc jsonScratch
		vals, ok := sc.scanJSONPaths([]byte(doc), trie)
		if !ok {
			t.Fatal("scan failed")
		}
		assertValEq(t, "i0", vals[0], Value{Kind: vec.KindInt, Int: 0})
		assertValEq(t, "neg", vals[1], Value{Kind: vec.KindInt, Int: math.MinInt64})
		assertValEq(t, "max", vals[2], Value{Kind: vec.KindInt, Int: math.MaxInt64})
		assertValEq(t, "big", vals[3], Value{Kind: vec.KindFloat, Float: 9223372036854775808.0})
		assertValEq(t, "flt", vals[4], Value{Kind: vec.KindFloat, Float: 1.0})
		assertValEq(t, "sci", vals[5], Value{Kind: vec.KindFloat, Float: 1000.0})
	})

	t.Run("invalid_json_rejected", func(t *testing.T) {
		trie := compileJSONTrie([]*JSONSpec{CompileJSONSpec([]string{"$.a"}, false)})
		var sc jsonScratch
		bad := []string{
			``,
			`   `,
			`{"a":1} trailing`,
			`{"a":1, "b": bad}`,
			`{"a":1,}`,
			`{"a":1`,
			`{"a":01}`,
			`{"a":.5}`,
			`{"a":+1}`,
			`{"a":1.}`,
			`{"a":1e}`,
			`{"a":"raw` + "\n" + `newline"}`,
			`{"a":"\z"}`,
			`{"a":"\u123"}`,
			`{"\z":1}`,
			`[1,2,]`,
		}
		for _, doc := range bad {
			if _, ok := sc.scanJSONPaths([]byte(doc), trie); ok {
				t.Fatalf("expected invalid JSON to fail: %q", doc)
			}
		}
	})

	t.Run("as_variant_and_explicit_null", func(t *testing.T) {
		specs := []*JSONSpec{
			CompileLiteralKeyJSONSpec([]string{"c"}, true),
			CompileLiteralKeyJSONSpec([]string{"n"}, true),
			CompileLiteralKeyJSONSpec([]string{"missing"}, true),
			CompileLiteralKeyJSONSpec([]string{"obj"}, true),
		}
		trie := compileJSONTrie(specs)
		var sc jsonScratch
		vals, ok := sc.scanJSONPaths([]byte(`{"c":42,"n":null,"obj":{"b":2,"a":1}}`), trie)
		if !ok {
			t.Fatal("scan failed")
		}
		assertValEq(t, "c", vals[0], Value{Kind: vec.KindInt, Int: 42})
		assertValEq(t, "n", vals[1], Value{Kind: vec.KindNull})
		assertValEq(t, "missing", vals[2], Value{Kind: KindAny})
		if vals[3].Kind != vec.KindVariant {
			t.Fatalf("obj kind = %v, want KindVariant", vals[3].Kind)
		}
		gotJSON, err := variant.AppendJSON(nil, vals[3].Bytes)
		if err != nil {
			t.Fatal(err)
		}
		if string(gotJSON) != `{"a":1,"b":2}` {
			t.Fatalf("obj canonical JSON = %s, want {\"a\":1,\"b\":2}", gotJSON)
		}
	})

	t.Run("rest_overflow_lookup", func(t *testing.T) {
		var rest []byte
		rest, mark := variant.BeginObject(rest)
		rest = variant.AppendKey(rest, []byte("commit.op"))
		rest = variant.AppendString(rest, []byte("create"))
		rest = variant.AppendKey(rest, []byte("commit.meta"))
		var m2 int
		rest, m2 = variant.BeginObject(rest)
		rest = variant.AppendKey(rest, []byte("tags"))
		var m3 int
		rest, m3 = variant.BeginArray(rest)
		rest = variant.AppendString(rest, []byte("t0"))
		rest = variant.AppendString(rest, []byte("t1"))
		rest = variant.End(rest, m3)
		rest = variant.End(rest, m2)
		rest = variant.End(rest, mark)

		var sc jsonScratch
		v, ok := sc.scanVariantRestPath(rest, "commit.op", nil, false)
		if !ok {
			t.Fatal("commit.op not found in _rest")
		}
		assertValEq(t, "commit.op", v, Value{Kind: vec.KindString, Bytes: []byte("create")})

		v, ok = sc.scanVariantRestPath(rest, "commit.meta.tags", []JSONPathStep{{Index: -1}}, false)
		if !ok {
			t.Fatal("commit.meta.tags[-1] not found in _rest")
		}
		assertValEq(t, "commit.meta.tags[-1]", v, Value{Kind: vec.KindString, Bytes: []byte("t1")})

		v, ok = sc.scanVariantRestPath(rest, "commit.meta.tags", nil, false)
		if !ok {
			t.Fatal("commit.meta.tags not found in _rest")
		}
		assertValEq(t, "commit.meta.tags", v, Value{Kind: vec.KindString, Bytes: []byte(`["t0","t1"]`)})

		if _, ok := sc.scanVariantRestPath(rest, "commit.missing", nil, false); ok {
			t.Fatal("expected missing path to return false")
		}
	})
}

func TestScanJSONPathsZeroAlloc(t *testing.T) {
	doc := []byte(`{"did":"did:plc:abc1234567890","time_us":1732320000123456,"kind":"commit","commit":{"rev":"3lb2x","operation":"create","collection":"app.bsky.feed.post","rkey":"3lb2xyz","record":{"$type":"app.bsky.feed.post","createdAt":"2024-11-23T00:00:01.000Z","langs":["en"],"text":"hello world from bluesky stream test payload with extra skipped text"},"cid":"bafyreihash"}}`)
	specs := []*JSONSpec{
		CompileJSONSpec([]string{"$.kind"}, false),
		CompileJSONSpec([]string{"$.did"}, false),
		CompileJSONSpec([]string{"$.commit.operation"}, false),
		CompileJSONSpec([]string{"$.commit.collection"}, false),
	}
	trie := compileJSONTrie(specs)
	var sc jsonScratch
	// Warm up scratch buffers.
	if _, ok := sc.scanJSONPaths(doc, trie); !ok {
		t.Fatal("warmup failed")
	}
	allocs := testing.AllocsPerRun(1000, func() {
		vals, ok := sc.scanJSONPaths(doc, trie)
		if !ok || len(vals) != 4 || string(vals[2].Bytes) != "create" {
			t.Fatal("unexpected result")
		}
	})
	if allocs != 0 {
		t.Fatalf("scanJSONPaths allocated %.1f times per call, want 0", allocs)
	}

	varDoc := encodeTestVariant(t, string(doc))
	if _, ok := sc.scanVariantPaths(varDoc, trie); !ok {
		t.Fatal("variant warmup failed")
	}
	varAllocs := testing.AllocsPerRun(1000, func() {
		vals, ok := sc.scanVariantPaths(varDoc, trie)
		if !ok || len(vals) != 4 || string(vals[3].Bytes) != "app.bsky.feed.post" {
			t.Fatal("unexpected variant result")
		}
	})
	if varAllocs != 0 {
		t.Fatalf("scanVariantPaths allocated %.1f times per call, want 0", varAllocs)
	}
}

func TestScanJSONOptimizerEdgeCases(t *testing.T) {
	t.Parallel()
	t.Run("non_ascii_and_invalid_utf8_across_word_alignments", func(t *testing.T) {
		for pad := 0; pad < 10; pad++ {
			pbytes := make([]byte, pad)
			for i := range pbytes {
				pbytes[i] = 'a'
			}
			prefix := string(pbytes)
			// Invalid UTF-8 byte 0xff at every mod-8 alignment inside a string value
			// must be replaced with U+FFFD, matching encoding/json.
			doc := append([]byte(`{"k":"`+prefix), 0xff)
			doc = append(doc, []byte(`","ascii":"`+prefix+`","юникод":"привет"}`)...)
			specs := []*JSONSpec{
				CompileJSONSpec([]string{"$.k"}, false),
				CompileJSONSpec([]string{"$.ascii"}, false),
				CompileJSONSpec([]string{"$['юникод']"}, false),
			}
			trie := compileJSONTrie(specs)
			var sc jsonScratch
			vals, ok := sc.scanJSONPaths(doc, trie)
			if !ok {
				t.Fatalf("pad=%d: scanJSONPaths failed", pad)
			}
			assertValEq(t, "k", vals[0], Value{Kind: vec.KindString, Bytes: []byte(prefix + "\ufffd")})
			assertValEq(t, "ascii", vals[1], Value{Kind: vec.KindString, Bytes: []byte(prefix)})
			assertValEq(t, "unicode", vals[2], Value{Kind: vec.KindString, Bytes: []byte("привет")})
		}
	})

	t.Run("long_keys_empty_key_and_many_keys_map", func(t *testing.T) {
		lk := make([]byte, 72)
		lk[0], lk[1] = 'k', '_'
		for i := 2; i < len(lk); i++ {
			lk[i] = 'x'
		}
		longKey := string(lk)
		doc := []byte(`{"":"empty","k0":0,"k1":1,"k2":2,"k3":3,"k4":4,"k5":5,"k6":6,"k7":7,"k8":8,"k9":9,"` + longKey + `":"long","skip":"no"}`)
		paths := []string{"$['']", "$.k0", "$.k1", "$.k2", "$.k3", "$.k4", "$.k5", "$.k6", "$.k7", "$.k8", "$.k9", "$['" + longKey + "']"}
		specs := make([]*JSONSpec, len(paths))
		for i, p := range paths {
			specs[i] = CompileJSONSpec([]string{p}, false)
		}
		trie := compileJSONTrie(specs)
		var sc jsonScratch
		vals, ok := sc.scanJSONPaths(doc, trie)
		if !ok {
			t.Fatal("scanJSONPaths failed")
		}
		assertValEq(t, "empty", vals[0], Value{Kind: vec.KindString, Bytes: []byte("empty")})
		assertValEq(t, "k9", vals[10], Value{Kind: vec.KindInt, Int: 9})
		assertValEq(t, "long", vals[11], Value{Kind: vec.KindString, Bytes: []byte("long")})
	})

	t.Run("nested_duplicate_object_clears_previous_children", func(t *testing.T) {
		doc := []byte(`{"u":{"a":"old","b":"keep_no"},"u":{"b":"new"}}`)
		specs := []*JSONSpec{
			CompileJSONSpec([]string{"$.u.a"}, false),
			CompileJSONSpec([]string{"$.u.b"}, false),
		}
		trie := compileJSONTrie(specs)
		var sc jsonScratch
		vals, ok := sc.scanJSONPaths(doc, trie)
		if !ok {
			t.Fatal("scanJSONPaths failed")
		}
		assertValEq(t, "u.a", vals[0], Value{})
		assertValEq(t, "u.b", vals[1], Value{Kind: vec.KindString, Bytes: []byte("new")})
	})
}

func BenchmarkScanJSONPaths(b *testing.B) {
	smallDoc := []byte(`{"req_id":"req-000123","svc":"api-gw","status":200,"latency_ms":12.25,"ok":true,"user":{"id":"u-42","plan":"create","region":"us-east"},"headers":{"ua":"Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36","accept":"application/json","x_forwarded_for":"10.0.1.7","trace":"00-0000007b00000ee3-01"},"tags":["t1","t2","t3"],"debug":{"build":"2026.12.3","host":"node-023","pod":"pod-0123","pad":"abcdefghijklmnopqrstuvwxyz0123456789"}}`)
	specs := []*JSONSpec{
		CompileJSONSpec([]string{"$.svc"}, false),
		CompileJSONSpec([]string{"$.status"}, false),
		CompileJSONSpec([]string{"$.user.region"}, false),
		CompileJSONSpec([]string{"$.ok"}, false),
	}
	trie := compileJSONTrie(specs)
	var sc jsonScratch
	if _, ok := sc.scanJSONPaths(smallDoc, trie); !ok {
		b.Fatal("warmup failed")
	}
	b.SetBytes(int64(len(smallDoc)))
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, ok := sc.scanJSONPaths(smallDoc, trie); !ok {
			b.Fatal("scan failed")
		}
	}
}
