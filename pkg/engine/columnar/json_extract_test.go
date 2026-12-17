package columnar

import (
	"bytes"
	"context"
	"sort"
	"strings"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/colstore"
	"github.com/lynxbase/lynxdb/pkg/colstore/part"
	"github.com/lynxbase/lynxdb/pkg/colstore/shred"
	"github.com/lynxbase/lynxdb/pkg/query"
)

func tableOfMaxCols(t testing.TB, maxCols int, docs ...string) *colstore.Table {
	t.Helper()
	batch := shred.NewBatch(shred.Options{TimeField: "ts", MaxColumns: maxCols})
	for _, doc := range docs {
		if err := batch.AddJSON([]byte(doc), 0); err != nil {
			t.Fatal(err)
		}
	}
	var buf bytes.Buffer
	w := part.NewWriter(&buf, part.Options{})
	if err := w.WriteBatch(batch); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	p, err := part.Open(buf.Bytes())
	if err != nil {
		t.Fatal(err)
	}
	tbl := colstore.NewTable()
	if err := tbl.Apply([]*colstore.Handle{colstore.NewHandle(p, nil)}, nil); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(tbl.Close)

	return tbl
}

func checkColumnarAndAgree(t *testing.T, tables Tables, ppl string, wantColumnar bool, want []string) {
	t.Helper()
	compiled, err := query.Compile(ppl)
	if err != nil {
		t.Fatalf("compile %q: %v", ppl, err)
	}
	ctx := context.Background()
	colRes, err := Run(ctx, compiled.Plan, tables, Options{Now: testNow, Workers: 2})
	if err != nil {
		t.Fatalf("columnar %q: %v", ppl, err)
	}
	if colRes.Columnar != wantColumnar {
		t.Fatalf("%q: Columnar = %v, want %v", ppl, colRes.Columnar, wantColumnar)
	}
	rowRes, err := Run(ctx, compiled.Plan, tables, Options{Now: testNow, Workers: 1, rows: true})
	if err != nil {
		t.Fatalf("rows %q: %v", ppl, err)
	}
	gotCol := shownRows(colRes.Maps())
	gotRow := shownRows(rowRes.Maps())
	if !ordered(compiled.Plan.Root) {
		sort.Strings(gotCol)
		sort.Strings(gotRow)
	}
	if strings.Join(gotCol, "\n") != strings.Join(gotRow, "\n") {
		t.Fatalf("%q disagreed between columnar and row ops:\n  columnar:\n    %s\n  row ops:\n    %s",
			ppl, strings.Join(gotCol, "\n    "), strings.Join(gotRow, "\n    "))
	}
	if want != nil {
		w := append([]string(nil), want...)
		if !ordered(compiled.Plan.Root) {
			sort.Strings(w)
		}
		if strings.Join(gotCol, "\n") != strings.Join(w, "\n") {
			t.Fatalf("%q:\n  got:\n    %s\n  want:\n    %s",
				ppl, strings.Join(gotCol, "\n    "), strings.Join(w, "\n    "))
		}
	}
}

func TestJSONExtractAndSpathColumnarEndToEnd(t *testing.T) {
	t.Parallel()
	const cities = `[{"Name":"San Francisco","Bridges":[{"name":"Golden Gate","length":8981},{"name":"Bay Bridge","length":23556}]},{"Name":"Seattle","Bridges":[{"name":"Tacoma Narrows","length":5979}]},{"Name":"New York","Bridges":[{"name":"Brooklyn","length":6016},{"name":"Manhattan","length":6855},{"name":"Williamsburg","length":7308}]}]`
	tables := testTables{
		"docs": tableOf(t,
			`{"ts":1700000001,"id":1,"cities":`+`"`+strings.ReplaceAll(cities, `"`, `\"`)+`"`+`,"payload":"{\"user\":{\"name\":\"alice\",\"age\":30},\"tags\":[\"go\",\"db\"],\"opt\":null,\"active\":true,\"a fancy field name\":\"fancy\",\"a.b.c\":\"dotted\"}","commit":{"op":"create","seq":1,"tags":["t0","t1"],"opt":null}}`,
			`{"ts":1700000002,"id":2,"payload":"{\"user\":{\"name\":\"bob\",\"age\":25},\"tags\":[\"rust\"],\"opt\":\"yes\",\"active\":false,\"dup\":\"x\",\"dup\":\"y\"}","commit":{"op":"delete","seq":2,"tags":["only"],"sub":"{\"k\":1}"}}`,
			`{"ts":1700000003,"id":3,"payload":"not-valid-json","commit":{}}`,
			`{"ts":1700000004,"id":4,"payload":"{\"user\":{\"name\":\"carol\"}} trailing","commit":"{\"op\":\"from_str\",\"seq\":9}"}`,
			`{"ts":1700000005,"id":5,"payload":"42","commit":null}`,
		),
	}

	// Splunk SPL2 json_extract examples + zero-path + multi-path.
	splunkCases := []struct {
		name string
		ppl  string
		want []string
	}{
		{
			name: "splunk_cities_all_names",
			ppl:  `source=docs | where id = 1 | eval v = json_extract(cities, '{}.Name') | fields v`,
			want: []string{`v=string:["San Francisco","Seattle","New York"]`},
		},
		{
			name: "splunk_cities_index_and_bridge",
			ppl:  `source=docs | where id = 1 | eval v = json_extract(cities, '{2}.Bridges{0}.length') | fields v`,
			want: []string{`v=int:6016`},
		},
		{
			name: "splunk_cities_negative_index",
			ppl:  `source=docs | where id = 1 | eval v = json_extract(cities, '{-1}.Bridges{-1}.name') | fields v`,
			want: []string{`v=string:Williamsburg`},
		},
		{
			name: "splunk_cities_multi_path",
			ppl:  `source=docs | where id = 1 | eval v = json_extract(cities, '{0}.Name', '{2}.Bridges{1}.name') | fields v`,
			want: []string{`v=string:["San Francisco","Manhattan"]`},
		},
		{
			name: "splunk_cities_nested_wildcards",
			ppl:  `source=docs | where id = 1 | eval v = json_extract(cities, '{}.Bridges{}.name') | fields v`,
			want: []string{`v=string:["Golden Gate","Bay Bridge","Tacoma Narrows","Brooklyn","Manhattan","Williamsburg"]`},
		},
		{
			name: "zero_path_json_extract",
			ppl:  `source=docs | where id = 5 | eval v = json_extract(payload) | fields v`,
			want: []string{`v=int:42`},
		},
		{
			name: "duplicate_key_last_wins_and_trailing_invalid",
			ppl:  `source=docs | eval d = json_extract(payload, '$.dup'), u = json_extract(payload, '$.user.name') | sort id | fields id, d, u`,
			want: []string{
				`d=null:<null> id=int:1 u=string:alice`,
				`d=string:y id=int:2 u=string:bob`,
				`d=null:<null> id=int:3 u=null:<null>`,
				`d=null:<null> id=int:4 u=null:<null>`,
				`d=null:<null> id=int:5 u=null:<null>`,
			},
		},
	}
	for _, tc := range splunkCases {
		t.Run(tc.name, func(t *testing.T) {
			checkColumnarAndAgree(t, tables, tc.ppl, true, tc.want)
		})
	}

	// spath with explicit path= and auto-extract (no path=) must execute columnar
	// and match row operators, including null-vs-missing and nested variant types.
	spathCases := []struct {
		name string
		ppl  string
		want []string
	}{
		{
			name: "spath_explicit_paths_coalesced",
			ppl:  `source=docs | where id <= 2 | spath input=payload path=user.name output=name | spath input=payload path=tags{0} output=first_tag | spath input=payload path=tags{} output=all_tags | sort id | fields id, name, first_tag, all_tags`,
			want: []string{
				`all_tags=string:["go","db"] first_tag=string:go id=int:1 name=string:alice`,
				`all_tags=string:["rust"] first_tag=string:rust id=int:2 name=string:bob`,
			},
		},
		{
			name: "spath_quoted_keys",
			ppl:  `source=docs | where id = 1 | spath output=a input=payload "['a fancy field name']" | spath output=b input=payload "['a.b.c']" | fields a, b`,
			want: []string{`a=string:fancy b=string:dotted`},
		},
		{
			name: "spath_auto_extract_fields_null_vs_missing_and_variants",
			ppl:  `source=docs | spath input=payload output=doc | sort id | fields id, doc.user.name, doc.user.age, doc.opt, doc.active, doc.tags`,
			want: []string{
				`doc.active=bool:true doc.opt=null:<null> doc.tags=array:[string:go,string:db] doc.user.age=int:30 doc.user.name=string:alice id=int:1`,
				`doc.active=bool:false doc.opt=string:yes doc.tags=array:[string:rust] doc.user.age=int:25 doc.user.name=string:bob id=int:2`,
				`id=int:3`,
				`id=int:4`,
				`id=int:5`,
			},
		},
		{
			name: "spath_auto_extract_chained_member_and_typeof",
			ppl:  `source=docs | where id <= 2 | spath input=payload output=doc | eval u = doc.user, t_user = typeof(doc.user), t_tags = typeof(doc.tags) | sort id | fields id, u.name, t_user, t_tags`,
			want: []string{
				`id=int:1 t_tags=string:array t_user=string:object u.name=string:alice`,
				`id=int:2 t_tags=string:array t_user=string:object u.name=string:bob`,
			},
		},
		{
			name: "spath_auto_extract_where_and_stats",
			ppl:  `source=docs | spath input=payload | where isnotnull(payload.user.name) | stats count() as n, sum(payload.user.age) as total_age by payload.active`,
			want: []string{
				`n=int:1 payload.active=bool:false total_age=int:25`,
				`n=int:1 payload.active=bool:true total_age=int:30`,
			},
		},
	}
	for _, tc := range spathCases {
		t.Run(tc.name, func(t *testing.T) {
			checkColumnarAndAgree(t, tables, tc.ppl, true, tc.want)
		})
	}

	// Shredded object column json_extract must execute columnar and match row ops.
	shredCases := []struct {
		name string
		ppl  string
		want []string
	}{
		{
			name: "shredded_leaves_mixed_and_tail_index",
			ppl:  `source=docs | eval op = json_extract(commit, '$.op'), seq = json_extract(commit, '$.seq'), t0 = json_extract(commit, '$.tags[0]'), tlast = json_extract(commit, '$.tags[-1]'), opt = json_extract(commit, '$.opt'), subk = json_extract(commit, '$.sub.k'), miss = json_extract(commit, '$.none') | sort id | fields id, op, seq, t0, tlast, opt, subk, miss`,
			want: []string{
				`id=int:1 miss=null:<null> op=string:create opt=null:<null> seq=int:1 subk=null:<null> t0=string:t0 tlast=string:t1`,
				`id=int:2 miss=null:<null> op=string:delete opt=null:<null> seq=int:2 subk=null:<null> t0=string:only tlast=string:only`,
				`id=int:3 miss=null:<null> op=null:<null> opt=null:<null> seq=null:<null> subk=null:<null> t0=null:<null> tlast=null:<null>`,
				`id=int:4 miss=null:<null> op=string:from_str opt=null:<null> seq=int:9 subk=null:<null> t0=null:<null> tlast=null:<null>`,
				`id=int:5 miss=null:<null> op=null:<null> opt=null:<null> seq=null:<null> subk=null:<null> t0=null:<null> tlast=null:<null>`,
			},
		},
		{
			name: "shredded_where_and_stats",
			ppl:  `source=docs | eval op = json_extract(commit, '$.op') | where op != 'delete' | stats count() as n by op`,
			want: []string{
				`n=int:1 op=string:create`,
				`n=int:1 op=string:from_str`,
			},
		},
	}
	for _, tc := range shredCases {
		t.Run(tc.name, func(t *testing.T) {
			checkColumnarAndAgree(t, tables, tc.ppl, true, tc.want)
		})
	}

	// Shredded object with _rest overflow must execute columnar and match row ops.
	t.Run("shredded_rest_overflow", func(t *testing.T) {
		restTables := testTables{
			"over": tableOfMaxCols(t, 3,
				`{"ts":1700000001,"id":1,"commit":{"op":"create","extra":"e1","meta":{"k":"m1","tags":["x","y"]}},"other":{"a":10}}`,
				`{"ts":1700000002,"id":2,"commit":{"op":"delete","extra":"e2","meta":{"k":"m2","tags":["z"]}},"other":{"a":20}}`,
				`{"ts":1700000003,"id":3,"commit":{"op":"update","meta":{"k":"m3"}},"other":{"a":30}}`,
			),
		}
		checkColumnarAndAgree(t, restTables,
			`source=over | eval op = json_extract(commit, '$.op'), extra = json_extract(commit, '$.extra'), mk = json_extract(commit, '$.meta.k'), mobj = json_extract(commit, '$.meta'), tlast = json_extract(commit, '$.meta.tags[-1]'), oa = json_extract(other, '$.a') | sort id | fields id, op, extra, mk, mobj, tlast, oa`,
			true,
			[]string{
				`extra=string:e1 id=int:1 mk=string:m1 mobj=string:{"k":"m1","tags":["x","y"]} oa=int:10 op=string:create tlast=string:y`,
				`extra=string:e2 id=int:2 mk=string:m2 mobj=string:{"k":"m2","tags":["z"]} oa=int:20 op=string:delete tlast=string:z`,
				`extra=null:<null> id=int:3 mk=string:m3 mobj=string:{"k":"m3"} oa=int:30 op=string:update tlast=null:<null>`,
			},
		)
	})
}
