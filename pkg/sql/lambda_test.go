package sql_test

import (
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/lynxbase/lynxdb/pkg/colstore"
	"github.com/lynxbase/lynxdb/pkg/query"
	"github.com/lynxbase/lynxdb/pkg/sql"
)

func buildTraceLambdaDataset(t *testing.T) (*memTables, time.Time) {
	t.Helper()
	base := time.Date(2026, 3, 15, 12, 0, 0, 0, time.UTC)

	traceDocs := []string{
		`{"id":1,"trace_id":"tr-1","service":"checkout","sla_ms":100,"durations":[40,180,95,250],"tags":["env:prod","err_timeout","retry",""],"kleene":[1,null,3],"all_even":[2,4,6],"even_with_null":[2,null,4],"matrix":[[1,-2,3],[0,4],[-1,-5]],"events":[{"name":"start","status":200,"meta":{"tier":"edge","http.status":200}},{"name":"exception","status":503,"message":"upstream timeout","meta":{"tier":"db","http.status":503}},{"name":"retry","status":500,"message":"second failure","meta":{"tier":"db","http.status":500}}],"spans":[{"name":"gateway","duration_ms":45.5,"tags":["http","debug"]},{"name":"postgres","duration_ms":210.0,"tags":["db","slow"]},{"name":"redis","duration_ms":45.5,"tags":["cache"]},{"name":" orphan ","duration_ms":null,"tags":[]}]}`,
		`{"id":2,"trace_id":"tr-2","service":"payment","sla_ms":50,"durations":[10,25,45],"tags":["env:prod","ok"],"kleene":[1,null,2],"all_even":[2,3,null],"even_with_null":[1,null,3],"matrix":[[],[10,20]],"events":[{"name":"auth","status":200,"meta":{"tier":"edge","http.status":200}},{"name":"charge","status":201,"meta":{"tier":"core","http.status":201}}],"spans":[{"name":"card","duration_ms":30.0,"tags":["pci"]},{"name":"ledger","duration_ms":15.0,"tags":["db"]}]}`,
		`{"id":3,"trace_id":"tr-3","service":"checkout","sla_ms":100,"durations":[],"tags":[],"kleene":[],"all_even":[],"even_with_null":[],"matrix":[],"events":[],"spans":[]}`,
		`{"id":4,"trace_id":"tr-4","service":"inventory","sla_ms":80,"durations":null,"tags":"not-an-array","kleene":[1,2],"all_even":null,"even_with_null":42,"matrix":null,"events":null,"spans":null}`,
	}
	traceTimes := make([]time.Time, len(traceDocs))
	for i := range traceDocs {
		traceTimes[i] = base.Add(time.Duration(i) * time.Minute)
	}

	envDocs := []string{
		`{"env_tag":"env:prod","region":"us-east-1"}`,
		`{"env_tag":"env:staging","region":"eu-west-1"}`,
	}
	envTimes := []time.Time{base, base.Add(time.Second)}

	return &memTables{
		tables: map[string]*colstore.Table{
			"traces": buildTableFromJSON(t, traceDocs, traceTimes),
			"envs":   buildTableFromJSON(t, envDocs, envTimes),
		},
	}, base.Add(time.Hour)
}

func TestSQLLambdaAllFunctionsAndAliases(t *testing.T) {
	tables, now := buildTraceLambdaDataset(t)
	defer tables.Close()

	t.Run("filter_duckdb_and_clickhouse", func(t *testing.T) {
		rows := runSQLQuery(t, `
			SELECT
				id,
				array_filter(durations, d -> d > sla_ms) AS over_sla,
				list_filter(tags, (t) -> t ~ '^err_|^retry') AS err_tags,
				arrayFilter(t -> t != '', tags) AS non_empty_tags,
				array_filter(kleene, x -> x > 2) AS kleene_gt2
			FROM traces
			ORDER BY id
		`, tables, now)
		if len(rows) != 4 {
			t.Fatalf("got %d rows, want 4", len(rows))
		}
		if fmt.Sprint(rows[0]["over_sla"]) != "[180 250]" {
			t.Fatalf("row 1 over_sla = %v, want [180 250]", rows[0]["over_sla"])
		}
		if fmt.Sprint(rows[0]["err_tags"]) != "[err_timeout retry]" {
			t.Fatalf("row 1 err_tags = %v, want [err_timeout retry]", rows[0]["err_tags"])
		}
		if fmt.Sprint(rows[0]["non_empty_tags"]) != "[env:prod err_timeout retry]" {
			t.Fatalf("row 1 non_empty_tags = %v", rows[0]["non_empty_tags"])
		}
		// NULL elements where predicate is NULL must be excluded.
		if fmt.Sprint(rows[0]["kleene_gt2"]) != "[3]" {
			t.Fatalf("row 1 kleene_gt2 = %v, want [3]", rows[0]["kleene_gt2"])
		}
		// Empty array -> [].
		if fmt.Sprint(rows[2]["over_sla"]) != "[]" {
			t.Fatalf("row 3 empty array filter = %v, want []", rows[2]["over_sla"])
		}
		// NULL array and non-array scalar ("not-an-array") -> NULL (omitted or nil in JSON).
		if rows[3]["over_sla"] != nil || rows[3]["non_empty_tags"] != nil {
			t.Fatalf("row 4 null/non-array filter = %v / %v, want nil", rows[3]["over_sla"], rows[3]["non_empty_tags"])
		}
	})

	t.Run("transform_1arg_2arg_and_member_access", func(t *testing.T) {
		rows := runSQLQuery(t, `
			SELECT
				id,
				array_transform(events, e -> e->>'name') AS names_arrow,
				array_map(events, e -> e.name) AS names_dot,
				list_transform(events, e -> e.meta.tier) AS tiers_dot,
				list_apply(events, e -> e->'meta'->>'tier') AS tiers_chain,
				transform(events, e -> e.meta."http.status") AS http_statuses,
				arrayMap((d, i) -> d + i * 10, durations) AS indexed_durs,
				array_transform(tags, t -> 'tag_' || t) AS prefixed
			FROM traces
			WHERE id <= 3
			ORDER BY id
		`, tables, now)
		if fmt.Sprint(rows[0]["names_arrow"]) != "[start exception retry]" ||
			fmt.Sprint(rows[0]["names_dot"]) != "[start exception retry]" {
			t.Fatalf("names mismatch: arrow=%v dot=%v", rows[0]["names_arrow"], rows[0]["names_dot"])
		}
		if fmt.Sprint(rows[0]["tiers_dot"]) != "[edge db db]" ||
			fmt.Sprint(rows[0]["tiers_chain"]) != "[edge db db]" {
			t.Fatalf("tiers mismatch: dot=%v chain=%v", rows[0]["tiers_dot"], rows[0]["tiers_chain"])
		}
		if fmt.Sprint(rows[0]["http_statuses"]) != "[200 503 500]" {
			t.Fatalf("quoted dotted key http_statuses = %v, want [200 503 500]", rows[0]["http_statuses"])
		}
		// 0-based index: [40+0, 180+10, 95+20, 250+30] = [40, 190, 115, 280].
		if fmt.Sprint(rows[0]["indexed_durs"]) != "[40 190 115 280]" {
			t.Fatalf("indexed_durs = %v, want [40 190 115 280]", rows[0]["indexed_durs"])
		}
		if fmt.Sprint(rows[1]["prefixed"]) != "[tag_env:prod tag_ok]" {
			t.Fatalf("prefixed = %v, want [tag_env:prod tag_ok]", rows[1]["prefixed"])
		}
		if fmt.Sprint(rows[2]["names_dot"]) != "[]" {
			t.Fatalf("empty transform = %v, want []", rows[2]["names_dot"])
		}
	})

	t.Run("kleene_quantifiers_exists_all_none", func(t *testing.T) {
		rows := runSQLQuery(t, `
			SELECT
				id,
				array_exists(kleene, x -> x = 3) AS ex_hit_after_null,
				list_any(kleene, x -> x = 99) AS ex_miss_with_null,
				any_match(kleene, x -> x = 99) AS any_match_alias,
				arrayExists(e -> e->>'name' = 'exception', events) AS has_exc,
				array_all(all_even, x -> x % 2 = 0) AS all_ev,
				forall(even_with_null, x -> x % 2 = 0) AS forall_ev_null,
				list_all(all_even, x -> x % 2 = 0) AS list_all_ev,
				all_match(all_even, x -> x % 2 = 0) AS all_match_ev,
				arrayAll(x -> x > 0, durations) AS ch_all_pos,
				array_none(kleene, x -> x = 3) AS none_hit,
				none_match(kleene, x -> x = 99) AS none_miss_with_null
			FROM traces
			ORDER BY id
		`, tables, now)

		// Row 1: kleene=[1,null,3], all_even=[2,4,6], even_with_null=[2,null,4]
		if rows[0]["ex_hit_after_null"] != true || rows[0]["ex_miss_with_null"] != nil || rows[0]["any_match_alias"] != nil {
			t.Fatalf("row 1 exists Kleene = %+v", rows[0])
		}
		if rows[0]["has_exc"] != true || rows[0]["all_ev"] != true || rows[0]["forall_ev_null"] != nil {
			t.Fatalf("row 1 all Kleene = %+v", rows[0])
		}
		if rows[0]["none_hit"] != false || rows[0]["none_miss_with_null"] != nil {
			t.Fatalf("row 1 none Kleene = %+v", rows[0])
		}

		// Row 2: kleene=[1,null,2], all_even=[2,3,null] (short-circuits FALSE on 3!), even_with_null=[1,null,3] (FALSE on 1)
		if rows[1]["has_exc"] != false || rows[1]["all_ev"] != false || rows[1]["forall_ev_null"] != false {
			t.Fatalf("row 2 short-circuit FALSE = %+v", rows[1])
		}

		// Row 3: empty arrays -> exists=FALSE, all=TRUE, none=TRUE
		if rows[2]["has_exc"] != false || rows[2]["all_ev"] != true || rows[2]["ch_all_pos"] != true || rows[2]["none_hit"] != true {
			t.Fatalf("row 3 empty array quantifiers = %+v", rows[2])
		}

		// Row 4: kleene=[1,2] (no null -> exists=FALSE, none=TRUE); all_even=null -> NULL; even_with_null=42 (non-array) -> NULL
		if rows[3]["ex_miss_with_null"] != false || rows[3]["none_miss_with_null"] != true {
			t.Fatalf("row 4 non-null array miss = %+v", rows[3])
		}
		if rows[3]["all_ev"] != nil || rows[3]["forall_ev_null"] != nil || rows[3]["has_exc"] != nil {
			t.Fatalf("row 4 null/non-array quantifiers = %+v", rows[3])
		}
	})

	t.Run("reduce_3arg_and_4arg_finisher", func(t *testing.T) {
		rows := runSQLQuery(t, `
			SELECT
				id,
				array_reduce(spans, 0.0, (acc, s) -> acc + coalesce((s->>'duration_ms')::FLOAT, 0.0)) AS total_span_ms,
				list_reduce(durations, 0, (acc, d) -> acc + d, acc -> acc * 2) AS doubled_sum,
				reduce(tags, 'tags:', (acc, t) -> CASE WHEN t = '' THEN acc ELSE acc || '/' || t END) AS joined_tags
			FROM traces
			ORDER BY id
		`, tables, now)
		if math.Abs(rows[0]["total_span_ms"].(float64)-301.0) > 1e-6 {
			t.Fatalf("row 1 total_span_ms = %v, want 301.0", rows[0]["total_span_ms"])
		}
		// (40 + 180 + 95 + 250) * 2 = 1130
		if rows[0]["doubled_sum"] != float64(1130) {
			t.Fatalf("row 1 doubled_sum = %v, want 1130", rows[0]["doubled_sum"])
		}
		if rows[0]["joined_tags"] != "tags:/env:prod/err_timeout/retry" {
			t.Fatalf("row 1 joined_tags = %v", rows[0]["joined_tags"])
		}
		// Empty array returns init / finish(init).
		if rows[2]["total_span_ms"] != float64(0) || rows[2]["doubled_sum"] != float64(0) || rows[2]["joined_tags"] != "tags:" {
			t.Fatalf("row 3 empty reduce = %+v", rows[2])
		}
		// NULL / non-array returns NULL.
		if rows[3]["total_span_ms"] != nil || rows[3]["doubled_sum"] != nil || rows[3]["joined_tags"] != nil {
			t.Fatalf("row 4 null/non-array reduce = %+v", rows[3])
		}
	})

	t.Run("count_first_first_index_and_sort_by", func(t *testing.T) {
		rows := runSQLQuery(t, `
			SELECT
				id,
				array_count(events, e -> (e->>'status')::INT >= 500) AS err_cnt,
				arrayCount(x -> x > 1, kleene) AS kleene_cnt,
				array_first(events, e -> e.name = 'exception')->>'message' AS first_err_msg,
				arrayFirst(d -> d > 100, durations) AS first_slow_dur,
				array_first_index(events, e -> (e->>'status')::INT >= 500) AS first_err_idx,
				arrayFirstIndex(d -> d > 1000, durations) AS missing_idx,
				array_transform(array_sort_by(spans, s -> (s->>'duration_ms')::FLOAT), s -> s.name) AS spans_asc,
				array_transform(array_sort_by(spans, s -> (s->>'duration_ms')::FLOAT, true), s -> s.name) AS spans_desc,
				array_sort(durations, d -> -d) AS durs_key_desc,
				arraySort(d -> -d, durations) AS ch_durs_key_desc,
				arraySort(durations) AS ch_durs_asc,
				arrayReverseSort(durations) AS ch_durs_rev,
				array_transform(arrayReverseSort(s -> (s->>'duration_ms')::FLOAT, spans), s -> s.name) AS ch_spans_desc
			FROM traces
			ORDER BY id
		`, tables, now)

		// Row 1: 2 error events (503 at 1-based idx 2, 500 at idx 3).
		if rows[0]["err_cnt"] != float64(2) || rows[0]["kleene_cnt"] != float64(1) {
			t.Fatalf("row 1 counts = %v / %v", rows[0]["err_cnt"], rows[0]["kleene_cnt"])
		}
		if rows[0]["first_err_msg"] != "upstream timeout" || rows[0]["first_slow_dur"] != float64(180) {
			t.Fatalf("row 1 array_first = %v / %v", rows[0]["first_err_msg"], rows[0]["first_slow_dur"])
		}
		if rows[0]["first_err_idx"] != float64(2) || rows[0]["missing_idx"] != float64(0) {
			t.Fatalf("row 1 array_first_index = %v / %v", rows[0]["first_err_idx"], rows[0]["missing_idx"])
		}
		// Tie stability + NULL key last: gateway (45.5), redis (45.5), postgres (210.0), " orphan " (null).
		if fmt.Sprint(rows[0]["spans_asc"]) != "[gateway redis postgres  orphan ]" {
			t.Fatalf("row 1 spans_asc = %v, want [gateway redis postgres  orphan ]", rows[0]["spans_asc"])
		}
		// Descending: postgres (210.0), gateway (45.5), redis (45.5) [stable tie!], " orphan " (null last!).
		if fmt.Sprint(rows[0]["spans_desc"]) != "[postgres gateway redis  orphan ]" ||
			fmt.Sprint(rows[0]["ch_spans_desc"]) != "[postgres gateway redis  orphan ]" {
			t.Fatalf("row 1 spans_desc = %v / %v", rows[0]["spans_desc"], rows[0]["ch_spans_desc"])
		}
		if fmt.Sprint(rows[0]["durs_key_desc"]) != "[250 180 95 40]" ||
			fmt.Sprint(rows[0]["ch_durs_key_desc"]) != "[250 180 95 40]" ||
			fmt.Sprint(rows[0]["ch_durs_asc"]) != "[40 95 180 250]" ||
			fmt.Sprint(rows[0]["ch_durs_rev"]) != "[250 180 95 40]" {
			t.Fatalf("row 1 sort variants mismatch: %+v", rows[0])
		}

		// Row 3: empty arrays -> count=0, first=nil, first_index=0, sort=[]
		if rows[2]["err_cnt"] != float64(0) || rows[2]["first_err_msg"] != nil || rows[2]["first_err_idx"] != float64(0) ||
			fmt.Sprint(rows[2]["spans_asc"]) != "[]" {
			t.Fatalf("row 3 empty = %+v", rows[2])
		}
		// Row 4: NULL arrays -> all nil
		if rows[3]["err_cnt"] != nil || rows[3]["first_slow_dur"] != nil || rows[3]["first_err_idx"] != nil || rows[3]["spans_asc"] != nil {
			t.Fatalf("row 4 null = %+v", rows[3])
		}
	})

	t.Run("nested_lambdas_shadowing_agg_and_join", func(t *testing.T) {
		rows := runSQLQuery(t, `
			SELECT
				t.id,
				e.region,
				array_transform(t.matrix, row -> array_filter(row, x -> x > 0)) AS pos_matrix,
				array_transform(t.matrix, x -> array_transform(x, x -> x * 10)) AS shadowed_matrix,
				array_transform(t.spans, s -> array_filter(s.tags, tag -> tag != 'debug')) AS clean_span_tags
			FROM traces t
			JOIN envs e ON array_first(t.tags, tag -> tag ~ '^env:') = e.env_tag
			ORDER BY t.id
		`, tables, now)
		if len(rows) != 2 || rows[0]["region"] != "us-east-1" || rows[1]["region"] != "us-east-1" {
			t.Fatalf("JOIN on HOF key got %+v", rows)
		}
		if fmt.Sprint(rows[0]["pos_matrix"]) != "[[1 3] [4] []]" {
			t.Fatalf("pos_matrix = %v, want [[1 3] [4] []]", rows[0]["pos_matrix"])
		}
		if fmt.Sprint(rows[0]["shadowed_matrix"]) != "[[10 -20 30] [0 40] [-10 -50]]" {
			t.Fatalf("shadowed_matrix = %v", rows[0]["shadowed_matrix"])
		}
		if fmt.Sprint(rows[0]["clean_span_tags"]) != "[[http] [db slow] [cache] []]" {
			t.Fatalf("clean_span_tags = %v", rows[0]["clean_span_tags"])
		}

		// Post-aggregate HOF over ARRAY_AGG.
		aggRows := runSQLQuery(t, `
			SELECT
				service,
				array_sort_by(ARRAY_AGG(id), x -> x, true) AS rev_ids
			FROM traces
			GROUP BY service
			ORDER BY service
		`, tables, now)
		if len(aggRows) != 3 || aggRows[0]["service"] != "checkout" || fmt.Sprint(aggRows[0]["rev_ids"]) != "[3 1]" {
			t.Fatalf("post-aggregate HOF got %+v", aggRows)
		}
	})
}

func TestPPLSQLLambdaDifferential(t *testing.T) {
	tables, now := buildTraceLambdaDataset(t)
	defer tables.Close()

	pairs := []struct {
		name string
		ppl  string
		sql  string
	}{
		{
			name: "filter_primitives_closure",
			ppl:  "source=traces | eval out = filter(durations, d -> d > sla_ms) | fields id, out | sort id",
			sql:  "SELECT id, array_filter(durations, d -> d > sla_ms) AS out FROM traces ORDER BY id",
		},
		{
			name: "filter_clickhouse_order",
			ppl:  "source=traces | eval out = filter(tags, t -> t != '') | fields id, out | sort id",
			sql:  "SELECT id, arrayFilter(t -> t != '', tags) AS out FROM traces ORDER BY id",
		},
		{
			name: "transform_1arg",
			ppl:  "source=traces | eval out = transform(durations, x -> x * 2 + 1) | fields id, out | sort id",
			sql:  "SELECT id, array_transform(durations, x -> x * 2 + 1) AS out FROM traces ORDER BY id",
		},
		{
			name: "transform_2arg_indexed",
			ppl:  "source=traces | eval out = transform(durations, (x, i) -> x + i) | fields id, out | sort id",
			sql:  "SELECT id, arrayMap((x, i) -> x + i, durations) AS out FROM traces ORDER BY id",
		},
		{
			name: "exists_kleene",
			ppl:  "source=traces | eval a = exists(kleene, x -> x = 3), b = exists(kleene, x -> x = 99) | fields id, a, b | sort id",
			sql:  "SELECT id, array_exists(kleene, x -> x = 3) AS a, arrayExists(x -> x = 99, kleene) AS b FROM traces ORDER BY id",
		},
		{
			name: "forall_kleene",
			ppl:  "source=traces | eval a = forall(all_even, x -> x % 2 = 0), b = forall(even_with_null, x -> x % 2 = 0) | fields id, a, b | sort id",
			sql:  "SELECT id, array_all(all_even, x -> x % 2 = 0) AS a, arrayAll(x -> x % 2 = 0, even_with_null) AS b FROM traces ORDER BY id",
		},
		{
			name: "none_match_vs_not_exists",
			ppl:  "source=traces | eval out = not exists(kleene, x -> x = 99) | fields id, out | sort id",
			sql:  "SELECT id, array_none(kleene, x -> x = 99) AS out FROM traces ORDER BY id",
		},
		{
			name: "reduce_3arg",
			ppl:  "source=traces | eval out = reduce(durations, 10, (acc, x) -> acc + x) | fields id, out | sort id",
			sql:  "SELECT id, array_reduce(durations, 10, (acc, x) -> acc + x) AS out FROM traces ORDER BY id",
		},
		{
			name: "reduce_4arg_finisher",
			ppl:  "source=traces | eval out = reduce(durations, 0, (acc, x) -> acc + x, acc -> acc * 3 + sla_ms) | fields id, out | sort id",
			sql:  "SELECT id, list_reduce(durations, 0, (acc, x) -> acc + x, acc -> acc * 3 + sla_ms) AS out FROM traces ORDER BY id",
		},
		{
			name: "where_exists_filter",
			ppl:  "source=traces | where exists(durations, d -> d >= 180) | fields id, trace_id | sort id",
			sql:  "SELECT id, trace_id FROM traces WHERE array_exists(durations, d -> d >= 180) ORDER BY id",
		},
	}

	for _, tc := range pairs {
		t.Run(tc.name, func(t *testing.T) {
			cPPL, err := query.CompileWith(tc.ppl, query.Options{Dialect: query.DialectPPL})
			if err != nil {
				t.Fatalf("PPL compile %q: %v", tc.ppl, err)
			}
			cSQL, err := query.CompileWith(tc.sql, query.Options{Dialect: query.DialectSQL})
			if err != nil {
				t.Fatalf("SQL compile %q: %v", tc.sql, err)
			}
			gotPPL := resultJSONLines(runCompiled(t, cPPL, tables, now))
			gotSQL := resultJSONLines(runCompiled(t, cSQL, tables, now))
			if gotPPL != gotSQL {
				t.Fatalf("PPL vs SQL mismatch:\nPPL:\n%s\nSQL:\n%s", gotPPL, gotSQL)
			}
		})
	}
}

func TestSQLLambdaSystemFunctionsCatalog(t *testing.T) {
	funcs := sql.Functions()
	seen := make(map[string]bool, len(funcs))
	for _, fn := range funcs {
		if seen[fn.Name] {
			t.Fatalf("duplicate SQL function catalog entry %q", fn.Name)
		}
		seen[fn.Name] = true
	}

	wantHOFs := []string{
		"array_filter", "list_filter", "arrayfilter",
		"array_transform", "array_map", "list_transform", "list_apply", "transform", "arraymap",
		"array_exists", "list_any", "any_match", "arrayexists",
		"array_all", "forall", "list_all", "all_match", "arrayall",
		"array_none", "none_match",
		"array_reduce", "list_reduce", "reduce",
		"array_count", "arraycount",
		"array_first", "arrayfirst",
		"array_first_index", "arrayfirstindex",
		"array_sort_by", "array_sort", "arraysort", "arrayreversesort",
	}
	for _, name := range wantHOFs {
		if !seen[name] {
			t.Errorf("missing %q from sql.Functions()", name)
		}
	}
	// Reserved SQL syntax words must not be registered as scalar HOFs.
	for _, forbidden := range []string{"filter", "exists"} {
		if seen[forbidden] {
			t.Errorf("reserved SQL keyword %q must not be registered in sql.Functions()", forbidden)
		}
	}
}

func TestSQLLambdaErrors(t *testing.T) {
	cases := []struct {
		name string
		sql  string
		kind sql.ErrorKind
		sub  string
	}{
		{"dup_params", "SELECT array_reduce(a, 0, (x, x) -> x) FROM t", sql.ErrSyntax, "duplicate lambda parameter"},
		{"zero_params", "SELECT array_filter(a, () -> true) FROM t", sql.ErrSyntax, "requires at least one parameter"},
		{"filter_2_params", "SELECT array_filter(a, (x, y) -> x = y) FROM t", sql.ErrSemantic, "expects 1 parameter"},
		{"transform_3_params", "SELECT array_transform(a, (x, i, z) -> x) FROM t", sql.ErrSemantic, "expects 1..2 parameters"},
		{"reduce_1_param_combine", "SELECT array_reduce(a, 0, x -> x) FROM t", sql.ErrSemantic, "expects 2 parameter"},
		{"reduce_2_param_finish", "SELECT array_reduce(a, 0, (acc, x) -> acc + x, (a, b) -> a) FROM t", sql.ErrSemantic, "expects 1 parameter"},
		{"missing_lambda_arg", "SELECT array_filter(a, true) FROM t", sql.ErrSemantic, "expected a lambda expression"},
		{"clickhouse_wrong_order", "SELECT arrayFilter(a, x -> x > 0) FROM t", sql.ErrSemantic, "expected a lambda expression"},
		{"non_bool_predicate_filter", "SELECT array_filter(ARRAY[1, 2], x -> x + 1) FROM t", sql.ErrType, "expected a boolean expression"},
		{"non_bool_predicate_exists", "SELECT array_exists(ARRAY[1, 2], x -> 'no') FROM t", sql.ErrType, "expected a boolean expression"},
		{"non_bool_predicate_count", "SELECT array_count(ARRAY[1, 2], x -> x) FROM t", sql.ErrType, "expected a boolean expression"},
		{"non_const_sort_desc", "SELECT array_sort_by(a, x -> x, flag) FROM t", sql.ErrSemantic, "must be a boolean constant"},
		{"non_bool_sort_desc", "SELECT array_sort_by(a, x -> x, 'desc') FROM t", sql.ErrType, "must be a boolean constant"},
		{"stray_single_lambda_no_from", "SELECT x -> x + 1", sql.ErrSemantic, "only supported in higher-order array functions"},
		{"stray_single_lambda_with_from", "SELECT x -> x + 1 FROM t", sql.ErrSemantic, "only supported in higher-order array functions"},
		{"stray_tuple_lambda", "SELECT (x, y) -> x + y FROM t", sql.ErrSemantic, "only supported in higher-order array functions"},
		{"lambda_in_non_hof_call", "SELECT coalesce(a, (x, y) -> x + y) FROM t", sql.ErrSemantic, "only supported in higher-order array functions"},
		{"agg_in_lambda_select", "SELECT array_map(a, x -> count(*)) FROM t", sql.ErrSemantic, "aggregate functions are not allowed inside lambda expressions"},
		{"agg_in_lambda_group_by_query", "SELECT svc, array_map(a, x -> sum(y)) FROM t GROUP BY svc, a", sql.ErrSemantic, "aggregate functions are not allowed inside lambda expressions"},
		{"agg_in_lambda_where", "SELECT * FROM t WHERE array_exists(a, x -> max(x) > 0)", sql.ErrSemantic, "aggregate functions are not allowed inside lambda expressions"},
		{"window_in_lambda", "SELECT array_map(a, x -> row_number() OVER ()) FROM t", sql.ErrSemantic, "window functions are not allowed inside lambda expressions"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := sql.Compile(tc.sql)
			if err == nil {
				t.Fatalf("Compile(%q) succeeded, expected error containing %q", tc.sql, tc.sub)
			}
			var sqlErr *sql.Error
			if !errors.As(err, &sqlErr) {
				t.Fatalf("Compile(%q) returned non-sql.Error %T: %v", tc.sql, err, err)
			}
			if sqlErr.Kind != tc.kind {
				t.Fatalf("Compile(%q) kind = %v, want %v (err: %v)", tc.sql, sqlErr.Kind, tc.kind, err)
			}
			if !strings.Contains(err.Error(), tc.sub) {
				t.Fatalf("Compile(%q) err = %q, want substring %q", tc.sql, err.Error(), tc.sub)
			}
		})
	}
}

func TestSQLLambdaRealLogFiles(t *testing.T) {
	backendRaw, err := os.ReadFile("../../testdata/logs/backend_server.log")
	if err != nil {
		t.Fatalf("read backend_server.log: %v", err)
	}
	backendLines := strings.Split(strings.TrimSpace(string(backendRaw)), "\n")
	backendTimes := make([]time.Time, len(backendLines))
	for i, line := range backendLines {
		var m map[string]any
		if err := json.Unmarshal([]byte(line), &m); err != nil {
			t.Fatalf("backend line %d: %v", i, err)
		}
		if tsStr, ok := m["timestamp"].(string); ok {
			if parsed, err := time.Parse(time.RFC3339Nano, tsStr); err == nil {
				backendTimes[i] = parsed
			}
		}
	}

	accessRaw, err := os.ReadFile("../../testdata/logs/access.log")
	if err != nil {
		t.Fatalf("read access.log: %v", err)
	}
	accessLines := strings.Split(strings.TrimSpace(string(accessRaw)), "\n")
	accessDocs := make([]string, len(accessLines))
	accessTimes := make([]time.Time, len(accessLines))
	base := time.Date(2025, 1, 15, 8, 0, 0, 0, time.UTC)
	for i, line := range accessLines {
		b, err := json.Marshal(map[string]any{"_raw": line})
		if err != nil {
			t.Fatal(err)
		}
		accessDocs[i] = string(b)
		accessTimes[i] = base.Add(time.Duration(i) * time.Second)
	}

	tables := &memTables{
		tables: map[string]*colstore.Table{
			"backend": buildTableFromJSON(t, backendLines, backendTimes),
			"access":  buildTableFromJSON(t, accessDocs, accessTimes),
		},
	}
	defer tables.Close()
	now := time.Date(2026, 2, 10, 12, 0, 0, 0, time.UTC)

	bRows := runSQLQuery(t, `
		SELECT
			service,
			array_filter(split(path, '/'), s -> s != '' AND s !~ '^v[0-9]+$') AS clean_segs,
			array_count(split(path, '/'), s -> s != '') AS depth
		FROM backend
		WHERE array_exists(split(path, '/'), s -> s = 'users')
		LIMIT 3
	`, tables, now)
	if len(bRows) != 3 || fmt.Sprint(bRows[0]["clean_segs"]) != "[api users profile]" || bRows[0]["depth"] != float64(4) {
		t.Fatalf("backend real log query unexpected: %+v", bRows)
	}

	aRows := runSQLQuery(t, `
		SELECT
			array_first(regexp_extract_all(_raw, '([a-z_]+)=([^ ]+)'), kv -> kv ~ '^path=') AS path_kv,
			arraySort(s -> length(s), array_filter(regexp_extract_all(_raw, '[a-z_]+=[0-9]+'), kv -> kv !~ '^status=200')) AS numeric_kvs
		FROM access
		WHERE array_exists(regexp_extract_all(_raw, 'status=([0-9]+)', 1), st -> st::INT >= 500)
		LIMIT 2
	`, tables, now)
	if len(aRows) != 2 || aRows[0]["path_kv"] != "path=/api/v1/users" ||
		fmt.Sprint(aRows[0]["numeric_kvs"]) != "[status=502 bytes=32228 response_time=786]" {
		t.Fatalf("access real log query unexpected: %+v", aRows)
	}
}
