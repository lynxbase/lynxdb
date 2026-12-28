package irplan

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/lynxbase/lynxdb/pkg/colstore"
	"github.com/lynxbase/lynxdb/pkg/colstore/exec"
	"github.com/lynxbase/lynxdb/pkg/colstore/part"
	"github.com/lynxbase/lynxdb/pkg/colstore/shred"
	"github.com/lynxbase/lynxdb/pkg/ir"
	"github.com/lynxbase/lynxdb/pkg/ppl"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

var testNow = time.Unix(1_700_010_000, 0)

// testEvents are five events, each so many minutes before testNow.
var testEvents = []struct {
	ago    int
	level  string
	status int
	dur    float64
	host   string
	msg    string
}{
	{30, "error", 500, 1.5, "a", "disk full on node"},
	{90, "info", 200, 0.5, "a", "request served"},
	{150, "error", 503, 2.5, "b", "Disk failure"},
	{210, "warn", 404, 0.25, "b", "not found"},
	{400, "info", 200, 1.0, "a", "request served"},
}

func testSnapshot(t testing.TB) *colstore.Snapshot {
	t.Helper()
	batch := shred.NewBatch(shred.Options{TimeField: "ts"})
	for _, e := range testEvents {
		at := testNow.Add(-time.Duration(e.ago) * time.Minute).UnixMicro()
		doc := fmt.Sprintf(`{"ts":%d,"level":%q,"status":%d,"dur":%g,"host":%q,"msg":%q}`, at, e.level, e.status, e.dur, e.host, e.msg)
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
	snap := tbl.Snapshot()
	t.Cleanup(snap.Release)

	return snap
}

func compile(text string) (exec.Node, error) {
	res, err := ppl.Compile(text)
	if err != nil {
		return nil, err
	}

	return Plan(res.Plan, Options{Now: testNow})
}

// answer runs a query and renders its rows, values joined by spaces and rows
// by semicolons.
func answer(t *testing.T, snap *colstore.Snapshot, text string) string {
	t.Helper()
	plan, err := compile(text)
	if err != nil {
		t.Fatalf("%s: %v", text, err)
	}
	res, err := exec.Run(context.Background(), snap, plan, exec.Options{Workers: 2})
	if err != nil {
		t.Fatalf("%s: %v", text, err)
	}
	var rows []string
	for i := 0; i < res.Rows; i++ {
		var vals []string
		for _, v := range res.Row(i, nil) {
			switch v.Kind {
			case vec.KindString:
				vals = append(vals, string(v.Bytes))
			case vec.KindInt:
				vals = append(vals, fmt.Sprint(v.Int))
			case vec.KindFloat:
				vals = append(vals, fmt.Sprint(v.Float))
			case vec.KindBool:
				vals = append(vals, fmt.Sprint(v.Bool))
			default:
				vals = append(vals, "null")
			}
		}
		rows = append(rows, strings.Join(vals, " "))
	}

	return strings.Join(rows, "; ")
}

func TestQueries(t *testing.T) {
	snap := testSnapshot(t)
	for _, c := range []struct{ name, text, want string }{
		{"search word", `source=logs disk | stats count()`, "2"},
		{"search phrase", `source=logs "disk full" | stats count()`, "1"},
		{"search prefix", `source=logs fail* | stats count()`, "1"},
		{"field terms", `source=logs level=info NOT host=b | stats count()`, "2"},
		{"query of words", `source=logs | where query_string(['msg'], 'disk AND (full OR failure)') | stats count()`, "2"},
		{"query of patterns", `source=logs | where query_string(['msg'], 'd?sk -/fail.*/ OR *erved') | stats count()`, "3"},
		{"query of fields", `source=logs | where query_string(['msg'], 'level:error AND status:[500 TO 502] OR host:b') | stats count()`, "1"},
		{"query of a number", `source=logs | where query_string(['msg'], 'status:404 OR dur:0.5') | stats count()`, "2"},
		{"query not of a number", `source=logs | where query_string(['msg'], 'NOT status:200') | stats count()`, "3"},
		{"query of a number in a text", `source=logs | where query_string(['msg'], 'msg:200 OR host:1') | stats count()`, "0"},
		{"query of numbers", `source=logs | where query_string(['msg'], 'status:(500 503) AND dur:2.5') | stats count()`, "1"},
		{"query near a word", `source=logs | where query_string(['msg'], 'reqest~1 OR nod~') | stats count()`, "4"},
		{"query of every field", `source=logs | where query_string('failure OR warn') | stats count()`, "2"},
		{"query not matched", `source=logs | where not query_string(['msg'], 'disk OR request') | stats count()`, "1"},
		{"simple query", `source=logs | where simple_query_string(['msg', 'level'], 'disk +err* | "not found"') | stats count()`, "3"},
		{"several fields", `source=logs | where multi_match(['msg', 'level'], 'failure info') | stats count()`, "3"},
		{"words of each field", `source=logs | where multi_match(['msg', 'level'], 'disk error', operator='and', type='cross_fields') | stats count()`, "2"},
		{"some of the words", `source=logs | where match(msg, 'disk full node failure', minimum_should_match=3) | stats count()`, "1"},
		{"not some of the words", `source=logs | where not match(msg, 'disk full node failure', minimum_should_match=2) | stats count()`, "3"},
		{"words and a prefix", `source=logs | where match_bool_prefix(msg, 'request ser', operator='and') | stats count()`, "2"},
		{"a term that is not there", `source=logs NOT nope=1 | stats count()`, "5"},
		{"where", `source=logs | where status >= 500 and not like(msg, '%node%') | stats count()`, "1"},
		{"like at the start", `source=logs | where like(msg, 'disk%') | stats count()`, "1"},
		{"like in the given case", `source=logs | where like(msg, 'disk%', true) | stats count()`, "1"},
		{"like ignoring case", `source=logs | where like(msg, 'disk%', false) | stats count()`, "2"},
		{"ilike at the start", `source=logs | where ilike(msg, 'disk%') | stats count()`, "2"},
		{"like infix", `source=logs | where msg LIKE 'disk%' | stats count()`, "1"},
		{"ilike infix", `source=logs | where msg ILIKE 'disk%' | stats count()`, "2"},
		{"like of one character", `source=logs | where like(host, '_') and like(msg, 'not_found') | stats count()`, "1"},
		{"regular expression", `source=logs | where regexp_match(msg, '[Dd]isk f(ull|ailure)') | stats count()`, "2"},
		{"replace", `source=logs | eval m = replace(msg, 'disk', 'tape') | fields m, status | sort - status | head 2`, "Disk failure 503; tape full on node 500"},
		{"position", `source=logs | where locate('full', msg) > 0 | stats count()`, "1"},
		{"in", `source=logs | where status in (200, 404) | stats count()`, "3"},
		{"not in", `source=logs | where status not in (200, 404) | stats count()`, "2"},
		{"null tests", `source=logs | where isnull(nope) and isnotnull(host) | stats count()`, "5"},
		{"cast", `source=logs | where cast(status as string) = '200' | stats count()`, "2"},
		{"eval", `source=logs | eval slow = dur > 1.0 | fields status, slow | sort - status | head 2`, "503 true; 500 true"},
		{"fields", `source=logs | fields level, status | sort - status, level | head 1`, "error 503"},
		{"fields without one", `source=logs | fields level, status, host | fields - host | sort status, level | head 1`, "info 200"},
		{"rename", `source=logs | fields level, status | rename status as code | sort - code | head 1`, "error 503"},
		{"stats", `source=logs | stats count() as n, avg(dur) as mean, max(status) as top by level | sort level`,
			"2 2 503 error; 2 0.75 200 info; 1 0.25 404 warn"},
		{"functions of one field", `source=logs | stats min(lower(msg)) as lo, max(upper(msg)) as hi, min(ltrim(msg)) as raw`,
			"disk failure REQUEST SERVED Disk failure"},
		{"numbers of one field", `source=logs | stats sum(length(msg)) as l, sum(ascii(msg)) as a`, "66 506"},
		{"one function twice", `source=logs | stats avg(length(msg)) as mean, max(length(msg)) as top`, "13.2 17"},
		{"casts of one field", `source=logs | stats max(cast(dur as string)) as s, sum(cast(dur as long)) as n`, "2.5 4"},
		{"picked rows", `source=logs | stats latest(msg) as last, earliest(status) as first by host | sort host`, "disk full on node 200 a; Disk failure 404 b"},
		{"where and sort by a picked value", `source=logs | stats latest(status) as last, count() as n by host | where last >= 500 | sort - last`, "503 2 b; 500 3 a"},
		{"function of a picked value", `source=logs | stats latest(msg) as last by host | eval up = upper(last) | fields host, up | sort host`,
			"a DISK FULL ON NODE; b DISK FAILURE"},
		{"dedup", `source=logs | dedup host | fields host, status, _time | sort host`,
			fmt.Sprintf("a 500 %d; b 503 %d", testNow.Add(-30*time.Minute).UnixNano(), testNow.Add(-150*time.Minute).UnixNano())},
		{"dedup of filtered rows", `source=logs | where status < 500 | dedup level, host | eval code = status + 1 | fields level, code | sort level`, "info 201; warn 405"},
		{"distinct counts", `source=logs | stats distinct_count(msg) as texts, distinct_count_approx(status) as codes by level | sort level`, "2 2 error; 1 1 info; 1 1 warn"},
		{"conditional aggregates", `source=logs | stats count(eval(status >= 500)) as errors, count() as n by host | sort host`, "1 3 a; 1 2 b"},
		{"share of the total", `source=logs | stats count() as n by level | eventstats sum(n) as all | eval share = round(n * 100.0 / all, 1) | sort level`,
			"2 error 5 40; 2 info 5 40; 1 warn 5 20"},
		{"top", `source=logs | top 2 host`, "a 3; b 2"},
		{"rare", `source=logs | rare 1 level`, "warn 1"},
		{"case", `source=logs | eval k = case(status >= 500, 'bad', status >= 400, 'meh' else 'ok') | stats count() as n by k | sort k`, "2 bad; 1 meh; 2 ok"},
		{"functions of strings", `source=logs | eval k = if(status >= 500, 'bad', 'ok'), u = upper(host), l = length(msg), s = substring(msg, 1, 4) | fields k, u, l, s, status | sort - status | head 2`,
			"bad B 12 Disk 503; bad A 17 disk 500"},
		{"math", `source=logs | eval r = round(dur * 3, 1), f = floor(dur), c = ceil(dur), p = pow(status - 500, 2), q = sqrt(abs(status - 504)) | fields r, f, c, p, q | sort - r | head 1`,
			"7.5 2 3 9 1"},
		{"difference of times", `source=logs | stats min(_time) as first, max(_time) as last by host | eval span = timestampdiff(MINUTE, first, last) | fields host, span | sort host`, "a 370; b 60"},
		{"where after stats", `source=logs | stats count() as n by host | where n > 2 | sort host`, "3 a"},
		{"eval after stats", `source=logs | stats sum(status) as total, count() as n | eval mean = total / n`, "1807 5 361"},
		{"buckets of a number", `source=logs | stats count() as n by span(status, 100) as code | sort code`, "2 200; 1 400; 2 500"},
		{"buckets of time", `source=logs | stats count() as n by span(_time, 2h) as at | sort at | head 1`,
			fmt.Sprintf("1 %d", testNow.Add(-400*time.Minute).Truncate(2*time.Hour).UnixNano())},
		{"sort and head", `source=logs | fields status, host | sort host, - status | head 3`, "500 a; 200 a; 200 a"},
		{"sort num cast", `source=logs | sort - num(dur) | head 2 | fields host, dur`, "b 2.5; a 1.5"},
		{"sort num cast asc", `source=logs | sort num(status) | head 2 | fields host, status`, "a 200; a 200"},
		{"sort num cast above stats", `source=logs | stats count() as n by host | sort - num(n) | head 1`, "3 a"},
		{"fields above a sort and a head", `source=logs | sort - status | head 2 | fields status`, "503; 500"},
		{"eval above a sort", `source=logs | stats count() as n by host | sort - n | head 1 | eval twice = n * 2`, "3 a 6"},
		{"dedup latest with head", `source=logs | sort - _time | dedup host | head 2 | fields host, status`, "a 500; b 503"},
		{"dedup earliest with head", `source=logs | sort _time | dedup host | head 2 | fields host, status`, "a 200; b 404"},
		{"dedup count with head", `source=logs | sort - _time | dedup 2 host | head 3 | fields host, status`, "a 500; a 200; b 503"},
		{"dedup keepempty with head", `source=logs | sort - _time | dedup nope keepempty=true | head 2 | fields host, status`, "a 500; a 200"},
	} {
		t.Run(c.name, func(t *testing.T) {
			if got := answer(t, snap, c.text); got != c.want {
				t.Fatalf("%s\n got  %s\n want %s", c.text, got, c.want)
			}
		})
	}
}

// TestWholeEvents runs queries that name no columns and requires every
// field of their rows, each under its name, without the fields a row does
// not hold.
func TestWholeEvents(t *testing.T) {
	snap := testSnapshot(t)
	at := func(ago int) int64 { return testNow.Add(-time.Duration(ago) * time.Minute).UnixNano() }
	for _, c := range []struct{ name, text, want string }{
		{"rows of a filter", `source=logs | where status = 404`,
			fmt.Sprintf("_time=%d dur=0.25 host=b level=warn msg=not found status=404 ts=%d", at(210), at(210)/1000)},
		{"the first rows of a sort", `source=logs | sort - status | head 2 | fields - _time, ts, msg`,
			"status=503 dur=2.5 host=b level=error; status=500 dur=1.5 host=a level=error"},
		{"the first rows of a num sort", `source=logs | sort - num(dur) | head 2 | fields - _time, ts, msg`,
			"dur=2.5 host=b level=error status=503; dur=1.5 host=a level=error status=500"},
		{"computed and dropped fields", `source=logs | eval slow = dur > 1.0, level = upper(level) | fields - msg, _time, ts | sort - status | head 1`,
			"slow=true level=ERROR status=503 dur=2.5 host=b"},
		{"a renamed field", `source=logs | rename host as node | where status = 500 | fields - _time, ts, msg`, "node=a dur=1.5 level=error status=500"},
		{"a dropped field is not there", `source=logs | fields - host | eval h = host, d = dur | where status = 404 | fields - _time, ts, msg, dur`, "d=0.25 level=warn status=404"},
		{"an aggregate of what is left", `source=logs | fields - host | stats count() as n by level | sort level | head 1`, "n=2 level=error"},
		{"a limit", `source=logs | head 2 | fields level`, "level=error; level=info"},
		{"groups in an order that is not shown", `source=logs | stats count() as n by host | sort - n | fields host`, "host=a; host=b"},
		{"rows in an order that is not shown", `source=logs | sort - status | head 2 | fields host`, "host=b; host=a"},
		{"events in an order that is not shown", `source=logs | sort - status | head 2 | fields - status, _time, ts, msg`,
			"dur=2.5 host=b level=error; dur=1.5 host=a level=error"},
		{"the first event of every key", `source=logs | dedup host | sort host | fields - _time, ts, msg`,
			"host=a dur=1.5 level=error status=500; host=b dur=2.5 level=error status=503"},
		{"the first event of every key, computed on", `source=logs | where status < 500 | dedup level | eval code = status + 1 | sort - code | fields - _time, ts, msg, dur`,
			"code=405 host=b level=warn status=404; code=201 host=a level=info status=200"},
	} {
		t.Run(c.name, func(t *testing.T) {
			plan, err := compile(c.text)
			if err != nil {
				t.Fatalf("%s: %v", c.text, err)
			}
			res, err := exec.Run(context.Background(), snap, plan, exec.Options{Workers: 2})
			if err != nil {
				t.Fatalf("%s: %v", c.text, err)
			}
			var rows []string
			for i := 0; i < res.Rows; i++ {
				var fields []string
				for j, v := range res.Row(i, nil) {
					name := res.Columns[j].Name + "="
					switch v.Kind {
					case vec.KindString:
						fields = append(fields, name+string(v.Bytes))
					case vec.KindInt:
						fields = append(fields, name+fmt.Sprint(v.Int))
					case vec.KindFloat:
						fields = append(fields, name+fmt.Sprint(v.Float))
					case vec.KindBool:
						fields = append(fields, name+fmt.Sprint(v.Bool))
					case vec.KindNull:
						fields = append(fields, name+"null")
					}
				}
				rows = append(rows, strings.Join(fields, " "))
			}
			if got := strings.Join(rows, "; "); got != c.want {
				t.Fatalf("%s\n got  %s\n want %s", c.text, got, c.want)
			}
		})
	}
}

// TestPercentiles requires the percentiles of the durations, which a sketch
// gives within one percent.
func TestPercentiles(t *testing.T) {
	snap := testSnapshot(t)
	plan, err := compile(`source=logs | stats percentile(dur, 50) as mid, percentile(dur, 100) as top, p99(nope) as none by host | sort host`)
	if err != nil {
		t.Fatal(err)
	}
	res, err := exec.Run(context.Background(), snap, plan, exec.Options{Workers: 2})
	if err != nil {
		t.Fatal(err)
	}
	want := [][]float64{{1, 1.5}, {2.5, 2.5}}
	if res.Rows != len(want) {
		t.Fatalf("got %d rows, want %d", res.Rows, len(want))
	}
	for r, row := range want {
		for c, exact := range row {
			if v := res.Value(r, c); v.Kind != vec.KindFloat || v.Float < 0.99*exact || v.Float > 1.01*exact {
				t.Errorf("row %d, column %d: got %v, want %g within one percent", r, c, v, exact)
			}
		}
		if v := res.Value(r, 2); !v.IsNull() {
			t.Errorf("row %d: a percentile of no values is %v", r, v)
		}
	}
}

func TestTimeRangesCountFromNow(t *testing.T) {
	snap := testSnapshot(t)
	for text, want := range map[string]string{
		`source=logs earliest=-2h | stats count()`:             "2",
		`source=logs earliest=-4h latest=-1h | stats count()`:  "3",
		`source=logs earliest=-10h latest=-5h | stats count()`: "1",
		fmt.Sprintf(`source=logs | where _time < '%s' | stats count()`, testNow.Add(-3*time.Hour).UTC().Format("2006-01-02 15:04:05")): "2",
	} {
		if got := answer(t, snap, text); got != want {
			t.Errorf("%s: %s, want %s", text, got, want)
		}
	}
}

func TestTimeOrderedDedupPlanShape(t *testing.T) {
	cases := []struct {
		text      string
		ordered   bool
		desc      bool
		count     int
		keepNull  bool
		keys      int
		limit     int
		hideCount int
	}{
		{`source=logs | sort - _time | dedup host | head 5 | fields _time, host, msg`, true, true, 1, false, 1, 5, 0},
		{`source=logs | sort - _time | dedup 2 host, level keepempty=true | head 10 | fields host, msg`, true, true, 2, true, 2, 10, 1},
		{`source=logs | sort _time | fields host, msg | dedup host | head 3`, true, false, 1, false, 1, 3, 1},
		{`source=logs | sort - _time | dedup host | fields host`, true, true, 1, false, 1, 0, 1},
		{`source=logs | dedup 2 host | fields host`, false, false, 2, false, 1, 0, 0},
	}
	for _, tc := range cases {
		plan, err := compile(tc.text)
		if err != nil {
			t.Fatalf("%s: %v", tc.text, err)
		}
		srt, ok := plan.(*exec.Sort)
		if !ok || srt.Dedup == nil {
			t.Fatalf("%s: got %T (Dedup=%v), want *exec.Sort with Dedup", tc.text, plan, srt)
		}
		if tc.ordered {
			if len(srt.By) != 1 || srt.By[0].Desc != tc.desc {
				t.Errorf("%s: sort by = %+v, want single _time desc=%v", tc.text, srt.By, tc.desc)
			}
		} else if len(srt.By) != 0 {
			t.Errorf("%s: sort by = %+v, want unordered", tc.text, srt.By)
		}
		if srt.Dedup.Count != tc.count || srt.Dedup.KeepNull != tc.keepNull || len(srt.Dedup.Keys) != tc.keys || srt.Limit != tc.limit || len(srt.Hide) != tc.hideCount {
			t.Errorf("%s: got Dedup{Count:%d KeepNull:%v Keys:%d} Limit:%d Hide:%v",
				tc.text, srt.Dedup.Count, srt.Dedup.KeepNull, len(srt.Dedup.Keys), srt.Limit, srt.Hide)
		}
	}
}

func TestRefusedPlans(t *testing.T) {
	for text, want := range map[string]string{
		`source=logs | stats count() as n by host | eventstats avg(n) as m`:                   "the window function avg(n)",
		`source=logs | stats count() as n by host | eventstats sum(n) as all by host`:         "a window gives the sum of a column of an aggregate over all of its groups",
		`source=logs | stats count() as n by host | eventstats sum(n) as all | where all > 1`: "a filter above the first rows of keys or above a total",
		`source=logs | stats count() by host | stats count()`:                                 "above an aggregate",
		`source=logs | dedup host | stats count()`:                                            "above the first rows of keys",
		`source=logs | sort - status | dedup host | head 2`:                                   "above a sort or a limit",
		`source=logs | sort - _time | head 3 | dedup host | head 2`:                           "above a sort or a limit",
		`source=logs | sort - _time | dedup host consecutive=true | head 2`:                   "above a sort or a limit",
		`source=logs | sort - _time | dedup host | where status > 200 | head 2`:               "above a sort or a limit",
		`source=logs | dedup host | where status > 1 | fields host`:                           "a filter above the first rows of keys",
		`source=logs | where rand() > 2 | stats count()`:                                      "the function rand",
		`source=logs | sort - status | head 2 | where status > 1`:                             "above a sort or a limit",
		`source=logs | fields h* | head 1`:                                                    "the column pattern h*",
		`source=logs | eval o = json_object('a', status) | eval x = o.a | fields x`:           "o.a, a member of a computed column",
	} {
		_, err := compile(text)
		if !errors.Is(err, ErrUnsupported) || !strings.Contains(err.Error(), want) {
			t.Errorf("%s: got %v, want an unsupported error naming %q", text, err, want)
		}
	}
}

// TestNativeFunctions requires that functions without operations of the
// executor, and casts, run as native functions without a caller's help.
func TestNativeFunctions(t *testing.T) {
	snap := testSnapshot(t)
	for text, want := range map[string]string{
		`source=logs | eval r = upper(reverse(level)) | stats count() as n by r | sort r`:                         "1 NRAW; 2 OFNI; 2 RORRE",
		`source=logs | where reverse(level) = 'nraw' | stats count() as n`:                                        "1",
		`source=logs | stats count() as n by level | eval r = reverse(level) | sort level | fields r`:             "rorre; ofni; nraw",
		`source=logs | eval d = cast(dur as string) | stats count() as n by d | sort d | head 2`:                  "1 0.25; 1 0.5",
		`source=logs | eval m = minute(_time) | stats count() as n by m | sort m | head 1`:                        "1 20",
		`source=logs | where status = 404 | eval s = cast(left(cast(status as string), 2) as long) | fields s`:    "40",
		`source=logs | where status = 404 | eval d = date_format(_time, '%Y-%m-%d %H:%i') | fields d`:             "2023-11-14 21:30",
		`source=logs | where status = 404 | eval w = cast(cast(_time as string) as timestamp) = _time | fields w`: "true",
	} {
		res, err := ppl.Compile(text)
		if err != nil {
			t.Fatalf("%s: %v", text, err)
		}
		plan, err := Plan(res.Plan, Options{Now: testNow})
		if err != nil {
			t.Fatalf("%s: %v", text, err)
		}
		out, err := exec.Run(context.Background(), snap, plan, exec.Options{Workers: 2})
		if err != nil {
			t.Fatalf("%s: %v", text, err)
		}
		var rows []string
		for i := 0; i < out.Rows; i++ {
			var vals []string
			for _, v := range out.Row(i, nil) {
				switch v.Kind {
				case vec.KindInt:
					vals = append(vals, fmt.Sprint(v.Int))
				case vec.KindBool:
					vals = append(vals, fmt.Sprint(v.Bool))
				default:
					vals = append(vals, string(v.Bytes))
				}
			}
			rows = append(rows, strings.Join(vals, " "))
		}
		if got := strings.Join(rows, "; "); got != want {
			t.Errorf("%s\n got  %s\n want %s", text, got, want)
		}
	}
}

// TestLambdas requires that a function of a lambda computes the lambda for
// every element, with the fields of the row that it reads.
func TestLambdas(t *testing.T) {
	snap := testSnapshot(t)
	for text, want := range map[string]string{
		`source=logs | eval r = upper(reduce(split(level, ''), '', (acc, x) -> concat(x, acc))) | stats count() as n by r | sort r`:             "1 NRAW; 2 OFNI; 2 RORRE",
		`source=logs | where reduce(split(level, ''), '', (acc, x) -> concat(x, acc)) = 'nraw' | stats count() as n`:                            "1",
		`source=logs | stats count() as n by level | eval r = reduce(split(level, ''), '', (acc, x) -> concat(x, acc)) | sort level | fields r`: "rorre; ofni; nraw",
		`source=logs | eval r = array_length(filter(split(level, ''), x -> x != substring(level, 1, 1))) | stats count() as n by r | sort r`:    "3 3; 2 4",
	} {
		res, err := ppl.Compile(text)
		if err != nil {
			t.Fatalf("%s: %v", text, err)
		}
		plan, err := Plan(res.Plan, Options{Now: testNow})
		if err != nil {
			t.Fatalf("%s: %v", text, err)
		}
		out, err := exec.Run(context.Background(), snap, plan, exec.Options{Workers: 2})
		if err != nil {
			t.Fatalf("%s: %v", text, err)
		}
		var rows []string
		for i := 0; i < out.Rows; i++ {
			var vals []string
			for _, v := range out.Row(i, nil) {
				if v.Kind == vec.KindInt {
					vals = append(vals, fmt.Sprint(v.Int))
				} else {
					vals = append(vals, string(v.Bytes))
				}
			}
			rows = append(rows, strings.Join(vals, " "))
		}
		if got := strings.Join(rows, "; "); got != want {
			t.Errorf("%s\n got  %s\n want %s", text, got, want)
		}
	}
}

// TestNumbersHeldAsText requires that a comparison of a field with a number
// passes the rows that hold the number as text, as the IR reads it, and
// leaves out the rows whose text is no number.
func TestNumbersHeldAsText(t *testing.T) {
	batch := shred.NewBatch(shred.Options{})
	for i, doc := range []string{`{"code":200}`, `{"code":"200"}`, `{"code":"abc"}`, `{"code":404.5}`, `{"code":"404.5"}`, `{"other":1}`, `{"code":true}`} {
		if err := batch.AddJSON([]byte(doc), int64(i)); err != nil {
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
	defer tbl.Close()
	snap := tbl.Snapshot()
	defer snap.Release()
	for text, want := range map[string]string{
		`source=t | where code = 200 | stats count()`:                 "2",
		`source=t | where code != 200 | stats count()`:                "2",
		`source=t | where code > 300 | stats count()`:                 "2",
		`source=t | where 300 > code | stats count()`:                 "2",
		`source=t | where not code >= 404.5 | stats count()`:          "2",
		`source=t | where code = 200 or code = 404.5 | stats count()`: "4",
		`source=t | where code = 'abc' | stats count()`:               "1",
		`source=t | stats count() as n by code | where n > 5`:         "",
	} {
		if got := answer(t, snap, text); got != want {
			t.Errorf("%s: %s, want %s", text, got, want)
		}
	}
}

// values is a row of a few named values.
type values map[string]exec.Value

func (v values) Field(path string) exec.Value { return v[path] }

func (v values) Values(fn func(exec.Value) bool) {
	for _, x := range v {
		if !fn(x) {
			return
		}
	}
}

// A count of conditions is true with enough of them true, false when the
// true and the unknown ones together are too few, and unknown otherwise,
// as an OR and an AND of them are; a filter keeps the rows where it is
// true, and its negation those where it is false.
func TestAtLeastCountsTheConditionsThatAreKnown(t *testing.T) {
	is := func(field string) ir.Expr {
		return &ir.Binary{Op: ir.OpEq, L: ir.Field(field), R: ir.IntLit(1), T: ir.Bool}
	}
	conds := []ir.Expr{is("a"), is("b"), is("c"), is("d")}
	one := exec.Value{Kind: vec.KindInt, Int: 1}
	zero := exec.Value{Kind: vec.KindInt}
	rows := []values{
		{"a": one, "b": one, "c": one, "d": one},
		{"a": one, "b": one, "c": zero, "d": zero},
		{"a": one, "b": zero, "c": zero, "d": zero},
		{"a": one, "b": one},
		{"a": one, "c": zero},
		{"a": one, "c": zero, "d": zero},
		{"a": zero},
		{},
	}
	for n := int64(0); n <= int64(len(conds))+1; n++ {
		f := ir.MustFunc("at_least")
		call := &ir.Call{Func: f, Args: append([]ir.Expr{ir.IntLit(n)}, conds...), T: ir.Bool}
		value, err := Expr(call, Options{Now: testNow})
		if err != nil {
			t.Fatal(err)
		}
		keep, err := Cond(call, Options{Now: testNow})
		if err != nil {
			t.Fatal(err)
		}
		drop, err := Cond(&ir.Unary{Op: ir.OpNot, X: call, T: ir.Bool}, Options{Now: testNow})
		if err != nil {
			t.Fatal(err)
		}
		for _, row := range rows {
			var known, unknown int64
			for _, name := range []string{"a", "b", "c", "d"} {
				switch v, ok := row[name]; {
				case !ok:
					unknown++
				case v.Int == 1:
					known++
				}
			}
			want := "null"
			switch {
			case known >= n:
				want = "true"
			case known+unknown < n:
				want = "false"
			}
			got := "null"
			if v := exec.NewRowExpr(value).Value(row); v.Kind == vec.KindBool {
				got = fmt.Sprint(v.Bool)
			}
			if got != want {
				t.Errorf("at least %d of %v: %s, want %s", n, row, got, want)
			}
			if got := exec.NewRowExpr(keep).True(row); got != (want == "true") {
				t.Errorf("at least %d of %v as a filter: %v", n, row, got)
			}
			if got := exec.NewRowExpr(drop).True(row); got != (want == "false") {
				t.Errorf("not at least %d of %v as a filter: %v", n, row, got)
			}
		}
	}
}

// A test of a field for a number is true for that number, whole or not,
// false for another number, and unknown for anything else, also for a
// string that holds the number.
func TestNumberEqualsReadsNumbersAlone(t *testing.T) {
	text := func(s string) exec.Value { return exec.Value{Kind: vec.KindString, Bytes: []byte(s)} }
	rows := []struct {
		row  values
		want string
	}{
		{values{"v": {Kind: vec.KindInt, Int: 500}}, "true"},
		{values{"v": {Kind: vec.KindFloat, Float: 500}}, "true"},
		{values{"v": {Kind: vec.KindInt, Int: 404}}, "false"},
		{values{"v": {Kind: vec.KindFloat, Float: 500.5}}, "false"},
		{values{"v": text("500")}, "null"},
		{values{"v": text("error 500")}, "null"},
		{values{"v": {Kind: vec.KindBool, Bool: true}}, "null"},
		{values{}, "null"},
	}
	call := &ir.Call{Func: ir.MustFunc("number_equals"), Args: []ir.Expr{ir.Field("v"), ir.IntLit(500)}, T: ir.Bool}
	value, err := Expr(call, Options{Now: testNow})
	if err != nil {
		t.Fatal(err)
	}
	keep, err := Cond(call, Options{Now: testNow})
	if err != nil {
		t.Fatal(err)
	}
	drop, err := Cond(&ir.Unary{Op: ir.OpNot, X: call, T: ir.Bool}, Options{Now: testNow})
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range rows {
		got := "null"
		if v := exec.NewRowExpr(value).Value(c.row); v.Kind == vec.KindBool {
			got = fmt.Sprint(v.Bool)
		}
		if got != c.want {
			t.Errorf("%v: %s, want %s", c.row, got, c.want)
		}
		if got := exec.NewRowExpr(keep).True(c.row); got != (c.want == "true") {
			t.Errorf("%v as a filter: %v", c.row, got)
		}
		if got := exec.NewRowExpr(drop).True(c.row); got != (c.want == "false") {
			t.Errorf("not %v as a filter: %v", c.row, got)
		}
	}
}

func TestIsNullAndPostAggregateHaving(t *testing.T) {
	batch := shred.NewBatch(shred.Options{TimeField: "ts"})
	docs := []string{
		`{"ts":1700000000000000,"host":"a","x":10,"tag":"ok"}`,
		`{"ts":1700000060000000,"host":"a","x":20}`,
		`{"ts":1700000120000000,"host":"b","x":null}`,
		`{"ts":1700000180000000,"host":"c"}`,
		`{"ts":1700000240000000,"x":30}`,
	}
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
	t.Cleanup(tbl.Close)
	if err := tbl.Apply([]*colstore.Handle{colstore.NewHandle(p, nil)}, nil); err != nil {
		t.Fatal(err)
	}
	snap := tbl.Snapshot()
	t.Cleanup(snap.Release)

	// Cond translates is_null to Not(present(a)) and NOT is_null to present(a).
	call := &ir.Call{Func: ir.MustFunc("is_null"), Args: []ir.Expr{ir.Field("x")}, T: ir.Bool}
	isNullCond, err := Cond(call, Options{Now: testNow})
	if err != nil {
		t.Fatal(err)
	}
	if isNullCond.Op != exec.OpNot || len(isNullCond.Args) != 1 || isNullCond.Args[0].Op != exec.OpNot {
		t.Fatalf("is_null cond = %v, want Not(present(x))", isNullCond.Op)
	}
	isNotNullCond, err := Cond(&ir.Unary{Op: ir.OpNot, X: call, T: ir.Bool}, Options{Now: testNow})
	if err != nil {
		t.Fatal(err)
	}
	if isNotNullCond.Op != exec.OpNot || len(isNotNullCond.Args) != 1 || isNotNullCond.Args[0].Op != exec.OpOr {
		t.Fatalf("not is_null cond = %v, want present(x)", isNotNullCond.Op)
	}

	for _, c := range []struct{ name, ppl, want string }{
		{"scan isnull", `source=logs | where isnull(x) | stats count()`, "2"},
		{"scan isnotnull", `source=logs | where isnotnull(x) | stats count()`, "3"},
		{"having isnotnull agg", `source=logs | stats max(x) as m by host | where isnotnull(m) | sort host`, "30 null; 20 a"},
		{"having isnull agg", `source=logs | stats max(x) as m by host | where isnull(m) | sort host`, "null b; null c"},
		{"having isnotnull key", `source=logs | stats count() as n by host | where isnotnull(host) | sort host`, "2 a; 1 b; 1 c"},
		{"having isnull key", `source=logs | stats count() as n by host | where isnull(host)`, "1 null"},
		{"having isnotnull picked", `source=logs | stats latest(tag) as t by host | where isnotnull(t) | sort host`, "ok a"},
		{"having isnull picked", `source=logs | stats latest(tag) as t by host | where isnull(t) | sort host`, "null null; null b; null c"},
	} {
		t.Run(c.name, func(t *testing.T) {
			plan, err := compile(c.ppl)
			if err != nil {
				t.Fatalf("compile %s: %v", c.ppl, err)
			}
			if err := exec.Supports(snap, plan); err != nil {
				t.Fatalf("exec.Supports %s: %v", c.ppl, err)
			}
			if got := answer(t, snap, c.ppl); got != c.want {
				t.Fatalf("%s: got %q, want %q", c.ppl, got, c.want)
			}
		})
	}
}

func TestConstGroupKeys(t *testing.T) {
	snap := testSnapshot(t)
	nowNano := fmt.Sprint(testNow.UnixNano())

	for _, c := range []struct{ name, text, want string }{
		{"q35 shape", `source=logs | eval one = 1 | stats count() as c by one, host | sort - c, host | head 2 | fields one, host, c`, "1 a 3; 1 b 2"},
		{"const only non-empty", `source=logs | eval one = 1 | stats count() as c by one`, "5 1"},
		{"const only filtered empty", `source=logs | where status < 0 | eval one = 1 | stats count() as c by one`, ""},
		{"chained eval", `source=logs | eval a = 1 | eval b = a + 2 | stats count() as c by b, host | sort host | fields b, host, c`, "3 a 3; 3 b 2"},
		{"now as key", `source=logs | eval ts = now() | stats count() as c by ts, host | sort host | fields ts, host, c`, fmt.Sprintf("%s a 3; %s b 2", nowNano, nowNano)},
		{"dropped field as key", `source=logs | fields - host | stats count() as c by host, level | sort level | fields host, level, c`, "null error 2; null info 2; null warn 1"},
		{"bucket_nullable=false non-null const", `source=logs | eval one = 1 | stats bucket_nullable=false count() as c by one, host | sort host | fields one, host, c`, "1 a 3; 1 b 2"},
		{"bucket_nullable=false null const", `source=logs | eval one = null | stats bucket_nullable=false count() as c by one, host | fields one, host, c`, ""},
		{"dedup const only", `source=logs | eval one = 1 | dedup one | fields one`, "1"},
		{"dedup const and host", `source=logs | eval one = 1 | dedup one, host | sort host | fields one, host`, "1 a; 1 b"},
		{"sorted dedup const and host", `source=logs | eval one = 1 | sort - _time | dedup one, host | head 2 | fields one, host, status`, "1 a 500; 1 b 503"},
	} {
		t.Run(c.name, func(t *testing.T) {
			plan, err := compile(c.text)
			if err != nil {
				t.Fatalf("%s: compile: %v", c.text, err)
			}
			if err := exec.Supports(snap, plan); err != nil {
				t.Fatalf("%s: exec.Supports: %v", c.text, err)
			}
			if got := answer(t, snap, c.text); got != c.want {
				t.Fatalf("%s\n got  %q\n want %q", c.text, got, c.want)
			}
		})
	}

	// Non-null literal under bucket_nullable=false must not emit a scan filter,
	// so Part.Counts / ordered / byTime fast paths stay eligible.
	t.Run("bucket_nullable=false omits tautological filter", func(t *testing.T) {
		plan, err := compile(`source=logs | eval one = 1 | stats bucket_nullable=false count() as c by one`)
		if err != nil {
			t.Fatal(err)
		}
		var scan *exec.Scan
		for n := plan; n != nil; {
			switch x := n.(type) {
			case *exec.Scan:
				scan = x
				n = nil
			case *exec.Aggregate:
				n = x.Input
			case *exec.Project:
				n = x.Input
			case *exec.Sort:
				n = x.Input
			case *exec.Filter:
				n = x.Input
			default:
				n = nil
			}
		}
		if scan == nil {
			t.Fatal("missing Scan node")
		}
		if scan.Filter != nil {
			t.Fatalf("scan.Filter = %+v, want nil", scan.Filter)
		}
	})
}

func TestILikeUnicodeCaseFoldParity(t *testing.T) {
	likeFn := ir.MustFunc("like")
	cases := []struct {
		input   string
		pattern string
		want    bool
	}{
		{"K", "%K%", true},
		{"K", "%%K%%", true},
		{"K", "%k%", true},
		{"k", "%K%", true},
		{"ſ", "%s%", true},
		{"ſ", "%ſ%", true},
		{"ς", "%Σ%", true},
		{"ς", "%σ%", true},
		{"İ", "%İ%", true},
		{"İ", "%i%", false},
		{"hello LOVE world", "%love%", true},
	}
	for _, tc := range cases {
		call := &ir.Call{
			Func: likeFn,
			Args: []ir.Expr{ir.Field("s"), ir.StringLit(tc.pattern), ir.BoolLit(false)},
			T:    ir.Bool,
		}
		e, err := Expr(call, Options{Now: testNow})
		if err != nil {
			t.Fatalf("Expr(%q ILIKE %q): %v", tc.input, tc.pattern, err)
		}
		row := values{"s": {Kind: vec.KindString, Bytes: []byte(tc.input)}}
		got := exec.NewRowExpr(e).Value(row)
		if got.Kind != vec.KindBool || got.Bool != tc.want {
			t.Fatalf("%q ILIKE %q = %+v, want %v", tc.input, tc.pattern, got, tc.want)
		}
	}
}
