package database

import (
	"context"
	"encoding/json"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/lynxbase/lynxdb/pkg/event"
	"github.com/lynxbase/lynxdb/pkg/ingest/ndjson"
	"github.com/lynxbase/lynxdb/pkg/query"
)

var t0 = time.Date(2024, 2, 1, 9, 0, 0, 0, time.UTC)

func ev(index string, min int, raw string, fields map[string]event.Value) *event.Event {
	e := event.NewEvent(t0.Add(time.Duration(min)*time.Minute), raw)
	e.Index = index
	for k, v := range fields {
		e.SetField(k, v)
	}

	return e
}

func s(v string) event.Value { return event.StringValue(v) }
func i(v int64) event.Value  { return event.IntValue(v) }

func executeDB(t *testing.T) *DB {
	t.Helper()
	db := openTest(t, Config{})
	events := []*event.Event{
		ev("logs", 0, "GET /api/users 200 user=alice@example.com", map[string]event.Value{"host": s("web-1"), "status": i(200), "bytes": i(100), "level": s("INFO"), "service": s("api")}),
		ev("logs", 1, "POST /api/orders 500 connection refused", map[string]event.Value{"host": s("web-2"), "status": i(500), "bytes": i(50), "level": s("ERROR"), "service": s("api")}),
		ev("logs", 2, "GET /health 200", map[string]event.Value{"host": s("web-1"), "status": i(200), "bytes": i(10), "level": s("INFO"), "service": s("web")}),
		ev("logs", 7, "GET /api/users 404 user=bob@example.org", map[string]event.Value{"host": s("web-3"), "status": i(404), "bytes": i(30), "level": s("WARN"), "service": s("api")}),
		ev("logs", 12, "POST /api/pay 503 connection timeout", map[string]event.Value{"host": s("web-2"), "status": i(503), "bytes": i(70), "level": s("ERROR"), "service": s("pay"), "tags": event.ArrayValue([]event.Value{s("x"), s("y")})}),
		ev("users", 0, "", map[string]event.Value{"host": s("web-1"), "owner": s("ops")}),
		ev("users", 0, "", map[string]event.Value{"host": s("web-2"), "owner": s("dev")}),
	}
	for _, e := range events {
		if _, err := db.AppendLines(e.Index, append(ndjson.AppendEvent(nil, e), '\n')); err != nil {
			t.Fatal(err)
		}
	}
	if err := db.Sync(); err != nil {
		t.Fatal(err)
	}

	return db
}

func execute(t *testing.T, db *DB, q string) string {
	t.Helper()
	c, err := query.Compile(q)
	if err != nil {
		return "ERROR " + err.Error()
	}
	res, err := db.Query(context.Background(), c, QueryOptions{Now: t0.Add(time.Hour)})
	if err != nil {
		return "ERROR " + err.Error()
	}

	return rowsText(res.Maps())
}

func rowsText(rows []map[string]event.Value) string {
	var lines []string
	for _, r := range rows {
		keys := make([]string, 0, len(r))
		for k := range r {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		parts := make([]string, 0, len(keys))
		for _, k := range keys {
			v := r[k]
			var val string
			switch v.Type() {
			case event.FieldTypeTimestamp:
				val = v.AsTimestamp().UTC().Format("15:04")
			case event.FieldTypeNull:
				val = "null"
			case event.FieldTypeString:
				val = strconv.Quote(v.AsString())
			case event.FieldTypeArray, event.FieldTypeObject:
				val = v.String()
			default:
				b, _ := json.Marshal(v.Interface())
				val = string(b)
			}
			parts = append(parts, k+"="+val)
		}
		lines = append(lines, strings.Join(parts, " "))
	}

	return strings.Join(lines, "\n")
}

func TestProjectingEventColumnsKeepsOnlyThem(t *testing.T) {
	db := openTest(t, Config{})
	e := ev("logs", 0, "GET /health 200", map[string]event.Value{"host": s("web-1")})
	e.Source, e.SourceType = "access.log", "nginx"
	if _, err := db.AppendLines("logs", append(ndjson.AppendEvent(nil, e), '\n')); err != nil {
		t.Fatal(err)
	}
	if err := db.Sync(); err != nil {
		t.Fatal(err)
	}
	for q, want := range map[string]string{
		"source=logs | fields _time":       "_time",
		"source=logs | fields _raw":        "_raw",
		"source=logs | fields _raw, _time": "_raw _time",
		"source=logs | table _time, host":  "_time host",
	} {
		c, err := query.Compile(q)
		if err != nil {
			t.Fatalf("%s: %v", q, err)
		}
		res, err := db.Query(context.Background(), c, QueryOptions{Now: t0.Add(time.Hour)})
		if err != nil || res.Len() != 1 {
			t.Fatalf("%s: %v", q, err)
		}
		keys := make([]string, 0)
		for k := range res.Maps()[0] {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		if got := strings.Join(keys, " "); got != want {
			t.Errorf("%s: returns columns %s, want %s", q, got, want)
		}
	}
}

func TestExecute(t *testing.T) {
	db := executeDB(t)
	cases := []struct {
		q, want string
	}{
		{"source=logs | where status >= 500 | fields host, status",
			"host=\"web-2\" status=503\nhost=\"web-2\" status=500"},
		{"search source=logs connection refused | fields host",
			`host="web-2"`},
		{"search source=logs conn* NOT timeout | fields status",
			"status=500"},
		{"source=logs | where match(level, 'error') | fields status",
			"status=503\nstatus=500"},
		{"source=logs | where match(host, '2 3') | fields status",
			"status=503\nstatus=404\nstatus=500"},
		{"source=logs | where match(host, 'web 3', operator='AND') | fields status",
			"status=404"},
		{"source=logs | where match_phrase(_raw, 'connection Timeout') | fields status",
			"status=503"},
		{"source=logs | where match_phrase_prefix(_raw, 'conn') | fields status",
			"status=503\nstatus=500"},
		{"source=logs | where match_phrase_prefix(_raw, 'connection ref') | fields status",
			"status=500"},
		{`search source=logs "connection timeout" | fields status`,
			"status=503"},
		{"source=logs | where match_phrase(_raw, 'API: users, 200 (user) alice') | fields status",
			"status=200"},
		{"source=logs | where match_phrase(_raw, 'api users 200 alice') | fields status",
			""},
		{"source=logs | where match_phrase(_raw, 'post connection', slop=3) | fields status",
			"status=503\nstatus=500"},
		{"source=logs | where match_phrase(_raw, 'post connection', slop=2) | fields status",
			""},
		{"source=logs | where match_phrase(_raw, 'connection 500', slop=2) | fields status",
			"status=500"},
		{"source=logs | where match_phrase(_raw, 'connection 500', slop=1) | fields status",
			""},
		{"source=logs | where match_phrase_prefix(_raw, 'GET api user') | fields status",
			"status=404\nstatus=200"},
		{"source=logs | where match_phrase_prefix(_raw, 'post conn', slop=3) | fields status",
			"status=503\nstatus=500"},
		{"source=logs | where not match_phrase(_raw, 'get api') | fields status",
			"status=503\nstatus=200\nstatus=500"},
		{"source=logs | where query_string(['_raw'], 'connection AND (refused OR timeout)') | fields status",
			"status=503\nstatus=500"},
		{"source=logs | where query_string(['_raw'], 'conn* -timeout') | fields status",
			"status=500"},
		{"source=logs | where query_string(['_raw'], 'C?NNECTION') | fields status",
			"status=503\nstatus=500"},
		{"source=logs | where query_string(['_raw'], '*fused OR *ealt*') | fields status",
			"status=200\nstatus=500"},
		{"source=logs | where query_string(['_raw'], '/us(er|ers)/') | fields status",
			"status=404\nstatus=200"},
		{"source=logs | where query_string(['_raw'], '/api.users/') | fields status",
			""},
		{"source=logs | where query_string(['_raw'], 'conection~1') | fields status",
			"status=503\nstatus=500"},
		{"source=logs | where query_string(['_raw'], 'timeot~ OR refsed~1') | fields status",
			"status=503\nstatus=500"},
		{"source=logs | where query_string(['_raw'], 'timeot~', fuzziness=0) | fields status",
			""},
		// A term is compared as it is written, its dash an edit away.
		{"source=logs | where query_string(['_raw'], 'time-out~1') | fields status",
			"status=503"},
		{"source=logs | where simple_query_string(['_raw'], 'time-out~1 + refu-sed~1') | fields status",
			""},
		{"source=logs | where simple_query_string(['_raw'], '*') | stats count() as n",
			"n=5"},
		{"source=logs | where query_string(['_raw'], 'status:500', type='phrase') | fields status",
			"status=500"},
		{"source=logs | where query_string(['_raw'], '/[0-9]{03}/ AND /us.r+s?|\\|x/') | fields status",
			"status=404\nstatus=200"},
		{"source=logs | where query_string(['_raw'], '\"post connection\"~3') | fields status",
			"status=503\nstatus=500"},
		{"source=logs | where query_string(['_raw'], '\"post connection\"', phrase_slop=3) | fields status",
			"status=503\nstatus=500"},
		{"source=logs | where query_string(['_raw'], 'level:error AND status:[500 TO 502]') | fields status",
			"status=500"},
		{"source=logs | where query_string(['_raw'], 'status:404 OR status:>=503') | fields status",
			"status=503\nstatus=404"},
		{"source=logs | where query_string(['_raw'], 'status:{200 TO 503}') | fields status",
			"status=404\nstatus=500"},
		{"source=logs | where query_string(['_raw'], 'service:(api pay) -level:info') | fields status",
			"status=503\nstatus=404\nstatus=500"},
		{"source=logs | where query_string(['_raw'], '_exists_:tags OR host:\"web-3\"') | fields status",
			"status=503\nstatus=404"},
		// A term of two tokens is either of them, as in a match.
		{"source=logs | where query_string(['_raw'], 'host:web-3') | stats count() as n",
			"n=5"},
		{"source=logs | where query_string(['_raw'], 'host:web-3', default_operator='and') | fields status",
			"status=404"},
		{"source=logs | where query_string(['_raw'], 'NOT _exists_:tags AND NOT api') | fields status",
			"status=200"},
		{"source=logs | where query_string('alice OR 404') | fields status",
			"status=404\nstatus=200"},
		{"source=logs | where query_string(['*'], 'pay AND tim*') | fields status",
			"status=503"},
		{"source=logs | where query_string(['_raw'], 'get api users health', minimum_should_match=3) | fields status",
			"status=404\nstatus=200"},
		{"source=logs | where query_string(['_raw', 'level'], 'error users', default_operator='and') | fields status",
			""},
		{"source=logs | where query_string(['_raw', 'level'], 'error orders', type='cross_fields', default_operator='and') | fields status",
			"status=500"},
		{"source=logs | where query_string(['_raw'], 'GET (health)', escape=true) | fields bytes",
			"bytes=30\nbytes=10\nbytes=100"},
		// A query matches an event or does not, where a match of a field
		// without text is unknown.
		{"source=logs | where not query_string(['tags'], 'x') | stats count() as n",
			"n=5"},
		{"source=logs | where not match(tags, 'x') | stats count() as n",
			"n=0"},
		{"source=logs | where simple_query_string(['_raw', 'level'], 'conn* +error') | fields status",
			"status=503\nstatus=500"},
		{"source=logs | where simple_query_string(['_raw'], '\"api users\" + -bob') | fields status",
			"status=200"},
		{"source=logs | where simple_query_string(['_raw'], 'conection~1 + (refused | \"503 connection\")') | fields status",
			"status=503\nstatus=500"},
		{"source=logs | where simple_query_string(['_raw'], 'get post health', minimum_should_match=2) | fields status",
			"status=200"},
		{"source=logs | where multi_match(['_raw', 'service'], 'pay health') | fields status",
			"status=503\nstatus=200"},
		{"source=logs | where multi_match(['host', 'service'], 'web api', operator='and') | fields status",
			""},
		{"source=logs | where multi_match(['host', 'service'], 'web api', operator='and', type='cross_fields') | fields status",
			"status=404\nstatus=500\nstatus=200"},
		{"source=logs | where multi_match(['_raw', 'level'], 'connection ref', type='phrase_prefix') | fields status",
			"status=500"},
		{"source=logs | where multi_match(['_raw'], 'conection refusd', fuzziness='AUTO', operator='and') | fields status",
			"status=500"},
		{"source=logs | where match_bool_prefix(_raw, 'connection ref', operator='and') | fields status",
			"status=500"},
		{"source=logs | where match_bool_prefix(_raw, 'health ref') | fields status",
			"status=200\nstatus=500"},
		{"source=logs | where match(_raw, 'post connection refused timeout', minimum_should_match=3) | fields status",
			"status=503\nstatus=500"},
		{"source=logs | where match(_raw, 'post connection refused timeout', minimum_should_match=4) | fields status",
			""},
		{"source=logs | where match(_raw, 'conection', fuzziness=1) | fields status",
			"status=503\nstatus=500"},
		{"source=logs | stats count() as n by service | where query_string(['service'], 'api OR we?') | sort service | fields service, n",
			"n=3 service=\"api\"\nn=1 service=\"web\""},
		{"source=logs | eval hit = query_string(['_raw'], 'conn* refused', minimum_should_match=2) | where hit | fields status",
			"status=500"},
		{`search source=logs "users 404, user: bob" | fields status`,
			"status=404"},
		{"search source=logs alice@example.com OR api/pay | fields status",
			"status=503\nstatus=200"},
		{`search source=logs NOT "api users" | fields status`,
			"status=503\nstatus=200\nstatus=500"},
		{"search source=logs status=404 OR level=ERROR | fields status",
			"status=503\nstatus=404\nstatus=500"},
		{"search source=logs host=web-* host!=web-2 | fields host",
			"host=\"web-3\"\nhost=\"web-1\"\nhost=\"web-1\""},
		{"source=logs earliest='2024-02-01 09:05:00' | fields status",
			"status=503\nstatus=404"},
		{"source=logs | stats count() as n, sum(bytes) as b by level | sort level",
			"b=120 level=\"ERROR\" n=2\nb=110 level=\"INFO\" n=2\nb=30 level=\"WARN\" n=1"},
		{"source=logs | stats count() by span(@timestamp, 5m) | sort `span(@timestamp,5m)`",
			"count()=3 span(@timestamp,5m)=09:00\ncount()=1 span(@timestamp,5m)=09:05\ncount()=1 span(@timestamp,5m)=09:10"},
		{"source=logs | stats count(eval(status >= 500)) as errors, dc(host) as hosts",
			"errors=2 hosts=3"},
		{"source=logs | stats earliest(status, @timestamp) as e, latest(status, _time) as l, earliest(host) as h",
			"e=200 h=\"web-1\" l=503"},
		{"source=logs | eventstats max(bytes) as mx by service | where bytes = mx | fields host",
			"host=\"web-2\"\nhost=\"web-1\"\nhost=\"web-1\""},
		{"source=logs | streamstats count() as n | fields n",
			"n=1\nn=2\nn=3\nn=4\nn=5"},
		{"source=logs | dedup host | sort host | fields host",
			"host=\"web-1\"\nhost=\"web-2\"\nhost=\"web-3\""},
		{"source=logs | sort - bytes | head 2 | fields bytes",
			"bytes=100\nbytes=70"},
		{"source=logs | head 2 from 3 | fields status",
			"status=500\nstatus=200"},
		{"source=logs | top 2 host",
			"count=2 host=\"web-1\"\ncount=2 host=\"web-2\""},
		{"source=logs | rare level",
			"count=1 level=\"WARN\"\ncount=2 level=\"ERROR\"\ncount=2 level=\"INFO\""},
		{"source=logs | parse _raw '(?<method>[A-Z]+) (?<path>\\S+)' | where path = '/health' | fields method",
			`method="GET"`},
		{"source=logs | grok _raw '%{WORD:verb} %{URIPATH:uri} %{NUMBER:code}' | where code = '404' | fields verb, uri",
			`uri="/api/users" verb="GET"`},
		{"source=logs | rex field=_raw 'user=(?<email>\\S+)' | where isnotnull(email) | fields email",
			"email=\"bob@example.org\"\nemail=\"alice@example.com\""},
		{"source=logs | regex host = '^web-[13]$' | fields host",
			"host=\"web-3\"\nhost=\"web-1\"\nhost=\"web-1\""},
		{"source=logs | eval doc = json_object('a', status) | spath input=doc path=a output=st | where st > 400 | fields st",
			"st=503\nst=404\nst=500"},
		{"source=logs | where status >= 500 | eval doc = concat('{\"user\":{\"name\":\"', host, '\"}}') | spath input=doc | fields doc.user.name",
			"doc.user.name=\"web-2\"\ndoc.user.name=\"web-2\""},
		{"source=logs | where status = 404 | eval doc = concat('{\"user\":{\"name\":\"', host, '\"}}') | spath input=doc | fields doc, status | fields doc.user.name, status",
			"doc.user.name=\"web-3\" status=404"},
		{"source=logs | where status = 404 | eval doc = concat('{\"user\":{\"name\":\"', host, '\"}}') | spath input=doc | table doc.user.name, doc.user",
			"doc.user={\"name\":\"web-3\"} doc.user.name=\"web-3\""},
		{"source=logs | where status = 200 | join left=l right=r on l.host = r.host users | fields host, owner",
			"host=\"web-1\" owner=\"ops\"\nhost=\"web-1\" owner=\"ops\""},
		{"source=logs | lookup users host replace owner | where isnotnull(owner) | fields status, owner",
			"owner=\"ops\" status=200\nowner=\"dev\" status=500\nowner=\"ops\" status=200\nowner=\"dev\" status=503"},
		{"source=logs | where host in [ source=users | where owner = 'dev' | fields host ] | fields status",
			"status=503\nstatus=500"},
		{"source=logs | where bytes > [ source=logs | stats avg(bytes) ] | fields bytes",
			"bytes=70\nbytes=100"},
		{"source=logs | where status = 404 | append [ search source=users | where owner = 'ops' ] | fields host",
			"host=\"web-3\"\nhost=\"web-1\""},
		{"source=logs | stats count() as n by level | sort level | appendpipe [ stats sum(n) as n ] | fields n",
			"n=2\nn=2\nn=1\nn=5"},
		{"source=logs | where status = 503 | eval z = nul | fillnull with 0 in z | fields z",
			"z=0"},
		{"source=logs | where status = 503 | eval y = transform(tags, (t, i) -> concat(t, tostring(i))) | fields y",
			`y=["x0","y1"]`},
		{"source=logs | where status = 503 | expand tags as tag | fields tag",
			"tag=\"x\"\ntag=\"y\""},
		{"source=logs | where status = 503 | mvexpand tags | fields tags",
			"tags=\"x\"\ntags=\"y\""},
		{"source=logs | trendline sma(2, bytes) as avg2 | fields avg2",
			"avg2=null\navg2=50\navg2=20\navg2=30\navg2=75"},
		{"source=logs | sort _time | trendline sma(2, bytes) as avg2 | fields avg2",
			"avg2=null\navg2=75\navg2=30\navg2=20\navg2=50"},
		{"source=logs | timechart span=5m count() by service",
			"_time=09:00 count()=2 service=\"api\"\n_time=09:00 count()=1 service=\"web\"\n_time=09:05 count()=1 service=\"api\"\n_time=09:10 count()=1 service=\"pay\""},
		{"source=logs | timechart span=10m limit=1 count() by service",
			"_time=09:00 count()=1 service=\"OTHER\"\n_time=09:00 count()=3 service=\"api\"\n_time=09:10 count()=1 service=\"OTHER\""},
		{"source=logs | chart count() by level, service",
			"count()=1 level=\"ERROR\" service=\"api\"\ncount()=1 level=\"ERROR\" service=\"pay\"\ncount()=1 level=\"INFO\" service=\"api\"\ncount()=1 level=\"INFO\" service=\"web\"\ncount()=1 level=\"WARN\" service=\"api\""},
		{"source=logs | stats count() as n by level | sort level | transpose",
			"column=\"level\" row 1=\"ERROR\" row 2=\"INFO\" row 3=\"WARN\"\ncolumn=\"n\" row 1=2 row 2=2 row 3=1"},
		{"source=logs | where status = 200 | fields host, bytes | addcoltotals labelfield=host label='Sum'",
			"bytes=100 host=\"web-1\"\nbytes=10 host=\"web-1\"\nbytes=110 host=\"Sum\""},
		{"source=logs | fields service, host | mvcombine host | where service = 'api' | fields host",
			`host=["web-1","web-2","web-3"]`},
		{"makeresults count=2 | eval x = 1 | fields x",
			"x=1\nx=1"},
		{"makeresults format=json data='[{\"a\":1},{\"a\":2}]' | stats sum(a) as total",
			"total=3"},
		{"makeresults format=json data='[{\"x\":1},{\"x\":1.0},{\"x\":\"1\"},{\"x\":2}]' | stats dc(x) as d, distinct_count_approx(x) as a",
			"a=3 d=3"},
		{"source=logs | replace 'web-*' WITH 'host-*' IN host | dedup host | sort host | fields host",
			"host=\"host-1\"\nhost=\"host-2\"\nhost=\"host-3\""},
		{"source=logs | eval b = tostring(bytes) | convert num(b) as n | where n > 60 | fields n",
			"n=70\nn=100"},
		{"source=logs | bin bytes span=50 as bucket | dedup bucket | sort bucket | fields bucket",
			"bucket=\"0-50\"\nbucket=\"100-150\"\nbucket=\"50-100\""},
		{"source=logs | where status = 200 | reverse | fields bytes",
			"bytes=100\nbytes=10"},
		{"source=logs | patterns _raw mode=aggregation | where pattern_count > 1 | fields patterns_field, pattern_count",
			"pattern_count=2 patterns_field=\"<*> /<*>/<*> <*> <*>=<*>@<*>.<*>\"\npattern_count=2 patterns_field=\"<*> /<*>/<*> <*> <*> <*>\""},
		{"union [search source=logs | where status = 404] [search source=users | where owner = 'dev'] | fields host",
			"host=\"web-3\"\nhost=\"web-2\""},
		{"source=logs | stats count() as c by service, level | xyseries service level in ('ERROR', 'INFO') c",
			"c: ERROR=1 c: INFO=1 service=\"api\"\nc: ERROR=1 c: INFO=null service=\"pay\"\nc: ERROR=null c: INFO=1 service=\"web\""},
		{"describe users | fields COLUMN_NAME, TYPE_NAME",
			"COLUMN_NAME=\"_time\" TYPE_NAME=\"timestamp\"\nCOLUMN_NAME=\"host\" TYPE_NAME=\"string\"\nCOLUMN_NAME=\"owner\" TYPE_NAME=\"string\""},
	}
	for _, c := range cases {
		if got := execute(t, db, c.q); got != c.want {
			t.Errorf("%s\n got:\n%s\nwant:\n%s", c.q, got, c.want)
		}
	}
}
