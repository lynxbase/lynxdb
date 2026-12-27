package columnar

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/ppl"
)

// textEvents holds messages that share tokens across case and punctuation,
// numbers, booleans, negative numbers, and events missing fields.
var textEvents = []string{
	`{"host":"web-01","msg":"Payment failed: connection timeout to gateway"}`,
	`{"host":"web-02","msg":"failed to place order 1234"}`,
	`{"host":"web-01","msg":"charging card for order"}`,
	`{"host":"web-02","msg":"charge declined, cache miss"}`,
	`{"host":"db-01","msg":"payment"}`,
	`{"host":"db-01","msg":"connection refused; action=retry"}`,
	`{"host":"web-01","msg":"cache warmed"}`,
	`{"host":"web-02","msg":404}`,
	`{"host":"web-01"}`,
	`{"host":"db-01","msg":"Failed To Place Order"}`,
	`{"host":"web-02","msg":"order failed"}`,
	`{"host":"web-01","msg":"expected 200, got 404"}`,
	`{"host":"db-01","msg":true}`,
	`{"host":"payment","msg":"web-01 restarted"}`,
	`{"host":"WEB-01","msg":"cache=true","delta":-5}`,
	`{"host":"web-01.prod","msg":"backup ok","delta":"-5"}`,
	`{"host":"prod-web-01-a","msg":"canary check","delta":5}`,
	`{"host":"web-02","delta":"5"}`,
}

// textDB loads textEvents, numbered in n, into two indexes a and b created
// with default settings (zero per-index configuration).
func textDB(t *testing.T) *DB {
	t.Helper()
	db, err := Open(testConfig(t.TempDir()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	for _, index := range []string{"a", "b"} {
		if _, _, err := db.Create(index, Settings{}); err != nil {
			t.Fatal(err)
		}
		var b strings.Builder
		for i, e := range textEvents {
			fmt.Fprintf(&b, `{"ts":%d,"idx":%q,"n":%d,%s`+"\n", testNow.UnixMicro()-int64(i), index, i, e[1:])
		}
		if _, err := appendTo(db, index, []byte(b.String())); err != nil {
			t.Fatal(err)
		}
	}
	if err := db.Sync(); err != nil {
		t.Fatal(err)
	}

	return db
}

// asked returns the rows of a query from the columnar executor after checking
// that the row operators produce identical output.
func asked(t *testing.T, db *DB, text string) string {
	t.Helper()
	compiled, err := ppl.Compile(text)
	if err != nil {
		t.Fatalf("%s: %v", text, err)
	}
	var got [2]string
	for i, opts := range []Options{{Now: testNow}, {Now: testNow, rows: true}} {
		res, err := db.Query(context.Background(), compiled.Plan, opts)
		if err != nil {
			t.Fatalf("%s: %v", text, err)
		}
		got[i] = render(res.Maps())
	}
	if got[0] != got[1] {
		t.Errorf("%s\n columnar %s\n rows     %s", text, got[0], got[1])
	}

	return got[0]
}

func TestSearchMatchesFieldTokens(t *testing.T) {
	t.Parallel()
	db := textDB(t)
	const count = ` | stats count() as n, values(_time) as at`
	for _, c := range []struct {
		search, equiv string
		n             int
	}{
		{`msg=payment`, `match(msg, 'payment')`, 2},
		{`msg=PAYMENT`, `match(msg, 'payment')`, 2},
		{`msg="failed to place order"`, `match_phrase(msg, 'failed to place order')`, 2},
		{`msg="order failed"`, `match_phrase(msg, 'order failed')`, 1},
		{`msg="expected 200 got 404"`, `match_phrase(msg, 'expected 200 got 404')`, 1},
		{`msg=charg*`, `match_phrase_prefix(msg, 'charg')`, 2},
		{`msg=c?che`, `query_string(['msg'], 'c?che')`, 3},
		{`msg=*tion`, `query_string(['msg'], '*tion')`, 2},
		{`msg=*`, `isnotnull(msg)`, 16},
		{`msg=web-01`, `match_phrase(msg, 'web 01')`, 1},
		{`msg=refused/action`, `match_phrase(msg, 'refused action')`, 1},
		{`host=web-01`, `match_phrase(host, 'web 01')`, 8},
		{`host=web-*`, `like(host, 'web-%', false)`, 12},
		{`host=WEB-*`, `like(host, 'WEB-%', false)`, 12},
		{`msg="charg*"`, `match(msg, 'charg')`, 0},
		{`msg=404`, `query_string(['msg'], 'msg:404')`, 2},
		{`msg=true`, `query_string(['msg'], 'msg:true')`, 2},
		{`delta=-5`, `delta = -5`, 2},
		{`msg=""`, `false`, 0},
		{`msg="!!"`, `false`, 0},
		{`msg!=payment`, `not query_string(['msg'], 'payment')`, 16},
		{`NOT msg=payment`, `not query_string(['msg'], 'payment')`, 16},
		{`msg!=404`, `not query_string(['msg'], 'msg:404')`, 16},
		{`msg!=true`, `not query_string(['msg'], 'msg:true')`, 16},
		{`msg!=charg*`, `not query_string(['msg'], 'charg*')`, 16},
		{`host!=web-*`, `not coalesce(like(host, 'web-%', false), false)`, 6},
		{`msg IN (cache, "place order")`, `match(msg, 'cache') or match_phrase(msg, 'place order')`, 5},
		{`msg=payment OR msg=cache`, `match(msg, 'payment cache')`, 5},
		{`msg=failed host=web-02`, `match(msg, 'failed') and match_phrase(host, 'web 02')`, 2},
		{`msg=order NOT msg=failed`, `match(msg, 'order') and not query_string(['msg'], 'failed')`, 1},
	} {
		got := asked(t, db, `search source=a `+c.search+count)
		if want := asked(t, db, `source=a | where `+c.equiv+count); got != want {
			t.Errorf("%s\n got  %s\n want %s", c.search, got, want)
		}
		if !strings.Contains(got, fmt.Sprintf("n=%d", c.n)) {
			t.Errorf("%s: %s, want n=%d", c.search, got, c.n)
		}
	}

	// where host = 'web-01' compares the whole string, matching only exact "web-01".
	if got := asked(t, db, `source=a | where host = 'web-01' | stats count() as n`); got != "n=5" {
		t.Errorf("where host = 'web-01': got %s, want n=5", got)
	}

	// Negative numbers must not match positive values.
	if got := asked(t, db, `search source=a delta=-5 | fields n | sort n`); got != "n=14; n=15" {
		t.Errorf("delta=-5 matched %s, want n=14; n=15", got)
	}

	// Multi-index scans run in a single columnar scan.
	for _, q := range []string{
		`search source=a,b msg=payment | stats count() as n by idx | sort idx`,
		`search source=* msg=payment | stats count() as n by idx | sort idx`,
	} {
		if got := asked(t, db, q); got != "idx=a n=2; idx=b n=2" {
			t.Errorf("%s: got %s, want idx=a n=2; idx=b n=2", q, got)
		}
		compiled, err := ppl.Compile(q)
		if err != nil {
			t.Fatalf("%s: %v", q, err)
		}
		res, err := db.Query(context.Background(), compiled.Plan, Options{Now: testNow})
		if err != nil {
			t.Fatalf("%s: %v", q, err)
		}
		if _, ok := res.Stats(); !ok {
			t.Errorf("%s did not run in a single columnar scan", q)
		}
	}
}

func TestSearchLeavesWhereAndRangeComparisonsWhole(t *testing.T) {
	t.Parallel()
	db := textDB(t)
	for _, c := range []struct {
		query, want string
	}{
		{`source=a | where msg = 'payment' | stats count() as n`, "n=1"},
		{`source=a | where msg != 'payment' | stats count() as n`, "n=13"},
		{`source=a | where like(msg, 'charg%', true) | stats count() as n`, "n=2"},
		{`search source=a msg>"d" | stats count() as n`, "n=5"},
		{`search source=a msg<="charge declined, cache miss" | stats count() as n`, "n=7"},
		{`search source=a n>=5 | stats count() as n`, "n=13"},
		{`search source=[ search source=a | fields msg, host ] msg=payment | stats count() as n`, "n=2"},
		{`search source=[ search source=a | stats count() as c by host ] c=5 | stats count() as n`, "n=2"},
	} {
		if got := asked(t, db, c.query); got != c.want {
			t.Errorf("%s\n got  %s\n want %s", c.query, got, c.want)
		}
	}
}

func TestSearchFieldTermsSkipTheBlocksThatMatchSkips(t *testing.T) {
	t.Parallel()
	db, err := Open(blocksConfig(t.TempDir()))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	rare := `{"ts":%d,"host":"h9","msg":"quota exceeded for tenant zebra"}` + "\n"
	for _, index := range []string{"searched", "matched"} {
		if _, _, err := db.Create(index, Settings{}); err != nil {
			t.Fatal(err)
		}
		for run := range 2 {
			events := string(wordLines(run*20000, 20000)) + fmt.Sprintf(rare, testNow.UnixMilli()-int64(run))
			if _, err := appendTo(db, index, []byte(events)); err != nil {
				t.Fatal(err)
			}
			if err := db.Sync(); err != nil {
				t.Fatal(err)
			}
		}
		if _, _, err := db.Compact(index); err != nil {
			t.Fatal(err)
		}
	}
	for search, match := range map[string]string{
		`msg=zebra`:                       `match(msg, 'zebra')`,
		`msg="quota exceeded"`:            `match_phrase(msg, 'quota exceeded')`,
		`msg=timeout`:                     `match(msg, 'timeout')`,
		`msg=timeout msg=payment`:         `match(msg, 'timeout') and match(msg, 'payment')`,
		`msg=timeout OR msg=zebra`:        `match(msg, 'timeout zebra')`,
		`msg IN (zebra, quota, exceeded)`: `match(msg, 'zebra quota exceeded')`,
	} {
		var rows, read [2]string
		for i, q := range []string{`search source=searched ` + search, `source=matched | where ` + match} {
			compiled, err := ppl.Compile(q + ` | stats count() as n`)
			if err != nil {
				t.Fatalf("%s: %v", q, err)
			}
			res, err := db.Query(context.Background(), compiled.Plan, Options{Now: testNow, Workers: 1})
			if err != nil {
				t.Fatalf("%s: %v", q, err)
			}
			st, ok := res.Stats()
			if !ok {
				t.Fatalf("%s did not run in the columnar executor", q)
			}
			rows[i] = render(res.Maps())
			read[i] = fmt.Sprintf("blocks %d, counted by index %d, skipped by token %d, words by list %d, by filter %d, by text %d",
				st.Blocks, st.CountedByIndex, st.SkippedByToken, st.WordsByList, st.WordsByFilter, st.WordsByText)
			if search == `msg=zebra` && st.SkippedByToken == 0 && st.CountedByIndex == 0 {
				t.Errorf("%s skipped no block by its token filter or part word counts: %s", q, read[i])
			}
		}
		if rows[0] != rows[1] || rows[0] == "n=0" {
			t.Errorf("%s: %s, and %s: %s", search, rows[0], match, rows[1])
		}
		if read[0] != read[1] {
			t.Errorf("%s read %s\n%s read %s", search, read[0], match, read[1])
		}
	}
}
