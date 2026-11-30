package columnar

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/ppl"
)

// textEvents are the events of the indexes of textDB: messages that share
// words in several forms, one that is a whole value of its own, a number, a
// boolean and an event without a message.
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
}

// textDB returns a database with the events of textEvents, numbered in n,
// in three indexes: words and notes name msg among their text fields, and
// plain names none.
func textDB(t *testing.T) *DB {
	t.Helper()
	db, err := Open(testConfig(t.TempDir()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	for index, fields := range map[string][]string{"words": {"msg"}, "notes": {"msg", "note"}, "plain": {}} {
		if _, _, err := db.Create(index, Settings{TextFields: fields}); err != nil {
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

// asked returns the rows of a query as the columnar executor gives them,
// after checking that the row operators give the same.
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

// A comparison on a text field matches the tokens of the field as the
// relevance functions do, and on any other field the whole value, as a
// where comparison does on every field.
func TestSearchComparesTheWordsOfATextField(t *testing.T) {
	db := textDB(t)
	const count = ` | stats count() as n, values(_time) as at`
	for _, c := range []struct {
		search, words, whole string
		// n is the number of events that the search finds in words.
		n int
	}{
		{`msg=payment`, `match(msg, 'payment')`, `msg = 'payment'`, 2},
		{`msg=PAYMENT`, `match(msg, 'payment')`, `msg = 'PAYMENT'`, 2},
		{`msg="failed to place order"`, `match_phrase(msg, 'failed to place order')`, `msg = 'failed to place order'`, 2},
		{`msg="order failed"`, `match_phrase(msg, 'order failed')`, `msg = 'order failed'`, 1},
		{`msg="expected 200 got 404"`, `match_phrase(msg, 'expected 200 got 404')`, `msg = 'expected 200 got 404'`, 1},
		{`msg=charg*`, `match_phrase_prefix(msg, 'charg')`, `like(msg, 'charg%')`, 2},
		{`msg=c?che`, `query_string(['msg'], 'c?che')`, `like(msg, 'c_che')`, 2},
		{`msg=*tion`, `query_string(['msg'], '*tion')`, `like(msg, '%tion')`, 2},
		// A star alone asks a text field for a value of any kind.
		{`msg=*`, `isnotnull(msg)`, `like(msg, '%')`, 13},
		// A value with punctuation is the phrase of its tokens, quoted or not.
		{`msg=web-01`, `match_phrase(msg, 'web 01')`, `msg = 'web-01'`, 1},
		{`msg=refused/action`, `match_phrase(msg, 'refused action')`, `msg = 'refused/action'`, 1},
		{`msg="charg*"`, `match(msg, 'charg')`, `msg = 'charg*'`, 0},
		// A number or a boolean is a word of a text field, and a value of
		// any other.
		{`msg=404`, `match(msg, '404')`, `msg = 404`, 1},
		{`msg=true`, `match(msg, 'true')`, `msg = true`, 0},
		{`msg=""`, `false`, `msg = ''`, 0},
		{`msg="!!"`, `false`, `msg = '!!'`, 0},
		{`msg!=payment`, `not query_string(['msg'], 'payment')`, `not coalesce(msg = 'payment', false)`, 12},
		{`NOT msg=payment`, `not query_string(['msg'], 'payment')`, `not coalesce(msg = 'payment', false)`, 12},
		{`msg!=charg*`, `not query_string(['msg'], 'charg*')`, `not coalesce(like(msg, 'charg%'), false)`, 12},
		{`msg IN (cache, "place order")`, `match(msg, 'cache') or match_phrase(msg, 'place order')`, `msg in ('cache', 'place order')`, 4},
		{`msg=payment OR msg=cache`, `match(msg, 'payment cache')`, `msg = 'payment' or msg = 'cache'`, 4},
		{`msg=failed host=web-02`, `match(msg, 'failed') and host = 'web-02'`, `msg = 'failed' and host = 'web-02'`, 2},
		{`msg=order NOT msg=failed`, `match(msg, 'order') and not query_string(['msg'], 'failed')`, `msg = 'order' and not coalesce(msg = 'failed', false)`, 1},
		// A comparison on another field is the same in every index.
		{`host=payment`, `host = 'payment'`, `host = 'payment'`, 1},
		{`host=web-*`, `like(host, 'web-%')`, `like(host, 'web-%')`, 9},
	} {
		got := asked(t, db, `search source=words `+c.search+count)
		if want := asked(t, db, `source=words | where `+c.words+count); got != want {
			t.Errorf("%s on a text field\n got  %s\n want %s", c.search, got, want)
		}
		if !strings.Contains(got, fmt.Sprintf("n=%d", c.n)) {
			t.Errorf("%s on a text field: %s, want %d events", c.search, got, c.n)
		}
		plain := asked(t, db, `search source=plain `+c.search+count)
		if want := asked(t, db, `source=plain | where `+c.whole+count); plain != want {
			t.Errorf("%s on a field that is no text field\n got  %s\n want %s", c.search, plain, want)
		}
	}
}

// The where command compares whole values whatever the index says, and so
// do the comparisons of a search that order values.
func TestTextFieldsLeaveOtherComparisonsAsTheyAre(t *testing.T) {
	db := textDB(t)
	for _, q := range []string{
		`| where msg = 'payment' | stats count() as n`,
		`| where msg != 'payment' | stats count() as n`,
		`| where like(msg, 'charg%') | stats count() as n`,
		`msg>"d" | stats count() as n`,
		`msg<="charge declined, cache miss" | stats count() as n`,
		`payment | stats count() as n`,
		`"failed to place order" | stats count() as n`,
	} {
		words, plain := asked(t, db, `search source=words `+q), asked(t, db, `search source=plain `+q)
		if words != plain || words == "" {
			t.Errorf("%s\n words %s\n plain %s", q, words, plain)
		}
	}
	if got := asked(t, db, `source=words | where msg = 'payment' | stats count() as n`); got != "n=1" {
		t.Errorf("where compares the whole value of a text field: %s", got)
	}
	// The rows of a subsearch come from no one index.
	if got := asked(t, db, `search source=[ search source=words | fields msg ] msg=payment | stats count() as n`); got != "n=1" {
		t.Errorf("a comparison over the rows of a subsearch: %s", got)
	}
	// A subsearch reads its own index as that index says.
	if got := asked(t, db, `source=plain | where host in [ search source=words msg=restarted | fields msg, host | fields host ] | stats count() as n`); got != "n=1" {
		t.Errorf("a comparison inside a subsearch: %s", got)
	}
}

// A search of several indexes reads the field in each as that index says,
// whatever the operators above the search are.
func TestSearchOfIndexesThatReadAFieldInBothWays(t *testing.T) {
	db := textDB(t)
	for _, c := range []struct{ query, want string }{
		{`search source=words,notes msg=payment | stats count() as n by idx | sort idx`, "idx=notes n=2; idx=words n=2"},
		{`search source=words,plain msg=payment | stats count() as n by idx | sort idx`, "idx=plain n=1; idx=words n=2"},
		{`search source=* msg=payment | stats count() as n by idx | sort idx`, "idx=notes n=2; idx=plain n=1; idx=words n=2"},
		{`search source=*s msg=payment | stats count() as n`, "n=4"},
		{`search source=* msg!=payment | stats count() as n by idx | sort idx`, "idx=notes n=12; idx=plain n=13; idx=words n=12"},
		{`search source=* msg=order* host=web-0* | stats count() as n by idx | sort idx`, "idx=notes n=3; idx=plain n=1; idx=words n=3"},
		// The newest events, and those after an offset, are found among
		// the newest of each group of indexes.
		{`search source=plain,words msg=payment | sort - _time, idx | head 3 | fields idx, msg`,
			"idx=words msg=Payment failed: connection timeout to gateway; idx=plain msg=payment; idx=words msg=payment"},
		{`search source=* msg=payment | sort - _time, idx | head 2 | fields idx`, "idx=notes; idx=words"},
		{`search source=* msg=order* | fields idx, msg | sort idx, msg | head 2`,
			"idx=notes msg=Failed To Place Order; idx=notes msg=charging card for order"},
		{`search source=* msg=order* | sort idx, - _time | head 4 from 3 | fields idx, host`,
			"host=web-02 idx=notes; host=web-02 idx=plain; host=web-02 idx=words; host=web-01 idx=words"},
		// Counts, sums and bounds are those of the groups put together;
		// a count of distinct values is made of the rows of all of them.
		{`search source=* msg=payment | stats count() as n | where n > 4`, "n=5"},
		{`search source=* msg=payment | stats count() as n, min(host) as lo, max(host) as hi, sum(n) as total`, "hi=web-01 lo=db-01 n=5 total=12"},
		{`search source=* msg=nothing | stats count() as n, sum(n) as total`, "n=0 total=<null>"},
		{`search source=* msg=order* | stats count() as n, dc(host) as hosts`, "hosts=3 n=9"},
		{`search source=* msg=payment | eval whole = if(msg = "payment", "yes", "no") | stats count() as n by whole | sort whole`,
			"n=2 whole=no; n=3 whole=yes"},
		{`search source=* msg=payment | where host = "db-01" | stats count() as n by idx | sort idx`, "idx=notes n=1; idx=plain n=1; idx=words n=1"},
	} {
		if got := asked(t, db, c.query); got != c.want {
			t.Errorf("%s\n got  %s\n want %s", c.query, got, c.want)
		}
	}
	// note is a text field of one index of three, and no event holds it.
	if got := asked(t, db, `search source=* note=x OR msg=payment | stats count() as n`); got != "n=5" {
		t.Errorf("two fields that the indexes read in three ways: %s", got)
	}
}

// A search by a comparison on a text field reads the blocks that a search
// by match reads, and settles its words in them the same way. The two run
// on indexes of their own with the same events, since a query leaves out
// the blocks that an earlier one with its filter found empty.
func TestSearchOnATextFieldSkipsTheBlocksThatMatchSkips(t *testing.T) {
	db, err := Open(blocksConfig(t.TempDir()))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	rare := `{"ts":%d,"host":"h9","msg":"quota exceeded for tenant zebra"}` + "\n"
	for _, index := range []string{"searched", "matched"} {
		if _, _, err := db.Create(index, Settings{TextFields: []string{"msg"}}); err != nil {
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
			read[i] = fmt.Sprintf("blocks %d, skipped by token %d, words by list %d, by filter %d, by text %d",
				st.Blocks, st.SkippedByToken, st.WordsByList, st.WordsByFilter, st.WordsByText)
			if search == `msg=zebra` && st.SkippedByToken == 0 {
				t.Errorf("%s skipped no block by its token filter: %s", q, read[i])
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
