package exec_test

import (
	"context"
	"fmt"
	"math"
	"math/rand"
	"strings"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/colstore"
	"github.com/lynxbase/lynxdb/pkg/colstore/exec"
	"github.com/lynxbase/lynxdb/pkg/colstore/part"
	"github.com/lynxbase/lynxdb/pkg/colstore/tokenfilter"
)

func TestFreeTextNumberPruning(t *testing.T) {
	t.Parallel()
	const (
		blockRows = 512
		numBlocks = 8
	)
	baseTime := int64(1_700_000_000_000_000_000)
	docs := make([][]byte, 0, blockRows*numBlocks)
	for b := range numBlocks {
		for r := range blockRows {
			// Offset row ids above 100_000 so they don't collide with tested values like 0 or 42.
			id := 100_000 + b*blockRows + r
			ts := baseTime + int64(b*blockRows+r)*1000
			k := fmt.Sprintf("b%d", b)
			var doc string
			switch b {
			case 0:
				// Positive int, negative int, positive/negative floats, and -0.5 (whole part 0).
				switch r {
				case 10:
					doc = fmt.Sprintf(`{"id":%d,"k":%q,"order_id":7925976,"msg":"order ok"}`, id, k)
				case 20:
					doc = fmt.Sprintf(`{"id":%d,"k":%q,"delta":-42,"msg":"adjust"}`, id, k)
				case 30:
					doc = fmt.Sprintf(`{"id":%d,"k":%q,"price":88123.75,"msg":"sale"}`, id, k)
				case 40:
					doc = fmt.Sprintf(`{"id":%d,"k":%q,"negf":-99123.4,"msg":"refund"}`, id, k)
				case 50:
					doc = fmt.Sprintf(`{"id":%d,"k":%q,"zero_f":-0.5,"msg":"frac"}`, id, k)
				default:
					doc = fmt.Sprintf(`{"id":%d,"k":%q,"order_id":%d,"msg":"plain_word alpha"}`, id, k, 200_000+id)
				}
			case 1:
				// Holds string "0042" (and numeric 999, NOT 42).
				if r == 15 {
					doc = fmt.Sprintf(`{"id":%d,"k":%q,"code":999,"msg":"code 0042 seen"}`, id, k)
				} else {
					doc = fmt.Sprintf(`{"id":%d,"k":%q,"code":%d,"msg":"quiet"}`, id, k, 300_000+id)
				}
			case 2:
				// Holds string "42" only (NOT "0042", NOT numeric 42).
				if r == 25 {
					doc = fmt.Sprintf(`{"id":%d,"k":%q,"code":998,"msg":"code 42 seen"}`, id, k)
				} else {
					doc = fmt.Sprintf(`{"id":%d,"k":%q,"code":%d,"msg":"quiet"}`, id, k, 400_000+id)
				}
			case 3:
				// Holds integer 42 and no "42"/"0042" string.
				if r == 35 {
					doc = fmt.Sprintf(`{"id":%d,"k":%q,"order_id":42,"msg":"plain text"}`, id, k)
				} else {
					doc = fmt.Sprintf(`{"id":%d,"k":%q,"order_id":%d,"msg":"plain text"}`, id, k, 500_000+id)
				}
			case 4:
				// 18-digit int, 2^53 float (with a lower float so MinFloat < whole+1),
				// 1e18 float, MinInt64, and 19-digit string.
				switch r {
				case 4:
					doc = fmt.Sprintf(`{"id":%d,"k":%q,"f53":1.5,"fmax":1.5,"msg":"float low"}`, id, k)
				case 5:
					doc = fmt.Sprintf(`{"id":%d,"k":%q,"big":999999999999999999,"msg":"max18"}`, id, k)
				case 6:
					doc = fmt.Sprintf(`{"id":%d,"k":%q,"f53":9007199254740992.0,"msg":"pow53"}`, id, k)
				case 7:
					doc = fmt.Sprintf(`{"id":%d,"k":%q,"fmax":1000000000000000000.0,"msg":"e18"}`, id, k)
				case 8:
					doc = fmt.Sprintf(`{"id":%d,"k":%q,"min_i":%d,"msg":"minint64"}`, id, k, math.MinInt64)
				case 9:
					doc = fmt.Sprintf(`{"id":%d,"k":%q,"n19":"1234567890123456789","msg":"digits19"}`, id, k)
				default:
					doc = fmt.Sprintf(`{"id":%d,"k":%q,"code":%d,"msg":"edge block"}`, id, k, 600_000+id)
				}
			case 5:
				// Holds 7771234 only in a NoWords numeric column.
				if r == 11 {
					doc = fmt.Sprintf(`{"id":%d,"k":%q,"ignored_num":7771234,"msg":"hidden"}`, id, k)
				} else {
					doc = fmt.Sprintf(`{"id":%d,"k":%q,"code":%d,"msg":"hidden"}`, id, k, 700_000+id)
				}
			case 6:
				// Dense sequential range [50000, 50511] stored as a fallback interval.
				doc = fmt.Sprintf(`{"id":%d,"k":%q,"seq":%d,"msg":"dense"}`, id, k, 50_000+r)
			case 7:
				// Holds "7925976" only as text, with no matching numeric column.
				if r == 12 {
					doc = fmt.Sprintf(`{"id":%d,"k":%q,"code":997,"msg":"text 7925976 only"}`, id, k)
				} else {
					doc = fmt.Sprintf(`{"id":%d,"k":%q,"code":%d,"msg":"text only"}`, id, k, 800_000+id)
				}
			}
			// Inject timestamp field so each row has a clean 19-digit _time.
			doc = fmt.Sprintf(`{"ts":%d,%s`, ts, doc[1:])
			docs = append(docs, []byte(doc))
		}
	}

	s, err := colstore.OpenStore(t.TempDir(), colstore.StoreOptions{
		SortKey:       []string{"k"},
		TimeFields:    []string{"ts", "ignored_num"},
		BlockRows:     blockRows,
		MergeFanIn:    -1,
		FlushInterval: -1,
		FlushLevel:    part.LevelFastest,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	var lines []byte
	for _, doc := range docs {
		lines = append(append(lines, doc...), '\n')
	}
	if _, err := s.Append(lines); err != nil {
		t.Fatal(err)
	}
	if err := s.Sync(); err != nil {
		t.Fatal(err)
	}
	if err := s.Compact(); err != nil {
		t.Fatal(err)
	}
	snap := s.Table().Snapshot()
	defer snap.Release()

	word := func(s string) *exec.Expr { return exec.MatchAny(tokenfilter.Word(s).IgnoreCase()) }
	countOf := func(f *exec.Expr) exec.Node {
		return &exec.Aggregate{Input: &exec.Scan{Filter: f}, Aggs: []exec.Agg{{Name: "n", Func: exec.Count}}}
	}
	rowsOf := func(f *exec.Expr) exec.Node {
		return &exec.Sort{
			Input: &exec.Project{Input: &exec.Scan{Filter: f}, Exprs: []exec.Named{named("id", num("id"))}},
			By:    []exec.Order{{Column: "id"}},
		}
	}

	cases := []struct {
		name           string
		filter         *exec.Expr
		wantRows       int64
		minSkipped     int64
		minWordsFilter int64
	}{
		{"order id in int and text", word("7925976"), 2, 5, 0},
		{"leading zeros match string and int", word("0042"), 3, 4, 0},
		{"plain 42 matches string and ints", word("42"), 3, 4, 0},
		{"float whole part positive", word("88123"), 1, 6, 0},
		{"float whole part negative", word("99123"), 1, 6, 0},
		{"zero matches -0.5", word("0"), 1, 6, 0},
		{"2^53+1 matches float 2^53", word("9007199254740993"), 1, 6, 0},
		{"max 18-digit matches int and 1e18", word("999999999999999999"), 2, 6, 0},
		{"19-digit word matches text only", word("1234567890123456789"), 1, 6, 0},
		{"NoWords numeric column ignored", word("7771234"), 0, 7, 0},
		{"dense fallback interval hit", word("50250"), 1, 6, 0},
		{"absent number skips all blocks", word("6543210"), 0, 7, 0},
		{"not number rules out blocks by filter", exec.Not(word("7925976")), numBlocks*blockRows - 2, 0, 5},
		{"or of two numbers", exec.Or(word("7925976"), word("88123")), 3, 5, 0},
		{"and number with word", exec.And(word("7925976"), word("order")), 1, 6, 0},
		{"at least two numbers", exec.AtLeast(2, word("7925976"), word("88123"), word("6543210")), 0, 7, 0},
	}

	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			st := agreeCompare(t, snap, countOf(c.filter), false, c.name+"/count")
			if st.RowsMatched != c.wantRows {
				t.Errorf("RowsMatched = %d, want %d (stats=%+v)", st.RowsMatched, c.wantRows, st)
			}
			if st.SkippedByToken < c.minSkipped {
				t.Errorf("SkippedByToken = %d, want >= %d (stats=%+v)", st.SkippedByToken, c.minSkipped, st)
			}
			if st.WordsByFilter < c.minWordsFilter {
				t.Errorf("WordsByFilter = %d, want >= %d (stats=%+v)", st.WordsByFilter, c.minWordsFilter, st)
			}
			agreeCompare(t, snap, rowsOf(c.filter), false, c.name+"/rows")
		})
	}
}

func TestPrefixPruningEndToEnd(t *testing.T) {
	t.Parallel()
	const (
		blockRows = 1024
		numBlocks = 6
	)
	r := rand.New(rand.NewSource(99))
	baseTime := int64(1_700_000_000_000_000_000)
	docs := make([][]byte, 0, blockRows*numBlocks)
	for b := range numBlocks {
		for i := range blockRows {
			id := b*blockRows + i
			ts := baseTime + int64(id)*1000
			// Two large columns ("body" and "ref") get own token filters; "svc" shares.
			body := fmt.Sprintf("%016x %016x alpha beta", r.Uint64(), r.Uint64())
			ref := fmt.Sprintf("%016x %016x gamma delta", r.Uint64(), r.Uint64())
			svc := "worker_idle"
			switch {
			case b == 0 && i == 17:
				body += " connection chargingcard quarrel_detected"
			case b == 1 && i == 42:
				ref += " connection refused_by_peer"
			case b == 2 && i == 55:
				svc = "checkout_gateway"
			case b == 3 && i == 77:
				body += " İstanbulü Kelvinü cafébar ошибкаСервера"
			case b == 4 && i == 99:
				body += " chargedonce"
			}
			docs = append(docs, []byte(fmt.Sprintf(
				`{"id":%d,"order_id":%d,"ts":%d,"k":"b%d","body":%q,"ref":%q,"svc":%q}`,
				id, 10_000_000+r.Intn(90_000_000), ts, b, body, ref, svc,
			)))
		}
	}

	mustGlob := func(s string) tokenfilter.Pattern {
		p, err := tokenfilter.Glob(s)
		if err != nil {
			t.Fatalf("Glob(%q): %v", s, err)
		}

		return p
	}

	for _, l := range []layout{
		{name: "arrival", blockRows: blockRows, parts: 1},
		{name: "ordered", blockRows: blockRows, parts: 2, sortKey: []string{"k"}},
	} {
		tbl := buildTable(t, docs, "ts", l)
		snap := tbl.Snapshot()

		countOf := func(f *exec.Expr) exec.Node {
			return &exec.Aggregate{Input: &exec.Scan{Filter: f}, Aggs: []exec.Agg{{Name: "n", Func: exec.Count}}}
		}
		rowsOf := func(f *exec.Expr) exec.Node {
			return &exec.Sort{
				Input: &exec.Project{Input: &exec.Scan{Filter: f}, Exprs: []exec.Named{named("id", num("id"))}},
				By:    []exec.Order{{Column: "id"}},
			}
		}

		cases := []struct {
			name        string
			filter      *exec.Expr
			wantRows    int64
			minSkipBlk  int64
			minSkipCols int64
		}{
			{"free-text quar*", exec.MatchAny(tokenfilter.Prefix("quar").IgnoreCase()), 1, 4, 1},
			{"free-text conn*", exec.MatchAny(tokenfilter.Prefix("conn").IgnoreCase()), 2, 3, 2},
			{"free-text short prefix de*", exec.MatchAny(tokenfilter.Prefix("de").IgnoreCase()), blockRows * numBlocks, 0, 0},
			{"free-text leading wildcard *quar*", exec.MatchAny(mustGlob("*quar*")), 1, 0, 0},
			{"free-text middle wildcard charg*card", exec.MatchAny(mustGlob("charg*card")), 1, 3, 1},
			{"field body=charg*", exec.Match(anyOf("body"), tokenfilter.Prefix("charg").IgnoreCase()), 2, 3, 0},
			{"field body phrase_prefix", exec.Match(anyOf("body"), tokenfilter.PhrasePrefix("connection charg", 0)), 1, 4, 0},
			{"field body phrase_prefix short last", exec.Match(anyOf("body"), tokenfilter.PhrasePrefix("connection ch", 0)), 1, 4, 0},
			{"field body glob charg*once", exec.Match(anyOf("body"), mustGlob("charg*once")), 1, 3, 0},
			{"field svc=check*", exec.Match(anyOf("svc"), tokenfilter.Prefix("check").IgnoreCase()), 1, 4, 0},
			{"unicode dotted I", exec.MatchAny(tokenfilter.Prefix("ista").IgnoreCase()), 0, 0, 0},
			{"unicode kelvin K", exec.MatchAny(tokenfilter.Prefix("kelv").IgnoreCase()), 0, 0, 0},
			{"unicode accented cafe", exec.MatchAny(tokenfilter.Prefix("café").IgnoreCase()), 1, 4, 1},
			{"unicode cyrillic", exec.MatchAny(tokenfilter.Prefix("ошиб").IgnoreCase()), 1, 4, 1},
			{"or of prefixes", exec.Or(exec.MatchAny(tokenfilter.Prefix("quar").IgnoreCase()), exec.MatchAny(tokenfilter.Prefix("refu").IgnoreCase())), 2, 3, 0},
			{"not prefix", exec.Not(exec.MatchAny(tokenfilter.Prefix("quar").IgnoreCase())), blockRows*numBlocks - 1, 0, 0},
			{"at least two prefixes", exec.AtLeast(2, exec.MatchAny(tokenfilter.Prefix("quar").IgnoreCase()), exec.MatchAny(tokenfilter.Prefix("charg").IgnoreCase()), exec.MatchAny(tokenfilter.Prefix("zzzz").IgnoreCase())), 1, 4, 0},
		}

		for _, c := range cases {
			t.Run(l.name+"/"+c.name, func(t *testing.T) {
				st := agreeCompare(t, snap, countOf(c.filter), false, c.name+"/count")
				if st.RowsMatched != c.wantRows {
					t.Errorf("RowsMatched = %d, want %d (stats=%+v)", st.RowsMatched, c.wantRows, st)
				}
				if l.sortKey == nil {
					if st.SkippedByToken < c.minSkipBlk {
						t.Errorf("SkippedByToken = %d, want >= %d (stats=%+v)", st.SkippedByToken, c.minSkipBlk, st)
					}
					if st.ColumnsSkippedByToken < c.minSkipCols {
						t.Errorf("ColumnsSkippedByToken = %d, want >= %d (stats=%+v)", st.ColumnsSkippedByToken, c.minSkipCols, st)
					}
				}
				agreeCompare(t, snap, rowsOf(c.filter), false, c.name+"/rows")
			})
		}

		// Verify FilterBytes and Usage account for numeric and prefix filters.
		var totalFilter int64
		var u part.Usage
		for _, h := range snap.Parts() {
			totalFilter += h.Part.FilterBytes()
			if err := h.Part.AddUsage(&u, func(string) bool { return true }); err != nil {
				t.Fatalf("AddUsage: %v", err)
			}
		}
		if totalFilter <= 0 || u.Regions["filters.numbers"] <= 0 {
			t.Fatalf("expected non-zero FilterBytes (%d) and filters.numbers (%d)", totalFilter, u.Regions["filters.numbers"])
		}
		snap.Release()
	}
}

func BenchmarkPrefixAndNumberSearch(b *testing.B) {
	const (
		blockRows = 4096
		numBlocks = 16
	)
	r := rand.New(rand.NewSource(23199))
	baseTime := int64(1_700_000_000_000_000_000)
	docs := make([][]byte, 0, blockRows*numBlocks)
	pad := strings.Repeat("steady heartbeat ok ", 4)
	for blk := range numBlocks {
		for i := range blockRows {
			id := blk*blockRows + i
			ts := baseTime + int64(id)*1000
			orderID := 10_000_000 + r.Intn(90_000_000)
			body := fmt.Sprintf("request %08x %08x %s", r.Uint32(), r.Uint32(), pad)
			if blk == 3 && i == 100 {
				orderID = 7925976
				body += " quarrel_timeout charging_failed"
			}
			docs = append(docs, []byte(fmt.Sprintf(
				`{"ts":%d,"order_id":%d,"status":%d,"svc":"svc%d","body":%q}`,
				ts, orderID, 200+i%4, i%10, body,
			)))
		}
	}
	tbl := buildTable(b, docs, "ts", layout{blockRows: blockRows, parts: 1})
	snap := tbl.Snapshot()
	defer snap.Release()

	queries := []struct {
		name string
		plan exec.Node
	}{
		{"Number7925976", &exec.Aggregate{
			Input: &exec.Scan{Filter: exec.MatchAny(tokenfilter.Word("7925976").IgnoreCase())},
			Aggs:  []exec.Agg{{Name: "n", Func: exec.Count}},
		}},
		{"FreeTextPrefixQuar", &exec.Aggregate{
			Input: &exec.Scan{Filter: exec.MatchAny(tokenfilter.Prefix("quar").IgnoreCase())},
			Aggs:  []exec.Agg{{Name: "n", Func: exec.Count}},
		}},
		{"FieldPrefixCharg", &exec.Aggregate{
			Input: &exec.Scan{Filter: exec.Match(anyOf("body"), tokenfilter.Prefix("charg").IgnoreCase())},
			Aggs:  []exec.Agg{{Name: "n", Func: exec.Count}},
		}},
		{"PhrasePrefixCharg", &exec.Aggregate{
			Input: &exec.Scan{Filter: exec.Match(anyOf("body"), tokenfilter.PhrasePrefix("quarrel_timeout charg", 0))},
			Aggs:  []exec.Agg{{Name: "n", Func: exec.Count}},
		}},
	}

	for _, q := range queries {
		for _, scanText := range []bool{false, true} {
			mode := "Pruned"
			if scanText {
				mode = "ScanText"
			}
			b.Run(q.name+"/"+mode, func(b *testing.B) {
				b.ReportAllocs()
				opts := exec.Options{Workers: 1, Forgetful: true, ScanText: scanText}
				for range b.N {
					res, err := exec.Run(context.Background(), snap, q.plan, opts)
					if err != nil {
						b.Fatal(err)
					}
					if res.Stats.RowsMatched != 1 {
						b.Fatalf("RowsMatched = %d, want 1", res.Stats.RowsMatched)
					}
				}
			})
		}
	}
}
