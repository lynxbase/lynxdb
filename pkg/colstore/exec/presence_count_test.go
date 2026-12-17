package exec_test

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/colstore/exec"
)

// presenceCountDocs builds multi-block documents covering:
// - sparse leaf string ("leaf"),
// - dense leaf ("kind"),
// - absent blocks (no "leaf" in trailing blocks),
// - multi-kind column ("mixed": string, int, null in same blocks),
// - nested object ("reply.parent.uri" + optional "reply.parent.cid").
func presenceCountDocs() [][]byte {
	var docs [][]byte
	ts := int64(1_700_000_000_000_000)
	// 8 blocks of 64 rows each = 512 rows.
	for i := 0; i < 512; i++ {
		ts += 1_000_000 // +1s per row
		block := i / 64
		var b strings.Builder
		coll := "feed.like"
		if block < 4 {
			coll = "feed.post"
		}
		fmt.Fprintf(&b, `{"ts":%d,"kind":"commit","op":"create","coll":%q,"n":%d`, ts, coll, i%30)
		// Blocks 0, 1: sparse leaf (25% present).
		// Block 2: dense leaf (100% present).
		// Block 3: sparse leaf with explicit null in some rows (multi-kind).
		// Blocks 4..7: no leaf at all (absent blocks -> SkippedByStats).
		switch {
		case block < 2:
			if i%4 == 0 {
				fmt.Fprintf(&b, `,"leaf":"v%d"`, i)
			}
		case block == 2:
			fmt.Fprintf(&b, `,"leaf":"v%d"`, i)
		case block == 3:
			switch i % 4 {
			case 0:
				fmt.Fprintf(&b, `,"leaf":"v%d"`, i)
			case 1:
				b.WriteString(`,"leaf":null`)
			}
		}
		// Multi-kind column in every block: int + string + null + missing.
		switch i % 5 {
		case 0:
			fmt.Fprintf(&b, `,"mixed":"s%d"`, i)
		case 1:
			fmt.Fprintf(&b, `,"mixed":%d`, i)
		case 2:
			b.WriteString(`,"mixed":null`)
		}
		// Nested object:
		// Block 0: single member only (reply.parent.uri).
		// Block 1: two overlapping members (reply.parent.uri + reply.parent.cid).
		// Block 2+: no reply.
		switch block {
		case 0:
			if i%3 == 0 {
				fmt.Fprintf(&b, `,"reply":{"parent":{"uri":"u%d"}}`, i)
			}
		case 1:
			if i%3 == 0 {
				fmt.Fprintf(&b, `,"reply":{"parent":{"uri":"u%d","cid":"c%d"}}`, i, i)
			} else if i%5 == 0 {
				fmt.Fprintf(&b, `,"reply":{"parent":{"cid":"c%d"}}`, i)
			}
		}
		b.WriteString("}")
		docs = append(docs, []byte(b.String()))
	}

	return docs
}

func TestPresenceCountFastPath(t *testing.T) {
	t.Parallel()
	docs := presenceCountDocs()
	rows := referenceRows(t, docs, "ts")
	tbl := buildTable(t, docs, "ts", layout{blockRows: 64, parts: 2})
	t.Cleanup(tbl.Close)
	snap := tbl.Snapshot()
	t.Cleanup(snap.Release)

	notNull := func(path string) *exec.Expr {
		c := anyOf(path)
		return exec.Not(exec.Or(exec.IsNull(c), exec.IsMissing(c)))
	}
	isNull := func(path string) *exec.Expr {
		return exec.Not(notNull(path))
	}
	count := []exec.Agg{{Name: "n", Func: exec.Count}}

	// Time bounds:
	// Row i has _time = (1_700_000_000 + i + 1) * 1e9.
	// Block 0 covers rows 0..63, block 1 covers 64..127, block 2 covers 128..191.
	tStart := int64(1_700_000_000+32) * 1_000_000_000 // straddles block 0
	tEnd := int64(1_700_000_000+220) * 1_000_000_000  // straddles block 3
	tAllLo := int64(1_700_000_000) * 1_000_000_000    // before all rows
	tAllHi := int64(1_700_001_000) * 1_000_000_000    // after all rows

	filters := map[string]*exec.Expr{
		"isnotnull leaf":         notNull("leaf"),
		"isnull leaf":            isNull("leaf"),
		"ismissing leaf":         exec.IsMissing(anyOf("leaf")),
		"isnull direct":          exec.IsNull(anyOf("leaf")),
		"isnotnull mixed":        notNull("mixed"),
		"isnull mixed":           isNull("mixed"),
		"isnotnull reply":        notNull("reply"),
		"isnull reply":           isNull("reply"),
		"isnotnull absent":       notNull("nope"),
		"isnull absent":          isNull("nope"),
		"leaf with wide time":    exec.And(notNull("leaf"), exec.Ge(exec.Time(), exec.Int(tAllLo)), exec.Le(exec.Time(), exec.Int(tAllHi))),
		"leaf with cut time":     exec.And(notNull("leaf"), exec.Ge(exec.Time(), exec.Int(tStart)), exec.Le(exec.Time(), exec.Int(tEnd))),
		"isnull with cut time":   exec.And(isNull("leaf"), exec.Ge(exec.Time(), exec.Int(tStart)), exec.Le(exec.Time(), exec.Int(tEnd))),
		"leaf with const extra":  exec.And(notNull("leaf"), exec.Eq(str("kind"), exec.Str("commit"))),
		"leaf with narrow extra": exec.And(notNull("leaf"), exec.Gt(num("n"), exec.Int(10))),
		"leaf or extra":          exec.Or(notNull("leaf"), exec.Eq(str("coll"), exec.Str("feed.like"))),
	}

	for name, f := range filters {
		t.Run(name, func(t *testing.T) {
			plan := &exec.Aggregate{Input: &exec.Scan{Filter: f}, Aggs: count}
			res := check(t, snap, rows, plan, false, 2)
			if name == "isnotnull leaf" && res.Stats.SkippedByStats < 4 {
				t.Fatalf("expected >=4 blocks skipped by stats, got %+v", res.Stats)
			}
			if name == "isnotnull leaf" && res.Stats.CountedByDirectory != 0 {
				t.Fatalf("presenceCount must not increment CountedByDirectory, got %+v", res.Stats)
			}
		})
	}
}

func TestOrderedAggPresenceCount(t *testing.T) {
	t.Parallel()
	docs := presenceCountDocs()
	rows := referenceRows(t, docs, "ts")
	key := []string{"kind", "op", "coll"}

	eq := func(path, v string) *exec.Expr { return exec.Eq(str(path), exec.Str(v)) }
	prefix := exec.And(eq("kind", "commit"), eq("op", "create"))
	notNull := func(path string) *exec.Expr {
		c := anyOf(path)
		return exec.Not(exec.Or(exec.IsNull(c), exec.IsMissing(c)))
	}
	isNull := func(path string) *exec.Expr { return exec.Not(notNull(path)) }
	count := []exec.Agg{{Name: "n", Func: exec.Count}}

	tStart := int64(1_700_000_000+32) * 1_000_000_000
	tEnd := int64(1_700_000_000+220) * 1_000_000_000

	for _, tbl := range indexTables(t, docs, key) {
		for _, tc := range []struct {
			name        string
			filter      *exec.Expr
			expectSkips bool
		}{
			{"isnotnull leaf", exec.And(prefix, notNull("leaf")), true},
			{"isnull leaf", exec.And(prefix, isNull("leaf")), true},
			{"isnotnull mixed", exec.And(prefix, notNull("mixed")), false},
			{"isnotnull reply", exec.And(prefix, notNull("reply")), true},
			{"isnotnull absent", exec.And(prefix, notNull("nope")), true},
			{"isnotnull leaf with time cut", exec.And(prefix, notNull("leaf"), exec.Ge(exec.Time(), exec.Int(tStart)), exec.Le(exec.Time(), exec.Int(tEnd))), false},
			{"isnotnull leaf with extra pred", exec.And(prefix, notNull("leaf"), exec.Gt(num("n"), exec.Int(10))), false},
		} {
			t.Run(tbl.name+"/"+tc.name, func(t *testing.T) {
				plan := &exec.Aggregate{
					Input: &exec.Scan{Filter: tc.filter},
					Keys:  keys("coll"),
					Aggs:  count,
				}
				res := check(t, tbl.snap, rows, plan, false, 2)
				if !res.Stats.Ordered {
					t.Fatalf("expected ordered aggregation, got %+v", res.Stats)
				}
				if tc.expectSkips && tbl.name != "one block" {
					// Single-group blocks settled or counted via fromPresence
					// are skipped without decoding into SharedBlock.
					if res.Stats.Blocks >= blocksOf(tbl.snap) {
						t.Fatalf("expected fromPresence to avoid decoding all %d blocks, decoded=%d stats=%+v",
							blocksOf(tbl.snap), res.Stats.Blocks, res.Stats)
					}
				}
			})
		}
	}
}

func BenchmarkPresenceCount(b *testing.B) {
	const totalRows = 1 << 18 // 262,144 rows across 16 blocks of 16,384
	docs := make([][]byte, totalRows)
	for i := range docs {
		coll := "feed.like"
		if i < totalRows/2 {
			coll = "feed.post"
		}
		if i < totalRows/2 && i%20 == 0 {
			docs[i] = []byte(fmt.Sprintf(`{"ts":%d,"kind":"commit","op":"create","coll":%q,"reply_uri":"at://did:plc:abc/%d"}`, 1_700_000_000_000_000+int64(i), coll, i))
		} else {
			docs[i] = []byte(fmt.Sprintf(`{"ts":%d,"kind":"commit","op":"create","coll":%q}`, 1_700_000_000_000_000+int64(i), coll))
		}
	}
	tbl := buildTable(b, docs, "ts", layout{blockRows: 16384, parts: 1, sortKey: []string{"kind", "op", "coll"}})
	b.Cleanup(tbl.Close)
	snap := tbl.Snapshot()
	b.Cleanup(snap.Release)

	notNull := exec.Not(exec.Or(exec.IsNull(anyOf("reply_uri")), exec.IsMissing(anyOf("reply_uri"))))
	isNull := exec.Not(notNull)
	eq := func(path, v string) *exec.Expr { return exec.Eq(str(path), exec.Str(v)) }
	prefix := exec.And(eq("kind", "commit"), eq("op", "create"))

	cases := []struct {
		name string
		plan exec.Node
	}{
		{
			"CountOnly/IsNotNull",
			&exec.Aggregate{
				Input: &exec.Scan{Filter: notNull},
				Aggs:  []exec.Agg{{Name: "n", Func: exec.Count}},
			},
		},
		{
			"CountOnly/IsNull",
			&exec.Aggregate{
				Input: &exec.Scan{Filter: isNull},
				Aggs:  []exec.Agg{{Name: "n", Func: exec.Count}},
			},
		},
		{
			"OrderedAgg/IsNotNull",
			&exec.Aggregate{
				Input: &exec.Scan{Filter: exec.And(prefix, notNull)},
				Keys:  keys("coll"),
				Aggs:  []exec.Agg{{Name: "n", Func: exec.Count}},
			},
		},
		{
			"OrderedAgg/IsNull",
			&exec.Aggregate{
				Input: &exec.Scan{Filter: exec.And(prefix, isNull)},
				Keys:  keys("coll"),
				Aggs:  []exec.Agg{{Name: "n", Func: exec.Count}},
			},
		},
	}

	ctx := context.Background()
	for _, tc := range cases {
		b.Run(tc.name, func(b *testing.B) {
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				if _, err := exec.Run(ctx, snap, tc.plan, exec.Options{Workers: 1, Forgetful: true}); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
