package exec_test

import (
	"bytes"
	"context"
	"fmt"
	"math/rand/v2"
	"testing"
	"time"

	"github.com/lynxbase/lynxdb/pkg/colstore"
	"github.com/lynxbase/lynxdb/pkg/colstore/exec"
	"github.com/lynxbase/lynxdb/pkg/colstore/exec/irplan"
	"github.com/lynxbase/lynxdb/pkg/colstore/part"
	"github.com/lynxbase/lynxdb/pkg/colstore/shred"
	"github.com/lynxbase/lynxdb/pkg/ppl"
	"github.com/lynxbase/lynxdb/pkg/sql"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

func TestTimePartQueriesExactness(t *testing.T) {
	rng := rand.New(rand.NewPCG(77, 19))
	var buf bytes.Buffer
	w := part.NewWriter(&buf, part.Options{Dictionary: true})
	// Span pre-1970, leap day 2000-02-29, and modern timestamps across 4 blocks.
	bases := []int64{
		time.Date(1969, 12, 31, 22, 0, 0, 0, time.UTC).UnixNano(),
		time.Date(2000, 2, 28, 23, 0, 0, 0, time.UTC).UnixNano(),
		time.Date(2024, 2, 29, 12, 0, 0, 0, time.UTC).UnixNano(),
		time.Date(2026, 7, 15, 0, 0, 0, 0, time.UTC).UnixNano(),
	}
	for _, base := range bases {
		batch := shred.NewBatch(shred.Options{})
		const rows = 512
		times := make([]int64, rows)
		for r := range rows {
			times[r] = base + int64(r)*37_000_000_000 + int64(rng.IntN(999_999_999))
			batch.Col("k0", vec.KindInt).AppendInt(r, int64(r%17))
			batch.Col("tag", vec.KindString).AppendBytes(r, fmt.Appendf(nil, "tag_%d", r%11))
		}
		batch.AppendRows(times, 0)
		if err := w.WriteBatch(batch); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	p, err := part.Open(bytes.Clone(buf.Bytes()))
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

	ctx := context.Background()
	now := time.Unix(1_780_000_000, 0)
	cases := []struct {
		name string
		sql  string
		ppl  string
	}{
		{
			name: "group_by_minute",
			sql:  `SELECT k0, EXTRACT(MINUTE FROM _time) AS m, tag, COUNT(*) AS c FROM events GROUP BY k0, m, tag ORDER BY c DESC, k0 ASC, m ASC, tag ASC LIMIT 20`,
			ppl:  `source=events | eval m = minute(_time) | stats count() as c by k0, m, tag | sort - c, + k0, + m, + tag | head 20 | fields k0, m, tag, c`,
		},
		{
			name: "group_by_second",
			sql:  `SELECT EXTRACT(SECOND FROM _time) AS s, COUNT(*) AS c FROM events GROUP BY s ORDER BY s ASC`,
			ppl:  `source=events | eval s = second(_time) | stats count() as c by s | sort + s | fields s, c`,
		},
		{
			name: "group_by_year_month_day",
			sql:  `SELECT EXTRACT(YEAR FROM _time) AS y, EXTRACT(MONTH FROM _time) AS mo, EXTRACT(DAY FROM _time) AS d, COUNT(*) AS c FROM events GROUP BY y, mo, d ORDER BY y ASC, mo ASC, d ASC`,
			ppl:  `source=events | eval y = year(_time), mo = month(_time), d = day(_time) | stats count() as c by y, mo, d | sort + y, + mo, + d | fields y, mo, d, c`,
		},
		{
			name: "filter_and_project_all_parts",
			sql:  `SELECT EXTRACT(YEAR FROM _time) AS y, EXTRACT(MONTH FROM _time) AS mo, EXTRACT(DAY FROM _time) AS d, EXTRACT(HOUR FROM _time) AS h, EXTRACT(MINUTE FROM _time) AS m, EXTRACT(SECOND FROM _time) AS s FROM events WHERE EXTRACT(MINUTE FROM _time) < 10 ORDER BY _time ASC LIMIT 25`,
			ppl:  `source=events | where minute(_time) < 10 | eval y = year(_time), mo = month(_time), d = day(_time), h = hour(_time), m = minute(_time), s = second(_time) | sort + _time | head 25 | fields y, mo, d, h, m, s`,
		},
		{
			name: "extract_fallback_quarter",
			sql:  `SELECT EXTRACT(QUARTER FROM _time) AS q, COUNT(*) AS c FROM events GROUP BY q ORDER BY q ASC`,
			ppl:  `source=events | eval q = quarter(_time) | stats count() as c by q | sort + q | fields q, c`,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			sres, err := sql.Compile(tc.sql)
			if err != nil {
				t.Fatalf("sql.Compile: %v", err)
			}
			splan, err := irplan.Plan(sres.Plan, irplan.Options{Now: now})
			if err != nil {
				t.Fatalf("irplan.Plan(sql): %v", err)
			}
			pres, err := ppl.Compile(tc.ppl)
			if err != nil {
				t.Fatalf("ppl.Compile: %v", err)
			}
			pplan, err := irplan.Plan(pres.Plan, irplan.Options{Now: now})
			if err != nil {
				t.Fatalf("irplan.Plan(ppl): %v", err)
			}

			gotSQL, err := exec.Run(ctx, snap, splan, exec.Options{Workers: 4, Forgetful: true})
			if err != nil {
				t.Fatalf("exec.Run(sql): %v", err)
			}
			gotPPL, err := exec.Run(ctx, snap, pplan, exec.Options{Workers: 4, Forgetful: true})
			if err != nil {
				t.Fatalf("exec.Run(ppl): %v", err)
			}
			assertResultsMatchRowForRow(t, gotSQL, gotPPL)
			if gotSQL.Rows == 0 {
				t.Fatalf("expected non-empty result")
			}
		})
	}
}

func BenchmarkTimePartGroupBy(b *testing.B) {
	const (
		blocks       = 16
		rowsPerBlock = 16384
	)
	rng := rand.New(rand.NewPCG(77, 2026))
	var buf bytes.Buffer
	w := part.NewWriter(&buf, part.Options{Dictionary: true})
	base := time.Date(2026, 7, 15, 0, 0, 0, 0, time.UTC).UnixNano()
	for blk := range blocks {
		batch := shred.NewBatch(shred.Options{})
		times := make([]int64, rowsPerBlock)
		for r := range rowsPerBlock {
			times[r] = base + int64(blk*rowsPerBlock+r)*1_000_000_000
			batch.Col("k0", vec.KindInt).AppendInt(r, int64(rng.IntN(10_000)))
			batch.Col("tag", vec.KindString).AppendBytes(r, fmt.Appendf(nil, "tag_%d", rng.IntN(256)))
		}
		batch.AppendRows(times, 0)
		if err := w.WriteBatch(batch); err != nil {
			b.Fatal(err)
		}
	}
	if err := w.Close(); err != nil {
		b.Fatal(err)
	}
	p, err := part.Open(bytes.Clone(buf.Bytes()))
	if err != nil {
		b.Fatal(err)
	}
	tbl := colstore.NewTable()
	b.Cleanup(tbl.Close)
	if err := tbl.Apply([]*colstore.Handle{colstore.NewHandle(p, nil)}, nil); err != nil {
		b.Fatal(err)
	}
	snap := tbl.Snapshot()
	b.Cleanup(snap.Release)

	res, err := sql.Compile(`SELECT k0, EXTRACT(MINUTE FROM _time) AS m, tag, COUNT(*) AS c FROM events GROUP BY k0, m, tag ORDER BY c DESC LIMIT 10`)
	if err != nil {
		b.Fatal(err)
	}
	plan, err := irplan.Plan(res.Plan, irplan.Options{Now: time.Unix(1_780_000_000, 0)})
	if err != nil {
		b.Fatal(err)
	}

	ctx := context.Background()
	b.ReportAllocs()
	for b.Loop() {
		out, err := exec.Run(ctx, snap, plan, exec.Options{Workers: 4, Forgetful: true})
		if err != nil {
			b.Fatal(err)
		}
		if out.Rows != 10 {
			b.Fatalf("expected 10 rows, got %d", out.Rows)
		}
	}
}
