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

func TestNonNumericStringAggExactness(t *testing.T) {
	var buf bytes.Buffer
	w := part.NewWriter(&buf, part.Options{Dictionary: true})
	var ts int64 = 1_700_000_000_000_000_000
	// Block 0: purely non-numeric URLs (ref.NonNumeric() == true).
	// Block 1: dict-encoded non-numeric strings (ref.NonNumeric() == true).
	// Block 2: mixed strings containing numeric strings ("42", " -3.5 ", ".25").
	// Block 3: constant non-numeric string.
	for blk := range 4 {
		batch := shred.NewBatch(shred.Options{})
		const rows = 256
		times := make([]int64, rows)
		for r := range rows {
			times[r] = ts
			ts += 1_000_000
			batch.Col("grp", vec.KindInt).AppendInt(r, int64(r%8))
			var s string
			switch blk {
			case 0:
				s = fmt.Sprintf("https://example.org/path/%d/%d", blk, r)
			case 1:
				s = fmt.Sprintf("service_%d", r%6)
			case 2:
				switch r % 5 {
				case 0:
					s = "42"
				case 1:
					s = " -3.5 "
				case 2:
					s = ".25"
				case 3:
					s = "https://mixed.example/item"
				default:
					s = "+100"
				}
			case 3:
				s = "constant_non_numeric_value"
			}
			batch.Col("txt", vec.KindString).AppendBytes(r, []byte(s))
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
	now := time.Unix(1_700_010_000, 0)
	queries := []struct {
		name string
		sql  string
		ppl  string
	}{
		{
			name: "min_max_and_avg_octet_length",
			sql:  `SELECT grp, MIN(txt) AS mn, MAX(txt) AS mx, AVG(OCTET_LENGTH(txt)) AS al, COUNT(*) AS c FROM events GROUP BY grp ORDER BY grp ASC`,
			ppl:  `source=events | stats min(txt) as mn, max(txt) as mx, avg(octet_length(txt)) as al, count() as c by grp | sort + grp | fields grp, mn, mx, al, c`,
		},
		{
			name: "non_numeric_only_filter",
			sql:  `SELECT grp, MIN(txt) AS mn, MAX(txt) AS mx, AVG(OCTET_LENGTH(txt)) AS al FROM events WHERE txt != '42' AND txt != ' -3.5 ' AND txt != '.25' AND txt != '+100' GROUP BY grp ORDER BY grp ASC`,
			ppl:  `source=events | where txt != '42' AND txt != ' -3.5 ' AND txt != '.25' AND txt != '+100' | stats min(txt) as mn, max(txt) as mx, avg(octet_length(txt)) as al by grp | sort + grp | fields grp, mn, mx, al`,
		},
	}

	for _, tc := range queries {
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
		})
	}
}

func BenchmarkNonNumericStringMinAvgLength(b *testing.B) {
	const (
		blocks       = 16
		rowsPerBlock = 16384
	)
	rng := rand.New(rand.NewPCG(88, 2026))
	var buf bytes.Buffer
	w := part.NewWriter(&buf, part.Options{Dictionary: true})
	var ts int64 = 1_700_000_000_000_000_000
	for blk := range blocks {
		batch := shred.NewBatch(shred.Options{})
		times := make([]int64, rowsPerBlock)
		for r := range rowsPerBlock {
			times[r] = ts
			ts += 1_000_000
			batch.Col("grp", vec.KindInt).AppendInt(r, int64(rng.IntN(1000)))
			batch.Col("txt", vec.KindString).AppendBytes(r, fmt.Appendf(nil, "https://example.org/resource/%d/%d", blk, rng.IntN(50_000)))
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

	res, err := sql.Compile(`SELECT grp, MIN(txt) AS mn, AVG(OCTET_LENGTH(txt)) AS al, COUNT(*) AS c FROM events GROUP BY grp ORDER BY al DESC LIMIT 10`)
	if err != nil {
		b.Fatal(err)
	}
	plan, err := irplan.Plan(res.Plan, irplan.Options{Now: time.Unix(1_700_010_000, 0)})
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
