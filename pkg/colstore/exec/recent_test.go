package exec_test

import (
	"bytes"
	"context"
	"fmt"
	"math/rand"
	"testing"
	"time"

	"github.com/lynxbase/lynxdb/pkg/colstore"
	"github.com/lynxbase/lynxdb/pkg/colstore/exec"
	"github.com/lynxbase/lynxdb/pkg/colstore/part"
	"github.com/lynxbase/lynxdb/pkg/colstore/shred"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

func TestRecentViewsMatchMixedPartsInPhysicalTieOrder(t *testing.T) {
	t.Parallel()
	full, indexed := colstore.NewTable(), colstore.NewTable()
	defer full.Close()
	defer indexed.Close()
	for section := range 4 {
		var data bytes.Buffer
		pw := part.NewWriter(&data, part.Options{Ordered: true, SortKey: []string{"key"}, NoTokenFilter: true})
		b := shred.NewBatch(shred.Options{})
		rnd := rand.New(rand.NewSource(int64(section + 71)))
		noise := make([]byte, 1800)
		for block := range 6 {
			b.Reset()
			for row := range 512 {
				ts := int64(300 + (row/6)%3)
				if row%6 != 0 {
					ts = 7
					_, _ = rnd.Read(noise)
					b.Col("old", vec.KindString).AppendBytes(row, noise)
				}
				if section == 3 {
					ts -= 500
				}
				b.Col("id", vec.KindInt).AppendInt(row, int64(section*10000+block*512+row))
				b.Times = append(b.Times, ts)
			}
			b.Rows = len(b.Times)
			if err := pw.WriteBatch(b); err != nil {
				t.Fatal(err)
			}
		}
		if err := pw.Close(); err != nil {
			t.Fatal(err)
		}
		p, err := part.Open(data.Bytes())
		if err != nil {
			t.Fatal(err)
		}
		primary := colstore.NewHandle(p, nil)
		if err := full.Apply([]*colstore.Handle{primary}, nil); err != nil {
			t.Fatal(err)
		}
		view := primary
		if section < 2 {
			off, tail, err := p.RecentSuffix()
			if err != nil || len(tail) == 0 {
				t.Fatalf("recent index: %v", err)
			}
			p, err = part.Open(append(bytes.Clone(data.Bytes()[:off]), tail...))
			if err != nil {
				t.Fatal(err)
			}
			view = colstore.NewHandle(p, nil)
		}
		if err := indexed.Apply([]*colstore.Handle{view}, nil); err != nil {
			t.Fatal(err)
		}
	}
	a, b := full.Snapshot(), indexed.Snapshot()
	defer a.Release()
	defer b.Release()
	for _, limit := range []int{1, 20, 100, 256, 257, 1000} {
		for _, query := range []string{"source=events | sort - _time", "source=events | fields _time,id | sort - _time", "source=events | sort - _time, - id", "source=events | where id>=5000 | sort - _time"} {
			stmt := fmt.Sprintf("%s | head %d", query, limit)
			plan, err := pplPlan(stmt, time.Time{})
			if err != nil {
				t.Fatal(err)
			}
			x, err := exec.Run(context.Background(), a, plan, exec.Options{Workers: 1})
			if err != nil {
				t.Fatal(err)
			}
			y, err := exec.Run(context.Background(), b, plan, exec.Options{Workers: 4})
			if err != nil {
				t.Fatal(err)
			}
			if rendered(x) != rendered(y) {
				t.Fatalf("%s: fields or physical ties differ", stmt)
			}
			if query == "source=events | sort - _time" && limit <= 256 && y.Stats.Blocks >= x.Stats.Blocks {
				t.Fatalf("%s: opened %d blocks, primary %d", stmt, y.Stats.Blocks, x.Stats.Blocks)
			}
		}
	}
}
