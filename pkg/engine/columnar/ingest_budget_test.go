package columnar

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/lynxbase/lynxdb/pkg/colstore"
	"github.com/lynxbase/lynxdb/pkg/mem"
)

func TestDBIngestBudgetSharedAcrossIndexes(t *testing.T) {
	t.Parallel()
	const limit int64 = 4 << 20
	pool := mem.NewBytePool("ingest", limit)
	budget := colstore.NewIngestBudget(colstore.IngestBudgetConfig{
		Pool:        pool,
		WaitTimeout: 5 * time.Second,
	})
	db, err := Open(Config{
		Dir: t.TempDir(),
		Store: colstore.StoreOptions{
			MergeFanIn:    -1,
			FlushInterval: -1,
			IngestBudget:  budget,
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	var lineBuf bytes.Buffer
	for i := range 200 {
		fmt.Fprintf(&lineBuf, `{"seq":%d,"msg":"shared ingest budget payload %06d"}`+"\n", i, i)
	}
	payload := lineBuf.Bytes()

	const numIndexes = 40
	const rounds = 4
	var expected int64
	for r := range rounds {
		for idx := range numIndexes {
			name := fmt.Sprintf("idx-%02d", idx)
			done, err := db.AppendRowsContext(context.Background(), name, payload, colstore.Intake{})
			if err != nil {
				t.Fatalf("round %d index %s: %v", r, name, err)
			}
			expected += done.Rows
			if used := budget.Used(); used > limit {
				t.Fatalf("IngestBudget.Used() = %d exceeded limit %d", used, limit)
			}
		}
	}
	if peak := budget.Peak(); peak > limit {
		t.Fatalf("IngestBudget.Peak() = %d exceeded limit %d", peak, limit)
	}
	if err := db.Sync(); err != nil {
		t.Fatalf("Sync: %v", err)
	}
	var got uint64
	for _, st := range db.Stats() {
		got += st.Rows
	}
	if int64(got) != expected {
		t.Fatalf("total rows = %d, want %d", got, expected)
	}
	if err := db.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if used := budget.Used(); used != 0 {
		t.Fatalf("IngestBudget.Used() after Close = %d, want 0", used)
	}
}

func TestDBMaxIndexes(t *testing.T) {
	t.Parallel()
	db, err := Open(Config{
		Dir:        t.TempDir(),
		MaxIndexes: 2,
		Store:      colstore.StoreOptions{MergeFanIn: -1, FlushInterval: -1},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	if _, err := db.AppendRows("a", []byte(`{"n":1}`+"\n"), colstore.Intake{}); err != nil {
		t.Fatalf("append a: %v", err)
	}
	if _, created, err := db.Create("b", Settings{}); err != nil || !created {
		t.Fatalf("create b: created=%v err=%v", created, err)
	}
	// Third new index fails via both AppendRows and Create.
	if _, err := db.AppendRows("c", []byte(`{"n":1}`+"\n"), colstore.Intake{}); !errors.Is(err, ErrMaxIndexes) {
		t.Fatalf("append c err = %v, want ErrMaxIndexes", err)
	}
	if _, _, err := db.Create("c", Settings{}); !errors.Is(err, ErrMaxIndexes) {
		t.Fatalf("create c err = %v, want ErrMaxIndexes", err)
	}
	// Existing indexes still accept writes.
	if _, err := db.AppendRows("a", []byte(`{"n":2}`+"\n"), colstore.Intake{}); err != nil {
		t.Fatalf("append existing a: %v", err)
	}
	// Raising MaxIndexes live allows creating c.
	db.SetMaxIndexes(3)
	if _, err := db.AppendRows("c", []byte(`{"n":3}`+"\n"), colstore.Intake{}); err != nil {
		t.Fatalf("append c after raising limit: %v", err)
	}
}
