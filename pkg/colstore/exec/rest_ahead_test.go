package exec_test

import (
	"context"
	"math/rand"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lynxbase/lynxdb/pkg/colstore/exec"
)

// Whole rows are read with the fields of their block asked for together,
// in one request for each run of nearby chunks rather than one or two for
// each field.
func TestWholeRowsAskForTheirFieldsTogether(t *testing.T) {
	r := rand.New(rand.NewSource(41))
	docs := make([][]byte, 8192)
	for i := range docs {
		docs[i] = diffDoc(r, i, len(docs))
	}
	snap := diffStore(t, docs, nil, "asasasc", false, 4096)
	var asked atomic.Int64
	for _, h := range snap.Parts() {
		h.Part.SetReadAhead(func(_, _ int) { asked.Add(1) })
		h.Part.ForgetReadAhead()
	}
	plan, err := pplPlan(`source=x | where kind = 'k1' | sort - _time | head 20`, time.Time{})
	if err != nil {
		t.Fatal(err)
	}
	res, err := exec.Run(context.Background(), snap, plan, exec.Options{Workers: 1, Forgetful: true})
	if err != nil {
		t.Fatal(err)
	}
	if res.Rows != 20 || res.Stats.Blocks != 1 {
		t.Fatalf("%d rows from %d blocks, want 20 rows of the newest block", res.Rows, res.Stats.Blocks)
	}
	if n := asked.Load(); 2*n >= int64(len(res.Columns)) {
		t.Errorf("%d requests for the rows of one block of %d fields", n, len(res.Columns))
	}
}
