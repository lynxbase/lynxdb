package exec

import (
	"bytes"
	"errors"
	"testing"

	"github.com/lynxbase/lynxdb/internal/panicerr"
)

func TestParallelStepPanic(t *testing.T) {
	t.Parallel()
	for _, workers := range []int{1, 4} {
		err := forEachChecked(t.Context(), nil, 100, workers, func(_, i int) error {
			if i == 0 {
				panic("boom")
			}
			return nil
		})
		var p *panicerr.Error
		if !errors.As(err, &p) || p.Value != "boom" || !bytes.Contains(p.Stack, []byte("TestParallelStepPanic.func")) {
			t.Fatalf("workers %d: missing panic and stack: %v", workers, err)
		}
	}
}
