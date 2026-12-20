package columnar

import (
	"bytes"
	"errors"
	"testing"

	"github.com/lynxbase/lynxdb/internal/panicerr"
	"github.com/lynxbase/lynxdb/pkg/colstore/exec"
)

func TestStreamPanic(t *testing.T) {
	t.Parallel()
	for _, read := range []bool{true, false} {
		// A missing snapshot faults in Each on the producer goroutine.
		s := &stream{r: &run{}, plan: &exec.Project{Input: &exec.Scan{}, Rest: true}}
		if err := s.Init(t.Context()); err != nil {
			t.Fatal(err)
		}
		<-s.done
		var err error
		if read {
			_, err = s.Next(t.Context())
		} else {
			err = s.Close()
		}
		var p *panicerr.Error
		if !errors.As(err, &p) || !bytes.Contains(p.Stack, []byte("exec.Each")) {
			t.Fatalf("read %t: missing producer panic and stack: %v", read, err)
		}
		if err := s.Close(); err != nil {
			t.Fatalf("panic reported twice: %v", err)
		}
	}
}
