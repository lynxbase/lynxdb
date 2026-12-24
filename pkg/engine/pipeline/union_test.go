package pipeline

import (
	"context"
	"errors"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/event"
)

type spyIterator struct {
	batches  []*Batch
	pos      int
	inited   int
	closed   int
	initErr  error
	closeErr error
}

func (s *spyIterator) Init(context.Context) error {
	s.inited++
	return s.initErr
}

func (s *spyIterator) Next(context.Context) (*Batch, error) {
	if s.pos >= len(s.batches) {
		return nil, nil
	}
	b := s.batches[s.pos]
	s.pos++
	return b, nil
}

func (s *spyIterator) Close() error {
	s.closed++
	return s.closeErr
}

func TestUnionIteratorLazyInitAndEagerClose(t *testing.T) {
	b1 := BatchFromRows([]map[string]event.Value{
		{"k": event.IntValue(1)},
		{"k": event.IntValue(2)},
	})
	b2 := BatchFromRows([]map[string]event.Value{
		{"k": event.IntValue(3)},
	})

	t.Run("limit stops in first child without initializing second", func(t *testing.T) {
		c0 := &spyIterator{batches: []*Batch{b1}}
		c1 := &spyIterator{batches: []*Batch{b2}}
		lim := NewLimitIterator(NewUnionIterator([]Iterator{c0, c1}), 2)
		rows, err := CollectAll(context.Background(), lim)
		if err != nil {
			t.Fatalf("CollectAll: %v", err)
		}
		if len(rows) != 2 {
			t.Fatalf("rows = %d, want 2", len(rows))
		}
		if c0.inited != 1 || c0.closed != 1 {
			t.Fatalf("c0 inited=%d closed=%d, want 1, 1", c0.inited, c0.closed)
		}
		if c1.inited != 0 || c1.closed != 1 {
			t.Fatalf("c1 inited=%d closed=%d, want 0, 1", c1.inited, c1.closed)
		}
	})

	t.Run("exhausted child closes once before next child starts", func(t *testing.T) {
		c0 := &spyIterator{batches: []*Batch{b1}}
		c1 := &spyIterator{batches: []*Batch{b2}}
		rows, err := CollectAll(context.Background(), NewUnionIterator([]Iterator{c0, c1}))
		if err != nil {
			t.Fatalf("CollectAll: %v", err)
		}
		if len(rows) != 3 {
			t.Fatalf("rows = %d, want 3", len(rows))
		}
		if c0.inited != 1 || c0.closed != 1 || c1.inited != 1 || c1.closed != 1 {
			t.Fatalf("counts c0=(%d,%d) c1=(%d,%d), want (1,1) (1,1)", c0.inited, c0.closed, c1.inited, c1.closed)
		}
	})

	t.Run("child close error is not double-closed", func(t *testing.T) {
		wantErr := errors.New("boom")
		c0 := &spyIterator{batches: []*Batch{b1}, closeErr: wantErr}
		c1 := &spyIterator{batches: []*Batch{b2}}
		_, err := CollectAll(context.Background(), NewUnionIterator([]Iterator{c0, c1}))
		if !errors.Is(err, wantErr) {
			t.Fatalf("err = %v, want %v", err, wantErr)
		}
		if c0.closed != 1 || c1.closed != 1 {
			t.Fatalf("closed c0=%d c1=%d, want 1, 1", c0.closed, c1.closed)
		}
	})
}
