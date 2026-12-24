package pipeline

import (
	"context"
	"errors"
)

// UnionIterator concatenates output from multiple child iterators, initializing
// each child lazily on demand and closing exhausted children before starting
// the next so a Limit above the union avoids scanning unread branches.
type UnionIterator struct {
	children []Iterator
	current  int
	inited   int
}

// NewUnionIterator creates an APPEND/MULTISEARCH concat operator.
func NewUnionIterator(children []Iterator) *UnionIterator {
	return &UnionIterator{children: children}
}

func (u *UnionIterator) Init(ctx context.Context) error {
	return ctx.Err()
}

func (u *UnionIterator) Next(ctx context.Context) (*Batch, error) {
	for u.current < len(u.children) {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if u.inited <= u.current {
			if err := u.children[u.current].Init(ctx); err != nil {
				return nil, err
			}
			u.inited = u.current + 1
		}
		batch, err := u.children[u.current].Next(ctx)
		if err != nil {
			return nil, err
		}
		if batch != nil {
			return batch, nil
		}
		idx := u.current
		u.current++
		if err := u.children[idx].Close(); err != nil {
			return nil, err
		}
	}

	return nil, nil
}

func (u *UnionIterator) Close() error {
	var err error
	for i := u.current; i < len(u.children); i++ {
		if e := u.children[i].Close(); e != nil {
			err = errors.Join(err, e)
		}
	}
	u.current = len(u.children)

	return err
}
