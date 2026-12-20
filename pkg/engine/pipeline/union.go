package pipeline

import (
	"context"
	"errors"
)

// UnionIterator concatenates output from multiple child iterators.
type UnionIterator struct {
	children []Iterator
	current  int
}

// NewUnionIterator creates an APPEND/MULTISEARCH concat operator.
func NewUnionIterator(children []Iterator) *UnionIterator {
	return &UnionIterator{children: children}
}

func (u *UnionIterator) Init(ctx context.Context) error {
	for i, c := range u.children {
		err := ctx.Err()
		if err == nil {
			err = c.Init(ctx)
		}
		if err != nil {
			for _, child := range u.children[:i] {
				child.Close()
			}
			return err
		}
	}

	return nil
}

func (u *UnionIterator) Next(ctx context.Context) (*Batch, error) {
	for u.current < len(u.children) {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		batch, err := u.children[u.current].Next(ctx)
		if err != nil {
			return nil, err
		}
		if batch != nil {
			return batch, nil
		}
		u.current++
	}

	return nil, nil
}

func (u *UnionIterator) Close() error {
	var err error
	for _, c := range u.children {
		if e := c.Close(); e != nil {
			err = errors.Join(err, e)
		}
	}

	return err
}
