//go:build goexperiment.arenas

package mem

import "arena"

// Arena releases everything allocated from it in one call and must not be
// shared between goroutines.
type Arena struct {
	a    *arena.Arena
	size int
	acct Account
}

// NewArena returns an empty arena backed by the runtime arena allocator.
func NewArena() *Arena {
	return &Arena{a: arena.NewArena()}
}

// NewArenaWithBudget returns an arena that charges allocations against b under
// operator op and releases them on Free or Reset.
func NewArenaWithBudget(b *Budget, op string) *Arena {
	return &Arena{a: arena.NewArena(), acct: NewAccount(b, op)}
}

// SetBudget attaches b to a so future allocations charge against it under op
// and Free releases every charged byte.
func (a *Arena) SetBudget(b *Budget, op string) {
	a.acct.Init(b, op)
}

// Budget returns the Budget attached to a, or nil.
func (a *Arena) Budget() *Budget { return a.acct.budget }

// Slice returns a zeroed slice owned by a.
func Slice[T Scalar](a *Arena, length, capacity int) []T {
	var zero T
	n := capacity * sizeOf(zero)
	a.size += n
	if a.acct.budget != nil && n > 0 {
		_ = a.acct.Add(int64(n))
	}

	return arena.MakeSlice[T](a.a, length, capacity)
}

// Raw returns a slice owned by a whose elements hold unspecified values.
func Raw[T Scalar](a *Arena, length, capacity int) []T {
	return Slice[T](a, length, capacity)
}

// Free releases every allocation; using them afterwards faults.
func (a *Arena) Free() {
	if a.a != nil {
		a.a.Free()
		a.a = nil
	}
	a.size = 0
	a.acct.ReleaseAll()
}

// Reset frees every allocation and makes a usable again.
func (a *Arena) Reset() {
	a.Free()
	a.a = arena.NewArena()
}

// Size reports the bytes handed out since the last Reset.
func (a *Arena) Size() int { return a.size }

// RuntimeBacked reports whether allocations bypass the garbage collector.
const RuntimeBacked = true
