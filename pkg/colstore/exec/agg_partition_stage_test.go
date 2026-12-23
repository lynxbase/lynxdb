package exec

import (
	"testing"

	"github.com/lynxbase/lynxdb/pkg/mem"
)

func TestStageBudgetForDynamicSoftLimit(t *testing.T) {
	t.Parallel()
	if got := stageBudgetFor(nil); got != stageBudget {
		t.Fatalf("stageBudgetFor(nil) = %d, want %d", got, stageBudget)
	}
	if got := stageBudgetFor(mem.NewBudget(0, nil)); got != stageBudget {
		t.Fatalf("stageBudgetFor(unlimited) = %d, want %d", got, stageBudget)
	}

	root := mem.NewRootPool(256 << 20) // Query limit ~115.2 MiB
	b1 := mem.NewBudgetWithPool(96<<20, root.Query, nil)
	b1.RegisterSpillable()
	defer b1.Close()

	want1 := int(b1.SoftLimit() / 2)
	if got := stageBudgetFor(b1); got != want1 {
		t.Fatalf("stageBudgetFor(1 active) = %d, want %d", got, want1)
	}

	// Adding 7 more active spillable queries shrinks StageBudget dynamically.
	others := make([]*mem.Budget, 7)
	for i := range others {
		others[i] = mem.NewBudgetWithPool(96<<20, root.Query, nil)
		others[i].RegisterSpillable()
		defer others[i].Close()
	}
	want8 := int(b1.SoftLimit() / 2)
	if got := stageBudgetFor(b1); got != want8 || got >= want1 {
		t.Fatalf("stageBudgetFor(8 active) = %d, want %d (< %d)", got, want8, want1)
	}

	// Large single-query budget caps StageBudget at 1 GiB default and preserves 8+ partition bits.
	bigRoot := mem.NewRootPool(64 << 30)
	bigB := mem.NewBudgetWithPool(32<<30, bigRoot.Query, nil)
	if got := stageBudgetFor(bigB); got != stageBudget {
		t.Fatalf("stageBudgetFor(large) = %d, want %d", got, stageBudget)
	}
	if bits := partitionBitsFor(16, stageBudget); bits < minPartitionBits {
		t.Fatalf("partitionBitsFor(16, 1 GiB) = %d, want >= %d", bits, minPartitionBits)
	}
	if bits := partitionBitsFor(16, 4<<20); bits >= minPartitionBits {
		t.Fatalf("partitionBitsFor(16, 4 MiB) = %d, want < %d", bits, minPartitionBits)
	}
}
