package main

import (
	"slices"
	"testing"
)

func TestParseAndFindViolations(t *testing.T) {
	t.Parallel()

	sample := "" +
		"github.com/lynxbase/lynxdb/pkg/buildinfo: [fmt runtime runtime/debug]\n" +
		"github.com/lynxbase/lynxdb/pkg/cli: [context github.com/lynxbase/lynxdb/pkg/cli/internal/ui github.com/lynxbase/lynxdb/pkg/cli/internal/output]\n" +
		"github.com/lynxbase/lynxdb/pkg/bad: [fmt github.com/lynxbase/lynxdb/internal/benchdata github.com/lynxbase/lynxdb/internal]\n"

	pkgs := parseGoListOutput(sample)
	if len(pkgs) != 3 {
		t.Fatalf("parsed %d packages, want 3", len(pkgs))
	}

	got := findViolations(pkgs)
	want := []string{
		"github.com/lynxbase/lynxdb/pkg/bad imports github.com/lynxbase/lynxdb/internal",
		"github.com/lynxbase/lynxdb/pkg/bad imports github.com/lynxbase/lynxdb/internal/benchdata",
	}
	if !slices.Equal(got, want) {
		t.Fatalf("violations = %v, want %v", got, want)
	}
}
