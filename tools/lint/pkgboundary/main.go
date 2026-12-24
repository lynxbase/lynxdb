// Command pkgboundary verifies that non-test packages under ./pkg/... do not
// import github.com/lynxbase/lynxdb/internal/..., preserving external Go module
// composition boundaries.
package main

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"os/exec"
	"slices"
	"strings"
)

const forbiddenPrefix = "github.com/lynxbase/lynxdb/internal"

type pkgImports struct {
	importPath string
	imports    []string
}

func main() {
	if err := run(context.Background()); err != nil {
		fmt.Fprintf(os.Stderr, "pkgboundary: %v\n", err)
		os.Exit(1)
	}
}

func run(ctx context.Context) error {
	pkgs, err := listPkgImports(ctx)
	if err != nil {
		return err
	}
	violations := findViolations(pkgs)
	if len(violations) > 0 {
		return fmt.Errorf("forbidden internal/ imports found in ./pkg/...:\n  %s", strings.Join(violations, "\n  "))
	}
	fmt.Printf("pkgboundary: %d packages under ./pkg/... verified\n", len(pkgs))
	return nil
}

func listPkgImports(ctx context.Context) ([]pkgImports, error) {
	cmd := exec.CommandContext(ctx, "go", "list", "-f", "{{.ImportPath}}: {{.Imports}}", "./pkg/...")
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		return nil, fmt.Errorf("go list ./pkg/...: %w: %s", err, strings.TrimSpace(stderr.String()))
	}
	return parseGoListOutput(stdout.String()), nil
}

func parseGoListOutput(out string) []pkgImports {
	var pkgs []pkgImports
	for line := range strings.SplitSeq(out, "\n") {
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}
		path, rawImports, ok := strings.Cut(line, ": ")
		if !ok {
			continue
		}
		trimmed := strings.TrimPrefix(strings.TrimSuffix(strings.TrimSpace(rawImports), "]"), "[")
		var imports []string
		if trimmed != "" {
			imports = strings.Fields(trimmed)
		}
		pkgs = append(pkgs, pkgImports{
			importPath: strings.TrimSpace(path),
			imports:    imports,
		})
	}
	return pkgs
}

func isForbiddenInternalImport(imp string) bool {
	return imp == forbiddenPrefix || strings.HasPrefix(imp, forbiddenPrefix+"/")
}

func findViolations(pkgs []pkgImports) []string {
	var violations []string
	for _, p := range pkgs {
		for _, imp := range p.imports {
			if isForbiddenInternalImport(imp) {
				violations = append(violations, fmt.Sprintf("%s imports %s", p.importPath, imp))
			}
		}
	}
	slices.Sort(violations)
	return violations
}
