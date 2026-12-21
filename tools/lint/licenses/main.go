// Command licenses verifies that compiled Go module dependencies use approved
// permissive open-source licenses and do not pull in copyleft or
// source-available code.
package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
)

type moduleInfo struct {
	path    string
	version string
	dir     string
}

func main() {
	if err := run(context.Background()); err != nil {
		fmt.Fprintf(os.Stderr, "licenses: %v\n", err)
		os.Exit(1)
	}
}

func run(ctx context.Context) error {
	mods, err := listCompiledModules(ctx)
	if err != nil {
		return err
	}
	if len(mods) == 0 {
		return errors.New("no third-party modules discovered")
	}

	var failures []string
	for _, m := range mods {
		if m.dir == "" {
			failures = append(failures, fmt.Sprintf("%s@%s: module directory missing (run go mod download)", m.path, m.version))
			continue
		}
		lic, err := inspectModuleLicense(m.dir)
		if err != nil {
			failures = append(failures, fmt.Sprintf("%s@%s: %v", m.path, m.version, err))
			continue
		}
		if lic == "" {
			failures = append(failures, fmt.Sprintf("%s@%s: unrecognized license", m.path, m.version))
		}
	}

	if len(failures) > 0 {
		return fmt.Errorf("license check failed:\n  %s", strings.Join(failures, "\n  "))
	}
	fmt.Printf("licenses: %d compiled modules verified\n", len(mods))
	return nil
}

func listCompiledModules(ctx context.Context) ([]moduleInfo, error) {
	const format = "{{if .Module}}{{if not .Module.Main}}{{.Module.Path}}\t{{.Module.Version}}\t{{.Module.Dir}}{{end}}{{end}}"
	cmd := exec.CommandContext(ctx, "go", "list", "-deps", "-f", format, "./...")
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		return nil, fmt.Errorf("go list -deps ./...: %w: %s", err, strings.TrimSpace(stderr.String()))
	}

	seen := make(map[string]moduleInfo)
	for line := range strings.SplitSeq(stdout.String(), "\n") {
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}
		parts := strings.Split(line, "\t")
		if len(parts) != 3 {
			continue
		}
		m := moduleInfo{path: parts[0], version: parts[1], dir: parts[2]}
		seen[m.path] = m
	}

	mods := make([]moduleInfo, 0, len(seen))
	for _, m := range seen {
		mods = append(mods, m)
	}
	slices.SortFunc(mods, func(a, b moduleInfo) int {
		return strings.Compare(a.path, b.path)
	})
	return mods, nil
}

func inspectModuleLicense(dir string) (string, error) {
	files, err := findLicenseFiles(dir)
	if err != nil {
		return "", err
	}
	if len(files) == 0 {
		return "", errors.New("no license file found")
	}

	var matched []string
	for _, f := range files {
		data, err := os.ReadFile(f)
		if err != nil {
			return "", fmt.Errorf("read %s: %w", filepath.Base(f), err)
		}
		lic, err := classifyLicense(string(data))
		if err != nil {
			return "", fmt.Errorf("%s: %w", filepath.Base(f), err)
		}
		if lic != "" {
			matched = append(matched, lic)
		}
	}
	if len(matched) == 0 {
		return "", errors.New("license text did not match any approved permissive license")
	}
	return strings.Join(matched, "+"), nil
}

func findLicenseFiles(dir string) ([]string, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, fmt.Errorf("read module dir: %w", err)
	}
	var out []string
	for _, e := range entries {
		if e.IsDir() {
			continue
		}
		upper := strings.ToUpper(e.Name())
		if isLicenseFileName(upper) {
			out = append(out, filepath.Join(dir, e.Name()))
		}
	}
	slices.Sort(out)
	return out, nil
}

func isLicenseFileName(upper string) bool {
	if strings.HasPrefix(upper, "LICENSE") ||
		strings.HasPrefix(upper, "LICENCE") ||
		strings.HasPrefix(upper, "COPYING") {
		return true
	}
	return false
}

// classifyLicense returns the approved SPDX-like label for permissive licenses,
// an error if forbidden copyleft/source-available license terms are detected,
// or an empty string if the text is unrecognized.
func classifyLicense(text string) (string, error) {
	norm := normalize(text)

	forbidden := []struct {
		name   string
		needle string
	}{
		{"AGPL", "gnu affero general public license"},
		{"GPL", "gnu general public license"},
		{"LGPL", "gnu lesser general public license"},
		{"LGPL", "gnu library general public license"},
		{"SSPL", "server side public license"},
		{"BSL", "business source license"},
		{"FSL", "functional source license"},
		{"Elastic", "elastic license"},
		{"Commons-Clause", "commons clause"},
	}
	for _, f := range forbidden {
		if strings.Contains(norm, f.needle) {
			return "", fmt.Errorf("disallowed license detected: %s", f.name)
		}
	}

	switch {
	case strings.Contains(norm, "apache license") && strings.Contains(norm, "version 2.0"):
		return "Apache-2.0", nil
	case strings.Contains(norm, "permission is hereby granted, free of charge") &&
		strings.Contains(norm, "without restriction"):
		return "MIT", nil
	case strings.Contains(norm, "redistribution and use in source and binary forms"):
		if strings.Contains(norm, "neither the name of") || strings.Contains(norm, "endorse or promote products") {
			return "BSD-3-Clause", nil
		}
		return "BSD-2-Clause", nil
	case strings.Contains(norm, "permission to use, copy, modify, and/or distribute this software"):
		return "ISC", nil
	case strings.Contains(norm, "this is free and unencumbered software released into the public domain"):
		return "Unlicense", nil
	case strings.Contains(norm, "creative commons") && strings.Contains(norm, "cc0 1.0"):
		return "CC0-1.0", nil
	case strings.Contains(norm, "zlib") && strings.Contains(norm, "altered source versions must be plainly marked"):
		return "Zlib", nil
	default:
		return "", nil
	}
}

func normalize(s string) string {
	return strings.Join(strings.Fields(strings.ToLower(s)), " ")
}
