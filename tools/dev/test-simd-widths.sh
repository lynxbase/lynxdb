#!/bin/sh
# usage: test-simd-widths.sh [<package>...]
# Runs tests across every hardware SIMD vector width supported by this host
# (plus GODEBUG=simd=0 scalar fallback) under GOEXPERIMENT=simd.
set -eu

cd "$(dirname -- "$0")/../.."

[ $# -gt 0 ] || set -- ./pkg/vec/... ./pkg/colstore/tokenfilter/... ./pkg/colstore/part/... ./internal/buildinfo/...

export GOEXPERIMENT=simd
widths="0"
for w in 128 256 512; do
    if GODEBUG="simd=$w" go test -count=1 -run '^TestSIMDWidthProbe$' ./internal/buildinfo >/dev/null 2>&1; then
        widths="$widths $w"
    fi
done

for w in $widths; do
    echo "== GODEBUG=simd=$w"
    GODEBUG="simd=$w" go test -short -count=1 -timeout 600s "$@"
done
