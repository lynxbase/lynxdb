#!/bin/sh
# With no shard selected, run the whole suite in one go test invocation.
set -eu

set -- ./...
if [ -n "${RACE_SHARD:-}" ]; then
    packages=$(go list -race ./...)
    module=$(go list -m)
    set --
    while IFS= read -r pkg; do
        case ${pkg#"$module"/} in
        pkg/colstore/exec) shard="exec" ;;
        pkg/colstore/part) shard="part" ;;
        pkg/colstore | pkg/colstore/tokenfilter) shard="store" ;;
        *) shard="rest" ;;
        esac
        if [ "$shard" = "$RACE_SHARD" ]; then
            set -- "$@" "$pkg"
        fi
    done <<END
$packages
END
    if [ "$#" -eq 0 ]; then
        echo "no packages for race shard $RACE_SHARD" >&2
        exit 1
    fi
fi

exec go test -race -count=1 -timeout 1800s "$@"
