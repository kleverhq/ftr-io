#!/usr/bin/env bash
set -euo pipefail

if (( $# != 2 )); then
    echo "usage: $0 RUN_DIRECTORY UPSTREAM_DIRECTORY" >&2
    exit 2
fi

here=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
source "$here/../interop/upstream.sh"
fetch_source Minres/LWTR4SC "$LWTR_REV" "$2/LWTR4SC-$LWTR_REV"
upstream=$(cd -- "$2/LWTR4SC-$LWTR_REV" && pwd)
mkdir -p -- "$1"
run=$(cd -- "$1" && pwd)
build=$(mktemp -d "$run/.capture.XXXXXXXX")
trap 'rm -rf -- "$build"' EXIT

patch --batch --forward --fuzz=0 -o "$build/lwtr_example.cpp" \
    "$upstream/example/lwtr_example.cpp" "$here/capture-example.patch"
g++ -std=c++17 -O2 -pthread -I"$upstream/src" \
    "$build/lwtr_example.cpp" "$upstream/src/lwtr/lwtr.cpp" "$here/capture.cpp" \
    -lsystemc -o "$build/capture"

"$build/capture" "$build/journal.tsv"
iconv -f UTF-8 -t UTF-8 "$build/journal.tsv" >/dev/null
mv -T -- "$build/journal.tsv" "$run/journal.tsv"
