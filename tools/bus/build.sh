#!/usr/bin/env bash
set -euo pipefail

root=$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)
source "$root/tools/interop/upstream.sh"
if [[ $# != 2 ]]; then
    echo "usage: $0 RUN_DIRECTORY UPSTREAM_DIRECTORY" >&2
    exit 2
fi
mkdir -p "$1/bin" "$2"
run=$(realpath "$1")
upstream=$(realpath "$2")
rm -f -- "$run/binaries.sha256"
cd "$root"
exec > >(tee "$run/build.log") 2>&1
set -x
prepare_minres "$upstream"
git rev-parse HEAD
git status --short
rustc -vV
"${CC:-cc}" --version
"${CXX:-c++}" --version
lz4="$upstream/lz4-$LZ4_REV/lib"
"${CC:-cc}" -O3 -DNDEBUG -c "$lz4/lz4.c" -o "$run/bin/lz4.o"
"${CXX:-c++}" -std=c++17 -O3 -DNDEBUG \
    -I "$upstream/LWTR4SC-$LWTR_REV/src/ftr" \
    -I "$upstream/string-view-lite-$STRING_VIEW_REV/include" -I "$lz4" \
    tools/bus/minres.cpp "$run/bin/lz4.o" -o "$run/bin/bus_minres"
cargo build --manifest-path tools/bench/Cargo.toml --release --locked \
    --target-dir "$run/target" --bin bus_writer --bin bus_reader
cp "$run/target/release/"{bus_writer,bus_reader} "$run/bin/"
(cd "$run/bin" && sha256sum bus_writer bus_reader bus_minres) | tee "$run/binaries.sha256"
