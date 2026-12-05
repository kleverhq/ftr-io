#!/usr/bin/env bash
set -euo pipefail

tools=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
root=$(cd "$tools/../.." && pwd)
source "$tools/upstream.sh"
export PATH="$HOME/.cargo/bin:$PATH"

usage() {
    echo "Usage: $0 {prepare|check-upstream|check|all} WORK_DIR" >&2
    exit 2
}

[[ $# == 2 ]] || usage
mkdir -p "$2"
work=$(cd "$2" && pwd)
upstream=${FTR_INTEROP_UPSTREAM:-"$work/upstream"}
java_bin=${JAVA_HOME:+$JAVA_HOME/bin/}
export CARGO_TARGET_DIR="$work/cargo-target"
mkdir -p "$work"/{fixtures,raw,classes} "$upstream"
upstream=$(cd "$upstream" && pwd)

uv_run() {
    uv run --script "$@"
}

build_java() {
    local jars="$upstream/jars" artifact jar source
    mkdir -p "$jars"
    for artifact in \
        org/apache/commons/commons-compress/1.27.1/commons-compress-1.27.1 \
        commons-io/commons-io/2.16.1/commons-io-2.16.1 \
        org/eclipse/collections/eclipse-collections/11.1.0/eclipse-collections-11.1.0 \
        org/eclipse/collections/eclipse-collections-api/11.1.0/eclipse-collections-api-11.1.0 \
        com/google/guava/guava/33.4.8-jre/guava-33.4.8-jre \
        org/slf4j/slf4j-api/2.0.17/slf4j-api-2.0.17 \
        org/slf4j/slf4j-simple/2.0.17/slf4j-simple-2.0.17
    do
        jar="$jars/${artifact##*/}.jar"
        if [[ ! -s $jar ]]; then
            local download
            download=$(mktemp "$jars/.download.XXXXXXXX")
            curl -fsSL --retry 3 "https://repo.maven.apache.org/maven2/$artifact.jar" -o "$download"
            mv "$download" "$jar"
        fi
        classpath+=":$jar"
    done
    source="$upstream/SCViewer-$SCVIEWER_REV/plugins"
    local -a sources
    mapfile -d '' -t sources < <(
        find "$source/com.minres.scviewer.database/src" \
             "$source/com.minres.scviewer.database.ftr/src" -name '*.java' -print0
    )
    "${java_bin}javac" -encoding UTF-8 -cp "$classpath" -d "$work/classes" \
        "${sources[@]}" "$tools/Oracle.java"
}

prepare() (
    set -x
    prepare_minres "$upstream"
    fetch_source Minres/SCViewer "$SCVIEWER_REV" "$upstream/SCViewer-$SCVIEWER_REV"
    fetch_source ics-jku/function_lifetime_diagram "$JKU_REV" "$upstream/function_lifetime_diagram-$JKU_REV"
    "${CC:-cc}" -O2 -c "$upstream/lz4-$LZ4_REV/lib/lz4.c" -o "$work/lz4.o"
    "${CXX:-c++}" -std=c++17 -O2 -I"$upstream/LWTR4SC-$LWTR_REV/src/ftr" \
        -I"$upstream/lz4-$LZ4_REV/lib" -I"$upstream/string-view-lite-$STRING_VIEW_REV/include" \
        "$tools/fixture.cpp" "$work/lz4.o" -o "$work/minres-fixture"
    (cd "$work/fixtures" && "$work/minres-fixture")
    uv_run "$tools/fixtures.py" \
        "$upstream/function_lifetime_diagram-$JKU_REV/fld/ftr_writer.py" "$work/fixtures"
    cargo build --locked --manifest-path "$tools/rust/Cargo.toml"
    local crate="$work/ftr_parser-0.3.0.crate"
    curl -fsSL --retry 3 https://static.crates.io/crates/ftr_parser/ftr_parser-0.3.0.crate -o "$crate"
    printf '%s  %s\n' e8573935d38ad4ead01c7e548996fc4e5ac29f0df19d4c07234b959c50742a81 "$crate" |
        sha256sum -c
    tar -xOz -f "$crate" ftr_parser-0.3.0/examples/test.ftr >"$work/fixtures/ftr-parser-test.ftr"
    local classpath="$work/classes"
    build_java
    printf '%s\n' "$classpath" >"$work/classpath"
    "${java_bin}java" -version
    rustc --version
    uv --version
    "${CXX:-c++}" --version
)

oracles() {
    local fixture=$1 tool=$2 name=${1%.ftr} mode=${3:-}
    local output="$work/raw/$name.$tool${mode:+-$mode}"
    local -a command
    case "$tool" in
        rust) command=("$CARGO_TARGET_DIR/debug/ftr-interop-oracle") ;;
        java) command=("${java_bin}java" -cp "$(<"$work/classpath")" com.minres.scviewer.database.ftr.Oracle) ;;
        dump) command=(uv run --with 'cbor2==5.6.5' --with 'lz4==4.4.4' --python 3.13 \
            "$upstream/LWTR4SC-$LWTR_REV/contrib/dump_ftr.py" -v) ;;
    esac
    command+=("$work/fixtures/$fixture")
    if [[ -n $mode ]]; then
        command+=("$mode")
    fi
    printf '%q ' "${command[@]}" >"$output.command"
    printf '\n' >>"$output.command"
    local status=0
    "${command[@]}" >"$output.stdout" 2>"$output.stderr" || status=$?
    printf '%s\n' "$status" >"$output.status"
}

check_upstream() {
    local fixture tool
    for fixture in minres-plain minres-lz4 jku-plain legacy-plain; do
        for tool in rust java dump; do
            oracles "$fixture.ftr" "$tool"
        done
    done
    oracles legacy-plain.ftr rust bytes
    uv_run "$tools/check.py" "$work" upstream | tee "$work/raw/upstream-summary.log"
}

check() {
    set -x
    FTR_INTEROP_FIXTURES="$work/fixtures" cargo test --locked --manifest-path "$root/Cargo.toml" \
        --test interop -- --ignored --nocapture 2>&1 | tee "$work/raw/ftr-io-tests.log"
    set +x
    local fixture tool
    for fixture in ftr-io-plain ftr-io-lz4 ftr-io-f64-plain ftr-io-f64-lz4; do
        for tool in rust java dump; do
            oracles "$fixture.ftr" "$tool"
        done
    done
    oracles ftr-io-plain.ftr rust bytes
    oracles ftr-io-lz4.ftr rust bytes
    uv_run "$tools/check.py" "$work" writer | tee "$work/raw/writer-summary.log"
}

case "$1" in
    prepare) prepare 2>&1 | tee "$work/raw/prepare.log" ;;
    check-upstream) check_upstream ;;
    check) check ;;
    all)
        prepare 2>&1 | tee "$work/raw/prepare.log"
        check_upstream
        check
        ;;
    *) usage ;;
esac
