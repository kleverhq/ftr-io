#!/usr/bin/env bash
set -euo pipefail

LWTR_REV=24e7f951f3c7e372787f91ffb648e51dfb641356
SCVIEWER_REV=96b248f4a1c4903a213381385f8c6f07f58a8f2c
JKU_REV=3d98b830cf76e4471bf0b5c984e458a19ae19d4a
LZ4_REV=ebb370ca83af193212df4dcbadcc5d87bc0de2f0
STRING_VIEW_REV=a47222b9855dd6e6d1eac38acaa495822e2caa69

fetch_source() (
    local repo=$1 revision=$2 destination=$3 staging
    if [[ -d $destination ]]; then
        return
    fi
    mkdir -p "$(dirname "$destination")"
    staging=$(mktemp -d "$(dirname "$destination")/.fetch.XXXXXXXX")
    trap 'rm -rf "$staging"' EXIT
    curl -fsSL --retry 3 "https://codeload.github.com/$repo/tar.gz/$revision" |
        tar -xz --strip-components=1 -C "$staging"
    # Concurrent harnesses can fetch the same immutable revision.
    if ! mv -T "$staging" "$destination"; then
        [[ -d $destination ]]
    fi
)

prepare_minres() {
    local upstream=$1
    fetch_source Minres/LWTR4SC "$LWTR_REV" "$upstream/LWTR4SC-$LWTR_REV"
    fetch_source lz4/lz4 "$LZ4_REV" "$upstream/lz4-$LZ4_REV"
    fetch_source martinmoene/string-view-lite "$STRING_VIEW_REV"         "$upstream/string-view-lite-$STRING_VIEW_REV"
}
