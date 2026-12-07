#!/usr/bin/env bash
# Builds two linux/amd64 coordinator binaries and checks their SHA-256 against the pinned values:
#   coordinator-upstream-linux-amd64.647ca7c  stock llm-d-router at UPSTREAM (the U0 baseline)
#   coordinator-linux-amd64.recovery           the same commit with llm-d-router-recovery.patch applied
# The build is reproducible: identical flags and toolchain give identical bytes, whatever the host.
set -euo pipefail
cd "$(dirname "$0")/.."
UPSTREAM_URL=${UPSTREAM_URL:-https://github.com/llm-d/llm-d-router.git}
UPSTREAM=647ca7cacd74de4fcc94b4717b72161de0f683b9
SHA_UPSTREAM=a83461694a557f5a2d1f41797ce935d4051f7c2bf96cf197f17bc32f686e6e12
SHA_RECOVERY=14cd597d4fba1aaba8526423d34da53ba2a844ef441e56c6516b28ff1bb2e740
GO=${GO:-go}
OUT=${COORD_BIN_DIR:-build/coordinators}
SRC=${LLMD_SRC_DIR:-${XDG_CACHE_HOME:-$HOME/.cache}/ft-llm-recovery/src}  # llm-d source checkout, kept outside the repo
mkdir -p "$OUT" "$SRC"

if [ ! -d "$SRC/upstream/.git" ]; then
  git init -q "$SRC/upstream"
  git -C "$SRC/upstream" remote add origin "$UPSTREAM_URL"
  git -C "$SRC/upstream" fetch -q --depth 1 origin "$UPSTREAM"
  git -C "$SRC/upstream" checkout -q --detach FETCH_HEAD
fi
[ "$(git -C "$SRC/upstream" rev-parse HEAD)" = "$UPSTREAM" ] || { echo "$SRC/upstream is not at $UPSTREAM"; exit 1; }
if [ ! -d "$SRC/recovery" ]; then
  git -C "$SRC/upstream" worktree add -q --detach "$SRC/recovery" "$UPSTREAM"
  git -C "$SRC/recovery" apply --whitespace=nowarn "$(pwd)/coordinator/llm-d-router-recovery.patch"
fi

build() {  # build <source dir> <output file> <expected sha256>
  ( cd "$1" && CGO_ENABLED=0 GOOS=linux GOARCH=amd64 GOAMD64=v1 GOTOOLCHAIN=go1.27.4 GOFLAGS=-mod=readonly \
      "$GO" build -p=1 -trimpath -buildvcs=false -ldflags=-buildid= -o "$2" ./cmd/coordinator )
  got=$(shasum -a 256 "$2" 2>/dev/null || sha256sum "$2"); got=${got%% *}
  if [ "$got" = "$3" ]; then echo "OK       $(basename "$2") sha256 $got"
  else echo "MISMATCH $(basename "$2") sha256 $got (expected $3)"; return 1; fi
}
build "$SRC/upstream" "$(pwd)/$OUT/coordinator-upstream-linux-amd64.647ca7c" "$SHA_UPSTREAM"
build "$SRC/recovery" "$(pwd)/$OUT/coordinator-linux-amd64.recovery" "$SHA_RECOVERY"
