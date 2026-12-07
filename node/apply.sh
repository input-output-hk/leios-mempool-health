#!/bin/sh
# Apply the transaction-logging patches to a cardano-node checkout at CARDANO_NODE_SHA.
# Usage: sh node/apply.sh PATH/TO/cardano-node
# Fails without changing anything if the checkout is at another commit, is dirty,
# a patch checksum differs, or any patch does not apply cleanly on top of the ones before it.
set -eu
here=$(cd "$(dirname "$0")" && pwd)
target=${1:?usage: apply.sh CARDANO_NODE_CHECKOUT}
# shellcheck source-path=SCRIPTDIR source=pins.env
. "$here/pins.env"

(cd "$here" && sha256sum --check --quiet patches/SHA256SUMS)
head=$(git -C "$target" rev-parse HEAD)
if [ "$head" != "$CARDANO_NODE_SHA" ]; then
  echo "checkout is at $head, expected $CARDANO_NODE_SHA" >&2
  exit 1
fi
if [ -n "$(git -C "$target" status --porcelain)" ]; then
  echo "checkout has local changes; use a fresh clone" >&2
  exit 1
fi
set -- "$here"/patches/0*.patch
# Later patches change files earlier ones create, so check them in order, each
# on top of the last, in a scratch index; the work tree is untouched until all
# of them apply.
scratch_index=$(mktemp)
trap 'rm -f "$scratch_index"' EXIT
GIT_INDEX_FILE=$scratch_index git -C "$target" read-tree HEAD
for patch in "$@"; do
  GIT_INDEX_FILE=$scratch_index git -C "$target" apply --cached "$patch"
done
for patch in "$@"; do
  git -C "$target" apply "$patch"
done
echo "applied $# patches to $target"
