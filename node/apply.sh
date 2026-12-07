#!/bin/sh
# Apply the transaction-logging patches to a cardano-node checkout at CARDANO_NODE_SHA.
# Usage: sh node/apply.sh PATH/TO/cardano-node
# Fails without changing anything if the checkout is at another commit, is dirty,
# a patch checksum differs, or any patch does not apply cleanly.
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
git -C "$target" apply --check "$@"
git -C "$target" apply "$@"
echo "applied $# patches to $target"
