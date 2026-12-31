#!/usr/bin/env bash
# Build the catalog's container images that differ from a commit, so a base
# image that dropped a tool the build uses is caught before it ships (Node 26
# has no corepack). No image is kept, only docker's build cache.
#
# Usage: scripts/build-changed-images.sh <commit>   # those that changed since it, uncommitted edits included
#        scripts/build-changed-images.sh --all
set -euo pipefail
cd "$(dirname "$0")/.."

since="${1:?a commit, or --all}"
# A commit this checkout does not have (a first push, a rewritten branch)
# tells nothing apart, so everything is built.
if [ "$since" != --all ] && ! git rev-parse --verify --quiet "$since^{commit}" >/dev/null; then
  echo "commit $since is not here: building every image"
  since=--all
fi

failed=""
for image in catalog/*/*/images/*/; do
  image="${image%/}"
  if [ "$since" != --all ] && git diff --quiet "$since" -- "$image" \
     && [ -z "$(git ls-files --others --exclude-standard -- "$image")" ]; then
    echo "$image did not change"
    continue
  fi
  echo "building $image"
  docker build --output type=cacheonly "$image" || failed="$failed $image"
done
[ -z "$failed" ] || { echo "FAILED to build:$failed" >&2; exit 1; }
