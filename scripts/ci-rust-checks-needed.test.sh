#!/usr/bin/env bash
# The test of scripts/ci-rust-checks-needed.sh: which changes skip CI's
# Rust checks. CI runs it beside the moved-targets test.
#
# Usage: scripts/ci-rust-checks-needed.test.sh
set -euo pipefail

here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
failed=0

# expect <true|false> <what> <path>...
expect() {
  local want="$1" what="$2" got
  shift 2
  got="$(printf '%s\n' "$@" | "${here}/ci-rust-checks-needed.sh")"
  if [ "$got" = "$want" ]; then
    echo "ok: ${what}"
  else
    echo "FAILED: ${what}: expected ${want}, got ${got}" >&2
    failed=1
  fi
}

expect false "a page of the book" docs/src/language/groups.md
expect false "anything under docs/, markdown or not" docs/book.toml docs/theme/index.hbs
expect false "markdown at the root" README.md CHANGELOG.md
expect false "the book and root markdown together" docs/src/SUMMARY.md MEMORY.md

expect true "a crate" crates/weft-core/src/lib.rs
expect true "a doc change beside a code change" docs/src/SUMMARY.md crates/weft-core/src/lib.rs
expect true "a code change listed first" Cargo.lock docs/src/SUMMARY.md
expect true "markdown that is not at the root" crates/weft-e2e/README.md
expect true "a node's files" catalog/basic/text/metadata.json
expect true "a workflow" .github/workflows/ci.yml
expect true "a root file that is not markdown" Cargo.toml
expect true "a folder whose name only starts like docs" docs-old/page.md
expect true "a file named like the folder" docs
expect true "a path with a space in a code folder" "crates/a b/c.md"

# No path at all: nothing to prove the change from.
got="$("${here}/ci-rust-checks-needed.sh" </dev/null)"
if [ "$got" = true ]; then echo "ok: no path at all"; else echo "FAILED: no path at all: got ${got}" >&2; failed=1; fi
got="$(printf '\n\n' | "${here}/ci-rust-checks-needed.sh")"
if [ "$got" = true ]; then echo "ok: only empty lines"; else echo "FAILED: only empty lines: got ${got}" >&2; failed=1; fi
# A last line with no newline still counts.
got="$(printf 'docs/a.md\ncrates/x.rs' | "${here}/ci-rust-checks-needed.sh")"
if [ "$got" = true ]; then echo "ok: a last line with no newline"; else echo "FAILED: a last line with no newline: got ${got}" >&2; failed=1; fi

exit "$failed"
