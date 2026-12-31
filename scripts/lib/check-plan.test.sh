#!/usr/bin/env bash
# The test of scripts/lib/check-plan.sh: which checks each change gets.
#
# Usage: scripts/lib/check-plan.test.sh
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/../.."
failed=0

# expect <what> <checks, separated by ", "> <path>...
expect() {
  local what="$1" want="$2" got
  shift 2
  got="$(printf '%s\n' "$@" | scripts/lib/check-plan.sh | paste -sd, - | sed 's/,/, /g')"
  if [ "$got" = "$want" ]; then
    echo "ok: ${what}"
  else
    echo "FAILED: ${what}: expected '${want}', got '${got}'" >&2
    failed=1
  fi
}

expect "a crate brings the crates that depend on it" "rust weft-broker" crates/weft-broker/src/lib.rs
expect "two crates, each once" "rust weft-broker, rust weft-listener" \
  crates/weft-broker/src/lib.rs crates/weft-listener/src/lib.rs crates/weft-listener/src/kinds/mod.rs
expect "the compiler also compiles the examples and the parse-only build" \
  "examples, parse-only, rust weft-compiler" crates/weft-compiler/src/parse.rs
expect "a workspace file covers every crate" "examples, hack, parse-only, rust all" Cargo.lock crates/weft-broker/src/lib.rs
expect "a path no rule names covers every crate" "rust all" newfolder/thing.txt
expect "a node" "examples, rust all" catalog/slack/send/mod.rs
expect "the WhatsApp bridge has tests of its own, and its image is built" "bridge, images, rust all" catalog/bailey/bridge/images/bridge/src/a.js
expect "a container image without tests is built" "examples, images, rust all" catalog/postgres/database/images/pooler/Dockerfile
expect "the graph ships inside the editor" "js graph, js vscode" packages/weft-graph/src/protocol.ts
expect "the connect library ships in both extensions and the CLI" \
  "js browser, js connect, js vscode, rust weft-cli" packages/weft-connect/src/index.ts
expect "a crate's dependencies" "examples, hack, parse-only, rust weft-broker" crates/weft-broker/Cargo.toml
expect "the grammar is read by the compiler's tests and the book" \
  "docs, js syntax, js vscode, rust weft-compiler" packages/weft-syntax/highlight-weft.js
expect "the CLI and the catalog compile the examples" "examples, rust weft-catalog" crates/weft-catalog/src/lib.rs
expect "the install's Terraform is read by a script's test too" \
  "script scripts/terraform-moved-targets.test.sh, terraform" deploy/terraform/gcp/main.tf
expect "a script that is a check itself" "examples" scripts/validate-examples.sh
expect "the book" "docs" docs/src/SUMMARY.md
expect "a script with a test" "script scripts/release-gate.test.sh" scripts/release-gate.sh
expect "a test the change deleted" "" scripts/no-longer-here.test.sh
expect "a script without one" "nothing scripts/run-e2e.sh" scripts/run-e2e.sh
expect "a GitHub workflow" "workflows" .github/workflows/ci.yml
expect "a prompt" "nothing .claude/CLAUDE.md" .claude/CLAUDE.md
expect "markdown at the root" "nothing CHANGELOG.md" CHANGELOG.md
expect "nothing changed" "" ""

exit "$failed"
