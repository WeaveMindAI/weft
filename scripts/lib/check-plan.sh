#!/usr/bin/env bash
# What a change can break: reads changed paths on stdin, one per line,
# and prints the checks scripts/check-change.sh runs for them, one per
# line. Pure text in, text out, so it is tested without running anything.
#
#   rust all | rust <crate>   the Rust tests (a crate means it and every
#                             crate that depends on it) and clippy
#   hack                      crates/weft-workspace-hack matches the dependencies
#   examples                  every project in examples/ compiles
#   parse-only                the build without weft-core's runtime layer
#   js graph|connect|syntax|vscode|browser
#   bridge | images | tangle | docs | terraform | workflows
#   python <file>             a container's own test file
#   script <file>             a script's own test
#   nothing <path>            a path no check reads
#
# A path no rule below names counts as `rust all`: the Rust tests read far
# more than crates/, so only what is known not to matter is narrowed.
# SYNC: the paths CI's Rust checks do not need <-> scripts/ci-rust-checks-needed.sh
#
# Usage: git diff --name-only HEAD | scripts/lib/check-plan.sh
set -euo pipefail

plan_of() { # path
  local path="$1" crate test
  # What the workspace depends on, whichever crate says it.
  case "$path" in
    Cargo.toml | Cargo.lock | crates/*/Cargo.toml | .config/hakari.toml)
      printf '%s\n' hack parse-only examples ;;
  esac
  case "$path" in catalog/*/*/images/*) echo images ;; esac
  case "$path" in
    docs/*) echo docs ;;
    # The examples are compiled by the CLI, through the catalog.
    crates/weft-cli/* | crates/weft-catalog/*)
      crate="${path#crates/}"; echo "rust ${crate%%/*}"; echo examples ;;
    crates/weft-core/* | crates/weft-compiler/*)
      crate="${path#crates/}"; echo "rust ${crate%%/*}"; echo parse-only; echo examples ;;
    crates/*/*) crate="${path#crates/}"; echo "rust ${crate%%/*}" ;;
    catalog/bailey/bridge/images/bridge/*) echo bridge; echo "rust all" ;;
    catalog/postgres/database/images/credential/*)
      echo "python catalog/postgres/database/images/credential/test_bootstrap.py"; echo "rust all" ;;
    catalog/computer/computer/images/computer/*)
      echo "python catalog/computer/computer/images/computer/test_computer.py"; echo "rust all" ;;
    catalog/*) echo "rust all"; echo examples ;;
    examples/*) echo examples; echo "rust weft-e2e" ;;
    packages/weft-graph/*) echo "js graph"; echo "js vscode" ;;
    # The compiler's tests read the grammar, and the book's highlighter is a link to it.
    packages/weft-syntax/*) echo "js syntax"; echo "js vscode"; echo "rust weft-compiler"; echo docs ;;
    packages/weft-connect/*) echo "js connect"; echo "js vscode"; echo "js browser"; echo "rust weft-cli" ;;
    extension-vscode/*) echo "js vscode" ;;
    extension-browser/*) echo "js browser" ;;
    tangle/*) echo tangle; echo "rust weft-cli" ;;
    deploy/terraform/*) echo terraform; echo "script scripts/terraform-moved-targets.test.sh" ;;
    scripts/validate-examples.sh) echo examples ;;
    scripts/check-extension-bump.sh) echo bump ;;
    scripts/run-db-tests.sh) echo "script scripts/check-change.test.sh" ;;
    scripts/*.test.sh) echo "script $path" ;;
    scripts/*.sh)
      test="${path%.sh}.test.sh"
      if [ -f "$test" ]; then echo "script $test"; else echo "nothing $path"; fi ;;
    .github/workflows/*) echo workflows ;;
    .github/* | .claude/* | .kilo/* | .vscode/* | .gitignore) echo "nothing $path" ;;
    */*) echo "rust all" ;;
    *.md | setup.sh | LICENSE*) echo "nothing $path" ;;
    *) echo "rust all" ;;
  esac
}

while IFS= read -r path || [ -n "$path" ]; do
  if [ -n "$path" ]; then plan_of "$path"; fi
done | while read -r kind what; do
  # A test the change deleted or renamed away has nothing to run.
  case "$kind" in script | python) [ -f "$what" ] || continue ;; esac
  echo "$kind${what:+ $what}"
done | sort -u | awk '
  # `rust all` covers every crate named beside it.
  $1 == "rust" && $2 == "all" { all = 1 }
  { line[NR] = $0; kind[NR] = $1 }
  END { for (i = 1; i <= NR; i++) if (!(all && kind[i] == "rust" && line[i] != "rust all")) print line[i] }'
