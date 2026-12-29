#!/bin/sh
# Bounds a cargo compile cache one build owns (the runtime image's, the
# builder base's, a worker image's) to what that build used. Run after a
# `cargo build` whose JSON messages (`--message-format=json...`) went to
# a file: cargo reports there every unit the build used, the ones it
# reused untouched included, and everything else goes (superseded
# dependency versions, engine artifacts of an older lock, package slots
# the stdlib moved past).
#
# usage: weft-cache-gc.sh this-build <target/release> <cargo messages>
#
# A unit is one folder, `build/<package>/<hash>/`: `out/` holds what it
# compiled (or what its build script wrote), `fingerprint/` what cargo
# knows of it. Removing the folder leaves cargo nothing stale: it compiles
# the unit again if a later build wants it. This is the layout of cargo
# from 1.101, the one `rust-toolchain.toml` pins for every image.
#
# The source is crates/weft-compiler/src/weft-cache-gc.sh: codegen writes a
# copy into every crate it generates (`worker_image::CACHE_GC_SCRIPT`), and
# the runtime image runs it from the source tree it compiles.
# It never fails a build: every caller reports a failure and carries on.
set -eu
mode="$1"; release="$2"; messages="$3"
units="$release/build"
[ -d "$units" ] || exit 0
if ! [ -s "$messages" ]; then
  echo "weft: no cargo messages at $messages; the compile cache is left as it is" >&2
  exit 0
fi

used="$(mktemp)"
trap 'rm -f "$used"' EXIT
# Used: every unit cargo reported, by its hash.
grep -oE "$units/[^\"/]+/[0-9a-f]{16}/" "$messages" | sed 's|/$||; s|.*/||' > "$used" || true
# The binary the build asked for is reported where cargo linked it, at the
# top of `release/`, which is a hard link of the file in its unit's `out/`.
untraced=""
for top in $(grep -oE "\"$release/[^\"/]+\"" "$messages" | tr -d '"' | sort -u); do
  [ -f "$top" ] || continue
  traced=""
  for file in "$units"/*/*/out/*; do
    if [ "$file" -ef "$top" ]; then
      unit="${file%/out/*}"
      echo "${unit##*/}" >> "$used"
      traced=1
      break
    fi
  done
  [ -n "$traced" ] || untraced="$untraced ${top##*/}"
done

[ "$mode" = this-build ] || { echo "weft: unknown sweep '$mode' (this-build)" >&2; exit 1; }
if [ -n "$untraced" ]; then
  echo "weft: cannot tell which compiled unit is$untraced (cargo copied it instead of linking it); the compile cache is left as it is" >&2
  exit 0
fi
# The unit folders whose hash this build did not use, then the package
# folders that leaves empty.
ls -d "$units"/*/*/ 2>/dev/null | awk -v used="$used" '
  BEGIN { while ((getline h < used) > 0) keep[h] = 1 }
  {
    n = split($0, part, "/"); hash = part[n - 1]
    if (length(hash) == 16 && hash ~ /^[0-9a-f]+$/ && !(hash in keep)) print
  }' | while IFS= read -r unit; do
  rm -rf "$unit"
done
for package in "$units"/*/; do
  [ -d "$package" ] && rmdir "$package" 2>/dev/null || true
done
# Incremental state is kept per crate in a directory cargo's hash does
# not name (`incremental/<crate>-<rustc's own id>`), so it is bounded by
# count: a crate keeps as many directories as this build used units of
# it, the most recently written first (rustc writes into a crate's
# directory each time it compiles it). A unit's dep-info in its `out/`
# names its crate: `<crate>-<hash>.d`, or `<crate>.d` for a binary and a
# build script.
incremental="$release/incremental"
if [ -d "$incremental" ]; then
  crates="$(mktemp)"
  ls -d "$units"/*/*/out/*.d 2>/dev/null | awk -v used="$used" '
    BEGIN { while ((getline h < used) > 0) keep[h] = 1 }
    {
      n = split($0, part, "/"); hash = part[n - 2]
      if (!(hash in keep)) next
      crate = part[n]; sub(/\.d$/, "", crate); sub("-" hash "$", "", crate)
      print crate
    }' > "$crates"
  for name in $(ls -t "$incremental" | awk -v crates="$crates" '
    BEGIN { while ((getline c < crates) > 0) wanted[c]++ }
    { crate = $0; sub(/-[^-]*$/, "", crate); if (++seen[crate] > wanted[crate]) print }'); do
    rm -rf "${incremental:?}/$name"
  done
  rm -f "$crates"
fi
exit 0
