#!/usr/bin/env bash
# Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

# Regenerate the Lean of the Daml packages under daml/ with the generator in damlc
# (`compiler/daml-lf-lean`, also `damlc lean`), built here as its own small binary, and record
# the DAR each file was made from in dars.lock. The packages are translated together, in one run:
# a definition is translated if the templates of any of them reach it.
#   ./generate.sh          write the generated files and dars.lock
#   ./generate.sh --check  regenerate into a temporary directory and compare with the
#                          checked-in files and dars.lock (the gate's step 1)
# The DARs are built with the released SDK (`dpm build`), as for the tests.
set -euo pipefail
cd "$(dirname "$0")"
export PATH="$HOME/.dpm/bin:$PATH"

# Package directory under daml/, and the generated file it gives; a package after those it
# depends on.
TARGETS=(
  "simple-asset DamlLean/Target/SimpleAsset.lean"
  "simple-dvp DamlLean/Target/SimpleDvP.lean"
)

./share-bazel-cache.sh
(cd .. && bazel build //compiler/daml-lf-lean:daml-lf-lean-bin >/dev/null 2>&1) ||
  { echo "generate.sh: bazel build of the generator failed" >&2; exit 1; }
gen="$(cd .. && bazel info bazel-bin 2>/dev/null)/compiler/daml-lf-lean/daml-lf-lean-bin"

check=false; out=.
if [ "${1:-}" = --check ]; then check=true; out=$(mktemp -d); trap 'rm -rf "${out:?}"' EXIT; fi

# The package id of a DAR's main package, from its manifest.
package_id() {
  python3 -I -c '
import re, sys, zipfile
m = zipfile.ZipFile(sys.argv[1]).read("META-INF/MANIFEST.MF").decode().replace("\r\n ", "").replace("\n ", "")
print(re.search(r"^Main-Dalf: .*-([0-9a-f]{64})\.dalf$", m, re.M).group(1))' "$1"
}

lock="$out/dars.lock.new"
{
  echo "# The DAR each generated Lean file was made from; written by generate.sh, checked by check.sh."
  echo "# The generated Lean does not depend on the package id (background.md, section 3); this does."
  echo "# <package dir> <name> <version> <package id> <generated file>"
} > "$lock"
status=0
args=()
for t in "${TARGETS[@]}"; do
  read -r pkg file <<<"$t"
  if [ -z "${DAML_LEAN_SKIP_DPM_BUILD:-}" ]; then  # set by check.sh, which builds the DARs itself
    (cd "daml/$pkg" && dpm build >/dev/null 2>&1) || { echo "generate.sh: dpm build failed in daml/$pkg" >&2; exit 1; }
  fi
  dar=$(ls "daml/$pkg"/.daml/dist/*.dar)
  name=$(sed -n 's/^name: *//p' "daml/$pkg/daml.yaml"); version=$(sed -n 's/^version: *//p' "daml/$pkg/daml.yaml")
  echo "$pkg $name $version $(package_id "$dar") $file" >> "$lock"
  mkdir -p "$out/$(dirname "$file")"
  module=$(sed -e 's/\.lean$//' -e 's|/|.|g' <<<"$file")
  args+=("$dar" "$module" "$out/$file")
done
"$gen" "${args[@]}"
for t in "${TARGETS[@]}"; do
  read -r pkg file <<<"$t"
  if $check; then
    if diff -u "$file" "$out/$file"; then echo "generate.sh: $file is up to date"
    else echo "generate.sh: FAIL: $file differs from a fresh run of the generator; run ./generate.sh" >&2; status=1
    fi
  else
    echo "generate.sh: wrote $file"
  fi
done
if $check; then
  if diff -u dars.lock "$lock"; then echo "generate.sh: dars.lock is up to date"
  else echo "generate.sh: FAIL: dars.lock does not match the DARs; run ./generate.sh" >&2; status=1
  fi
else
  mv "$lock" dars.lock; echo "generate.sh: wrote dars.lock"
fi
exit $status
