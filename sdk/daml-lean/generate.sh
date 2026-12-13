#!/usr/bin/env bash
# Regenerate the Lean of the Daml packages under daml/ with the generator in damlc
# (`compiler/daml-lf-lean`, also `damlc lean`), built here as its own small binary.
#   ./generate.sh          write the generated files
#   ./generate.sh --check  regenerate into a temporary directory and compare with the
#                          checked-in files: the generator's test (plan step 1.7)
set -euo pipefail
cd "$(dirname "$0")"
export PATH="$HOME/.dpm/bin:$PATH"

# Package directory under daml/, and the generated file it gives.
TARGETS=(
  "simple-asset DamlLean/Target/SimpleAsset.lean"
)

(cd .. && bazel build //compiler/daml-lf-lean:daml-lf-lean-bin >/dev/null 2>&1) ||
  { echo "generate.sh: bazel build of the generator failed" >&2; exit 1; }
gen="$(cd .. && bazel info bazel-bin 2>/dev/null)/compiler/daml-lf-lean/daml-lf-lean-bin"

out=.
if [ "${1:-}" = --check ]; then out=$(mktemp -d); trap 'rm -rf "$out"' EXIT; fi

status=0
for t in "${TARGETS[@]}"; do
  read -r pkg file <<<"$t"
  (cd "daml/$pkg" && dpm build >/dev/null 2>&1) || { echo "generate.sh: dpm build failed in daml/$pkg" >&2; exit 1; }
  dar=$(ls "daml/$pkg"/.daml/dist/*.dar)
  mkdir -p "$out/$(dirname "$file")"
  "$gen" "$dar" "$out/$file"
  if [ "$out" != . ]; then
    if diff -u "$file" "$out/$file"; then echo "generate.sh: $file is up to date"
    else echo "generate.sh: FAIL: $file differs from a fresh run of the generator" >&2; status=1
    fi
  else
    echo "generate.sh: wrote $file"
  fi
done
exit $status
