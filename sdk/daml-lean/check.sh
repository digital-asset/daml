#!/usr/bin/env bash
# The gate (AGENTS.md): must pass before every commit.
#   1. the Lean build, with no warnings other than "declaration uses `sorry`";
#   2. `sorry` only in theorems listed in PROOF_DEBT.md, and every listed theorem still uses one;
#   3. the Lean tests (`lake exe daml-lean-tests`);
#   4. for each Daml package under daml/: `dpm build` and `dpm test`;
#   5. the comparison with the engine (plan step 1.4): the scenarios of
#      daml/simple-asset-test/daml/LeanScenarios.daml, run by the engine of `dpm test` and by
#      the Lean model, must give the same transactions and failures (tests/oracle/compare.py).
# `--no-daml` skips 4 and 5, for iterating only, never for a commit.
set -uo pipefail
cd "$(dirname "$0")"
export PATH="$HOME/.elan/bin:$HOME/.dpm/bin:$PATH"
export LANG=en_US.UTF-8  # damlc's bundled glibc: transaction output fails without a UTF-8 locale

LEAN_ROOTS=(LedgerModel DamlLean VcgenPoc DamlLeanTests.Main)
fail=0
err() { echo "check.sh: FAIL: $*" >&2; fail=1; }

echo "== lean build"
log=$(mktemp); trap 'rm -f "$log"' EXIT
lake build >"$log" 2>&1 || err "lake build failed"
grep -E '^(warning|error)' "$log"
if grep '^warning' "$log" | grep -v 'declaration uses `sorry`' | grep -q .; then
  err "Lean warnings other than sorry"
fi

echo "== sorry"
found=$(lake env lean --run gate/Sorries.lean "${LEAN_ROOTS[@]}") || err "gate/Sorries.lean failed"
listed=$(grep -oE '^- `[^`]+`' PROOF_DEBT.md | sed -E 's/^- `([^`]+)`/\1/' | sort -u)
while read -r kind name; do
  [ -z "$kind" ] && continue
  if [ "$kind" != theorem ]; then err "sorry in definition $name"
  elif ! grep -qxF "$name" <<<"$listed"; then err "sorry in $name, not listed in PROOF_DEBT.md"
  fi
done <<<"$found"
while read -r name; do
  [ -z "$name" ] && continue
  grep -qxF "theorem $name" <<<"$found" || err "PROOF_DEBT.md lists $name, which has no sorry (remove it)"
done <<<"$listed"

echo "== lean tests"
lake exe daml-lean-tests >"$log" 2>&1 || { cat "$log"; err "Lean tests failed"; }
tail -1 "$log"

if [ "${1:-}" = --no-daml ]; then
  echo "== daml: SKIPPED (--no-daml; not allowed for a commit)"
else
  echo "== daml"
  command -v dpm >/dev/null || err "dpm not found"
  command -v java >/dev/null || err "java not found: Daml Script tests cannot run (see JOURNAL.md, step 0.3)"
  for p in daml/*/; do
    [ -f "$p/daml.yaml" ] || continue
    echo "-- $p"
    (cd "$p" && dpm build >/dev/null 2>&1) || err "dpm build failed in $p"
    if command -v java >/dev/null; then
      tx=$(mktemp -d)
      (cd "$p" && dpm test --transactions-output "$tx/html") || err "dpm test failed in $p"
      if [ -f "$p/daml/LeanScenarios.daml" ]; then
        echo "== engine comparison"
        python3 -I spikes/engine-oracle/extract.py "$tx/html" "$tx/engine" &&
          lake exe daml-lean-tests --oracle "$tx/lean" &&
          python3 -I tests/oracle/compare.py "$tx/engine" "$tx/lean" || err "the Lean model and the engine differ"
      fi
      rm -rf "$tx"
    fi
  done
fi

if [ $fail = 0 ]; then echo "check.sh: OK"; else exit 1; fi
