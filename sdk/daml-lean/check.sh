#!/usr/bin/env bash
# Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

# The gate (AGENTS.md): must pass before every commit.
#   1. the generated Lean and dars.lock are what the generator gives for the Daml under daml/
#      (`generate.sh --check`, plan step 1.8);
#   2. the Lean build, with no warnings other than "declaration uses `sorry`";
#   3. `sorry` only in theorems listed in PROOF_DEBT.md, and every listed theorem still uses one;
#   4. the theorems in gate/theorems.txt use no axioms beyond propext, Classical.choice and
#      Quot.sound;
#   5. the Lean tests (`lake exe daml-lean-tests`);
#   6. for each Daml package under daml/: `dpm build` and `dpm test`, with the released SDK;
#   7. the comparison with the engine (plan steps 1.4 and 2.1): the scenarios of every
#      daml/*/daml/LeanScenarios.daml, run by the engine and by the Lean model, must give the
#      same transactions and failures. The engine's side is the JSON of
#      `damlc test --transactions-json`, with this checkout's damlc
#      (tests/oracle/json-run.sh); tests/oracle/compare.py compares.
# `--no-daml` skips 1, 6 and 7, for iterating only, never for a commit.
set -uo pipefail
cd "$(dirname "$0")"
export PATH="$HOME/.elan/bin:$HOME/.dpm/bin:$PATH"
export LANG=en_US.UTF-8  # damlc's bundled glibc: transaction output fails without a UTF-8 locale

LEAN_ROOTS=(LedgerModel DamlLean DamlLeanTests.Main)
fail=0
err() { echo "check.sh: FAIL: $*" >&2; fail=1; }

if [ "${1:-}" != --no-daml ]; then
  echo "== generated Lean"
  ./generate.sh --check || err "the generated Lean or dars.lock is out of date: run ./generate.sh"
fi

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

echo "== axioms"
mapfile -t thms < <(grep -v -e '^#' -e '^$' gate/theorems.txt)
axioms=$(lake env lean --run gate/Axioms.lean DamlLean -- "${thms[@]}") || err "gate/Axioms.lean failed"
echo "$axioms"
while IFS= read -r line; do
  [ -z "$line" ] && continue
  for a in $(tr ',' ' ' <<<"${line#*: }"); do
    case "$a" in propext|Classical.choice|Quot.sound) ;; *) err "${line%%:*} uses $a";; esac
  done
done <<<"$axioms"

echo "== lean tests"
lake exe daml-lean-tests >"$log" 2>&1 || { cat "$log"; err "Lean tests failed"; }
tail -1 "$log"

if [ "${1:-}" = --no-daml ]; then
  echo "== daml: SKIPPED (--no-daml; not allowed for a commit)"
else
  echo "== daml"
  scenario_pkgs=()
  command -v dpm >/dev/null || err "dpm not found"
  command -v java >/dev/null || err "java not found: Daml Script tests cannot run (see JOURNAL.md, step 0.3)"
  for p in daml/*/; do
    [ -f "$p/daml.yaml" ] || continue
    echo "-- $p"
    (cd "$p" && dpm build >/dev/null 2>&1) || err "dpm build failed in $p"
    if command -v java >/dev/null; then
      (cd "$p" && dpm test) || err "dpm test failed in $p"
      if [ -f "$p/daml/LeanScenarios.daml" ]; then scenario_pkgs+=("$p"); fi
    fi
  done
  if command -v java >/dev/null && [ ${#scenario_pkgs[@]} -gt 0 ]; then
    echo "== engine comparison"
    tx=$(mktemp -d)
    for p in "${scenario_pkgs[@]}"; do
      # The package's data dependencies, as package directories under daml/.
      deps=$(sed -n 's|^ *- \.\./\([^/]*\)/\.daml/dist/.*|daml/\1|p' "$p/daml.yaml")
      # shellcheck disable=SC2086
      tests/oracle/json-run.sh "$p" "$tx/engine" $deps >"$tx/log" 2>&1 ||
        { tail -20 "$tx/log"; err "the engine run (json-run.sh) of $p failed"; }
    done
    lake exe daml-lean-tests --oracle "$tx/lean" >/dev/null &&
      python3 -I tests/oracle/compare.py "$tx/engine" "$tx/lean" || err "the Lean model and the engine differ"
    rm -rf "${tx:?}"
  fi
fi

if [ $fail = 0 ]; then echo "check.sh: OK"; else exit 1; fi
