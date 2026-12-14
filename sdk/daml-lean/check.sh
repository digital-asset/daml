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
# The DAR builds, the Daml Script tests and the engine's side of 7 depend only on the Daml under
# daml/ (and json-run.sh): they run when that changed since the last pass of them, whose result
# is kept in .gate-cache/ (the hash and the engine's JSON); otherwise the DARs and JSON of that
# pass are reused. The Lean side of 7 and the comparison always run. Agents change the Lean and
# the generator, not the engine, so the engine's JSON only goes stale with the Daml.
#   check.sh            the gate, for every commit
#   check.sh --full     also redo the cached steps (after changing damlc or the SDK version)
#   check.sh --no-daml  skip 1, 6 and 7, for iterating only, never for a commit
set -uo pipefail
cd "$(dirname "$0")"
export PATH="$HOME/.elan/bin:$HOME/.dpm/bin:$PATH"
export LANG=en_US.UTF-8  # damlc's bundled glibc: transaction output fails without a UTF-8 locale

LEAN_ROOTS=(LedgerModel DamlLean DamlLeanTests.Main)
fail=0
err() { echo "check.sh: FAIL: $*" >&2; fail=1; }
mode=${1:-}
case "$mode" in ""|--full|--no-daml) ;; *) echo "usage: check.sh [--full|--no-daml]" >&2; exit 2;; esac
t0=$SECONDS
stage() { echo "== $1 (at $((SECONDS - t0)) s)"; }

# The Daml steps' inputs: the sources under daml/, without build output, and json-run.sh.
cache=.gate-cache
daml_hash() {
  { find daml -type f -not -path '*/.daml/*' -print0 | sort -z | xargs -0 sha256sum
    sha256sum tests/oracle/json-run.sh; } | sha256sum | cut -d' ' -f1
}
daml_fresh=false
if [ "$mode" != --no-daml ]; then
  hash=$(daml_hash)
  if [ "$mode" = --full ] || [ "$(cat "$cache/daml.hash" 2>/dev/null)" != "$hash" ] || [ ! -d "$cache/engine" ]; then
    daml_fresh=true
  fi
  for p in daml/*/; do
    [ -f "$p/daml.yaml" ] && ! ls "$p"/.daml/dist/*.dar >/dev/null 2>&1 && daml_fresh=true
  done
fi

if $daml_fresh; then
  stage "daml build"
  command -v dpm >/dev/null || err "dpm not found"
  for p in daml/*/; do
    [ -f "$p/daml.yaml" ] || continue
    (cd "$p" && dpm build >/dev/null 2>&1) || err "dpm build failed in $p"
  done
fi

if [ "$mode" != --no-daml ]; then
  stage "generated Lean"
  DAML_LEAN_SKIP_DPM_BUILD=1 ./generate.sh --check || err "the generated Lean or dars.lock is out of date: run ./generate.sh"
fi

stage "lean build"
log=$(mktemp); trap 'rm -f "$log"' EXIT
lake build >"$log" 2>&1 || err "lake build failed"
grep -E '^(warning|error)' "$log"
if grep '^warning' "$log" | grep -v 'declaration uses `sorry`' | grep -q .; then
  err "Lean warnings other than sorry"
fi

stage "sorry"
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

stage "axioms"
mapfile -t thms < <(grep -v -e '^#' -e '^$' gate/theorems.txt)
axioms=$(lake env lean --run gate/Axioms.lean DamlLean -- "${thms[@]}") || err "gate/Axioms.lean failed"
echo "$axioms"
while IFS= read -r line; do
  [ -z "$line" ] && continue
  for a in $(tr ',' ' ' <<<"${line#*: }"); do
    case "$a" in propext|Classical.choice|Quot.sound) ;; *) err "${line%%:*} uses $a";; esac
  done
done <<<"$axioms"

stage "lean tests"
lake exe daml-lean-tests >"$log" 2>&1 || { cat "$log"; err "Lean tests failed"; }
tail -1 "$log"

scenario_pkgs=()
for p in daml/*/; do [ -f "$p/daml/LeanScenarios.daml" ] && scenario_pkgs+=("$p"); done
if [ "$mode" = --no-daml ]; then
  echo "== daml: SKIPPED (--no-daml; not allowed for a commit)"
else
  if $daml_fresh; then
    stage "daml tests"
    command -v java >/dev/null || err "java not found: Daml Script tests cannot run (see JOURNAL.md, step 0.3)"
    daml_ok=$fail
    for p in daml/*/; do
      [ -f "$p/daml.yaml" ] || continue
      echo "-- $p"
      (cd "$p" && dpm test >"$log" 2>&1) || { cat "$log"; err "dpm test failed in $p"; }
    done
    stage "engine runs"
    rm -rf "${cache:?}/engine.new"; mkdir -p "$cache/engine.new"
    for p in "${scenario_pkgs[@]}"; do
      # The package's data dependencies, as package directories under daml/.
      deps=$(sed -n 's|^ *- \.\./\([^/]*\)/\.daml/dist/.*|daml/\1|p' "$p/daml.yaml")
      # shellcheck disable=SC2086
      JSON_RUN_REUSE_BUILD=$([ "$mode" = --full ] || echo 1) \
        tests/oracle/json-run.sh "$p" "$cache/engine.new" $deps >"$log" 2>&1 ||
        { tail -20 "$log"; err "the engine run (json-run.sh) of $p failed"; }
    done
    if [ "$fail" = "$daml_ok" ]; then  # the Daml steps passed: keep their result
      rm -rf "${cache:?}/engine"; mv "$cache/engine.new" "$cache/engine"; echo "$hash" > "$cache/daml.hash"
    fi
  else
    echo "== daml build, tests and engine runs: daml/ unchanged since their last pass, reused (--full redoes them)"
  fi
  if [ ${#scenario_pkgs[@]} -gt 0 ]; then
    stage "engine comparison"
    tx=$(mktemp -d)
    if [ -d "$cache/engine" ]; then
      lake exe daml-lean-tests --oracle "$tx/lean" >/dev/null &&
        python3 -I tests/oracle/compare.py "$cache/engine" "$tx/lean" || err "the Lean model and the engine differ"
    else
      err "no engine results to compare with"
    fi
    rm -rf "${tx:?}"
  fi
fi
stage "done"
open=$(git grep -n "REVIEW(maintainer)" -- . ':!AGENTS.md' ':!check.sh' ':!JOURNAL.md' ':!README.md' 2>/dev/null | wc -l)
echo "== open items for the maintainer: $open (git grep -n \"REVIEW(maintainer)\")"

if [ $fail = 0 ]; then echo "check.sh: OK"; else exit 1; fi
