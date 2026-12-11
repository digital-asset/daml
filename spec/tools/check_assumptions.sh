#!/usr/bin/env bash
# check_assumptions.sh OUT.txt DRIVER.v
# OUT.txt is coqc's stdout for DRIVER.v.  Pass iff every `Print Assumptions` in
# DRIVER.v reported "Closed under the global context", and nothing else
# (Axioms:, a Parameter, an admitted lemma) was printed.
set -euo pipefail
out=$1 drv=$2
want=$(grep -c '^Print Assumptions' "$drv")
got=$(grep -c '^Closed under the global context$' "$out" || true)
other=$(grep -vc '^Closed under the global context$' "$out" || true)
if [ "$want" -eq 0 ] || [ "$got" -ne "$want" ] || [ "$other" -ne 0 ]; then
  echo "check_assumptions: FAIL ($got/$want closed) -- coqc printed:" >&2
  cat "$out" >&2
  exit 1
fi
grep '^Print Assumptions' "$drv" | sed 's/^Print Assumptions /  /; s/\.$/: Closed under the global context/'
echo "check_assumptions: OK ($got/$want theorems axiom- and admit-free)"
