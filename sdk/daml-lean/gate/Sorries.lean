import Lean

/-!
Lists every declaration of this package whose type or value uses `sorry`, one line each:
`<theorem|definition> <name>`. Auxiliary declarations that Lean generates for a declaration
(`foo.proof_1`, `foo.match_1`, …) are reported under the declaration's own name. `check.sh`
compares the list with `PROOF_DEBT.md`.

Run with `lake env lean --run gate/Sorries.lean <module>…` after `lake build`.
-/

open Lean

/-- The declaration that an auxiliary declaration was generated for: strip trailing name
components that Lean's elaborator adds (`proof_N`, `match_N`, `eq_N`, `_…`). -/
partial def owner (n : Name) : Name :=
  match n with
  | .str p s =>
    if s.startsWith "_" || s.startsWith "proof_" || s.startsWith "match_" || s.startsWith "eq_"
       || s == "eq_def" || s == "induct" then owner p else n
  | _ => n

def main (args : List String) : IO UInt32 := do
  initSearchPath (← findSysroot)
  let roots := args.map String.toName
  let env ← importModules (roots.map fun m => { module := m }).toArray {}
  let mut seen : Std.HashSet Name := {}
  let mut out : Array String := #[]
  for (n, c) in env.constants.map₁.toList do
    let some idx := env.getModuleIdxFor? n | continue
    let mod := env.header.moduleNames[idx.toNat]!
    unless roots.any (fun r => r.isPrefixOf mod) do continue
    let uses (e : Expr) := e.getUsedConstants.contains ``sorryAx
    unless uses c.type || ((c.value? (allowOpaque := true)).map uses).getD false do continue
    let o := owner n
    if seen.contains o then continue
    seen := seen.insert o
    let kind := match env.find? o with
      | some (.thmInfo _) => "theorem"
      | _ => "definition"
    out := out.push s!"{kind} {o}"
  for l in out.qsort (· < ·) do IO.println l
  return 0
