import Lean

/-!
Prints the axioms that each listed theorem depends on, one line each: `<name>: <axiom>, …`, or
`<name>: MISSING` if there is no such declaration. `check.sh` runs it on the theorems in
`gate/theorems.txt` and fails unless every axiom is one of Lean's standard three (`propext`,
`Classical.choice`, `Quot.sound`): `sorryAx`, or any new axiom, fails the gate.

Run with `lake env lean --run gate/Axioms.lean <module>… -- <theorem>…` after `lake build`.
-/

open Lean

partial def axiomsOf (env : Environment) (n : Name) : StateM (NameSet × NameSet) Unit := do
  let (seen, _) ← get
  if seen.contains n then return
  modify fun (s, a) => (s.insert n, a)
  match env.find? n with
  | some (.axiomInfo _) => modify fun (s, a) => (s, a.insert n)
  | some c =>
    for d in c.type.getUsedConstants do axiomsOf env d
    if let some v := c.value? (allowOpaque := true) then
      for d in v.getUsedConstants do axiomsOf env d
  | none => pure ()

def main (args : List String) : IO UInt32 := do
  initSearchPath (← findSysroot)
  let (mods, thms) := args.span (· != "--")
  let env ← importModules (mods.map fun m => { module := m.toName }).toArray {}
  for t in thms.drop 1 do
    let n := t.toName
    if (env.find? n).isNone then
      IO.println s!"{t}: MISSING"; continue
    let ((), (_, axs)) := (axiomsOf env n).run ({}, {})
    let names := axs.toList.map toString |>.toArray.qsort (· < ·)
    IO.println s!"{t}: {", ".intercalate names.toList}"
  return 0
