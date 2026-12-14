import DamlLean.LF.Attr
import DamlLean.LF.Contracts
import DamlLean.LF.Effects
import Std.Tactic.Do

/-!
# The standard tactic for effect summaries

`daml_eff [lemmas]` proves an effect summary of a choice or a create (plan, step 2.0): it
unfolds the generated code (`daml_gen`) down to the primitives, runs `vcgen`, takes apart the
summary's standard precondition (`s.active = A ∧ s.nextCid = n`), and closes what is left with
`simp_all`, given the lemmas, unfolding the typed views of `DamlLean.LF.Contracts` (`A ? cid`,
`A ⊎ (n, x)`) into what the primitives check and store, and then `grind`, which also splits the `match`es that `||` and
`&&` become. The measures of step 2.0 count the summaries it proves alone
(`gate/measures.py`).
-/

namespace DamlLean.LF

open Lean.Parser.Tactic in
/-- Prove an effect summary: unfold the code, `vcgen`, `simp_all [lemmas]`, `grind`. -/
syntax (name := damlEff) "daml_eff" (" [" simpLemma,* "]")? : tactic

macro_rules
  | `(tactic| daml_eff) => `(tactic| daml_eff [])
  | `(tactic| daml_eff [$ts,*]) => `(tactic| (
      -- TODO(vcgen): `exercise` as a spec too, then nothing is unfolded here.
      simp only [daml_gen, exercise]
      vcgen [failWith]
      all_goals try obtain ⟨rfl, rfl⟩ := ‹_ ∧ _›
      all_goals simp_all [subsetB, Active.get?_eq_some, Active.store_def, Contract.of, LF.value?, daml_gen,
        $ts,*]
      all_goals grind))

end DamlLean.LF
