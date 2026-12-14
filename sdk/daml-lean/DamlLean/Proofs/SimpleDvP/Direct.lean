import DamlLean.Proofs.SimpleDvP.Effects
import DamlLean.Proofs.SimpleAsset.Refinement

/-!
# `SimpleDvP` keeps the supply: the direct formulation (plan step 2.2)

Formulation A of background, section 6, for comparison with the effect summaries
(`Proofs/SimpleDvP/Effects.lean`): the spec of a choice says what it does under an abstraction,
here that it keeps the supply of every `SimpleAsset` instrument (`supplyOf`, step 1.5). It is an
invariant of the run (`Sup`), so specs compose by chaining pre- and postcondition: `Settle`'s
from `Transfer`'s, `AcceptAndSettle`'s from `Accept`'s and `Settle`'s.

The leaves (`transfer_supply`, `accept_supply`) are derived from their effect summaries rather
than from the code: that is the same proof again. What the direct formulation needs besides:
the well-formed ids in the invariant (counts need distinct ids), the instrument given to `vcgen`
by hand (it is not determined by the precondition), and frame lemmas for contracts of other
templates (`Active.count_store_other`, `Active.count_without_other`), per abstraction. The
ownership model would need one spec per party and model step, with the authority of the body
that runs it: the question of step 2.3. Not done.
-/

namespace DamlLean.Proofs.SimpleDvP

open Std.WP LedgerModel DamlLean.LF _root_.SimpleDvP DamlLean.Proofs.SimpleAsset
open _root_.SimpleAsset (SimpleAsset)
set_option experimental.vcgen true

/-- The run has authority `ps`, well-formed ids, and the supply `S` of the instrument
`(admin, name)`. -/
abbrev Sup (admin : Party) (name : String) (ps : List Party) (S : Supply.State) (ctx : Ctx)
    (s : St) : Prop :=
  ctx.authorizers = ps ∧ s.active.WF s.nextCid ∧ supplyOf admin name s.active = S

/-- `Transfer` keeps the supply: from its effect summary. -/
theorem transfer_supply (admin : Party) (name : String) (cid : ContractId)
    (arg : _root_.SimpleAsset.Transfer) (ps : List Party) (S : Supply.State) :
    ⦃ Sup admin name ps S ⦄
    exercise _root_.SimpleAsset.SimpleAsset.template
      _root_.SimpleAsset.SimpleAsset.Choices.Transfer cid arg
    ⦃ fun _ => Sup admin name ps S; (fun _ => True, fun _ => True) ⦄ := by
  vcgen
  all_goals daml_split
  all_goals simp_all only
  · exact ‹Active.WF _ _›.without.store _
  · have := Active.count_without (P := Instr admin name) ‹Active.WF _ _›.1 ‹Active.fetch? _ _ _ = _›
    simp_all [supplyOf, Active.count_store]

/-- `Settle` keeps the supply: from `Transfer`'s, and the archived `SimpleDvP` does not count. -/
theorem settle_supply (admin : Party) (name : String) (cid : ContractId) (arg : Settle)
    (ps : List Party) (S : Supply.State) :
    ⦃ Sup admin name ps S ⦄
    exercise SimpleDvP.template SimpleDvP.Choices.Settle cid arg
    ⦃ fun _ => Sup admin name ps S; (fun _ => True, fun _ => True) ⦄ := by
  try simp only [exercise]
  try simp only [daml_tpl]
  try simp only [daml_gen]
  vcgen [failWith, transfer_supply admin name]
  all_goals daml_fold
  all_goals daml_split
  all_goals simp_all [supplyOf]
  · exact Active.WF.without ‹_›
  · rw [Active.count_without_other ‹Active.WF s.active _›.1 hfold
      (by simp [daml_tpl, SimpleDvP.templateId, _root_.SimpleAsset.SimpleAsset.templateId])]
    exact ‹{ supply := _, mintable := _ } = S›

/-- `Accept` keeps the supply: from its effect summary; the proposal it archives and the
`SimpleDvP` it creates do not count. -/
theorem accept_supply (admin : Party) (name : String) (cid : ContractId) (arg : Accept)
    (ps : List Party) (S : Supply.State) :
    ⦃ Sup admin name ps S ⦄
    exercise ProposeSimpleDvP.template ProposeSimpleDvP.Choices.Accept cid arg
    ⦃ fun _ => Sup admin name ps S; (fun _ => True, fun _ => True) ⦄ := by
  vcgen
  all_goals daml_split
  all_goals simp_all only
  · exact ‹Active.WF _ _›.without.store _
  · simp only [supplyOf, Active.count_store_other (α := SimpleAsset) (β := SimpleDvP)
      (by simp [daml_tpl, SimpleDvP.templateId, _root_.SimpleAsset.SimpleAsset.templateId]),
      Active.count_without_other (α := SimpleAsset) ‹Active.WF _ _›.1 ‹Active.fetch? ProposeSimpleDvP _ _ = _›
      (by simp [daml_tpl, ProposeSimpleDvP.templateId, _root_.SimpleAsset.SimpleAsset.templateId])]
    simpa [supplyOf] using ‹supplyOf admin name _ = S›

/-- `AcceptAndSettle` keeps the supply: from `Accept`'s and `Settle`'s. -/
theorem acceptAndSettle_supply (admin : Party) (name : String) (cid : ContractId)
    (arg : AcceptAndSettle) (ps : List Party) (S : Supply.State) :
    ⦃ Sup admin name ps S ⦄
    exercise ProposeSimpleDvP.template ProposeSimpleDvP.Choices.AcceptAndSettle cid arg
    ⦃ fun _ => Sup admin name ps S; (fun _ => True, fun _ => True) ⦄ := by
  try simp only [exercise]
  try simp only [daml_tpl]
  try simp only [daml_gen]
  vcgen [failWith, accept_supply admin name, settle_supply admin name]
  all_goals simp_all

end DamlLean.Proofs.SimpleDvP
