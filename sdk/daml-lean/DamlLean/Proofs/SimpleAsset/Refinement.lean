import DamlLean.Proofs.SimpleAsset.Commands

/-!
# `SimpleAsset` refines the supply and ownership models (plan step 1.5)

REVIEW(maintainer): the abstraction functions and the two statements are a proposal (plan step 1.5).

An instrument is an issuer, its admin, and an asset name. Every active `SimpleAsset` contract
of the instrument counts 1. The supply model sees their number; the ownership model sees, per
party, the number it owns. Neither model's other component is used: `SimpleAsset` has no
approvals to mint and no delegations, so `mintable` and `delegated` are 0.

The statements: on a ledger on which only `SimpleAsset` is vetted, every commit is zero or more
steps of each model by the commit's requesters.

The proofs are one case per effect (`Eff`), on the counts of `DamlLean.LF.Contracts`: what is
the same for every package (commits, reachable states, well-formed ids) is
`DamlLean.LF.refines_of_effects`.
-/

namespace DamlLean.Proofs.SimpleAsset

open LedgerModel DamlLean.LF _root_.SimpleAsset Refinement

/-! ## The abstraction functions

REVIEW(maintainer) -/

/-- The asset is of instrument `(admin, name)`. -/
abbrev Instr (admin : Party) (name : String) (a : SimpleAsset) : Prop :=
  a.issuer = admin ∧ a.asset = name

/-- Supply: the number of the instrument's assets; nothing is approved to mint. -/
def supplyOf (admin : Party) (name : String) (A : Active) : Supply.State :=
  ⟨A.count SimpleAsset (Instr admin name), fun _ => 0⟩

/-- Ownership: each party's balance is the number of the instrument's assets it owns; nothing
is delegated. -/
def ownershipOf (admin : Party) (name : String) (A : Active) : Ownership.State :=
  ⟨fun p => A.count SimpleAsset (fun a => Instr admin name a ∧ a.owner = p), fun _ => 0⟩

/-! ## The statements

REVIEW(maintainer) -/

/-- **The supply model.** A ledger with only `SimpleAsset` vetted refines the supply model of
each instrument, with the issuer as admin. -/
def SupplyRefinement : Prop :=
  ∀ admin name, Refines (ledgerSystem SimpleAsset.package) (supply admin)
    (fun s => supplyOf admin name s.active)

/-- **The ownership model.** The same ledger refines the ownership model of each instrument,
with the issuer as admin. -/
def OwnershipRefinement : Prop :=
  ∀ admin name, Refines (ledgerSystem SimpleAsset.package) (ownership admin)
    (fun s => ownershipOf admin name s.active)

/-! ## The supply model -/

theorem supply_eff {admin : Party} {name : String} {ps : List Party}
    {A A' : Active} {n n' : ContractId} (he : Eff ps A n A' n') (hwf : A.WF n) :
    (supply admin).Steps ps (supplyOf admin name A) (supplyOf admin name A') := by
  cases he with
  | present => exact .refl _
  | create a hi =>
    by_cases hc : Instr admin name a
    · refine .single ⟨admin, hc.1 ▸ hi, ?_⟩
      have h := Supply.Step.mint (admin := admin) (supplyOf admin name A) 1 (by decide)
      simp only [supplyOf, Active.count_store]; rw [ite_eq_left hc]; simpa [supplyOf] using h
    · simp only [supplyOf, Active.count_store, hc, ite_false, Rat.add_zero]; exact .refl _
  | transfer cid a o hg ho =>
    simp only [supplyOf, Active.count_store, Active.count_without hwf.1 hg]
    exact .refl _
  | archive cid a hg hi =>
    have h1 := Active.count_without (P := Instr admin name) hwf.1 hg
    by_cases hc : Instr admin name a
    · refine .single ⟨a.issuer, hi, ?_⟩
      have h := Supply.Step.burn (admin := admin) (supplyOf admin name A) a.issuer 1 (by decide)
        (by simp only [supplyOf, h1]; have := Active.count_nonneg (A := A - cid)
              (α := SimpleAsset) (P := Instr admin name); grind)
      have e : { supplyOf admin name A with supply := (supplyOf admin name A).supply - 1 } =
          supplyOf admin name (A - cid) := by simp only [supplyOf, h1]; grind
      exact e ▸ h
    · simp only [supplyOf, h1, hc, ite_false, Rat.add_zero]; exact .refl _

/-- `SimpleAsset` refines the supply model. -/
theorem supplyRefinement : SupplyRefinement := fun _ _ =>
  refines_of_effects commandEffects (fun _ _ _ _ _ => eff_wf) _ _ rfl
    (fun _ _ _ _ _ => supply_eff)

/-! ## The ownership model -/

theorem ownership_eff {admin : Party} {name : String} {ps : List Party}
    {A A' : Active} {n n' : ContractId} (he : Eff ps A n A' n') (hwf : A.WF n) :
    (ownership admin).Steps ps (ownershipOf admin name A) (ownershipOf admin name A') := by
  cases he with
  | present => exact .refl _
  | create a hi =>
    by_cases hc : Instr admin name a
    · have h := Ownership.Step.credit (admin := admin) (ownershipOf admin name A) ps a.owner 1
        (by decide)
      have e : { ownershipOf admin name A with
          balance := Ownership.credit (ownershipOf admin name A).balance a.owner 1 } =
          ownershipOf admin name (A ⊎ (n, a)) := by
        simp only [ownershipOf, Active.count_store, Ownership.State.mk.injEq, and_true]
        funext p; simp only [Ownership.credit]; grind
      exact .single (e ▸ h)
    · simp only [ownershipOf, Active.count_store, hc, false_and, ite_false, Rat.add_zero]
      exact .refl _
  | transfer cid a o hg ho =>
    have h1 := fun p => Active.count_without
      (P := fun a => Instr admin name a ∧ a.owner = p) hwf.1 hg
    by_cases hc : Instr admin name a
    · let mid : Ownership.State :=
        ⟨Ownership.credit (ownershipOf admin name A).balance a.owner (-1), fun _ => 0⟩
      have hd := Ownership.Step.debit (admin := admin) (ownershipOf admin name A) ps a.owner ho 1
        (by decide) (by
          simp only [ownershipOf, h1]
          have := Active.count_nonneg (A := A - cid) (α := SimpleAsset)
            (P := fun b => Instr admin name b ∧ b.owner = a.owner); grind)
      have hcr := Ownership.Step.credit (admin := admin) mid ps o 1 (by decide)
      have e : { mid with balance := Ownership.credit mid.balance o 1 } =
          ownershipOf admin name (A - cid ⊎ (n, { a with owner := o })) := by
        simp only [mid, ownershipOf, Active.count_store, Ownership.State.mk.injEq, and_true]
        funext p; simp only [Ownership.credit, h1]; grind
      exact .cons hd (.single (e ▸ hcr))
    · simp only [ownershipOf, Active.count_store, h1, hc, false_and, ite_false]
      exact .refl _
  | archive cid a hg hi =>
    have h1 := fun p => Active.count_without
      (P := fun a => Instr admin name a ∧ a.owner = p) hwf.1 hg
    by_cases hc : Instr admin name a
    · have h := Ownership.Step.seize (admin := admin) (ownershipOf admin name A) ps (hc.1 ▸ hi)
        a.owner 1 (by decide) (by
          simp only [ownershipOf, h1]
          have := Active.count_nonneg (A := A - cid) (α := SimpleAsset)
            (P := fun b => Instr admin name b ∧ b.owner = a.owner); grind)
      have e : { ownershipOf admin name A with
          balance := Ownership.credit (ownershipOf admin name A).balance a.owner (-1) } =
          ownershipOf admin name (A - cid) := by
        simp only [ownershipOf, Ownership.State.mk.injEq, and_true]
        funext p; simp only [Ownership.credit, h1]; grind
      exact .single (e ▸ h)
    · simp only [ownershipOf, h1, hc, false_and, ite_false, Rat.add_zero]; exact .refl _

/-- `SimpleAsset` refines the ownership model. -/
theorem ownershipRefinement : OwnershipRefinement := fun _ _ =>
  refines_of_effects commandEffects (fun _ _ _ _ _ => eff_wf) _ _ rfl
    (fun _ _ _ _ _ => ownership_eff)

end DamlLean.Proofs.SimpleAsset
