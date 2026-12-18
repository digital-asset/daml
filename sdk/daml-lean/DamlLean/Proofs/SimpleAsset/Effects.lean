import DamlLean.Target.SimpleAsset
import DamlLean.LF.Run
-- Also `DamlLean.LF.Effects`: `vcgen` on `exercise` generates auxiliary declarations
-- (`exercise.match_1.congr_eq_1._sparseCasesOn_2`); two modules that generate them independently
-- cannot be imported together.
-- TODO(vcgen): report upstream; then import the modules independently.
import DamlLean.LF.Effects

/-!
# Effect summaries of `SimpleAsset` (plan step 1.5)

What each command of the package does to the active contracts and the contract counter, and
which authority and checks it needs to succeed. Each summary is a Hoare triple about successful
runs (failure and divergence: postcondition `True`), proved by `vcgen` and `simp`, through the
`exercise` and `create` primitives. `A` and `n` are the active contracts and the counter before.

Each summary is followed by its form for runs (`…_run`), which proofs about commits use.
-/

namespace DamlLean.Proofs.SimpleAsset

open Std.WP LedgerModel DamlLean.LF _root_.SimpleAsset
set_option experimental.vcgen true

/-- The stored contract of an asset. -/
def stored (a : SimpleAsset) : Contract :=
  ⟨SimpleAsset.templateId, SimpleAsset.encode a, [a.issuer], [a.owner]⟩

/-- `create @SimpleAsset a`: adds the asset under a fresh id; the issuer authorizes it. -/
theorem create_eff (a : SimpleAsset) (A : List (ContractId × Contract)) (n : ContractId) :
    ⦃ fun _ s => s.active = A ∧ s.nextCid = n ⦄
    create SimpleAsset.template a
    ⦃ fun r ctx s => a.issuer ∈ ctx.authorizers ∧ r = n ∧
        s.active = (n, stored a) :: A ∧ s.nextCid = n + 1;
      (fun _ => True, fun _ => True) ⦄ := by
  simp only [create, SimpleAsset.template, ensure, «$censure», «$csignatory», «$cobserver»]
  vcgen [DA.Internal.Template.Functions.«$ctoParties», failWith]
  all_goals obtain ⟨rfl, rfl⟩ := ‹_ ∧ _›
  all_goals simp_all [subsetB, stored]

/-- `Transfer` on `cid`: the asset at `cid` is archived and recreated with the new owner,
under a fresh id; the owner authorizes it. -/
theorem transfer_eff (cid : ContractId) (arg : Transfer) (A : List (ContractId × Contract))
    (n : ContractId) :
    ⦃ fun _ s => s.active = A ∧ s.nextCid = n ⦄
    exercise SimpleAsset.template SimpleAsset.Choices.Transfer cid arg
    ⦃ fun r ctx s => ∃ c a, A.lookup cid = some c ∧ c.templateId = SimpleAsset.templateId ∧
        SimpleAsset.decode c.arg = some a ∧ a.owner ∈ ctx.authorizers ∧ r = n ∧
        s.active = (n, stored { a with owner := arg.newOwner }) :: A.filter (·.1 != cid) ∧
        s.nextCid = n + 1;
      (fun _ => True, fun _ => True) ⦄ := by
  -- TODO(generator-names): the proofs here name damlc's numbered lifted definitions.
  simp only [exercise, SimpleAsset.Choices.Transfer, SimpleAsset.template, «$$sc_SimpleAsset_3»,
    «$$sc_SimpleAsset_5», «$$sc_SimpleAsset_4», create, ensure, «$censure», «$csignatory»,
    «$cobserver»]
  vcgen [DA.Internal.Template.Functions.«$ctoParties», failWith]
  all_goals obtain ⟨rfl, rfl⟩ := ‹_ ∧ _›
  all_goals simp_all [subsetB, stored]

/-- `Present` on `cid`: changes no contract; the actor authorizes it and is the issuer or the
owner (the `assert`). -/
theorem present_eff (cid : ContractId) (arg : Present) (A : List (ContractId × Contract))
    (n : ContractId) :
    ⦃ fun _ s => s.active = A ∧ s.nextCid = n ⦄
    exercise SimpleAsset.template SimpleAsset.Choices.Present cid arg
    ⦃ fun r ctx s => ∃ c a, A.lookup cid = some c ∧ c.templateId = SimpleAsset.templateId ∧
        SimpleAsset.decode c.arg = some a ∧ arg.actor ∈ ctx.authorizers ∧
        (arg.actor = a.issuer ∨ arg.actor = a.owner) ∧ r = a ∧
        s.active = A ∧ s.nextCid = n;
      (fun _ => True, fun _ => True) ⦄ := by
  simp only [exercise, SimpleAsset.Choices.Present, SimpleAsset.template, «$$sc_SimpleAsset_6»,
    «$$sc_SimpleAsset_7», «$$sc_SimpleAsset_9», «$$sc_SimpleAsset_8»]
  vcgen [DA.Internal.Template.Functions.«$ctoParties», DA.Internal.Assert.assert_Update,
    EQUAL_Party, failWith]
  all_goals obtain ⟨rfl, rfl⟩ := ‹_ ∧ _›
  all_goals simp_all [subsetB]
  all_goals (rename_i h; simp only [EQUAL_Party] at h; split at h <;> simp_all)

/-- `Give` on `cid` (step 1.8): as `Transfer`, to the recipient. -/
theorem give_eff (cid : ContractId) (arg : Give) (A : List (ContractId × Contract))
    (n : ContractId) :
    ⦃ fun _ s => s.active = A ∧ s.nextCid = n ⦄
    exercise SimpleAsset.template SimpleAsset.Choices.Give cid arg
    ⦃ fun r ctx s => ∃ c a, A.lookup cid = some c ∧ c.templateId = SimpleAsset.templateId ∧
        SimpleAsset.decode c.arg = some a ∧ a.owner ∈ ctx.authorizers ∧ r = n ∧
        s.active = (n, stored { a with owner := arg.recipient }) :: A.filter (·.1 != cid) ∧
        s.nextCid = n + 1;
      (fun _ => True, fun _ => True) ⦄ := by
  simp only [exercise, SimpleAsset.Choices.Give, SimpleAsset.template, «$$sc_SimpleAsset_10»,
    «$$sc_SimpleAsset_11», «$$sc_SimpleAsset_12», «$$sc_SimpleAsset_4», create, ensure,
    «$censure», «$csignatory», «$cobserver»]
  vcgen [DA.Internal.Template.Functions.«$ctoParties», failWith]
  all_goals obtain ⟨rfl, rfl⟩ := ‹_ ∧ _›
  all_goals simp_all [subsetB, stored]

/-- `Archive` on `cid`: the asset at `cid` is archived; the issuer authorizes it. -/
theorem archive_eff (cid : ContractId) (arg : DA.Internal.Template.Archive)
    (A : List (ContractId × Contract)) (n : ContractId) :
    ⦃ fun _ s => s.active = A ∧ s.nextCid = n ⦄
    exercise SimpleAsset.template SimpleAsset.Choices.Archive cid arg
    ⦃ fun _ ctx s => ∃ c a, A.lookup cid = some c ∧ c.templateId = SimpleAsset.templateId ∧
        SimpleAsset.decode c.arg = some a ∧ a.issuer ∈ ctx.authorizers ∧
        s.active = A.filter (·.1 != cid) ∧ s.nextCid = n;
      (fun _ => True, fun _ => True) ⦄ := by
  simp only [exercise, SimpleAsset.Choices.Archive, SimpleAsset.template, «$$sc_SimpleAsset_13»,
    «$$sc_SimpleAsset_14», «$csignatory»]
  vcgen [DA.Internal.Template.Functions.«$ctoParties», failWith]
  all_goals obtain ⟨rfl, rfl⟩ := ‹_ ∧ _›
  all_goals simp_all [subsetB]

end DamlLean.Proofs.SimpleAsset
