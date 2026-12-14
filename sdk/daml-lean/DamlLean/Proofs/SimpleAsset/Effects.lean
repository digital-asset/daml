import DamlLean.Target.SimpleAsset
import DamlLean.LF.Run
-- Also `DamlLean.LF.Effects`: `vcgen` on `exercise` generates auxiliary declarations
-- (`exercise.match_1.congr_eq_1._sparseCasesOn_2`); two modules that generate them independently
-- cannot be imported together.
-- TODO(vcgen): report upstream; then import the modules independently.
import DamlLean.LF.Effects
import DamlLean.LF.Tactics

/-!
# Effect summaries of `SimpleAsset` (plan step 1.5)

What each command of the package does to the active contracts and the contract counter, and
which authority and checks it needs to succeed. Each summary is a Hoare triple about successful
runs (failure and divergence: postcondition `True`), proved by the standard tactic `daml_eff`
(`DamlLean.LF.Tactics`), through the `exercise` and `create` primitives. `A` and `n` are the active contracts and the counter before.

Each summary is followed by its form for runs (`…_run`), which proofs about commits use.
-/

namespace DamlLean.Proofs.SimpleAsset

open Std.WP LedgerModel DamlLean.LF _root_.SimpleAsset
set_option experimental.vcgen true

/-- The stored contract of an asset. -/
def stored (a : SimpleAsset) : Contract :=
  ⟨SimpleAsset.templateId, SimpleAsset.encode a, [a.issuer], [a.owner]⟩

/-- `create @SimpleAsset a`: adds the asset under a fresh id; the issuer authorizes it. -/
theorem create_eff (a : SimpleAsset) (A : Active) (n : ContractId) :
    ⦃ fun _ s => s.active = A ∧ s.nextCid = n ⦄
    create SimpleAsset.template a
    ⦃ fun r ctx s => a.issuer ∈ ctx.authorizers ∧ r = n ∧
        s.active = (n, stored a) :: A ∧ s.nextCid = n + 1;
      (fun _ => True, fun _ => True) ⦄ := by
  daml_eff [stored]

/-- `Transfer` on `cid`: the asset at `cid` is archived and recreated with the new owner,
under a fresh id; the owner authorizes it. -/
theorem transfer_eff (cid : ContractId) (arg : Transfer) (A : Active)
    (n : ContractId) :
    ⦃ fun _ s => s.active = A ∧ s.nextCid = n ⦄
    exercise SimpleAsset.template SimpleAsset.Choices.Transfer cid arg
    ⦃ fun r ctx s => ∃ c a, A.lookup cid = some c ∧ c.templateId = SimpleAsset.templateId ∧
        SimpleAsset.decode c.arg = some a ∧ a.owner ∈ ctx.authorizers ∧ r = n ∧
        s.active = (n, stored { a with owner := arg.newOwner }) :: A ⊖ cid ∧
        s.nextCid = n + 1;
      (fun _ => True, fun _ => True) ⦄ := by
  daml_eff [stored]

/-- `Present` on `cid`: changes no contract; the actor authorizes it and is the issuer or the
owner (the `assert`). -/
theorem present_eff (cid : ContractId) (arg : Present) (A : Active)
    (n : ContractId) :
    ⦃ fun _ s => s.active = A ∧ s.nextCid = n ⦄
    exercise SimpleAsset.template SimpleAsset.Choices.Present cid arg
    ⦃ fun r ctx s => ∃ c a, A.lookup cid = some c ∧ c.templateId = SimpleAsset.templateId ∧
        SimpleAsset.decode c.arg = some a ∧ arg.actor ∈ ctx.authorizers ∧
        (arg.actor = a.issuer ∨ arg.actor = a.owner) ∧ r = a ∧
        s.active = A ∧ s.nextCid = n;
      (fun _ => True, fun _ => True) ⦄ := by
  daml_eff [stored]

/-- `Give` on `cid` (step 1.8): as `Transfer`, to the recipient. -/
theorem give_eff (cid : ContractId) (arg : Give) (A : Active)
    (n : ContractId) :
    ⦃ fun _ s => s.active = A ∧ s.nextCid = n ⦄
    exercise SimpleAsset.template SimpleAsset.Choices.Give cid arg
    ⦃ fun r ctx s => ∃ c a, A.lookup cid = some c ∧ c.templateId = SimpleAsset.templateId ∧
        SimpleAsset.decode c.arg = some a ∧ a.owner ∈ ctx.authorizers ∧ r = n ∧
        s.active = (n, stored { a with owner := arg.recipient }) :: A ⊖ cid ∧
        s.nextCid = n + 1;
      (fun _ => True, fun _ => True) ⦄ := by
  daml_eff [stored]

/-- `Archive` on `cid`: the asset at `cid` is archived; the issuer authorizes it. -/
theorem archive_eff (cid : ContractId) (arg : DA.Internal.Template.Archive)
    (A : Active) (n : ContractId) :
    ⦃ fun _ s => s.active = A ∧ s.nextCid = n ⦄
    exercise SimpleAsset.template SimpleAsset.Choices.Archive cid arg
    ⦃ fun _ ctx s => ∃ c a, A.lookup cid = some c ∧ c.templateId = SimpleAsset.templateId ∧
        SimpleAsset.decode c.arg = some a ∧ a.issuer ∈ ctx.authorizers ∧
        s.active = A ⊖ cid ∧ s.nextCid = n;
      (fun _ => True, fun _ => True) ⦄ := by
  daml_eff [stored]

end DamlLean.Proofs.SimpleAsset
