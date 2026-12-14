import DamlLean.Target.SimpleAsset
import DamlLean.Proofs.Stdlib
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
(`DamlLean.LF.Tactics`), through the `exercise` and `create` primitives. `ps`, `A` and `n` are
the authority, the active contracts and the counter before (`At`). Each summary is a `vcgen`
spec, so that code that exercises the choice is proved from it (`Proofs/SimpleDvP`).
-/

namespace DamlLean.Proofs.SimpleAsset

open Std.WP LedgerModel DamlLean.LF _root_.SimpleAsset
set_option experimental.vcgen true

/-- The derived `==` of `SimpleAsset` (damlc's `$c==`, field by field) is equality. A spec of a
function (design decision 5): code that compares assets, such as `SimpleDvP`'s `Accept`, is
proved with it instead of with the field-by-field `match`. In `daml_gen` as a pre-rewrite (`↓`),
so that `simp only [daml_gen]` uses it before it would unfold `$c==`.
TODO(function-specs): generate it with the derived instance. -/
@[daml_gen ↓] theorem eq_spec (a b : SimpleAsset) : «$c==» a b = pure (decide (a = b)) := by
  obtain ⟨i, o, x⟩ := a; obtain ⟨i', o', x'⟩ := b
  simp only [«$c==», EQUAL_Party, EQUAL_Text, SimpleAsset.mk.injEq]
  congr 1
  grind

/-- `create @SimpleAsset a`: adds the asset under a fresh id; the issuer authorizes it. -/
@[spec] theorem create_eff (a : SimpleAsset) (ps : List Party) (A : Active) (n : ContractId) :
    ⦃ At ps A n ⦄
    create SimpleAsset.template a
    ⦃ fun r ctx s => a.issuer ∈ ps ∧ r = n ∧
        At ps (A ⊎ (n, a)) (n + 1) ctx s;
      (fun _ => True, fun _ => True) ⦄ := by
  daml_eff

/-- `Transfer` on `cid`: the asset at `cid` is archived and recreated with the new owner,
under a fresh id; the owner authorizes it. -/
@[spec] theorem transfer_eff (cid : ContractId) (arg : Transfer) (ps : List Party) (A : Active)
    (n : ContractId) :
    ⦃ At ps A n ⦄
    exercise SimpleAsset.template SimpleAsset.Choices.Transfer cid arg
    ⦃ fun r ctx s => ∃ a : SimpleAsset, A ? cid = some a ∧ a.owner ∈ ps ∧ r = n ∧
        At ps (A - cid ⊎ (n, { a with owner := arg.newOwner })) (n + 1) ctx s;
      (fun _ => True, fun _ => True) ⦄ := by
  daml_eff

/-- `Present` on `cid`: changes no contract; the actor authorizes it and is the issuer or the
owner (the `assert`). -/
@[spec] theorem present_eff (cid : ContractId) (arg : Present) (ps : List Party) (A : Active)
    (n : ContractId) :
    ⦃ At ps A n ⦄
    exercise SimpleAsset.template SimpleAsset.Choices.Present cid arg
    ⦃ fun r ctx s => ∃ a : SimpleAsset, A ? cid = some a ∧ arg.actor ∈ ps ∧
        (arg.actor = a.issuer ∨ arg.actor = a.owner) ∧ r = a ∧
        At ps A n ctx s;
      (fun _ => True, fun _ => True) ⦄ := by
  daml_eff

/-- `Give` on `cid` (step 1.8): as `Transfer`, to the recipient. -/
@[spec] theorem give_eff (cid : ContractId) (arg : Give) (ps : List Party) (A : Active)
    (n : ContractId) :
    ⦃ At ps A n ⦄
    exercise SimpleAsset.template SimpleAsset.Choices.Give cid arg
    ⦃ fun r ctx s => ∃ a : SimpleAsset, A ? cid = some a ∧ a.owner ∈ ps ∧ r = n ∧
        At ps (A - cid ⊎ (n, { a with owner := arg.recipient })) (n + 1) ctx s;
      (fun _ => True, fun _ => True) ⦄ := by
  daml_eff

/-- `Archive` on `cid`: the asset at `cid` is archived; the issuer authorizes it. -/
@[spec] theorem archive_eff (cid : ContractId) (arg : DA.Internal.Template.Archive)
    (ps : List Party) (A : Active) (n : ContractId) :
    ⦃ At ps A n ⦄
    exercise SimpleAsset.template SimpleAsset.Choices.Archive cid arg
    ⦃ fun _ ctx s => ∃ a : SimpleAsset, A ? cid = some a ∧ a.issuer ∈ ps ∧
        At ps (A - cid) n ctx s;
      (fun _ => True, fun _ => True) ⦄ := by
  daml_eff

end DamlLean.Proofs.SimpleAsset
