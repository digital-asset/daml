import DamlLean.LF.Actions
import DamlLean.Proofs.SimpleDvP.Lending

/-!
# The run of step 2.3, seen by the app's actions (phase F, step F.5)

In the commit of `Lending.lean`, Bob alone accepts Alice's proposal and settles; Alice's balance
of Bank1's EUR falls, in a commit whose only requester is Bob, so the per-commit refinement with
the requesters as parties fails (step 2.3). Seen by the outermost actions of the app SimpleAsset (its one package) with their
authorizers (`appActions`), the same commit is: a fetch of Bob's USD, authorized by Alice and Bob
(inside `Accept`, run by the proposal's signatory Alice and its actor Bob); the `Transfer` of
Alice's EUR and the `Transfer` of Bob's USD, authorized by Alice and Bob (inside `Settle`, run by
the DvP's signatories and its actor). Every balance that falls, falls in an action that its
owner authorizes, as the ownership model's `debit` needs. Checked here by evaluation; the
general statement is `RefinesByActions` (proof to come, after review of the statement).
-/

namespace DamlLean.Proofs.SimpleDvP.Actions

open LedgerModel DamlLean.LF DamlLean.Proofs.SimpleAsset DamlLean.Proofs.SimpleDvP.Lending

/-- The app: SimpleAsset's package. SimpleDvP is other code, vetted beside it. -/
def assetApp : App := [_root_.SimpleAsset.SimpleAsset.templateId.packageId]

/-- The transaction of a commit, if it succeeds. -/
def txOf (s : LedgerState) (r : CommitReq) : Transaction :=
  match s.commit pkg r with | .ok (_, c) => c.tx | .error _ => []

abbrev bal (A : Active) (p : Party) : Rat := (ownershipOf "Bank1" "1 EUR" A).balance p

/-- Along app actions from `A`: every party of `qs` whose balance falls in an action is
among that action's authorizers. -/
def outflowsAuthorized (qs : List Party) : Active → List (List Party × Action) → Bool
  | _, [] => true
  | A, (ps, a) :: rest =>
    qs.all (fun q => decide (bal A q ≤ bal (a.applyTo A) q) || ps.contains q) &&
      outflowsAuthorized qs (a.applyTo A) rest

def parties : List Party := ["Alice", "Bob", "Bank1", "Bank2"]
def acts : List (List Party × Action) := appActions assetApp ["Bob"] (txOf s0 bobAcceptsAndSettles)

/-- **By the app's actions**, every falling balance is authorized by its owner; Alice's balance
does fall; and the commit's only requester is Bob. -/
example : outflowsAuthorized parties (s0.active.restrict assetApp) acts = true ∧
    acts.map (·.1) = [["Alice", "Bob"], ["Alice", "Bob", "Bob"], ["Alice", "Bob", "Bob"]] ∧
    bal (applyAll (acts.map (·.2)) (s0.active.restrict assetApp)) "Alice" = 0 ∧
    bal (s0.active.restrict assetApp) "Alice" = 1 ∧
    -- the effect of the app's actions on the app's contracts is the commit's
    (applyAll (acts.map (·.2)) (s0.active.restrict assetApp)).query _root_.SimpleAsset.SimpleAsset =
      (s1.active.restrict assetApp).query _root_.SimpleAsset.SimpleAsset := by
  refine ⟨?_, ?_, ?_, ?_, ?_⟩ <;> decide +kernel

/-! ## The statements for the app SimpleAsset, with SimpleDvP vetted beside it

REVIEW(maintainer): proposed; the targets of plan step 4.3 for this example. With SimpleDvP
vetted beside the app SimpleAsset, the parties of a supply or ownership step are those who
authorize the app's outermost actions, not the commit's requesters: in the Lending run
Bob requests, yet Alice's balance falls, and the run above shows Alice among the authorizers of
each of the app's actions. Not proved yet: the proof waits for agreement on the statements. -/

/-- The supply model of each instrument, by the app's actions, with SimpleDvP vetted beside it. -/
def SupplyByActions : Prop :=
  ∀ admin name, RefinesByActions pkg assetApp (Refinement.supply admin) (supplyOf admin name)

/-- The ownership model of each instrument, by the app's actions, with SimpleDvP vetted beside it. -/
def OwnershipByActions : Prop :=
  ∀ admin name, RefinesByActions pkg assetApp (Refinement.ownership admin) (ownershipOf admin name)

end DamlLean.Proofs.SimpleDvP.Actions
