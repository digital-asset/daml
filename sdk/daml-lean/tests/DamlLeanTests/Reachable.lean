import DamlLean.Target.SimpleAsset
import DamlLean.LF.Validity
import LedgerModel.Basis.Privacy

/-!
`Reachable` is usable: the ledger after a create and a transfer is reachable, by evaluation.
-/

open LedgerModel DamlLean.LF

namespace DamlLeanTests.Reachable

def tid := SimpleAsset.SimpleAsset.templateId

def create : CommitReq :=
  ⟨["Bank"], [.create tid (.record [.party "Bank", .party "Alice", .text "Cash"])]⟩

def transfer : CommitReq := ⟨["Alice"], [.exercise tid 0 "Transfer" (.record [.party "Bob"])]⟩

/-- The ledger after the two commits. -/
def afterTransfer : LedgerState :=
  match LedgerState.empty.commit SimpleAsset.package create with
  | .error _ => .empty
  | .ok (s₁, _) =>
    match s₁.commit SimpleAsset.package transfer with
    | .error _ => .empty
    | .ok (s₂, _) => s₂

example : Reachable SimpleAsset.package afterTransfer :=
  .commit (req := transfer) (.commit (req := create) .empty rfl) rfl

example : afterTransfer.active.map (·.1) = [1] := rfl

/-! The projection lens (`DamlLean.LF.reachable_project_consistent`) is not vacuous: parties see
different parts of the ledger. Alice sees both commits; Bob, the new owner, sees only the
create of his asset, as a consequence of the transfer; Carol sees nothing. -/

def sizes (p : Party) : List Nat :=
  (Ledger.project (· = p) afterTransfer.ledger).map (·.tx.nodes.length)

example : sizes "Alice" = [1, 2] := rfl
example : sizes "Bob" = [1] := rfl
example : sizes "Carol" = [] := rfl

/-! The binding of `reachable_valid` is the data of the Creates: contract 1, created by the
transfer, is the Bank's asset with Bob as owner and observer. -/
example : (Ledger.createBinding afterTransfer.ledger 1).signatories = ["Bank"] := rfl
example : (Ledger.createBinding afterTransfer.ledger 1).observers = ["Bob"] := rfl

end DamlLeanTests.Reachable
