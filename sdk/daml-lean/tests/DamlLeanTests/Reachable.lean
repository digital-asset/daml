import DamlLean.Target.SimpleAsset
import DamlLean.LF.Validity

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

/-! The binding of `reachable_valid` is the data of the Creates: contract 1, created by the
transfer, is the Bank's asset with Bob as owner and observer. -/
example : (Ledger.createBinding afterTransfer.ledger 1).signatories = ["Bank"] := rfl
example : (Ledger.createBinding afterTransfer.ledger 1).observers = ["Bob"] := rfl

end DamlLeanTests.Reachable
