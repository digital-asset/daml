import DamlLean.LF.Ledger
import DamlLean.Models.Refinement

/-!
# The ledger as a system (PROPOSAL, awaiting review: plan step 1.5)

The concrete side of `Refinement.Refines`: a ledger running the vetted code `pkg`. A step is a
successful commit, taken by its requesters (`Refinement.lean`, "Who takes a concrete step").
-/

namespace DamlLean.LF

open LedgerModel

/-- The ledger with vetted code `pkg`, as a system: from the empty ledger, a step by parties
`ps` is a successful commit with requesters `ps`. -/
def ledgerSystem (pkg : Package) : Refinement.System LedgerState where
  init := .empty
  step s ps s' := ∃ req cm, req.requesters = ps ∧ s.commit pkg req = .ok (s', cm)

/-- Reachability as a system is `Reachable`. -/
theorem ledgerSystem_reachable {pkg : Package} {s : LedgerState} :
    (ledgerSystem pkg).Reachable s ↔ Reachable pkg s := by
  constructor
  · intro h
    induction h with
    | init => exact .empty
    | step _ hstep ih => obtain ⟨_, _, _, hc⟩ := hstep; exact .commit ih hc
  · intro h
    induction h with
    | empty => exact .init
    | commit _ hc ih => exact .step ih ⟨_, _, rfl, hc⟩

end DamlLean.LF
