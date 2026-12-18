import DamlLean.Target.SimpleAsset
import DamlLean.LF.Validity

/-!
# `SimpleAsset`'s ledgers are valid (plan step 1.6)

`SimpleAsset` is well-behaved, so every ledger on which only it is vetted is valid for the
contract model of its code (`DamlLean.LF.reachable_valid`).
-/

namespace DamlLean.Proofs.SimpleAsset

open LedgerModel DamlLean.LF _root_.SimpleAsset

theorem package_template :
    SimpleAsset.package SimpleAsset.template.id = some SimpleAsset.entry := by
  simp [SimpleAsset.package, SimpleAsset.template]

/-- `SimpleAsset`'s choice bodies keep the invariant. -/
theorem wellBehaved : WellBehaved SimpleAsset.package := by
  constructor
  · intro tid e he
    simp only [SimpleAsset.package] at he
    split at he <;> cases he
    rename_i h; exact h ▸ rfl
  · intro tid e he sc hsc cid t b
    simp only [SimpleAsset.package] at he
    split at he <;> cases he
    change sc ∈ [⟨SimpleAsset.Choices.Transfer⟩, ⟨SimpleAsset.Choices.Present⟩,
      ⟨SimpleAsset.Choices.Give⟩, ⟨SimpleAsset.Choices.Archive⟩] at hsc
    rcases List.mem_cons.mp hsc with rfl | hsc
    · -- Transfer: a create.
      exact create_preserves package_template _
    rcases List.mem_cons.mp hsc with rfl | hsc
    · -- Present: an assertion, then `pure`.
      show PreservesRunValid _ («$$sc_SimpleAsset_9» cid t b)
      unfold «$$sc_SimpleAsset_9» «$$sc_SimpleAsset_8» DA.Internal.Assert.assert_Update
      refine bind_preserves ?_ (fun _ => pure_preserves _)
      split
      · exact pure_preserves _
      · exact throw_preserves _
    rcases List.mem_cons.mp hsc with rfl | hsc
    · -- Give: a create.
      exact create_preserves package_template _
    rcases List.mem_cons.mp hsc with rfl | hsc
    · -- Archive: `pure ()`.
      exact pure_preserves _
    simp at hsc

/-- **Step 1.6 for `SimpleAsset`.** Every ledger on which only `SimpleAsset` is vetted is valid
for the contract model of its code, with the binding of its Creates. -/
theorem reachable_valid {s : LedgerState} (h : Reachable SimpleAsset.package s) :
    s.ledger.Valid s.ledger.createBinding (codeModel SimpleAsset.package) :=
  DamlLean.LF.reachable_valid wellBehaved h

end DamlLean.Proofs.SimpleAsset
