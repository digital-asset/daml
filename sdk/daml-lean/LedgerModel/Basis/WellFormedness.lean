/-
Well-formedness: nodes agree on the data of their contract (Q44).

Not in LMD. LMD assumes that it is always clear which template governs a
contract (LMD:614-615); this makes that assumption explicit for the data
that nodes record. The increments revisit it: with upgrades, nodes on the same
contract may name different template versions.
-/
import LedgerModel.Basis.Structure

namespace LedgerModel

/-- The template ID a node records. -/
def Node.templateId : Node → TemplateId
  | .create n => n.templateId
  | .exercise n => n.templateId
  | .fetch n => n.templateId

/-- The argument of the node's contract. -/
def Node.arg : Node → Value
  | .create n => n.arg
  | .exercise n => n.arg
  | .fetch n => n.arg

/-- Two lists of parties denote the same set. -/
def SameParties (xs ys : List Party) : Prop := xs ⊆ ys ∧ ys ⊆ xs

/-- As in the Daml-LF spec (`daml-lf-2.rst:2558` at Canton `v3.7.3`). -/
infix:50 " =ₛ " => SameParties

instance (xs ys : List Party) : Decidable (xs =ₛ ys) :=
  inferInstanceAs (Decidable (_ ∧ _))

theorem SameParties.refl (xs : List Party) : xs =ₛ xs :=
  ⟨List.Subset.refl _, List.Subset.refl _⟩

theorem SameParties.symm {xs ys : List Party} (h : xs =ₛ ys) : ys =ₛ xs :=
  ⟨h.2, h.1⟩

theorem SameParties.ne_nil {xs ys : List Party} (h : xs =ₛ ys) (hxs : xs ≠ []) :
    ys ≠ [] := by
  intro hqs
  match xs, hxs with
  | p :: _, _ => have := h.1 (List.mem_cons_self ..); simp [hqs] at this

/-- A list of nodes (of an action, transaction or ledger) is well-formed if
- every node names a signatory (LMD:65 requires this for Create nodes), and
- nodes on the same contract agree on its template, signatories and argument. -/
def WellFormed (ns : List Node) : Prop :=
  (∀ n ∈ ns, n.signatories ≠ []) ∧
  ∀ n₁ ∈ ns, ∀ n₂ ∈ ns, n₁.cid = n₂.cid →
    n₁.templateId = n₂.templateId ∧ n₁.signatories =ₛ n₂.signatories ∧ n₁.arg = n₂.arg

/-- Well-formedness for the contracts `cids`, as validity for parties uses it:
- every node names a signatory: a property of the node alone, which every
  informee can check, like conformance;
- nodes on a contract in `cids` agree on its template, signatories and argument:
  for `cids` the contracts signed by parties in `P`, those parties see all nodes
  on them and can check it (LMD:600-601), as for consistency. -/
def WellFormedFor (ns : List Node) (cids : ContractId → Prop) : Prop :=
  (∀ n ∈ ns, n.signatories ≠ []) ∧
  ∀ n₁ ∈ ns, ∀ n₂ ∈ ns, n₁.cid = n₂.cid → cids n₁.cid →
    n₁.templateId = n₂.templateId ∧ n₁.signatories =ₛ n₂.signatories ∧ n₁.arg = n₂.arg

theorem WellFormed.wellFormedFor {ns : List Node} (h : WellFormed ns) (cids : ContractId → Prop) :
    WellFormedFor ns cids :=
  ⟨h.1, fun n₁ h₁ n₂ h₂ hc _ => h.2 n₁ h₁ n₂ h₂ hc⟩

end LedgerModel
