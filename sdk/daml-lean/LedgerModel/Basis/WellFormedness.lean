/-
Well-formedness: nodes record the data bound to their contract ID.

Not in LMD. LMD assumes that it is always clear which template governs a
contract (LMD:614-615). In Canton, contract IDs are authenticated: the ID
binds the contract's data, like a collision-free hash. A `ContractBinding`
models this: every node must record the data its contract ID binds, which any
informee of the node can check from the node alone. Agreement between nodes on
a contract follows. It needs revisiting for upgrades: there, nodes on the
same contract may name different template versions.
-/
import LedgerModel.Basis.Privacy

namespace LedgerModel

/-- The template ID a node records. -/
def Node.templateId : Node → TemplateId
  | .create n => n.templateId
  | .exercise n => n.templateId
  | .fetch n => n.templateId

/-- The observers of the node's contract. -/
def Node.observers : Node → List Party
  | .create n => n.observers
  | .exercise n => n.observers
  | .fetch n => n.observers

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

theorem SameParties.trans {xs ys zs : List Party} (h₁ : xs =ₛ ys) (h₂ : ys =ₛ zs) :
    xs =ₛ zs :=
  ⟨fun _ h => h₂.1 (h₁.1 h), fun _ h => h₁.2 (h₂.2 h)⟩

theorem SameParties.ne_nil {xs ys : List Party} (h : xs =ₛ ys) (hxs : xs ≠ []) :
    ys ≠ [] := by
  intro hqs
  match xs, hxs with
  | p :: _, _ => have := h.1 (List.mem_cons_self ..); simp [hqs] at this

/-- The data of a contract, bound to its ID. -/
structure ContractData where
  templateId : TemplateId
  arg : Value
  signatories : List Party
  observers : List Party

instance : Inhabited ContractData := ⟨⟨⟨"", ""⟩, .unit, [], []⟩⟩

/-- Authenticated contract IDs: the contract ID determines the contract's data,
as by a collision-free hash. -/
abbrev ContractBinding := ContractId → ContractData

/-- The contract data a node records. -/
def Node.data (n : Node) : ContractData := ⟨n.templateId, n.arg, n.signatories, n.observers⟩

/-- A node records the data its contract ID binds. -/
def Node.Bound (bind : ContractBinding) (n : Node) : Prop :=
  n.templateId = (bind n.cid).templateId ∧ n.signatories =ₛ (bind n.cid).signatories ∧
    n.arg = (bind n.cid).arg ∧ n.observers =ₛ (bind n.cid).observers

/-- Nodes on the same contract agree on its data. -/
def NodesAgree (ns : List Node) : Prop :=
  ∀ n₁ ∈ ns, ∀ n₂ ∈ ns, n₁.cid = n₂.cid →
    n₁.templateId = n₂.templateId ∧ n₁.signatories =ₛ n₂.signatories ∧ n₁.arg = n₂.arg ∧
      n₁.observers =ₛ n₂.observers

/-- Well-formedness for parties `P`:
- every node names a signatory (LMD:65 requires this for Create nodes);
- every Create records the data its contract ID binds: the ID is computed from
  the Create's data, so this holds by construction. In particular, a
  contract's real signatories are informees of its Create, as LMD's argument
  for consistency assumes (LMD:600-601);
- every node with an informee in `P` records the data its contract ID binds,
  which those informees check from the node alone, like conformance. -/
def WellFormedFor (bind : ContractBinding) (P : Party → Prop) (ns : List Node) : Prop :=
  (∀ n ∈ ns, n.signatories ≠ []) ∧ (∀ n ∈ ns, n.IsCreate → n.Bound bind) ∧
    ∀ n ∈ ns, n.HasInformeeIn P → n.Bound bind

/-- Well-formedness for all parties. -/
def WellFormed (bind : ContractBinding) (ns : List Node) : Prop :=
  WellFormedFor bind (fun _ => True) ns

theorem Node.signatories_subset_informees (n : Node) : n.signatories ⊆ n.informees := by
  cases n with
  | create n => simp [Node.signatories, Node.informees]
  | fetch n => simp [Node.signatories, Node.informees]
  | exercise n => cases hk : n.kind <;> simp [Node.signatories, Node.informees, hk]

theorem Node.Bound.agree {bind : ContractBinding} {n₁ n₂ : Node} (h₁ : n₁.Bound bind)
    (h₂ : n₂.Bound bind) (hc : n₁.cid = n₂.cid) :
    n₁.templateId = n₂.templateId ∧ n₁.signatories =ₛ n₂.signatories ∧ n₁.arg = n₂.arg ∧
      n₁.observers =ₛ n₂.observers := by
  unfold Node.Bound at h₁ h₂
  rw [hc] at h₁
  exact ⟨h₁.1.trans h₂.1.symm, SameParties.trans h₁.2.1 (SameParties.symm h₂.2.1),
    h₁.2.2.1.trans h₂.2.2.1.symm, SameParties.trans h₁.2.2.2 (SameParties.symm h₂.2.2.2)⟩

/-- A node that names a signatory has an informee. -/
theorem WellFormed.bound {bind : ContractBinding} {ns : List Node} (h : WellFormed bind ns) :
    ∀ n ∈ ns, n.Bound bind := fun n hn => by
  obtain ⟨p, hp⟩ := List.exists_mem_of_ne_nil _ (h.1 n hn)
  exact h.2.2 n hn ⟨p, n.signatories_subset_informees hp, trivial⟩

theorem WellFormed.agree {bind : ContractBinding} {ns : List Node} (h : WellFormed bind ns) :
    NodesAgree ns := fun n₁ h₁ n₂ h₂ hc => (h.bound n₁ h₁).agree (h.bound n₂ h₂) hc

/-- Some binding makes the nodes well-formed iff every node names a signatory
and nodes agree on the data of their contracts. -/
theorem exists_wellFormed_iff (ns : List Node) :
    (∃ bind, WellFormed bind ns) ↔ (∀ n ∈ ns, n.signatories ≠ []) ∧ NodesAgree ns := by
  constructor
  · intro ⟨bind, h⟩
    exact ⟨h.1, h.agree⟩
  · intro ⟨hsig, hagree⟩
    -- Bind each contract ID to the data of the first node on it.
    let bind : ContractBinding := fun c =>
      match ns.find? (fun x => x.cid == c) with
      | some x => x.data
      | none => default
    have hb : ∀ n ∈ ns, n.Bound bind := fun n hn => by
      cases hf : ns.find? (fun x => x.cid == n.cid) with
      | none =>
        rw [List.find?_eq_none] at hf
        exact absurd (by simp) (hf n hn)
      | some x =>
        have hx := List.mem_of_find?_eq_some hf
        have hxc : x.cid = n.cid := by simpa using List.find?_some hf
        have hag := hagree n hn x hx hxc.symm
        simp only [Node.Bound, bind, hf, Node.data]
        exact ⟨hag.1, hag.2.1, hag.2.2.1, hag.2.2.2⟩
    exact ⟨bind, hsig, fun n hn _ => hb n hn, fun n hn _ => hb n hn⟩

end LedgerModel
