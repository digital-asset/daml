/-
Inductive validity.

A second reading of LMD's validity: walk the ledger in execution order with a
state of created and active contracts, and check consistency, well-formedness,
conformance and authorization action by action. `InductiveSound.lean` proves
it equivalent to the propositional definitions.
-/
import LedgerModel.Basis.Conformance
import LedgerModel.Basis.WellFormedness

namespace LedgerModel

/-- The contract data that nodes must agree on (`WellFormed`). -/
structure ContractInfo where
  templateId : TemplateId
  signatories : List Party
  arg : Value
  observers : List Party

/-- A node agrees with the contract data recorded at creation. -/
def ContractInfo.Matches (info : ContractInfo) (n : Node) : Prop :=
  info.templateId = n.templateId ∧ info.signatories =ₛ n.signatories ∧ info.arg = n.arg ∧
    info.observers =ₛ n.observers

/-- The contracts created so far, and the data of the active ones. -/
structure State where
  created : ContractId → Bool
  active : ContractId → Option ContractInfo

namespace State

def empty : State := ⟨fun _ => false, fun _ => none⟩

instance : EmptyCollection State := ⟨empty⟩

@[simp] theorem empty_created (c : ContractId) : (∅ : State).created c = false := rfl
@[simp] theorem empty_active (c : ContractId) : (∅ : State).active c = none := rfl

def create (s : State) (n : CreateNode) : State where
  created c := c == n.cid || s.created c
  active c := if c = n.cid then some ⟨n.templateId, n.signatories, n.arg, n.observers⟩ else s.active c

def archive (s : State) (cid : ContractId) : State where
  created := s.created
  active c := if c = cid then none else s.active c

/-- The state after the root node of an Exercise: consuming archives. -/
def exercise (s : State) (n : ExerciseNode) : State :=
  match n.kind with
  | .consuming => s.archive n.cid
  | .nonconsuming => s

end State

section
-- Forward references, so that the rules can use the notation.
set_option hygiene false
local notation:50 ctx:51 " ⊢[" m "] " s:51 " ⟶[" a "] " t:51 => ActionOk m ctx s a t
local notation:50 ctx:51 " ⊢[" m "] " s:51 " ⟶*[" tx "] " t:51 => TxOk m ctx s tx t

mutual
/-- `ctx ⊢[m] s ⟶[a] s'`: action `a` is valid in authorization context `ctx`
and takes state `s` to `s'`. Each rule checks, for the root node:
- consistency: a Create's contract ID is fresh; a used contract is active;
- well-formedness: a Create names a signatory; a used contract's data matches;
- authorization: the required authorizers are in `ctx` (LMD:787-789);
- conformance: the model contains the action (LMD:619). -/
inductive ActionOk (m : Model) : List Party → State → Action → State → Prop
  | create {ctx : List Party} {s : State} {n : CreateNode} :
      s.created n.cid = false →
      n.signatories ≠ [] →
      n.signatories ⊆ ctx →
      m (.create n) →
      (ctx ⊢[m] s ⟶[.create n] s.create n)
  | fetch {ctx : List Party} {s : State} {info : ContractInfo} {n : FetchNode} :
      s.active n.cid = some info →
      info.Matches (.fetch n) →
      n.actors ⊆ ctx →
      m (.fetch n) →
      (ctx ⊢[m] s ⟶[.fetch n] s)
  /-- The consequences run after the root node, in the context of the input
  contract's signatories and the actors (LMD:751). -/
  | exercise {ctx : List Party} {s s' : State} {info : ContractInfo} {n : ExerciseNode}
      {cs : List Action} :
      s.active n.cid = some info →
      info.Matches (.exercise n) →
      n.actors ⊆ ctx →
      m (.exercise n cs) →
      ((n.signatories ++ n.actors) ⊢[m] s.exercise n ⟶*[cs] s') →
      (ctx ⊢[m] s ⟶[.exercise n cs] s')

/-- `ctx ⊢[m] s ⟶*[tx] s'`: the root actions in sequence, all in the same
authorization context. -/
inductive TxOk (m : Model) : List Party → State → Transaction → State → Prop
  | nil {ctx : List Party} {s : State} : (ctx ⊢[m] s ⟶*[[]] s)
  | cons {ctx : List Party} {s s₁ s₂ : State} {a : Action} {as : List Action} :
      (ctx ⊢[m] s ⟶[a] s₁) → (ctx ⊢[m] s₁ ⟶*[as] s₂) → (ctx ⊢[m] s ⟶*[a :: as] s₂)
end
end

@[inherit_doc] notation:50 ctx:51 " ⊢[" m "] " s:51 " ⟶[" a "] " t:51 => ActionOk m ctx s a t
@[inherit_doc] notation:50 ctx:51 " ⊢[" m "] " s:51 " ⟶*[" tx "] " t:51 => TxOk m ctx s tx t

section
set_option hygiene false
local notation:50 "⊢[" m "] " s:51 " ⟹[" l "] " t:51 => LedgerOk m s l t

/-- `⊢[m] s ⟹[l] s'`: the commits in sequence; the requesters authorize the
root actions (LMD:749). -/
inductive LedgerOk (m : Model) : State → Ledger → State → Prop
  | nil {s : State} : (⊢[m] s ⟹[[]] s)
  | cons {s s₁ s₂ : State} {cm : Commit} {l : Ledger} :
      (cm.requesters ⊢[m] s ⟶*[cm.tx] s₁) → (⊢[m] s₁ ⟹[l] s₂) → (⊢[m] s ⟹[cm :: l] s₂)

end

@[inherit_doc] notation:50 "⊢[" m "] " s:51 " ⟹[" l "] " t:51 => LedgerOk m s l t

/-- A ledger is inductively valid if the walk from the empty state succeeds. -/
def Ledger.ValidInd (m : Model) (l : Ledger) : Prop := ∃ s, (⊢[m] ∅ ⟹[l] s)

end LedgerModel
