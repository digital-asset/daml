/-
Ledger structure: nodes, actions, subactions, transactions, commits, ledgers.

Source: cf-docs `53f281d`, `docs-main/overview/reference/ledger-model-detailed.mdx`,
cited as `LMD:<line>`.
-/
import LedgerModel.Basis.Basic

namespace LedgerModel

/-! ## Nodes (LMD:59-92) -/

inductive ExerciseKind where
  | consuming
  | nonconsuming
  deriving DecidableEq, Repr

/-- LMD:61-65. -/
structure CreateNode where
  cid : ContractId
  templateId : TemplateId
  arg : Value
  signatories : List Party
  observers : List Party
  deriving Repr

/-- LMD:74-82.

Deviations: the node records the input contract's
- `signatories`: LMD does not list them on the node, but the authorization
  context of the consequences needs them (LMD:751), and LMD calls internal
  well-authorization a property of the action in isolation (LMD:833). Canton
  records them on the node (`Node.scala:230` at Canton `v3.7.3`).
- `observers`: LMD does not list them on the node, but the informees of a
  consuming Exercise include them (LMD:939), so projection needs them.
  Canton records the stakeholders on the node (`Node.scala:229`).
- `arg`: neither LMD nor Canton records it on the node. The Daml code computes
  the controllers (and the choice body) from it, so conformance of the action
  alone needs it (LMD:694-697). -/
structure ExerciseNode where
  kind : ExerciseKind
  cid : ContractId
  interfaceId : Option InterfaceId
  templateId : TemplateId
  choice : ChoiceId
  choiceArg : Value
  actors : List Party
  choiceObservers : List Party
  result : Value
  signatories : List Party
  observers : List Party
  arg : Value
  deriving Repr

/-- LMD:88. Same deviations as `ExerciseNode` (`Node.scala:155` at Canton
`v3.7.3` for `signatories`). -/
structure FetchNode where
  cid : ContractId
  interfaceId : Option InterfaceId
  templateId : TemplateId
  actors : List Party
  signatories : List Party
  observers : List Party
  arg : Value
  deriving Repr

inductive Node where
  | create (n : CreateNode)
  | exercise (n : ExerciseNode)
  | fetch (n : FetchNode)
  deriving Repr

namespace Node

/-- The contract the node creates or uses. -/
def cid : Node → ContractId
  | create n => n.cid
  | exercise n => n.cid
  | fetch n => n.cid

def IsCreate : Node → Prop
  | create _ => True
  | _ => False

/-- Exercise and Fetch nodes use their contract (LMD:102). -/
def Uses : Node → Prop
  | create _ => False
  | _ => True

/-- A consuming Exercise consumes its contract (LMD:102). -/
def Consumes : Node → Prop
  | exercise n => n.kind = .consuming
  | _ => False

instance : DecidablePred IsCreate := fun n => by cases n <;> unfold IsCreate <;> infer_instance
instance : DecidablePred Uses := fun n => by cases n <;> unfold Uses <;> infer_instance
instance : DecidablePred Consumes := fun n => by cases n <;> unfold Consumes <;> infer_instance

/-- The signatories of the node's contract. -/
def signatories : Node → List Party
  | create n => n.signatories
  | exercise n => n.signatories
  | fetch n => n.signatories

/-- Required authorizers (LMD:723-726): signatories for Create,
actors for Exercise and Fetch. -/
def requiredAuthorizers : Node → List Party
  | create n => n.signatories
  | exercise n => n.actors
  | fetch n => n.actors

end Node

/-! ## Actions (LMD:94-102) -/

/-- An action is a root node and a list of consequences, which are actions.
Only Exercise actions have consequences. -/
inductive Action where
  | create (n : CreateNode)
  | exercise (n : ExerciseNode) (consequences : List Action)
  | fetch (n : FetchNode)
  deriving Repr

namespace Action

def root : Action → Node
  | create n => .create n
  | exercise n _ => .exercise n
  | fetch n => .fetch n

/-- Terminology on nodes extends to actions via the root node (LMD:102). -/
def requiredAuthorizers (a : Action) : List Party := a.root.requiredAuthorizers

/-! ### Subactions (LMD:118) -/

section
-- Forward references, so that the definitions can use the notation.
set_option hygiene false
local infix:50 " ⊑ " => Sub
local infix:50 " ⊏ " => ProperSub

/-- `b ⊑ a`: `b` is a subaction of `a`. Every action is a subaction of itself. -/
inductive Sub : Action → Action → Prop
  | refl (a : Action) : a ⊑ a
  | consequence {b c : Action} {n : ExerciseNode} {cs : List Action} :
      c ∈ cs → b ⊑ c → b ⊑ exercise n cs

/-- `b ⊏ a`: `b` is a subaction of a consequence of `a`. -/
inductive ProperSub : Action → Action → Prop
  | intro {b c : Action} {n : ExerciseNode} {cs : List Action} :
      c ∈ cs → b ⊑ c → b ⊏ exercise n cs
end

@[inherit_doc] infix:50 " ⊑ " => Action.Sub
@[inherit_doc] infix:50 " ⊏ " => Action.ProperSub

/-- `∀ b ⊑ a, P b` and `∃ b ⊑ a, P b`. -/
binder_predicate x " ⊑ " y:term => `($x ⊑ $y)

theorem ProperSub.sub {a b : Action} : b ⊏ a → b ⊑ a
  | .intro hc hb => .consequence hc hb

theorem Sub.trans {a b c : Action} (hab : a ⊑ b) (hbc : b ⊑ c) : a ⊑ c := by
  induction hbc with
  | refl => exact hab
  | consequence hc _ ih => exact .consequence hc ih

/-! ### Nodes in execution order (LMD:417-419)

The preorder traversal of an action, or of a transaction as an ordered forest. -/

mutual
def nodes : Action → List Node
  | create n => [.create n]
  | exercise n cs => .exercise n :: nodesList cs
  | fetch n => [.fetch n]

def nodesList : List Action → List Node
  | [] => []
  | a :: as => nodes a ++ nodesList as
end

end Action

/-! ## Transactions, commits, ledgers (LMD:124-206) -/

/-- A list of root actions, executed atomically (LMD:126). -/
abbrev Transaction := List Action

/-- An update with its requesters (LMD:162). The update is inlined. -/
structure Commit where
  updateId : String
  tx : Transaction
  requesters : List Party
  deriving Repr

/-- Simplification: the ledger is a list of commits, i.e., already linearized.
LMD:205 allows this for all sections before causality. -/
abbrev Ledger := List (Commit)

def Transaction.nodes (tx : Transaction) : List Node := Action.nodesList tx

/-- All nodes of the ledger in execution order (LMD:419). -/
def Ledger.nodes (l : Ledger) : List Node := l.flatMap (·.tx.nodes)

/-- The top-level actions of the ledger (LMD:174-176). -/
def Ledger.TopLevel (l : Ledger) (a : Action) : Prop := ∃ cm ∈ l, a ∈ cm.tx

end LedgerModel
