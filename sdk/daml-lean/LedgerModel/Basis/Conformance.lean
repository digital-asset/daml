/-
Conformance (LMD:603-621).
-/
import LedgerModel.Basis.Structure

namespace LedgerModel

/-- A contract model specifies the set of all possible actions (LMD:606).
Daml code is not modelled; a model is just a set of actions. Actions carry the
input contracts' arguments, so a model can compute signatories, observers and
controllers from them, as Daml does (LMD:609-612). -/
abbrev Model := Action → Prop

/-- An action conforms to a model if the model contains it (LMD:619). -/
def Action.Conforms (m : Model) (a : Action) : Prop := m a

/-- LMD:620: all the actions of the transaction, i.e., every subaction of every
root action (Q43). -/
def Transaction.Conforms (m : Model) (tx : Transaction) : Prop :=
  ∀ a ∈ tx, ∀ b ⊑ a, b.Conforms m

/-- LMD:621. -/
def Ledger.Conforms (m : Model) (l : Ledger) : Prop :=
  ∀ cm ∈ l, cm.tx.Conforms m

/-- The property that Daml models enjoy (LMD:635). Not assumed by the
definitions above; for such models, checking the root actions suffices. -/
def Model.SubactionClosed (m : Model) : Prop :=
  ∀ a, m a → ∀ b ⊑ a, m b

end LedgerModel
