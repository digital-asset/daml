import DamlLean.Prelude

/-!
# Sidequest: an abstract model of ownership

The model that token registries should refine for the **ownership lens**
(the JOURNAL.md of `daml-lean-verification-experiment`, sidequest entry
from 2026-11-10: "owner controls outflows").
What it is meant to make obvious: **a party's balance falls only by its own
steps, by the executors it delegated to, within what it delegated, or by
the admin.** It is the supply model's sibling (`SupplyModel.lean`): one
model per instrument, and the admin is a parameter. Each step is taken by
the parties acting together in it, because a settlement's executors act
jointly. A draft of the level below, which spells out the token standard's
mechanisms, is in `SpliceLean/Sidequest/DetailedOwnershipModel.lean` of the experiment; it
is a starting point,
not yet agreed.

**State.**
* `balance p`: the total amount of `p`'s holdings, locked or not;
* `delegated (i, o)`: what owner `o` put under the control of the executors
  of settlement `i`, not yet spent or returned.

**Steps:**
* `credit`: anybody credits any party. Inflows are not this lens's concern:
  the supply lens says who may create value;
* `debit`: a party debits its own balance (with `credit`, a transfer);
* `delegate`: an owner delegates control over an amount to the executors of
  a settlement (an allocation; a transfer offer is a delegation to its
  receiver);
* `spend`: the executors debit an owner's balance, within what the owner
  delegated to the settlement (settling, accepting an offer);
* `undelegate`: the admin, the owner or the executors return part of a
  delegation (withdraw, cancel, reject);
* `seize`: the admin debits any balance (Amulet: expiring dust; the DA
  registry: `Holding_ForceTransfer`).
-/

namespace Ownership

open Daml

/-- A settlement: its executors and its id. An owner delegates to the
executors of a settlement, in the context of that settlement.
Daml: splice/token-standard/splice-api-token-allocation-v2/daml/Splice/Api/Token/AllocationV2.daml:L38-L51 -/
structure Settlement where
  /-- The parties who settle it, jointly. -/
  executors : List Party
  /-- Its identifier. -/
  id : String
  deriving DecidableEq

/-- The parties `ps` include all executors of settlement `i`, of which there
is at least one.
Daml: splice/token-standard/splice-token-standard-utils/daml/Splice/TokenStandard/Utils/Internal/Allocations.daml:L210-L212 -/
def Executes (ps : List Party) (i : Settlement) : Prop :=
  i.executors ≠ [] ∧ ∀ e ∈ i.executors, e ∈ ps

/-- The abstract state: balances, and delegations.
Model: the ownership model of the sidequest (the experiment's JOURNAL.md, 2026-11-10) -/
structure State where
  /-- The total amount of each party's holdings, locked or not. -/
  balance : Party → Decimal
  /-- What each owner delegated to the executors of each settlement, not yet
  spent or returned. -/
  delegated : Settlement × Party → Decimal

/-- The initial state: no holdings, no delegations.
Model: the ownership model of the sidequest -/
def State.init : State := ⟨fun _ => 0, fun _ => 0⟩

/-- Add `a` to the entry for `k`.
Model: the ownership model of the sidequest -/
def credit {α : Type} [DecidableEq α] (f : α → Decimal) (k : α) (a : Decimal) : α → Decimal :=
  fun k' => if k' = k then f k' + a else f k'

/-- One step of the model for the instrument administered by `admin`: from
the first state to the last, taken by the parties in the middle, acting
together.
Model: the ownership model of the sidequest -/
inductive Step (admin : Party) : State → List Party → State → Prop
  /-- Anybody credits `a` to party `q`; e.g., receiving a transfer, claiming
  rewards, a mint. -/
  | credit (s : State) (ps : List Party) (q : Party) (a : Decimal) (ha : 0 ≤ a) :
      Step admin s ps { s with balance := credit s.balance q a }
  /-- Party `p` debits `a` from its own balance; e.g., a burn, or with
  `credit`s a transfer. -/
  | debit (s : State) (ps : List Party) (p : Party) (hp : p ∈ ps)
      (a : Decimal) (ha : 0 ≤ a) (hle : a ≤ s.balance p) :
      Step admin s ps { s with balance := credit s.balance p (-a) }
  /-- Owner `o` delegates control over `a` to the executors of settlement
  `i`; e.g., an allocation, or a transfer offer (its receiver as the only
  executor). -/
  | delegate (s : State) (ps : List Party) (o : Party) (ho : o ∈ ps)
      (i : Settlement) (a : Decimal) (ha : 0 ≤ a) :
      Step admin s ps { s with delegated := credit s.delegated (i, o) a }
  /-- The executors of `i` debit `a` from owner `o`, within what `o`
  delegated to `i`; e.g., settling a batch, accepting an offer. -/
  | spend (s : State) (ps : List Party) (o : Party) (i : Settlement) (hp : Executes ps i)
      (a : Decimal) (ha : 0 ≤ a) (hle : a ≤ s.delegated (i, o)) (hbal : a ≤ s.balance o) :
      Step admin s ps { balance := credit s.balance o (-a),
                        delegated := credit s.delegated (i, o) (-a) }
  /-- The admin, the owner or the executors return `a` of what `o` delegated
  to `i`; e.g., withdrawing, cancelling, rejecting, expiring. -/
  | undelegate (s : State) (ps : List Party) (o : Party) (i : Settlement)
      (hp : admin ∈ ps ∨ o ∈ ps ∨ Executes ps i)
      (a : Decimal) (ha : 0 ≤ a) (hle : a ≤ s.delegated (i, o)) :
      Step admin s ps { s with delegated := credit s.delegated (i, o) (-a) }
  /-- The admin debits `a` from party `q`'s balance; e.g., Amulet expiring
  dust, the DA registry's `Holding_ForceTransfer`. -/
  | seize (s : State) (ps : List Party) (hp : admin ∈ ps) (q : Party)
      (a : Decimal) (ha : 0 ≤ a) (hle : a ≤ s.balance q) :
      Step admin s ps { s with balance := credit s.balance q (-a) }

/-- The states reachable from `State.init` by steps of any parties.
Model: the ownership model of the sidequest -/
inductive Reachable (admin : Party) : State → Prop
  | init : Reachable admin State.init
  | step {s s' : State} {ps : List Party} :
      Reachable admin s → Step admin s ps s' → Reachable admin s'

/-- Not vacuous: alice holds 5 and delegates 3 to the settlement of carol
and dave, who jointly spend them and credit bob. -/
example : ∃ s, Reachable "reg" s ∧
    s.balance "alice" = 2 ∧ s.balance "bob" = 3 ∧
    s.delegated (⟨["carol", "dave"], "trade"⟩, "alice") = 0 := by
  have h1 := Reachable.step Reachable.init
    (Step.credit (admin := "reg") State.init ["reg"] "alice" 5 (by grind))
  have h2 := Reachable.step h1
    (Step.delegate _ ["alice"] "alice" (by simp) ⟨["carol", "dave"], "trade"⟩ 3 (by grind))
  have h3 := Reachable.step h2
    (Step.spend _ ["carol", "dave"] "alice" ⟨["carol", "dave"], "trade"⟩
      (by simp [Executes]) 3 (by grind)
      (by simp [credit, State.init]; grind) (by simp [credit, State.init]; grind))
  have h4 := Reachable.step h3 (Step.credit _ ["carol", "dave"] "bob" 3 (by grind))
  refine ⟨_, h4, ?_, ?_, ?_⟩ <;> simp [credit, State.init] <;> grind

end Ownership
