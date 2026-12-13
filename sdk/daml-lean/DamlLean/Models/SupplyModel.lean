import DamlLean.Prelude

/-!
# Sidequest: an abstract model of supply (PROPOSAL, awaiting review)

The model that token registries should refine for the **total-supply lens**
(the JOURNAL.md of `daml-lean-verification-experiment`, sidequest
entries from 2026-11-10). What it is meant to make
obvious: **the admin is in full control of the supply.** One model per
instrument; its admin is a parameter.

**State.**
* `supply`: the total amount minted and not burned;
* `mintable p`: what the admin approved for `p` to mint, not yet minted or
  declined.

**Steps**, each taken by one party (the actor):
* `mint`: the admin mints directly;
* `approve`: the admin approves mints, any number, for any parties, in one
  step (Amulet: an `IssuingMiningRound`, or a batch of `RewardCouponV2`s);
* `claim`: a party mints part of its mintable amount;
* `burn`: anybody burns part of the supply;
* `withdraw`: the admin withdraws part of any party's approved mint (Amulet:
  expiring a coupon);
* `decline`: a party declines part of its own approved mint;
* `assign`: a party passes part of its own approved mint to another party
  (Amulet: `RewardCoupon_AssignBeneficiaries`).

Amounts are non-negative, and no step takes more than there is, so `supply`
and `mintable` stay non-negative. Only `mint` and `claim` raise `supply`:
`mint` is the admin's, and `claim` never exceeds what the admin approved,
possibly for another party that assigned it on. Only `approve` raises the
total of `mintable`.
-/

namespace Supply

open Daml

/-- The abstract state: the total supply, and approved mints per party.
Model: the supply model of the sidequest (the experiment's JOURNAL.md, 2026-11-10) -/
structure State where
  /-- The total amount minted and not burned. -/
  supply : Decimal
  /-- What the admin approved for each party to mint, not yet minted,
  withdrawn or declined. -/
  mintable : Party → Decimal

/-- The initial state: nothing minted, nothing approved.
Model: the supply model of the sidequest -/
def State.init : State := ⟨0, fun _ => 0⟩

/-- Add `a` to `p`'s entry.
Model: the supply model of the sidequest -/
def credit (f : Party → Decimal) (p : Party) (a : Decimal) : Party → Decimal :=
  fun q => if q = p then f q + a else f q

/-- Add each approval `(p, a)` to `p`'s entry.
Model: the supply model of the sidequest -/
def creditAll (f : Party → Decimal) : List (Party × Decimal) → Party → Decimal
  | [] => f
  | (p, a) :: gs => creditAll (credit f p a) gs

/-- One step of the model for the instrument administered by `admin`: from
the first state to the last, taken by the party in the middle.
Model: the supply model of the sidequest -/
inductive Step (admin : Party) : State → Party → State → Prop
  /-- The admin mints `a`. -/
  | mint (s : State) (a : Decimal) (ha : 0 ≤ a) :
      Step admin s admin { s with supply := s.supply + a }
  /-- The admin approves the mints `gs`: amount `a` for party `p`, for each
  `(p, a)`. -/
  | approve (s : State) (gs : List (Party × Decimal)) (ha : ∀ g ∈ gs, 0 ≤ g.2) :
      Step admin s admin { s with mintable := creditAll s.mintable gs }
  /-- Party `p` mints `a` of its mintable amount. -/
  | claim (s : State) (p : Party) (a : Decimal) (ha : 0 ≤ a) (hle : a ≤ s.mintable p) :
      Step admin s p { supply := s.supply + a, mintable := credit s.mintable p (-a) }
  /-- Anybody burns `a` of the supply. -/
  | burn (s : State) (q : Party) (a : Decimal) (ha : 0 ≤ a) (hle : a ≤ s.supply) :
      Step admin s q { s with supply := s.supply - a }
  /-- The admin withdraws `a` of what `p` may mint. -/
  | withdraw (s : State) (p : Party) (a : Decimal) (ha : 0 ≤ a) (hle : a ≤ s.mintable p) :
      Step admin s admin { s with mintable := credit s.mintable p (-a) }
  /-- Party `p` declines `a` of what it may mint. -/
  | decline (s : State) (p : Party) (a : Decimal) (ha : 0 ≤ a) (hle : a ≤ s.mintable p) :
      Step admin s p { s with mintable := credit s.mintable p (-a) }
  /-- Party `p` assigns `a` of what it may mint to party `q`. -/
  | assign (s : State) (p q : Party) (a : Decimal) (ha : 0 ≤ a) (hle : a ≤ s.mintable p) :
      Step admin s p { s with mintable := credit (credit s.mintable p (-a)) q a }

/-- The states reachable from `State.init` by steps of any parties.
Model: the supply model of the sidequest -/
inductive Reachable (admin : Party) : State → Prop
  | init : Reachable admin State.init
  | step {s s' : State} {p : Party} : Reachable admin s → Step admin s p s' → Reachable admin s'

/-- Not vacuous: the admin approves 5 for alice, who mints 3 of it. -/
example : ∃ s, Reachable "dso" s ∧ s.supply = 3 ∧ s.mintable "alice" = 2 := by
  have h1 := Reachable.step Reachable.init
    (Step.approve (admin := "dso") State.init [("alice", 5)] (by simp; grind))
  have h2 := Reachable.step h1 (Step.claim _ "alice" 3 (by grind)
    (by simp [creditAll, credit, State.init]; grind))
  refine ⟨_, h2, ?_, ?_⟩ <;> simp [credit, creditAll, State.init] <;> grind

end Supply
