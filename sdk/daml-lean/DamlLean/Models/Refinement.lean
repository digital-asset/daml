import DamlLean.Models.SupplyModel
import DamlLean.Models.OwnershipModel

/-!
# What it means to refine a model

REVIEW(maintainer): a proposal; the whole file awaits review (plan step 1.5).

The supply and ownership models say which steps are allowed. This file
proposes what "a registry refines a model" means, so that the statement to
prove is the same for every registry and every model.

**Systems.** A system has an initial state and steps. Each step is taken by
a list of parties acting together. Both models are systems; so is a ledger
running a registry's code, with a commit as a step and the commit's
requesters as the parties.

**Refinement.** `Refines C A abs`: the abstraction `abs` maps the concrete
initial state to the abstract one, and every concrete step from a reachable
state to zero or more abstract steps by the same parties. Zero, because
most commits do not touch the instrument; several, because one commit can,
for example, debit one party and credit another.

**Consequence.** Every reachable concrete state maps to a reachable
abstract state (`Refines.reachable`), so whatever holds of all reachable
states of the model holds of the registry, through `abs`.

**Who takes a concrete step (reviewed 2026-12-13).** The refinement of a
registry is proved for a ledger on which only the registry's own packages
are vetted. There, the parties of a step are the commit's requesters, and
nothing else: no signatory is added for a choice that somebody else
exercises on a contract it signed. Every way in which the registry's code
lets one party act for another must therefore show up as a delegation that
the model tracks (`Ownership.Step.delegate`), and the refinement is a
statement about all the delegations the registry allows.

**More parties than needed.** Both models allow a step to any larger group
of parties (`supply_monotone`, `ownership_monotone`): a commit may have
requesters whose authority the step does not need.

Open:
* TODO: other Daml code vetted next to the registry. Agreed idea
  (2026-12-13): prove against the registry alone, as above, and accept that
  parties can delegate their own authority through contracts of other code.
  With such code vetted, the parties of a step are those who authorize the
  registry's outermost actions in the commit; by monotonicity the models
  allow the step to them. The statement and its proof, once for all
  registries, are a later phase of `docs/plan.md`.
* TODO: the supply model's steps have one actor; `Refinement.supply` lets
  any one of the acting parties be that actor.
-/

namespace Refinement

open Daml

/-- A system: an initial state, and steps taken by parties acting together.
Model: the common shape of the abstract models and of a ledger -/
structure System (σ : Type) where
  /-- The initial state. -/
  init : σ
  /-- A step from the first state to the last, by the parties in the middle. -/
  step : σ → List Party → σ → Prop

/-- The states a system reaches from its initial state.
Model: reachability of a system -/
inductive System.Reachable {σ : Type} (S : System σ) : σ → Prop
  | init : S.Reachable S.init
  | step {s s' : σ} {ps : List Party} : S.Reachable s → S.step s ps s' → S.Reachable s'

/-- Zero or more steps of `S`, all by the parties `ps`.
Model: what one concrete step may map to -/
inductive System.Steps {σ : Type} (S : System σ) (ps : List Party) : σ → σ → Prop
  | refl (s : σ) : S.Steps ps s s
  | cons {s t u : σ} : S.step s ps t → S.Steps ps t u → S.Steps ps s u

/-- A step stays possible when more parties act.
Model: a commit may have more requesters than a step needs -/
def System.Monotone {σ : Type} (S : System σ) : Prop :=
  ∀ s ps qs s', (∀ p ∈ ps, p ∈ qs) → S.step s ps s' → S.step s qs s'

/-- `C` refines `A` under the abstraction `abs`.
Model: refinement, as a forward simulation along a function -/
structure Refines {σ α : Type} (C : System σ) (A : System α) (abs : σ → α) : Prop where
  /-- The initial states correspond. -/
  init : abs C.init = A.init
  /-- A concrete step from a reachable state is zero or more abstract steps
  by the same parties. -/
  step : ∀ s ps s', C.Reachable s → C.step s ps s' → A.Steps ps (abs s) (abs s')

theorem System.Steps.reachable {σ : Type} {S : System σ} {ps : List Party} {s t : σ}
    (h : S.Steps ps s t) (hs : S.Reachable s) : S.Reachable t := by
  induction h with
  | refl => exact hs
  | cons hstep _ ih => exact ih (.step hs hstep)

/-- Reachable concrete states map to reachable abstract states. -/
theorem Refines.reachable {σ α : Type} {C : System σ} {A : System α} {abs : σ → α}
    (h : Refines C A abs) {s : σ} (hs : C.Reachable s) : A.Reachable (abs s) := by
  induction hs with
  | init => rw [h.init]; exact .init
  | step hs hstep ih => exact (h.step _ _ _ hs hstep).reachable ih

/-- The supply model as a system: a step by parties `ps` is a model step by
one of them.
Model: `Supply.Step`, with the acting parties as a list -/
def supply (admin : Party) : System Supply.State where
  init := Supply.State.init
  step s ps s' := ∃ p ∈ ps, Supply.Step admin s p s'

/-- The ownership model as a system. Any superset of the parties a step
needs may take it: see `ownership_monotone`.
Model: `Ownership.Step` -/
def ownership (admin : Party) : System Ownership.State where
  init := Ownership.State.init
  step := Ownership.Step admin

/-- The supply model allows a step to any larger group of parties. -/
theorem supply_monotone (admin : Party) : (supply admin).Monotone := by
  intro s ps qs s' hsub ⟨p, hp, hstep⟩
  exact ⟨p, hsub p hp, hstep⟩

/-- The ownership model allows a step to any larger group of parties: each
step asks only that certain parties are among those acting. -/
theorem ownership_monotone (admin : Party) : (ownership admin).Monotone := by
  intro s ps qs s' hsub hstep
  have hex : ∀ i, Ownership.Executes ps i → Ownership.Executes qs i :=
    fun i h => ⟨h.1, fun e he => hsub e (h.2 e he)⟩
  cases hstep with
  | credit q a ha => exact .credit s qs q a ha
  | debit p hp a ha hle => exact .debit s qs p (hsub p hp) a ha hle
  | delegate o ho i a ha => exact .delegate s qs o (hsub o ho) i a ha
  | spend o i hp a ha hle hbal => exact .spend s qs o i (hex i hp) a ha hle hbal
  | undelegate o i hp a ha hle =>
      exact .undelegate s qs o i
        (hp.elim (fun h => .inl (hsub _ h))
          (fun h => h.elim (fun h => .inr (.inl (hsub _ h))) (fun h => .inr (.inr (hex i h)))))
        a ha hle
  | seize hp q a ha hle => exact .seize s qs (hsub _ hp) q a ha hle

/-- Reachability agrees with the supply model's own. -/
theorem supply_reachable {admin : Party} {s : Supply.State}
    (h : (supply admin).Reachable s) : Supply.Reachable admin s := by
  induction h with
  | init => exact .init
  | step _ hstep ih => obtain ⟨p, _, hp⟩ := hstep; exact .step ih hp

/-- Reachability agrees with the ownership model's own. -/
theorem ownership_reachable {admin : Party} {s : Ownership.State}
    (h : (ownership admin).Reachable s) : Ownership.Reachable admin s := by
  induction h with
  | init => exact .init
  | step _ hstep ih => exact .step ih hstep

/-- Satisfiable, and therefore weak on its own: a system that never steps refines the supply
model (and the ownership model alike). `Refines` constrains only the steps a system takes; what a
refinement means rests on the abstraction function, which runs through the model's steps and a
link between the abstractions (supply and balances) would check (review of phase 2, B2). -/
example (admin : Party) :
    Refines (σ := Unit) ⟨(), fun _ _ _ => False⟩ (supply admin) (fun _ => Supply.State.init) :=
  ⟨rfl, fun _ _ _ _ h => h.elim⟩

end Refinement
