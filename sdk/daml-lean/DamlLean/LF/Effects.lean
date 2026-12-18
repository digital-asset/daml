import DamlLean.LF.Run

/-!
# Effect summaries of the primitives

What `create` and `exercise` do, for any template and choice, with the template's and choice's
code as arbitrary programs: the run specs `LF.spec_run` and `Update.spec_run` let `vcgen` treat
a call to unknown code as "whatever it returns". Proofs about any contract code (step 1.6)
start here.
-/

namespace DamlLean.LF

open Std.WP LedgerModel
set_option experimental.vcgen true

/-- Any `LF` program: its postcondition holds of whatever it returns. -/
theorem LF.spec_run {α : Type} (x : LF α) (Q : α → Prop) :
    Triple x (∀ a, ExceptT.run x = some (.ok a) → Q a) Q (fun _ => True, fun _ => True) := by
  constructor
  intro h
  simp only [wp, WP.trans, ExceptT.run] at h ⊢
  cases hx : x with
  | none => simp [Lean.Order.pushOption]
  | some r => cases r <;> simp_all [Lean.Order.pushOption, Lean.Order.pushExcept]

/-- Any `Update` program: its postcondition holds of whatever a run returns. -/
theorem Update.spec_run {α : Type} (u : Update α) (Q : α → Ctx → St → Prop) :
    Triple u (fun ctx st => ∀ a st', u.run ctx.authorizers st = some (.ok (a, st')) → Q a ctx st')
      Q (fun _ => True, fun _ => True) := by
  constructor
  intro ctx st h
  simp [wp, WP.trans, ReaderT.run, StateT.run, ExceptT.run]
  have h' : ∀ a st', u ctx st = some (.ok (a, st')) → Q a ctx st' := fun a st' hr => h a st' hr
  cases hu : u ctx st with
  | none => simp [Lean.Order.pushOption]
  | some r =>
    cases r with
    | error e => simp [Lean.Order.pushOption, Lean.Order.pushExcept]
    | ok p => simpa [Lean.Order.pushOption, Lean.Order.pushExcept] using h' p.1 p.2 hu

/-- `create`, for any template. A `vcgen` spec: proofs need not unfold `create`. -/
@[spec] theorem create_gen {α : Type} (T : Template α) (x : α) (s0 : St) (c0 : Ctx) :
    ⦃ fun ctx s => ctx = c0 ∧ s = s0 ⦄ create T x
    ⦃ fun r ctx s => ∃ sigs obs, (T.ensure x).run = some (.ok true) ∧
        (T.signatories x).run = some (.ok sigs) ∧ (T.observers x).run = some (.ok obs) ∧
        sigs ⊆ c0.authorizers ∧ sigs ≠ [] ∧ ctx = c0 ∧ r = s0.nextCid ∧
        s = { s0 with active := (s0.nextCid, ⟨T.id, T.encode x, sigs, obs⟩) :: s0.active,
                      nextCid := s0.nextCid + 1,
                      actions := .create ⟨s0.nextCid, T.id, T.encode x, sigs, obs⟩ :: s0.actions };
      (fun _ => True, fun _ => True) ⦄ := by
  vcgen [create, LF.spec_run, failWith]
  all_goals obtain ⟨rfl, rfl⟩ := ‹_ ∧ _›
  all_goals simp_all [monadLift, MonadLiftT.monadLift, MonadExceptOf.throw, ExceptT.run,
    ExceptT.mk, subsetB, List.subset_def]


/-- The node `exercise` records. -/
def exNode {α β γ : Type} (T : Template α) (ch : Choice α β γ) (cid : ContractId) (arg : β)
    (ctrls obs : List Party) (r : γ) (c : Contract) : ExerciseNode :=
  { kind := if ch.consuming then .consuming else .nonconsuming
    cid := cid, interfaceId := none, templateId := T.id, choice := ⟨ch.name⟩
    choiceArg := ch.encodeArg arg, actors := ctrls, choiceObservers := obs
    result := ch.encodeResult r, signatories := c.signatories, observers := c.observers,
    arg := c.arg }

/-- The state with other actions. -/
def withActions (s : St) (as : List Action) : St := { s with actions := as }

/-- `exercise`, for any template and choice: the body runs from the state after consumption,
with no actions, with the controllers' and signatories' authority. -/
theorem exercise_gen {α β γ : Type} (T : Template α) (ch : Choice α β γ) (cid : ContractId) (arg : β)
    (s0 : St) (c0 : Ctx) :
    ⦃ fun ctx s => ctx = c0 ∧ s = s0 ⦄ exercise T ch cid arg
    ⦃ fun r ctx s => ∃ c t ctrls obs st2, s0.active.lookup cid = some c ∧ c.templateId = T.id ∧
        T.decode c.arg = some t ∧ (ch.controllers t arg).run = some (.ok ctrls) ∧
        (ch.observers t arg).run = some (.ok obs) ∧ ctrls ≠ [] ∧ ctrls ⊆ c0.authorizers ∧
        (ch.body cid t arg).run (ctrls ++ c.signatories)
          { s0 with active := if ch.consuming then s0.active - cid else s0.active,
                    consumed := if ch.consuming then cid :: s0.consumed else s0.consumed,
                    actions := [] } = some (.ok (r, st2)) ∧
        ctx = c0 ∧
        s = withActions st2 (.exercise (exNode T ch cid arg ctrls obs r c) st2.actions.reverse :: s0.actions);
      (fun _ => True, fun _ => True) ⦄ := by
  have hb : ∀ t Q, Triple (ch.body cid t arg) (fun ctx st => ∀ a st', (ch.body cid t arg).run ctx.authorizers st = some (.ok (a, st')) → Q a ctx st') Q (fun _ => True, fun _ => True) :=
    fun t Q => Update.spec_run _ Q
  vcgen [exercise, LF.spec_run, hb, failWith]
  all_goals obtain ⟨rfl, rfl⟩ := ‹_ ∧ _›
  all_goals simp_all [monadLift, MonadLiftT.monadLift, MonadExceptOf.throw, ExceptT.run,
    ExceptT.mk, subsetB, List.subset_def, withActions, exNode]

/-- `fetch`, for any template: it records a fetch node and changes nothing else. A `vcgen`
spec. -/
@[spec] theorem fetch_gen {α : Type} (T : Template α) (cid : ContractId) (s0 : St) (c0 : Ctx) :
    ⦃ fun ctx s => ctx = c0 ∧ s = s0 ⦄ fetch T cid
    ⦃ fun r ctx s => ∃ c, s0.active.lookup cid = some c ∧ c.templateId = T.id ∧
        T.decode c.arg = some r ∧ fetchActors c0.authorizers c ≠ [] ∧ ctx = c0 ∧
        s = { s0 with actions := .fetch (fetchNode cid (fetchActors c0.authorizers c) c) :: s0.actions };
      (fun _ => True, fun _ => True) ⦄ := by
  vcgen [fetch, failWith]
  all_goals obtain ⟨rfl, rfl⟩ := ‹_ ∧ _›
  all_goals simp_all

end DamlLean.LF
