import DamlLean.LF.Ledger
import Std.WP
import Std.Tactic.Do

/-!
# Reasoning about runs

Effect summaries are Hoare triples of Lean's `Std.WP`, proved with `vcgen`. This file links them
to runs: a triple and a successful `Update.run` give the postcondition
(`Update.run_ok_of_triple`). It also decomposes the runs of sequences and of commits, so that
proofs about commits can work with what each command did.

Triples are about successful runs only: failure and divergence have postcondition `True`.
-/

namespace DamlLean.LF

open Std.WP LedgerModel

-- `vcgen` needs this spec for `exercise`'s `withReader`; Lean has it but does not register it.
-- TODO(vcgen): figure out why that is and fix it.
attribute [spec] Std.WP.Spec.withReader_ReaderT

/-- **From a triple to a run.** If the triple `⦃P⦄ u ⦃Q⦄` holds, every successful run of `u`
from a state that satisfies `P` ends in a state that satisfies `Q`.

Lean has no syntax to document a single parameter, so here they are:
- `u : Update α`: the code that runs, with a result of type `α`.
- `P`: the precondition, over the context (the authorizers) and the run state before.
- `Q`: the postcondition, over the result, the context and the run state after.
- `E`: the postconditions for the two ways a run ends without a result: failure with an `Err`,
  and divergence. This lemma is about successful runs, so it does not look at them.
- `h`: the triple.
- `auths`, `s`, `s'`, `a`: the authorizers of the run, the state before, the state after, and
  the result.
- `hP`: the precondition holds before the run.
- `hrun`: the run succeeds, with result `a` and state `s'`. -/
theorem Update.run_ok_of_triple {α : Type} {u : Update α} {P : Ctx → St → Prop}
    {Q : α → Ctx → St → Prop} {E : (Err → Prop) × (Unit → Prop)}
    (h : Triple u P Q E) {auths : List Party} {s s' : St} {a : α}
    (hP : P ⟨auths⟩ s) (hrun : u.run auths s = some (.ok (a, s'))) : Q a ⟨auths⟩ s' := by
  have := h.le_wp ⟨auths⟩ s hP
  simp only [Update.run] at hrun
  simp [wp, WP.trans, ReaderT.run, StateT.run, ExceptT.run] at this
  have hu : u ⟨auths⟩ s = some (.ok (a, s')) := hrun
  rw [hu] at this
  simpa [Lean.Order.pushOption, Lean.Order.pushExcept] using this

/-- A successful run of `x >>= f` is a successful run of `x`, then of `f`. -/
theorem Update.run_bind_ok {α β : Type} {x : Update α} {f : α → Update β}
    {auths : List Party} {s s' : St} {b : β}
    (h : (x >>= f).run auths s = some (.ok (b, s'))) :
    ∃ a s₁, x.run auths s = some (.ok (a, s₁)) ∧ (f a).run auths s₁ = some (.ok (b, s')) := by
  simp only [Update.run, ReaderT.run, StateT.run, ExceptT.run] at h ⊢
  have h' : (x >>= f) ⟨auths⟩ s = some (.ok (b, s')) := h
  simp only [bind, ReaderT.bind, StateT.bind, ExceptT.bind, ExceptT.mk] at h'
  revert h'
  generalize hx : x ⟨auths⟩ s = r
  rcases r with _ | (e | ⟨a, s₁⟩) <;> simp [Option.bind] at * <;> try (intro h; cases h)
  intro h
  exact ⟨a, s₁, by simp, h⟩

/-- A successful run of `f <$> x` is a successful run of `x`. -/
theorem Update.run_map_ok {α β : Type} {x : Update α} {f : α → β}
    {auths : List Party} {s s' : St} {b : β}
    (h : (f <$> x).run auths s = some (.ok (b, s'))) :
    ∃ a, x.run auths s = some (.ok (a, s')) ∧ b = f a := by
  rw [map_eq_pure_bind] at h
  obtain ⟨a, s₁, hx, hp⟩ := Update.run_bind_ok h
  simp [Update.run, ReaderT.run, StateT.run, ExceptT.run, pure, ReaderT.pure, StateT.pure,
    ExceptT.pure, ExceptT.mk] at hp
  obtain ⟨rfl, rfl⟩ := hp
  exact ⟨a, hx, rfl⟩

/-- `pure` does not change the state. -/
theorem Update.run_pure_ok {α : Type} {a b : α} {auths : List Party} {s s' : St}
    (h : (pure a : Update α).run auths s = some (.ok (b, s'))) : b = a ∧ s' = s := by
  simp [Update.run, ReaderT.run, StateT.run, ExceptT.run, pure, ReaderT.pure, StateT.pure,
    ExceptT.pure, ExceptT.mk] at h
  exact ⟨h.1.symm, h.2.symm⟩

/-- An invariant of every command is an invariant of their sequence. -/
theorem runCommands_inv (I : St → Prop) {cmds : List (Update Unit)} {auths : List Party}
    (hcmds : ∀ c ∈ cmds, ∀ s s', I s → c.run auths s = some (.ok ((), s')) → I s')
    {s s' : St} (hs : I s) (hrun : (runCommands cmds).run auths s = some (.ok ((), s'))) : I s' := by
  induction cmds generalizing s with
  | nil => exact (Update.run_pure_ok hrun).2 ▸ hs
  | cons c cs ih =>
    simp only [runCommands] at hrun
    obtain ⟨⟨⟩, s₁, hc, hcs⟩ := Update.run_bind_ok hrun
    exact ih (fun c' hc' => hcmds c' (List.mem_cons_of_mem _ hc'))
      (hcmds c (List.mem_cons_self ..) s s₁ hs hc) hcs

/-- Every update a successful `mapM` of `resolve` returns comes from one of the commands. -/
theorem resolve_mapM_ok {pkg : Package} {cmds : List Command} {us : List (Update Unit)}
    (h : cmds.mapM (Command.resolve pkg) = .ok us) :
    ∀ u ∈ us, ∃ c ∈ cmds, c.resolve pkg = .ok u := by
  induction cmds generalizing us with
  | nil => simp [List.mapM_nil, pure, Except.pure] at h; subst h; simp
  | cons c cs ih =>
    simp only [List.mapM_cons, bind, Except.bind, pure, Except.pure] at h
    split at h <;> try contradiction
    rename_i u hu
    split at h <;> try contradiction
    rename_i us' hus
    cases h
    intro v hv
    rcases List.mem_cons.mp hv with rfl | hv
    · exact ⟨c, List.mem_cons_self .., hu⟩
    · obtain ⟨c', hc', h'⟩ := ih hus v hv
      exact ⟨c', List.mem_cons_of_mem _ hc', h'⟩

/-- A successful commit: every command resolved, and the run of all of them, with the
requesters' authority, took the run state of `s` to one whose contracts are those of `s'`. -/
theorem LedgerState.commit_ok {pkg : Package} {s s' : LedgerState} {req : CommitReq} {cm : Commit}
    (h : s.commit pkg req = .ok (s', cm)) :
    ∃ us st, (∀ u ∈ us, ∃ c ∈ req.commands, c.resolve pkg = .ok u) ∧
      (runCommands us).run req.requesters s.toSt = some (.ok ((), st)) ∧
      s'.active = st.active ∧ s'.consumed = st.consumed ∧ s'.nextCid = st.nextCid ∧
      s'.ledger = s.ledger ++ [cm] ∧ cm.requesters = req.requesters ∧ cm.tx = st.actions.reverse := by
  unfold LedgerState.commit at h
  cases hm : req.commands.mapM (Command.resolve pkg) with
  | error e => simp [hm, Except.mapError, bind, Except.bind] at h
  | ok us =>
    simp only [hm, Except.mapError, bind, Except.bind] at h
    cases hr : (runCommands us).run req.requesters s.toSt with
    | none => simp [hr] at h
    | some r =>
      cases r with
      | error e => simp [hr] at h
      | ok p =>
        obtain ⟨⟨⟩, st⟩ := p
        simp [hr] at h
        obtain ⟨rfl, rfl⟩ := h
        exact ⟨us, st, resolve_mapM_ok hm, hr, rfl, rfl, rfl, rfl, rfl, rfl⟩

end DamlLean.LF
