import DamlLean.LF.Run
import DamlLean.Models.Refinement

/-!
# The ledger as a system (plan step 1.5; reviewed 2026-12-14)

The concrete side of `Refinement.Refines`: a ledger running the vetted code `pkg`. A step is a
successful commit, taken by its requesters (`Refinement.lean`, "Who takes a concrete step").
-/

namespace DamlLean.LF

open LedgerModel

/-- The ledger with vetted code `pkg`, as a system: from the empty ledger, a step by parties
`ps` is a successful commit with requesters `ps`. -/
def ledgerSystem (pkg : Package) : Refinement.System LedgerState where
  init := .empty
  step s ps s' := ∃ req cm, req.requesters = ps ∧ s.commit pkg req = .ok (s', cm)

/-- Reachability as a system is `Reachable`. -/
theorem ledgerSystem_reachable {pkg : Package} {s : LedgerState} :
    (ledgerSystem pkg).Reachable s ↔ Reachable pkg s := by
  constructor
  · intro h
    induction h with
    | init => exact .empty
    | step _ hstep ih => obtain ⟨_, _, _, hc⟩ := hstep; exact .commit ih hc
  · intro h
    induction h with
    | empty => exact .init
    | commit _ hc ih => exact .step ih ⟨_, _, rfl, hc⟩

/-! ## From what commands do to what commits do

A package's proofs about commits start from a relation `E` that says what each command can do
to the active contracts and the counter (for `SimpleAsset`: `Eff`). The rest is the same for
every package: commits are sequences of commands, and reachable states are sequences of
commits. -/

theorem _root_.Refinement.System.Steps.trans {σ : Type} {S : Refinement.System σ}
    {ps : List Daml.Party} {a b c : σ} (h₁ : S.Steps ps a b) (h₂ : S.Steps ps b c) :
    S.Steps ps a c := by
  induction h₁ with
  | refl => exact h₂
  | cons h _ ih => exact .cons h (ih h₂)

theorem _root_.Refinement.System.Steps.single {σ : Type} {S : Refinement.System σ}
    {ps : List Daml.Party} {a b : σ} (h : S.step a ps b) : S.Steps ps a b := .cons h (.refl _)

/-- What the commands of `pkg` can do: by parties `ps`, from active contracts `A` and counter
`n` to `A'` and `n'`. -/
def CommandEffects (pkg : Package)
    (E : List Party → Active → ContractId → Active → ContractId → Prop) : Prop :=
  ∀ (cmd : Command) (u : Update Unit) ps s s', cmd.resolve pkg = .ok u →
    u.run ps s = some (.ok ((), s')) →
    E ps s.active s.nextCid s'.active s'.nextCid

/-- A commit keeps contract ids well-formed, and is zero or more steps of `S` by its
requesters, if every effect is, under the abstraction `f` of the active contracts. -/
theorem commit_steps {pkg : Package}
    {E : List Party → Active → ContractId → Active → ContractId → Prop}
    (hE : CommandEffects pkg E)
    (hwf : ∀ ps A n A' n', E ps A n A' n' → A.WF n → A'.WF n')
    {α : Type} (S : Refinement.System α) (f : Active → α)
    (hf : ∀ ps A n A' n', E ps A n A' n' → A.WF n → S.Steps ps (f A) (f A'))
    {s s' : LedgerState} {req : CommitReq} {cm : Commit} (hs : s.active.WF s.nextCid)
    (h : s.commit pkg req = .ok (s', cm)) :
    s'.active.WF s'.nextCid ∧ S.Steps req.requesters (f s.active) (f s'.active) := by
  obtain ⟨us, st, hres, hrun, ha, -, hn, -⟩ := LedgerState.commit_ok h
  have := runCommands_inv
    (fun t => t.active.WF t.nextCid ∧ S.Steps req.requesters (f s.active) (f t.active))
    (cmds := us) (auths := req.requesters)
    (fun u hu t t' ⟨hw, hst⟩ hr => by
      obtain ⟨c, -, hc⟩ := hres u hu
      have he := hE _ _ _ _ _ hc hr
      exact ⟨hwf _ _ _ _ _ he hw, hst.trans (hf _ _ _ _ _ he hw)⟩)
    ⟨hs, .refl _⟩ hrun
  rw [ha, hn]; exact this

/-- Every reachable ledger has well-formed contract ids, if every effect keeps them so. -/
theorem reachable_wf {pkg : Package}
    {E : List Party → Active → ContractId → Active → ContractId → Prop}
    (hE : CommandEffects pkg E) (hwf : ∀ ps A n A' n', E ps A n A' n' → A.WF n → A'.WF n')
    {s : LedgerState} (h : (ledgerSystem pkg).Reachable s) : s.active.WF s.nextCid := by
  induction h with
  | init => exact ⟨by simp [ledgerSystem, LedgerState.empty], by simp [ledgerSystem, LedgerState.empty]⟩
  | step _ hstep ih =>
    obtain ⟨_, _, _, hc⟩ := hstep
    exact (commit_steps hE hwf (S := ⟨(), fun _ _ _ => True⟩) (fun _ => ())
      (fun _ _ _ _ _ _ _ => .refl _) ih hc).1

/-- **Refinement from effects.** The ledger with `pkg` refines `S` under `f` of the active
contracts if the empty ledger maps to `S`'s start and every effect is zero or more steps of
`S` by the same parties. -/
theorem refines_of_effects {pkg : Package}
    {E : List Party → Active → ContractId → Active → ContractId → Prop}
    (hE : CommandEffects pkg E) (hwf : ∀ ps A n A' n', E ps A n A' n' → A.WF n → A'.WF n')
    {α : Type} (S : Refinement.System α) (f : Active → α) (hinit : f [] = S.init)
    (hf : ∀ ps A n A' n', E ps A n A' n' → A.WF n → S.Steps ps (f A) (f A')) :
    Refinement.Refines (ledgerSystem pkg) S (fun s => f s.active) := by
  refine ⟨hinit, ?_⟩
  rintro s ps s' hs ⟨req, cm, rfl, hc⟩
  exact (commit_steps hE hwf S f hf (reachable_wf hE hwf hs) hc).2

end DamlLean.LF
