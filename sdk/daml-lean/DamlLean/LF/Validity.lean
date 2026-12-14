import DamlLean.LF.Effects
import DamlLean.LF.System
import LedgerModel.Validation.InductiveSound

/-!
# Reachable ledgers are valid (plan step 1.6)

Every ledger the Lean ledger model reaches is valid in the sense of `LedgerModel`: consistent,
well-authorized, well-formed, and conformant to the contract model that the code induces
(`reachable_valid`). Proved once, for any vetted code that is *well-behaved*.

**The contract model of the code** (`codeModel`, for review). A create node conforms if a vetted
template, on some argument that encodes to the node's, passes its `ensure` and computes the
node's signatories and observers. An exercise node conforms if a vetted choice of the contract's
template, on the decoded contract and some argument that encodes to the node's, computes the
node's controllers (its actors) and choice observers, has the node's consuming kind, and has a
run of its body, with the actors' and signatories' authority from some state, that produces the
node's consequences and result. A fetch node conforms if its template is vetted, its argument
decodes, and its actors are some of the contract's stakeholders, at least one.

**Good behaviour** (`WellBehaved`, for review). Lean code in `Update` can do anything to the run
state, also what no Daml code can (`set` it to anything). The theorem therefore assumes of the
code what the primitives guarantee: every choice body keeps the invariant `RunValid`, which says
that the actions recorded so far in the current context are a valid transaction, by
`LedgerModel.TxOk`, from where the context started to the current contracts. `create` and
`exercise` keep it (`create_preserves`, `exercise_preserves`), and so do `pure`, `bind` and
`LF` code; that is how a package shows it is well-behaved (for `SimpleAsset`:
`DamlLean.Proofs.SimpleAsset.wellBehaved`). A package must also file each template under its own
id.

The proof follows `LedgerModel`'s inductive validity (`Ledger.ValidInd`), which
`Ledger.validInd_iff` shows equivalent to validity.
-/

namespace DamlLean.LF

open LedgerModel Std.WP
set_option experimental.vcgen true

/-! ## The contract model of the code (for review) -/

/-- The contract model that the vetted code `pkg` induces. -/
def codeModel (pkg : Package) : Model
  | .create n => ∃ e, pkg n.templateId = some e ∧ ∃ x : e.α, e.T.encode x = n.arg ∧
      (e.T.ensure x).run = some (.ok true) ∧ (e.T.signatories x).run = some (.ok n.signatories) ∧
      (e.T.observers x).run = some (.ok n.observers)
  | .exercise n cs => ∃ e, pkg n.templateId = some e ∧ ∃ sc ∈ e.choices,
      sc.ch.name = n.choice.name ∧
      n.kind = (if sc.ch.consuming then .consuming else .nonconsuming) ∧
      ∃ t b, e.T.decode n.arg = some t ∧ sc.ch.encodeArg b = n.choiceArg ∧
      (sc.ch.controllers t b).run = some (.ok n.actors) ∧
      (sc.ch.observers t b).run = some (.ok n.choiceObservers) ∧
      ∃ (st st' : St) (r : sc.γ), st.actions = [] ∧
        (sc.ch.body n.cid t b).run (n.actors ++ n.signatories) st = some (.ok (r, st')) ∧
        st'.actions.reverse = cs ∧ sc.ch.encodeResult r = n.result
  | .fetch n => ∃ e, pkg n.templateId = some e ∧ (∃ x : e.α, e.T.decode n.arg = some x) ∧
      n.actors ≠ [] ∧ n.actors ⊆ n.signatories ++ n.observers

/-! ## The invariant and good behaviour (for review) -/

/-- The data of a contract that nodes must agree on. -/
def Contract.info (c : Contract) : ContractInfo :=
  ⟨c.templateId, c.signatories, c.arg, c.observers⟩

/-- The contracts of a run state, as `LedgerModel`'s inductive validity sees them: created
are the ids below the counter, active those in the active list. -/
def St.view (st : St) : LedgerModel.State :=
  ⟨fun c => decide (c < st.nextCid), fun c => (st.active.lookup c).map Contract.info⟩

/-- The same for a ledger state. -/
def LedgerState.view (s : LedgerState) : LedgerModel.State :=
  ⟨fun c => decide (c < s.nextCid), fun c => (s.active.lookup c).map Contract.info⟩

/-- The invariant of a run: the actions of the current context, oldest first, are a valid
transaction with the context's authority, from `σ₀`, where the context started, to the
current contracts. -/
def RunValid (pkg : Package) (σ₀ : LedgerModel.State) (auths : List Party) (st : St) : Prop :=
  TxOk (codeModel pkg) auths σ₀ st.actions.reverse st.view

/-- `u` keeps the invariant, whatever the context and its starting point. -/
def PreservesRunValid (pkg : Package) {α : Type} (u : Update α) : Prop :=
  ∀ σ₀ auths st a st', RunValid pkg σ₀ auths st → u.run auths st = some (.ok (a, st')) →
    RunValid pkg σ₀ auths st'

/-- The vetted code is well-behaved: each template is filed under its id, and every choice body
keeps the invariant. -/
structure WellBehaved (pkg : Package) : Prop where
  filed : ∀ tid e, pkg tid = some e → e.T.id = tid
  bodies : ∀ tid e, pkg tid = some e → ∀ sc ∈ e.choices, ∀ cid t b,
    PreservesRunValid pkg (sc.ch.body cid t b)

/-! ## Lemmas on `LedgerModel`'s inductive validity -/

/-- Only the root's authorization depends on the context. -/
theorem _root_.LedgerModel.ActionOk.mono {m : Model} {ctx ctx' : List Party} {s s' : LedgerModel.State} {a : Action}
    (h : ActionOk m ctx s a s') (hc : ctx ⊆ ctx') : ActionOk m ctx' s a s' := by
  cases h with
  | create h1 h2 h3 h4 => exact .create h1 h2 (List.Subset.trans h3 hc) h4
  | fetch h1 h2 h3 h4 => exact .fetch h1 h2 (List.Subset.trans h3 hc) h4
  | exercise h1 h2 h3 h4 h5 => exact .exercise h1 h2 (List.Subset.trans h3 hc) h4 h5

theorem _root_.LedgerModel.TxOk.mono {m : Model} {ctx ctx' : List Party} {s s' : LedgerModel.State}
    {tx : Transaction} (h : TxOk m ctx s tx s') (hc : ctx ⊆ ctx') : TxOk m ctx' s tx s' := by
  induction tx generalizing s with
  | nil => cases h; exact .nil
  | cons a as ih => cases h with
    | cons ha has => exact .cons (ha.mono hc) (ih has)

theorem _root_.LedgerModel.TxOk.snoc {m : Model} {ctx : List Party} {s s₁ s₂ : LedgerModel.State}
    {tx : Transaction} {a : Action} (h : TxOk m ctx s tx s₁) (ha : ActionOk m ctx s₁ a s₂) :
    TxOk m ctx s (tx ++ [a]) s₂ := by
  induction tx generalizing s with
  | nil => cases h; exact .cons ha .nil
  | cons b bs ih => cases h with
    | cons hb hbs => exact .cons hb (ih hbs)

theorem _root_.LedgerModel.LedgerOk.snoc {m : Model} {s s₁ s₂ : LedgerModel.State} {l : Ledger} {cm : Commit}
    (h : LedgerOk m s l s₁) (hc : TxOk m cm.requesters s₁ cm.tx s₂) :
    LedgerOk m s (l ++ [cm]) s₂ := by
  induction l generalizing s with
  | nil => cases h; exact .cons hc .nil
  | cons c cs ih => cases h with
    | cons hb hbs => exact .cons hb (ih hbs)

/-! ## The primitives keep the invariant -/

/-- `create` keeps the invariant, for a vetted template. -/
theorem create_preserves {pkg : Package} {α : Type} {T : Template α}
    {chs : List (SomeChoice α)} (hT : pkg T.id = some ⟨T, chs⟩) (x : α) :
    PreservesRunValid pkg (create T x) := by
  intro σ₀ auths st r st' hinv hrun
  obtain ⟨sigs, obs, he, hs, ho, hsub, hne, -, -, rfl⟩ :=
    Update.run_ok_of_triple (create_gen T x st ⟨auths⟩)
      (P := fun ctx s => ctx = ⟨auths⟩ ∧ s = st) ⟨rfl, rfl⟩ hrun
  unfold RunValid at hinv ⊢
  simp only [List.reverse_cons]
  refine hinv.snoc ?_
  have hcr : (St.view st).created st.nextCid = false := by simp [St.view]
  have hview : (St.view st).create ⟨st.nextCid, T.id, T.encode x, sigs, obs⟩ =
      St.view { st with active := (st.nextCid, ⟨T.id, T.encode x, sigs, obs⟩) :: st.active,
                        nextCid := st.nextCid + 1,
                        actions := .create ⟨st.nextCid, T.id, T.encode x, sigs, obs⟩ :: st.actions } := by
    simp only [St.view, LedgerModel.State.create, LedgerModel.State.mk.injEq]
    constructor
    · funext c
      by_cases h : c = st.nextCid
      · subst h; simp
      · have : c < st.nextCid + 1 ↔ c < st.nextCid :=
          ⟨fun h' => Nat.lt_of_le_of_ne (Nat.lt_succ_iff.mp h') h, Nat.lt_succ_of_lt⟩
        simp [h, this]
    · funext c
      by_cases h : c = st.nextCid
      · subst h; simp [List.lookup, Contract.info]
      · have : (c == st.nextCid) = false := by simpa using h
        simp [h, List.lookup, this]
  rw [← hview]
  exact .create hcr hne hsub ⟨⟨T, chs⟩, hT, x, rfl, he, hs, ho⟩

/-- `exercise` keeps the invariant, for a vetted choice whose bodies keep it. -/
theorem exercise_preserves {pkg : Package} {α β γ : Type} {T : Template α}
    {chs : List (SomeChoice α)} (hT : pkg T.id = some ⟨T, chs⟩) {ch : Choice α β γ}
    (hch : ⟨ch⟩ ∈ chs) (hbody : ∀ cid t b, PreservesRunValid pkg (ch.body cid t b))
    (cid : ContractId) (arg : β) :
    PreservesRunValid pkg (exercise T ch cid arg) := by
  intro σ₀ auths st r st' hinv hrun
  obtain ⟨c, t, ctrls, obs, st2, hl, ht, hd, hc, ho, hne, hsub, hb, -, rfl⟩ :=
    Update.run_ok_of_triple (exercise_gen T ch cid arg st ⟨auths⟩)
      (P := fun ctx s => ctx = ⟨auths⟩ ∧ s = st) ⟨rfl, rfl⟩ hrun
  -- The state the body starts from, and the invariant there.
  let st1 : St := { st with
    active := if ch.consuming then st.active ⊖ cid else st.active,
    consumed := if ch.consuming then cid :: st.consumed else st.consumed,
    actions := [] }
  have h1 : RunValid pkg st1.view (ctrls ++ c.signatories) st1 := by
    simp only [RunValid, st1, List.reverse_nil]; exact .nil
  have h2 := hbody cid t arg _ _ _ _ _ h1 hb
  let n := exNode T ch cid arg ctrls obs r c
  have hview1 : (St.view st).exercise n = st1.view := by
    simp only [LedgerModel.State.exercise, n, exNode, st1]
    cases hcons : ch.consuming
    · simp [St.view]
    · simp only [ite_true, LedgerModel.State.archive, St.view, LedgerModel.State.mk.injEq,
        true_and]
      funext c'; rw [Active.lookup_without]; by_cases h : c' = cid <;> simp [h]
  unfold RunValid at hinv ⊢
  simp only [withActions, List.reverse_cons]
  refine hinv.snoc ?_
  rw [show St.view { st2 with actions := .exercise n st2.actions.reverse :: st.actions } =
    st2.view from rfl]
  refine .exercise (info := c.info) ?_ ?_ ?_ ?_ ?_
  · simp [St.view, hl, exNode]
  · exact ⟨by simp [Contract.info, Node.templateId, exNode, ht], SameParties.refl _, rfl,
      SameParties.refl _⟩
  · exact hsub
  · exact ⟨⟨T, chs⟩, hT ▸ rfl, ⟨ch⟩, hch, rfl, rfl, t, arg, hd, rfl, hc, ho, st1, st2, r, rfl,
      hb, rfl, rfl⟩
  · rw [hview1]
    exact h2.mono (fun p hp => by
      simp only [List.mem_append] at hp ⊢; exact hp.elim Or.inr Or.inl)

theorem fetchActors_subset (auths : List Party) (c : Contract) :
    fetchActors auths c ⊆ auths := fun p hp => by
  simp only [fetchActors, List.mem_eraseDups, List.mem_filter] at hp; exact hp.1

theorem fetchActors_stakeholders (auths : List Party) (c : Contract) :
    fetchActors auths c ⊆ c.signatories ++ c.observers := fun p hp => by
  simp only [fetchActors, List.mem_eraseDups, List.mem_filter, decide_eq_true_eq] at hp
  exact hp.2

/-- `fetch` keeps the invariant, for a vetted template. -/
theorem fetch_preserves {pkg : Package} {α : Type} {T : Template α}
    {chs : List (SomeChoice α)} (hT : pkg T.id = some ⟨T, chs⟩) (cid : ContractId) :
    PreservesRunValid pkg (fetch T cid) := by
  intro σ₀ auths st r st' hinv hrun
  obtain ⟨c, hl, ht, hd, hne, -, rfl⟩ :=
    Update.run_ok_of_triple (fetch_gen T cid st ⟨auths⟩)
      (P := fun ctx s => ctx = ⟨auths⟩ ∧ s = st) ⟨rfl, rfl⟩ hrun
  unfold RunValid at hinv ⊢
  simp only [List.reverse_cons]
  refine hinv.snoc (s₂ := st.view) (.fetch (info := c.info) ?_ ?_ ?_ ?_)
  · simp [St.view, hl, fetchNode]
  · exact ⟨rfl, SameParties.refl _, rfl, SameParties.refl _⟩
  · exact fetchActors_subset _ _
  · refine ⟨⟨T, chs⟩, ?_, ⟨r, hd⟩, hne, fetchActors_stakeholders _ _⟩
    simpa [fetchNode, ht] using hT

/-- Code that does not touch the run state keeps the invariant. -/
theorem pure_preserves {pkg : Package} {α : Type} (a : α) : PreservesRunValid pkg (pure a : Update α) := by
  intro σ₀ auths st b st' hinv hrun
  obtain ⟨-, rfl⟩ := Update.run_pure_ok hrun
  exact hinv

theorem bind_preserves {pkg : Package} {α β : Type} {x : Update α} {f : α → Update β}
    (hx : PreservesRunValid pkg x) (hf : ∀ a, PreservesRunValid pkg (f a)) : PreservesRunValid pkg (x >>= f) := by
  intro σ₀ auths st b st' hinv hrun
  obtain ⟨a, st₁, h1, h2⟩ := Update.run_bind_ok hrun
  exact hf a _ _ _ _ _ (hx _ _ _ _ _ hinv h1) h2

/-- A thrown error is no successful run. -/
theorem throw_preserves {pkg : Package} {α : Type} (e : Err) : PreservesRunValid pkg (throw e : Update α) := by
  intro σ₀ auths st a st' _ hrun
  have h : ⦃ fun _ _ => True ⦄ (throw e : Update α) ⦃ fun _ _ _ => False;
      (fun _ => True, fun _ => True) ⦄ := by
    vcgen
  exact (Update.run_ok_of_triple h (P := fun _ _ => True) trivial hrun).elim

/-! ## Commits and reachable ledgers -/

/-- A command the well-behaved code accepts keeps the invariant. -/
theorem command_preserves {pkg : Package} (hd : WellBehaved pkg) {cmd : Command}
    {u : Update Unit} (hres : cmd.resolve pkg = .ok u) : PreservesRunValid pkg u := by
  cases cmd with
  | create tid arg =>
    simp only [Command.resolve] at hres
    split at hres <;> try contradiction
    rename_i e he
    split at hres <;> try contradiction
    rename_i x _
    cases hres
    obtain ⟨T, chs⟩ := e
    have hT : pkg T.id = some ⟨T, chs⟩ := (hd.filed _ _ he) ▸ he
    exact bind_preserves (create_preserves hT x) (fun _ => pure_preserves _)
  | exercise tid cid ch arg =>
    simp only [Command.resolve] at hres
    split at hres <;> try contradiction
    rename_i e he
    split at hres <;> try contradiction
    rename_i sc hf
    split at hres <;> try contradiction
    rename_i b _
    cases hres
    obtain ⟨T, chs⟩ := e
    have hT : pkg T.id = some ⟨T, chs⟩ := (hd.filed _ _ he) ▸ he
    have hmem := List.mem_of_find?_eq_some hf
    exact bind_preserves
      (exercise_preserves hT hmem (hd.bodies _ _ he _ hmem) cid b) (fun _ => pure_preserves _)

/-- A commit of well-behaved code adds a transaction that is valid from the contracts before to
the contracts after, with the requesters' authority. -/
theorem commit_txOk {pkg : Package} (hd : WellBehaved pkg) {s s' : LedgerState}
    {req : CommitReq} {cm : Commit} (h : s.commit pkg req = .ok (s', cm)) :
    TxOk (codeModel pkg) cm.requesters s.view cm.tx s'.view ∧ s'.ledger = s.ledger ++ [cm] := by
  obtain ⟨us, st, hres, hrun, ha, -, hn, hl, hreq, htx⟩ := LedgerState.commit_ok h
  have hinv := runCommands_inv (RunValid pkg s.view req.requesters) (cmds := us)
    (fun u hu t t' hi hr => by
      obtain ⟨c, -, hc⟩ := hres u hu
      exact command_preserves hd hc _ _ _ _ _ hi hr)
    (by simp only [RunValid, LedgerState.toSt, List.reverse_nil]; exact .nil) hrun
  refine ⟨?_, hl⟩
  rw [hreq, htx]
  have : s'.view = st.view := by simp only [LedgerState.view, St.view, ha, hn]
  rw [this]; exact hinv

/-! ## The code's contract model is closed under subactions -/

/-- The contract model of well-behaved code contains every subaction of its actions: the
property of Daml models that LMD:635 relies on (`LedgerModel.Model.SubactionClosed`). An
exercise is in the model through a run of its body, and that run keeps `RunValid`, so its
consequences are a valid transaction, every subaction of which conforms.

Nothing here needs it yet: `LedgerModel`'s conformance checks every subaction, not only the root
actions (LMD:620), so a projection, whose actions are subactions, conforms whenever the ledger
does. It is needed where conformance is checked on root actions only, or on projections alone:
when each party validates its own projection against the code it vetted (plan, step 3.3). -/
theorem codeModel_subactionClosed {pkg : Package} (hd : WellBehaved pkg) :
    (codeModel pkg).SubactionClosed := by
  intro a ha b hb
  match a, ha with
  | .create n, ha => rwa [Action.sub_create.1 hb]
  | .fetch n, ha => rwa [Action.sub_fetch.1 hb]
  | .exercise n cs, ha =>
    rcases Action.sub_exercise.1 hb with rfl | ⟨c, hc, hbc⟩
    · exact ha
    · obtain ⟨e, hpkg, sc, hsc, -, -, t, arg, -, -, -, -, st, st', r, hst, hrun, hcs, -⟩ := ha
      have h0 : RunValid pkg st.view (n.actors ++ n.signatories) st := by
        simp only [RunValid, hst, List.reverse_nil]; exact .nil
      have h1 := hd.bodies _ e hpkg sc hsc n.cid t arg _ _ _ _ _ h0 hrun
      unfold RunValid at h1
      rw [hcs] at h1
      exact (((txOk_iff (m := codeModel pkg) cs).1 h1).2 c hc).2 b hbc

/-! ## The contract binding -/

/-- The binding of contract ids that a ledger's Creates give: each id is bound to the data its
first Create records. `LedgerModel` asks of a valid ledger that every node record the data its
contract id binds, as Canton's authenticated contract ids guarantee
(`LedgerModel.ContractBinding`). Here ids come from a counter (`ASSUMPTIONS.md`, A4), so the
binding is the data each contract was created with. -/
def createBinding (ns : List Node) : ContractBinding := fun c =>
  match ns.find? (fun n => decide n.IsCreate && n.cid == c) with
  | some n => n.data
  | none => default

/-- The ledger's binding: that of its nodes. -/
def _root_.LedgerModel.Ledger.createBinding (l : Ledger) : ContractBinding :=
  DamlLean.LF.createBinding l.nodes

/-- Consistent nodes that name signatories and agree on their contracts' data record the data
their Creates bind. -/
theorem wellFormed_createBinding {ns : List Node} (hcons : Consistent ns)
    (hsig : ∀ n ∈ ns, n.signatories ≠ []) (hagree : NodesAgree ns) :
    WellFormed (createBinding ns) ns := by
  have hb : ∀ n ∈ ns, n.Bound (createBinding ns) := fun n hn => by
    -- Every node's contract has a Create: itself, or by consistency.
    have hcr : ∃ x ∈ ns, x.cid = n.cid ∧ x.IsCreate := by
      by_cases hc : n.IsCreate
      · exact ⟨n, hn, rfl, hc⟩
      · exact (hcons n.cid).2 ⟨n, hn, rfl, by cases n <;> simp_all [Node.IsCreate, Node.Uses]⟩
    cases hf : ns.find? (fun x => decide x.IsCreate && x.cid == n.cid) with
    | none =>
      rw [List.find?_eq_none] at hf
      obtain ⟨x, hx, hxc, hxcr⟩ := hcr
      exact absurd (by simp [hxc, hxcr]) (hf x hx)
    | some x =>
      have hx := List.mem_of_find?_eq_some hf
      have hxc : x.cid = n.cid := by
        have := List.find?_some hf; simp at this; exact this.2
      have hag := hagree n hn x hx hxc.symm
      simp only [Node.Bound, createBinding, hf, Node.data]
      exact ⟨hag.1, hag.2.1, hag.2.2.1, hag.2.2.2⟩
  exact ⟨hsig, fun n hn _ => hb n hn, fun n hn _ => hb n hn⟩

/-- **Step 1.6.** Every ledger that well-behaved code reaches is valid for the contract model of
the code, with the binding of its Creates: every node on a contract records the data the
contract was created with. -/
theorem reachable_valid {pkg : Package} (hd : WellBehaved pkg) {s : LedgerState}
    (h : Reachable pkg s) : s.ledger.Valid s.ledger.createBinding (codeModel pkg) := by
  have : LedgerOk (codeModel pkg) ∅ s.ledger s.view := by
    induction h with
    | empty =>
      have : LedgerState.empty.view = ∅ := by
        simp only [LedgerState.view, LedgerState.empty]; rfl
      rw [this]; exact .nil
    | commit _ hc ih =>
      obtain ⟨htx, hl⟩ := commit_txOk hd hc
      rw [hl]; exact ih.snoc htx
  obtain ⟨bind, hv⟩ := (Ledger.validInd_iff _).1 ⟨_, this⟩
  obtain ⟨hcons, hconf, hauth, hwf⟩ := (Ledger.valid_iff bind _ _).1 hv
  exact (Ledger.valid_iff _ _ _).2
    ⟨hcons, hconf, hauth, wellFormed_createBinding hcons hwf.1 hwf.agree⟩

end DamlLean.LF
