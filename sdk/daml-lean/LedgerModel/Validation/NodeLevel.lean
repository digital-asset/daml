/-
Node level: consistency and well-formedness as a walk over nodes.

`NodesOk` walks a list of nodes in execution order with the state of
`Inductive.lean`. Main result: `nodesOk_empty_iff`, the walk from the empty
state succeeds iff the nodes are consistent and well-formed. The proof goes
through `Cond`, a pairwise restatement of the index-based definitions.
-/
import LedgerModel.Validation.Inductive
import LedgerModel.Basis.Consistency

namespace LedgerModel

theorem Node.not_isCreate_of_uses {n : Node} (h : n.Uses) : ¬ n.IsCreate := by
  cases n <;> simp_all [Node.Uses, Node.IsCreate]

/-! ## The walk -/

section
-- Forward references, so that the rules can use the notation.
set_option hygiene false
local notation:50 s:51 " ↝[" n "] " t:51 => NodeStep s n t
local notation:50 s:51 " ↝*[" ns "] " t:51 => NodesOk s ns t

/-- `s ↝[n] s'`: one node, with the same checks as `ActionOk` minus
authorization and conformance. -/
inductive NodeStep : State → Node → State → Prop
  | create {s : State} {n : CreateNode} :
      s.created n.cid = false → n.signatories ≠ [] → (s ↝[.create n] s.create n)
  | fetch {s : State} {info : ContractInfo} {n : FetchNode} :
      s.active n.cid = some info → info.Matches (.fetch n) → (s ↝[.fetch n] s)
  | exercise {s : State} {info : ContractInfo} {n : ExerciseNode} :
      s.active n.cid = some info → info.Matches (.exercise n) →
      (s ↝[.exercise n] s.exercise n)

/-- `s ↝*[ns] s'`: the nodes in sequence. -/
inductive NodesOk : State → List Node → State → Prop
  | nil {s : State} : (s ↝*[[]] s)
  | cons {s s₁ s₂ : State} {n : Node} {ns : List Node} :
      (s ↝[n] s₁) → (s₁ ↝*[ns] s₂) → (s ↝*[n :: ns] s₂)

end

@[inherit_doc] notation:50 s:51 " ↝[" n "] " t:51 => NodeStep s n t
@[inherit_doc] notation:50 s:51 " ↝*[" ns "] " t:51 => NodesOk s ns t

theorem NodesOk.append {s s₂ : State} {xs ys : List Node} :
    (s ↝*[xs ++ ys] s₂) ↔ ∃ s₁, (s ↝*[xs] s₁) ∧ (s₁ ↝*[ys] s₂) := by
  induction xs generalizing s with
  | nil => exact ⟨fun h => ⟨s, .nil, h⟩, fun ⟨_, h₁, h₂⟩ => by cases h₁; exact h₂⟩
  | cons x xs ih =>
    constructor
    · intro h
      cases h with
      | cons hx hrest =>
        obtain ⟨s₁, h₁, h₂⟩ := ih.1 hrest
        exact ⟨s₁, .cons hx h₁, h₂⟩
    · intro ⟨s₁, h₁, h₂⟩
      cases h₁ with
      | cons hx hrest => exact .cons hx (ih.2 ⟨s₁, hrest, h₂⟩)

/-! ## Pairwise restatement -/

/-- Two nodes in execution order on the same contract: the later one is not a
Create, the earlier one does not consume, and they agree on the contract data. -/
def NodeRel (n₁ n₂ : Node) : Prop :=
  n₁.cid = n₂.cid →
    ¬ n₂.IsCreate ∧ ¬ n₁.Consumes ∧
    n₁.templateId = n₂.templateId ∧ n₁.signatories =ₛ n₂.signatories ∧ n₁.arg = n₂.arg ∧
      n₁.observers =ₛ n₂.observers

def Cond (ns : List Node) : Prop :=
  ns.Pairwise NodeRel ∧ (∀ n ∈ ns, n.signatories ≠ []) ∧
    ∀ n ∈ ns, n.Uses → ∃ x ∈ ns, x.cid = n.cid ∧ x.IsCreate

theorem pairwise_mem_cases {α : Type} {R : α → α → Prop} {l : List α} (h : l.Pairwise R)
    {a b : α} (ha : a ∈ l) (hb : b ∈ l) : a = b ∨ R a b ∨ R b a := by
  induction l with
  | nil => cases ha
  | cons x xs ih =>
    rw [List.pairwise_cons] at h
    rcases List.mem_cons.1 ha with rfl | ha' <;> rcases List.mem_cons.1 hb with rfl | hb'
    · exact .inl rfl
    · exact .inr (.inl (h.1 _ hb'))
    · exact .inr (.inr (h.1 _ ha'))
    · exact ih h.2 ha' hb'

theorem Cond.agree {ns : List Node} (h : Cond ns) {a b : Node} (ha : a ∈ ns) (hb : b ∈ ns)
    (hc : a.cid = b.cid) :
    a.templateId = b.templateId ∧ a.signatories =ₛ b.signatories ∧ a.arg = b.arg ∧
      a.observers =ₛ b.observers := by
  rcases pairwise_mem_cases h.1 ha hb with rfl | hab | hba
  · exact ⟨rfl, .refl _, rfl, .refl _⟩
  · exact (hab hc).2.2
  · have := hba hc.symm
    exact ⟨this.2.2.1.symm, this.2.2.2.1.symm, this.2.2.2.2.1.symm, this.2.2.2.2.2.symm⟩

/-- The pairwise restatement agrees with the index-based definitions. -/
theorem cond_iff (ns : List Node) :
    Cond ns ↔ Consistent ns ∧ (∀ n ∈ ns, n.signatories ≠ []) ∧ NodesAgree ns := by
  constructor
  · intro h
    refine ⟨fun c => ⟨?_, ?_⟩, h.2.1, fun a ha b hb hc => h.agree ha hb hc⟩
    · intro i j hi hj hij hic hjc
      rcases Nat.lt_or_gt_of_ne hij with hlt | hgt
      · exact ⟨fun _ => hlt, fun _ => hlt⟩
      · have := List.pairwise_iff_getElem.1 h.1 j i hj hi hgt (hjc.trans hic.symm)
        exact ⟨fun h' => by simp [this.1] at h', fun h' => by simp [this.2.1] at h'⟩
    · intro ⟨n, hn, hnc, hu⟩
      obtain ⟨x, hx, hxc, hxcr⟩ := h.2.2 n hn hu
      exact ⟨x, hx, hxc.trans hnc, hxcr⟩
  · intro ⟨hcons, hsig, hagree⟩
    refine ⟨List.pairwise_iff_getElem.2 fun i j hi hj hlt hc => ?_, hsig, fun n hn hu => ?_⟩
    · have hic := (hcons ns[i].cid).1 j i hj hi (Nat.ne_of_gt hlt) hc.symm rfl
      exact ⟨fun h' => absurd (hic.1 h') (Nat.lt_asymm hlt),
        fun h' => absurd (hic.2 h') (Nat.lt_asymm hlt),
        hagree _ (List.getElem_mem hi) _ (List.getElem_mem hj) hc⟩
    · exact (hcons n.cid).2 ⟨n, hn, rfl, hu⟩

theorem cond_snoc {ps : List Node} {n : Node} :
    Cond (ps ++ [n]) ↔
      Cond ps ∧ (∀ a ∈ ps, NodeRel a n) ∧ n.signatories ≠ [] ∧
        (n.Uses → ∃ x ∈ ps, x.cid = n.cid ∧ x.IsCreate) := by
  simp only [Cond, List.pairwise_append, List.pairwise_singleton, List.mem_append,
    List.mem_singleton, true_and]
  constructor
  · intro ⟨⟨hp, hpn⟩, hsig, hcr⟩
    refine ⟨⟨hp, fun x hx => hsig x (.inl hx), fun y hy hu => ?_⟩,
      fun a ha => hpn a ha n rfl, hsig n (.inr rfl), fun hu => ?_⟩
    · obtain ⟨x, hx, hxc, hxcr⟩ := hcr y (.inl hy) hu
      rcases hx with hx | rfl
      · exact ⟨x, hx, hxc, hxcr⟩
      · have := (hpn y hy x rfl hxc.symm).1
        simp [this] at hxcr
    · obtain ⟨x, hx, hxc, hxcr⟩ := hcr n (.inr rfl) hu
      rcases hx with hx | rfl
      · exact ⟨x, hx, hxc, hxcr⟩
      · simp [Node.not_isCreate_of_uses hu] at hxcr
  · intro ⟨⟨hp, hsig, hcr⟩, hpn, hnsig, hncr⟩
    refine ⟨⟨hp, fun a ha b hb => hb ▸ hpn a ha⟩, fun x hx => ?_, fun y hy hu => ?_⟩
    · rcases hx with hx | rfl
      · exact hsig x hx
      · exact hnsig
    · rcases hy with hy | rfl
      · obtain ⟨x, hx, h⟩ := hcr y hy hu
        exact ⟨x, .inl hx, h⟩
      · obtain ⟨x, hx, h⟩ := hncr hu
        exact ⟨x, .inl hx, h⟩

theorem Cond.prefix {xs ys : List Node} (h : Cond (xs ++ ys)) : Cond xs := by
  obtain ⟨hp, hsig, hcr⟩ := h
  rw [List.pairwise_append] at hp
  refine ⟨hp.1, fun x hx => hsig x (List.mem_append_left _ hx), fun n hn hu => ?_⟩
  obtain ⟨x, hx, hxc, hxcr⟩ := hcr n (List.mem_append_left _ hn) hu
  rcases List.mem_append.1 hx with hx | hx
  · exact ⟨x, hx, hxc, hxcr⟩
  · have := (hp.2.2 n hn x hx hxc.symm).1
    simp [this] at hxcr

/-! ## The state after a prefix -/

/-- `s` is the state after walking the nodes `ps`. -/
structure Inv (ps : List Node) (s : State) : Prop where
  cond : Cond ps
  created : ∀ c, s.created c = true ↔ ∃ x ∈ ps, x.cid = c ∧ x.IsCreate
  active_some : ∀ c info, s.active c = some info →
    (∃ x ∈ ps, x.cid = c ∧ x.IsCreate ∧ x.templateId = info.templateId ∧
      x.signatories = info.signatories ∧ x.arg = info.arg ∧ x.observers = info.observers) ∧
    ∀ y ∈ ps, y.cid = c → ¬ y.Consumes
  active_none : ∀ c, s.active c = none → (∃ x ∈ ps, x.cid = c ∧ x.IsCreate) →
    ∃ y ∈ ps, y.cid = c ∧ y.Consumes

theorem Inv.empty : Inv [] ∅ where
  cond := ⟨.nil, by simp, by simp⟩
  created := by simp
  active_some := by simp
  active_none := by simp

/-- A node that uses a contract can be appended iff the contract is active and
the node agrees with its data. -/
theorem Inv.use_iff {ps : List Node} {s : State} (hinv : Inv ps s) {n : Node}
    (hu : n.Uses) :
    ((∀ a ∈ ps, NodeRel a n) ∧ n.signatories ≠ [] ∧
        ∃ x ∈ ps, x.cid = n.cid ∧ x.IsCreate) ↔
      ∃ info, s.active n.cid = some info ∧ info.Matches n := by
  constructor
  · intro ⟨hrel, _, hcr⟩
    cases hact : s.active n.cid with
    | none =>
      obtain ⟨y, hy, hyc, hycons⟩ := hinv.active_none _ hact hcr
      simp [(hrel y hy hyc).2.1] at hycons
    | some info =>
      obtain ⟨⟨x, hx, hxc, _, hxt, hxs, hxa, hxo⟩, _⟩ := hinv.active_some _ _ hact
      have := hrel x hx hxc
      exact ⟨info, rfl, hxt ▸ this.2.2.1, hxs ▸ this.2.2.2.1, hxa ▸ this.2.2.2.2.1,
        hxo ▸ this.2.2.2.2.2⟩
  · intro ⟨info, hact, hmt, hms, hma, hmo⟩
    obtain ⟨⟨x, hx, hxc, hxcr, hxt, hxs, hxa, hxo⟩, hnc⟩ := hinv.active_some _ _ hact
    refine ⟨fun a ha hac => ?_, ?_, ⟨x, hx, hxc, hxcr⟩⟩
    · have hag := hinv.cond.agree ha hx (hac.trans hxc.symm)
      exact ⟨Node.not_isCreate_of_uses hu, hnc a ha hac,
        hag.1.trans (hxt.trans hmt), hag.2.1.trans (hxs ▸ hms), hag.2.2.1.trans (hxa.trans hma),
        hag.2.2.2.trans (hxo ▸ hmo)⟩
    · exact (hxs ▸ hms).ne_nil (hinv.cond.2.1 x hx)

/-- A Create can be appended iff its contract ID is fresh. -/
theorem Inv.create_iff {ps : List Node} {s : State} (hinv : Inv ps s) (n : CreateNode) :
    (∀ a ∈ ps, NodeRel a (.create n)) ↔ s.created n.cid = false := by
  constructor
  · intro hrel
    refine Bool.eq_false_iff.2 fun h => ?_
    obtain ⟨x, hx, hxc, _⟩ := (hinv.created _).1 h
    have := (hrel x hx hxc).1
    simp [Node.IsCreate] at this
  · intro hfresh a ha hac
    exfalso
    -- `a` is on the fresh contract, so a Create on it precedes it in `ps`.
    have : ∃ x ∈ ps, x.cid = n.cid ∧ x.IsCreate := by
      by_cases ha' : a.IsCreate
      · exact ⟨a, ha, hac, ha'⟩
      · obtain ⟨x, hx, hxc, hxcr⟩ := hinv.cond.2.2 a ha (by cases a <;> simp_all [Node.Uses, Node.IsCreate])
        exact ⟨x, hx, hxc.trans hac, hxcr⟩
    simp [(hinv.created _).2 this] at hfresh

theorem Inv.step_iff {ps : List Node} {s : State} (hinv : Inv ps s) (n : Node) :
    Cond (ps ++ [n]) ↔ ∃ s₁, (s ↝[n] s₁) := by
  rw [cond_snoc]
  cases n with
  | create n =>
    simp only [Node.Uses, false_implies, and_true]
    constructor
    · intro ⟨_, hrel, hsig⟩
      exact ⟨_, .create ((hinv.create_iff n).1 hrel) hsig⟩
    · intro ⟨_, hs⟩
      cases hs with
      | create hfresh hsig => exact ⟨hinv.cond, (hinv.create_iff n).2 hfresh, hsig⟩
  | fetch n =>
    have := hinv.use_iff (n := .fetch n) trivial
    simp only [Node.Uses, true_implies]
    constructor
    · intro ⟨_, h⟩
      obtain ⟨info, hact, hm⟩ := this.1 h
      exact ⟨_, .fetch hact hm⟩
    · intro ⟨_, hs⟩
      cases hs with
      | fetch hact hm => exact ⟨hinv.cond, this.2 ⟨_, hact, hm⟩⟩
  | exercise n =>
    have := hinv.use_iff (n := .exercise n) trivial
    simp only [Node.Uses, true_implies]
    constructor
    · intro ⟨_, h⟩
      obtain ⟨info, hact, hm⟩ := this.1 h
      exact ⟨_, .exercise hact hm⟩
    · intro ⟨_, hs⟩
      cases hs with
      | exercise hact hm => exact ⟨hinv.cond, this.2 ⟨_, hact, hm⟩⟩

theorem Inv.step {ps : List Node} {s s₁ : State} {n : Node} (hinv : Inv ps s)
    (hs : s ↝[n] s₁) : Inv (ps ++ [n]) s₁ := by
  have hc : Cond (ps ++ [n]) := (hinv.step_iff n).2 ⟨_, hs⟩
  have hrel := (cond_snoc.1 hc).2.1
  -- Facts that hold in every case, for nodes from `ps`.
  have lift_some : ∀ c info, s.active c = some info → n.cid ≠ c ∨ ¬ n.Consumes →
      (∃ x ∈ ps ++ [n], x.cid = c ∧ x.IsCreate ∧ x.templateId = info.templateId ∧
        x.signatories = info.signatories ∧ x.arg = info.arg ∧ x.observers = info.observers) ∧
      ∀ y ∈ ps ++ [n], y.cid = c → ¬ y.Consumes := by
    intro c info hact hn
    obtain ⟨⟨x, hx, h⟩, hnc⟩ := hinv.active_some c info hact
    refine ⟨⟨x, List.mem_append_left _ hx, h⟩, fun y hy hyc => ?_⟩
    rcases List.mem_append.1 hy with hy | hy
    · exact hnc y hy hyc
    · rw [List.mem_singleton.1 hy] at hyc ⊢
      rcases hn with hn | hn
      · exact absurd hyc hn
      · exact hn
  have lift_none : ∀ c, s.active c = none → ¬ n.IsCreate →
      (∃ x ∈ ps ++ [n], x.cid = c ∧ x.IsCreate) →
      ∃ y ∈ ps ++ [n], y.cid = c ∧ y.Consumes := by
    intro c hact hn ⟨x, hx, hxc, hxcr⟩
    rcases List.mem_append.1 hx with hx | hx
    · obtain ⟨y, hy, h⟩ := hinv.active_none c hact ⟨x, hx, hxc, hxcr⟩
      exact ⟨y, List.mem_append_left _ hy, h⟩
    · rw [List.mem_singleton.1 hx] at hxcr
      simp [hn] at hxcr
  have lift_created : ¬ n.IsCreate →
      ∀ c, s.created c = true ↔ ∃ x ∈ ps ++ [n], x.cid = c ∧ x.IsCreate := by
    intro hn c
    rw [hinv.created c]
    constructor
    · intro ⟨x, hx, h⟩
      exact ⟨x, List.mem_append_left _ hx, h⟩
    · intro ⟨x, hx, hxc, hxcr⟩
      rcases List.mem_append.1 hx with hx | hx
      · exact ⟨x, hx, hxc, hxcr⟩
      · rw [List.mem_singleton.1 hx] at hxcr
        simp [hn] at hxcr
  cases hs with
  | @create n hfresh _ =>
    -- No node in `ps` is on the fresh contract.
    have hnone : ∀ y ∈ ps, y.cid ≠ n.cid := fun y hy hyc => by
      have := (hrel y hy hyc).1
      simp [Node.IsCreate] at this
    refine ⟨hc, fun c => ?_, fun c info hact => ?_, fun c hact => ?_⟩
    · simp only [State.create, Bool.or_eq_true, beq_iff_eq, hinv.created c]
      constructor
      · rintro (rfl | ⟨x, hx, h⟩)
        · exact ⟨_, List.mem_append_right _ (List.mem_singleton_self _), rfl, trivial⟩
        · exact ⟨x, List.mem_append_left _ hx, h⟩
      · rintro ⟨x, hx, hxc, hxcr⟩
        rcases List.mem_append.1 hx with hx | hx
        · exact .inr ⟨x, hx, hxc, hxcr⟩
        · rw [List.mem_singleton.1 hx] at hxc
          exact .inl hxc.symm
    · simp only [State.create] at hact
      split at hact
      · next hcn =>
        cases hact
        refine ⟨⟨_, List.mem_append_right _ (List.mem_singleton_self _), hcn.symm, trivial, rfl, rfl, rfl, rfl⟩,
          fun y hy hyc => ?_⟩
        rcases List.mem_append.1 hy with hy | hy
        · exact absurd (hyc.trans hcn) (hnone y hy)
        · rw [List.mem_singleton.1 hy]; exact fun h => h
      · next hcn => exact lift_some c info hact (.inl fun h => hcn h.symm)
    · simp only [State.create] at hact
      split at hact
      · cases hact
      · next hcn =>
        intro ⟨x, hx, hxc, hxcr⟩
        rcases List.mem_append.1 hx with hx | hx
        · obtain ⟨y, hy, h⟩ := hinv.active_none c hact ⟨x, hx, hxc, hxcr⟩
          exact ⟨y, List.mem_append_left _ hy, h⟩
        · rw [List.mem_singleton.1 hx] at hxc
          exact absurd hxc.symm hcn
  | fetch hact _ =>
    exact ⟨hc, lift_created id, fun c info h => lift_some c info h (.inr id),
      fun c h => lift_none c h id⟩
  | @exercise _ n hact _ =>
    cases hk : n.kind with
    | nonconsuming =>
      have hs : s.exercise n = s := by simp [State.exercise, hk]
      have hcons : ¬ (Node.exercise n).Consumes := by simp [Node.Consumes, hk]
      rw [hs]
      exact ⟨hc, lift_created id, fun c info h => lift_some c info h (.inr hcons),
        fun c h => lift_none c h id⟩
    | consuming =>
      have hs : s.exercise n = s.archive n.cid := by simp [State.exercise, hk]
      have hcons : (Node.exercise n).Consumes := by simp [Node.Consumes, hk]
      rw [hs]
      refine ⟨hc, lift_created id, fun c info h => ?_, fun c h => ?_⟩
      · simp only [State.archive] at h
        split at h
        · cases h
        · next hcn => exact lift_some c info h (.inl fun h' => hcn h'.symm)
      · simp only [State.archive] at h
        split at h
        · next hcn =>
          intro _
          exact ⟨_, List.mem_append_right _ (List.mem_singleton_self _), hcn.symm, hcons⟩
        · exact lift_none c h id

theorem nodesOk_iff {ns ps : List Node} {s : State} (hinv : Inv ps s) :
    (∃ s', (s ↝*[ns] s')) ↔ Cond (ps ++ ns) := by
  induction ns generalizing ps s with
  | nil => exact ⟨fun _ => by simpa using hinv.cond, fun _ => ⟨s, .nil⟩⟩
  | cons n ns ih =>
    constructor
    · intro ⟨s', h⟩
      cases h with
      | cons hs hrest =>
        have := (ih (hinv.step hs)).1 ⟨s', hrest⟩
        simpa using this
    · intro h
      have hpre : Cond (ps ++ [n]) := Cond.prefix (ys := ns) (by simpa using h)
      obtain ⟨s₁, hs⟩ := (hinv.step_iff n).1 hpre
      obtain ⟨s', hrest⟩ := (ih (hinv.step hs)).2 (by simpa using h)
      exact ⟨s', .cons hs hrest⟩

/-- The walk from the empty state succeeds iff the nodes are consistent, name
signatories, and agree on the data of their contracts. -/
theorem nodesOk_empty_iff (ns : List Node) :
    (∃ s', (∅ ↝*[ns] s')) ↔
      Consistent ns ∧ (∀ n ∈ ns, n.signatories ≠ []) ∧ NodesAgree ns := by
  rw [nodesOk_iff Inv.empty, List.nil_append, cond_iff]

end LedgerModel
