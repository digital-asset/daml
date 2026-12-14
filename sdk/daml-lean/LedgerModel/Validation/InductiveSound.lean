/-
The inductive validity of `Inductive.lean` agrees with the propositional one.

Main result: `Ledger.validInd_iff`. A ledger is inductively valid iff it is
valid (LMD:857-867, plus well-formedness).
-/
import LedgerModel.Validation.NodeLevel
import LedgerModel.Basis.Validity

namespace LedgerModel

variable {m : Model}

/-! ## Subactions of each kind of action -/

theorem Action.sub_create {b : Action} {n : CreateNode} : b ⊑ .create n ↔ b = .create n :=
  ⟨fun h => by cases h; rfl, fun h => h ▸ .refl _⟩

theorem Action.sub_fetch {b : Action} {n : FetchNode} : b ⊑ .fetch n ↔ b = .fetch n :=
  ⟨fun h => by cases h; rfl, fun h => h ▸ .refl _⟩

theorem Action.sub_exercise {b : Action} {n : ExerciseNode} {cs : List Action} :
    b ⊑ .exercise n cs ↔ b = .exercise n cs ∨ ∃ c ∈ cs, b ⊑ c := by
  constructor
  · intro h
    cases h with
    | refl => exact .inl rfl
    | consequence hc hb => exact .inr ⟨_, hc, hb⟩
  · rintro (rfl | ⟨c, hc, hb⟩)
    · exact .refl _
    · exact .consequence hc hb

/-- Every subaction of `a` conforms. -/
def Action.AllConform (m : Model) (a : Action) : Prop := ∀ b ⊑ a, b.Conforms m

theorem Action.allConform_exercise {n : ExerciseNode} {cs : List Action} :
    (Action.exercise n cs).AllConform m ↔
      m (.exercise n cs) ∧ ∀ c ∈ cs, c.AllConform m := by
  constructor
  · intro h
    exact ⟨h _ (.refl _), fun c hc b hb => h b (.consequence hc hb)⟩
  · intro ⟨hm, hcs⟩ b hb
    rcases sub_exercise.1 hb with rfl | ⟨c, hc, hb⟩
    · exact hm
    · exact hcs c hc b hb

theorem nodesOk_singleton {s s' : State} {n : Node} : (s ↝*[[n]] s') ↔ (s ↝[n] s') :=
  ⟨fun h => by cases h with | cons hs hr => cases hr; exact hs, fun h => .cons h .nil⟩

/-! ## Decomposition into the node walk, authorization, and conformance -/

mutual
theorem actionOk_iff {ctx : List Party} {s s' : State} (a : Action) :
    (ctx ⊢[m] s ⟶[a] s') ↔
      (s ↝*[a.nodes] s') ∧ a.WellAuthorized ctx ∧ a.AllConform m := by
  match a with
  | .create n =>
    simp only [Action.nodes, nodesOk_singleton]
    constructor
    · intro h
      cases h with
      | create hfresh hsig hauth hm =>
        exact ⟨.create hfresh hsig, ⟨Action.internallyWellAuthorized_create n, hauth⟩,
          fun b hb => Action.sub_create.1 hb ▸ hm⟩
    · intro ⟨hs, hwa, hconf⟩
      cases hs with
      | create hfresh hsig => exact .create hfresh hsig hwa.2 (hconf _ (.refl _))
  | .fetch n =>
    simp only [Action.nodes, nodesOk_singleton]
    constructor
    · intro h
      cases h with
      | fetch hact hm hauth hmod =>
        exact ⟨.fetch hact hm, ⟨Action.internallyWellAuthorized_fetch n, hauth⟩,
          fun b hb => Action.sub_fetch.1 hb ▸ hmod⟩
    · intro ⟨hs, hwa, hconf⟩
      cases hs with
      | fetch hact hm => exact .fetch hact hm hwa.2 (hconf _ (.refl _))
  | .exercise n cs =>
    have ih := txOk_iff (ctx := n.signatories ++ n.actors) (s := s.exercise n) (s' := s') cs
    simp only [Action.nodes]
    rw [Action.allConform_exercise]
    unfold Action.WellAuthorized
    rw [Action.internallyWellAuthorized_exercise]
    constructor
    · intro h
      cases h with
      | exercise hact hm hauth hmod htx =>
        obtain ⟨hns, hcs⟩ := ih.1 htx
        exact ⟨.cons (.exercise hact hm) hns, ⟨fun c hc => (hcs c hc).1, hauth⟩,
          hmod, fun c hc => (hcs c hc).2⟩
    · intro ⟨hns, ⟨hwa, hauth⟩, hmod, hconf⟩
      cases hns with
      | cons hs hrest =>
        cases hs with
        | exercise hact hm =>
          exact .exercise hact hm hauth hmod (ih.2 ⟨hrest, fun c hc => ⟨hwa c hc, hconf c hc⟩⟩)

theorem txOk_iff {ctx : List Party} {s s' : State} (tx : List Action) :
    (ctx ⊢[m] s ⟶*[tx] s') ↔
      (s ↝*[Action.nodesList tx] s') ∧
        ∀ a ∈ tx, a.WellAuthorized ctx ∧ a.AllConform m := by
  match tx with
  | [] =>
    simp only [Action.nodesList, List.not_mem_nil, false_implies, implies_true, and_true]
    exact ⟨fun h => by cases h; exact .nil, fun h => by cases h; exact .nil⟩
  | a :: as =>
    simp only [Action.nodesList, NodesOk.append, List.mem_cons, forall_eq_or_imp]
    constructor
    · intro h
      cases h with
      | cons ha has =>
        obtain ⟨hna, hwa, hca⟩ := (actionOk_iff a).1 ha
        obtain ⟨hnas, has⟩ := (txOk_iff as).1 has
        exact ⟨⟨_, hna, hnas⟩, ⟨hwa, hca⟩, has⟩
    · intro ⟨⟨s₁, hna, hnas⟩, ⟨hwa, hca⟩, has⟩
      exact .cons ((actionOk_iff a).2 ⟨hna, hwa, hca⟩) ((txOk_iff as).2 ⟨hnas, has⟩)
end

theorem ledgerOk_iff {s s' : State} (l : Ledger) :
    (⊢[m] s ⟹[l] s') ↔
      (s ↝*[l.nodes] s') ∧ ∀ cm ∈ l, cm.WellAuthorized ∧ cm.tx.Conforms m := by
  induction l generalizing s with
  | nil =>
    simp only [Ledger.nodes, List.flatMap_nil, List.not_mem_nil, false_implies, implies_true,
      and_true]
    exact ⟨fun h => by cases h; exact .nil, fun h => by cases h; exact .nil⟩
  | cons cm l ih =>
    simp only [Ledger.nodes, List.flatMap_cons, NodesOk.append, List.mem_cons,
      forall_eq_or_imp] at ih ⊢
    have htx := fun s₁ => txOk_iff (m := m) (ctx := cm.requesters) (s := s) (s' := s₁) cm.tx
    constructor
    · intro h
      cases h with
      | @cons _ s₁ _ _ _ htx' hl =>
        obtain ⟨hn, hcs⟩ := (htx _).1 htx'
        obtain ⟨hnl, hl⟩ := ih.1 hl
        exact ⟨⟨s₁, hn, hnl⟩, ⟨fun a ha => (hcs a ha).1, fun a ha => (hcs a ha).2⟩, hl⟩
    · intro ⟨⟨s₁, hn, hnl⟩, ⟨hwa, hconf⟩, hl⟩
      exact .cons ((htx _).2 ⟨hn, fun a ha => ⟨hwa a ha, hconf a ha⟩⟩) (ih.2 ⟨hnl, hl⟩)

/-! ## Main result -/

/-- Inductive validity is validity (for all parties) for some contract
binding: the walk checks agreement between nodes, not a given binding. -/
theorem Ledger.validInd_iff (l : Ledger) : l.ValidInd m ↔ ∃ bind, l.Valid bind m := by
  unfold Ledger.ValidInd
  simp only [ledgerOk_iff]
  constructor
  · intro ⟨s', hn, hcm⟩
    obtain ⟨hcons, hsig, hagree⟩ := (nodesOk_empty_iff _).1 ⟨s', hn⟩
    obtain ⟨bind, hwf⟩ := (exists_wellFormed_iff _).2 ⟨hsig, hagree⟩
    exact ⟨bind, (Ledger.valid_iff bind m l).2
      ⟨hcons, fun cm hcm' => (hcm cm hcm').2, fun cm hcm' => (hcm cm hcm').1, hwf⟩⟩
  · intro ⟨bind, hv⟩
    obtain ⟨hcons, hconf, hwa, hwf⟩ := (Ledger.valid_iff bind m l).1 hv
    obtain ⟨s', hn⟩ := (nodesOk_empty_iff _).2 ⟨hcons, hwf.1, hwf.agree⟩
    exact ⟨s', hn, fun cm hcm => ⟨hwa cm hcm, hconf cm hcm⟩⟩

end LedgerModel
