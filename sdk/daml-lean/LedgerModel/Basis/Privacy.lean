/-
Privacy (LMD:918-1044): informees and projection.
-/
import LedgerModel.Basis.Structure

namespace LedgerModel

/-! ## Informees (LMD:924-946) -/

/-- The informees of a node (LMD:936-943): signatories and contract observers
of a Create; signatories, contract observers, actors and choice observers of a
consuming Exercise; the same without contract observers for a non-consuming
Exercise; signatories and actors of a Fetch. -/
def Node.informees : Node → List Party
  | .create n => n.signatories ++ n.observers
  | .exercise n =>
    match n.kind with
    | .consuming => n.signatories ++ n.observers ++ n.actors ++ n.choiceObservers
    | .nonconsuming => n.signatories ++ n.actors ++ n.choiceObservers
  | .fetch n => n.signatories ++ n.actors

/-- `P` contains an informee of `n` (LMD:999: "`P` contains at least one of
the informees"). -/
def Node.HasInformeeIn (P : Party → Prop) (n : Node) : Prop := ∃ p ∈ n.informees, P p

instance (P : Party → Prop) [DecidablePred P] (n : Node) : Decidable (n.HasInformeeIn P) :=
  inferInstanceAs (Decidable (∃ p ∈ n.informees, P p))

/-- The informees of an action are those of its root node (LMD:952). -/
def Action.informees (a : Action) : List Party := a.root.informees

/-- `P` contains an informee of `a`. -/
def Action.HasInformeeIn (P : Party → Prop) (a : Action) : Prop := a.root.HasInformeeIn P

instance (P : Party → Prop) [DecidablePred P] (a : Action) : Decidable (a.HasInformeeIn P) :=
  inferInstanceAs (Decidable (a.root.HasInformeeIn P))

/-! ## Projection (LMD:969-1044) -/

section
variable (P : Party → Prop) [DecidablePred P]

mutual
/-- The projection of an action for `P`, as a transaction (LMD:996-1001):
keep the action if `P` contains one of its informees; else replace it by the
projection of its consequences. -/
def Action.project : Action → Transaction
  | .create n => if (Action.create n).HasInformeeIn P then [.create n] else []
  | .fetch n => if (Action.fetch n).HasInformeeIn P then [.fetch n] else []
  | .exercise n cs =>
    if (Action.exercise n cs).HasInformeeIn P then [.exercise n cs] else Action.projectList cs

def Action.projectList : List Action → Transaction
  | [] => []
  | a :: as => Action.project a ++ Action.projectList as
end

/-- The projection of a transaction for `P` (LMD:996-1001). -/
def Transaction.project (tx : Transaction) : Transaction := Action.projectList P tx

/-- An update in a ledger projection: the update ID is retained, the
requesters are not (LMD:1019, LMD:1024). -/
structure ProjectedUpdate where
  updateId : String
  tx : Transaction

/-- The projection of a ledger for `P` (LMD:1017-1020): project each
transaction, retain the update ID, and remove updates with empty
transactions. -/
def Ledger.project (l : Ledger) : List ProjectedUpdate :=
  l.filterMap fun cm =>
    match cm.tx.project P with
    | [] => none
    | tx => some ⟨cm.updateId, tx⟩

end

/-! ## Properties -/

variable {P Q : Party → Prop} [DecidablePred P] [DecidablePred Q]

theorem Action.projectList_append (xs ys : List Action) :
    Action.projectList P (xs ++ ys) = Action.projectList P xs ++ Action.projectList P ys := by
  induction xs with
  | nil => rfl
  | cons a as ih => simp only [List.cons_append, Action.projectList, ih, List.append_assoc]

omit [DecidablePred P] [DecidablePred Q] in
theorem Action.HasInformeeIn.mono (hPQ : ∀ p, P p → Q p) {a : Action} (h : a.HasInformeeIn P) :
    a.HasInformeeIn Q :=
  let ⟨p, hp, hPp⟩ := h
  ⟨p, hp, hPQ p hPp⟩

mutual
theorem Action.project_absorb (hPQ : ∀ p, P p → Q p) :
    ∀ a : Action, Action.projectList P (Action.project Q a) = Action.project P a
  | .create n => by
    by_cases hQ : (Action.create n).HasInformeeIn Q
    · simp [Action.project, Action.projectList, hQ]
    · have hP : ¬ (Action.create n).HasInformeeIn P := fun h => hQ (h.mono hPQ)
      simp [Action.project, Action.projectList, hQ, hP]
  | .fetch n => by
    by_cases hQ : (Action.fetch n).HasInformeeIn Q
    · simp [Action.project, Action.projectList, hQ]
    · have hP : ¬ (Action.fetch n).HasInformeeIn P := fun h => hQ (h.mono hPQ)
      simp [Action.project, Action.projectList, hQ, hP]
  | .exercise n cs => by
    by_cases hQ : (Action.exercise n cs).HasInformeeIn Q
    · simp [Action.project, Action.projectList, hQ]
    · have hP : ¬ (Action.exercise n cs).HasInformeeIn P := fun h => hQ (h.mono hPQ)
      simp only [Action.project, hQ, hP, ↓reduceIte]
      exact Action.projectList_absorb hPQ cs

theorem Action.projectList_absorb (hPQ : ∀ p, P p → Q p) :
    ∀ tx : List Action, Action.projectList P (Action.projectList Q tx) = Action.projectList P tx
  | [] => rfl
  | a :: as => by
    simp only [Action.projectList, Action.projectList_append]
    rw [Action.project_absorb hPQ a, Action.projectList_absorb hPQ as]
end

/-- **Absorption** (LMD:1009): projecting to `Q ⊇ P` first, then to `P`, is
projecting to `P`. -/
theorem Transaction.project_absorb (hPQ : ∀ p, P p → Q p) (tx : Transaction) :
    (tx.project Q).project P = tx.project P :=
  Action.projectList_absorb hPQ tx

mutual
theorem Action.mem_project : ∀ {a b : Action}, b ∈ Action.project P a → b ⊑ a ∧ b.HasInformeeIn P
  | .create n, b, h => by
    by_cases hP : (Action.create n).HasInformeeIn P
    · simp only [Action.project, hP, ↓reduceIte, List.mem_singleton] at h
      subst h
      exact ⟨.refl _, hP⟩
    · simp [Action.project, hP] at h
  | .fetch n, b, h => by
    by_cases hP : (Action.fetch n).HasInformeeIn P
    · simp only [Action.project, hP, ↓reduceIte, List.mem_singleton] at h
      subst h
      exact ⟨.refl _, hP⟩
    · simp [Action.project, hP] at h
  | .exercise n cs, b, h => by
    by_cases hP : (Action.exercise n cs).HasInformeeIn P
    · simp only [Action.project, hP, ↓reduceIte, List.mem_singleton] at h
      subst h
      exact ⟨.refl _, hP⟩
    · simp only [Action.project, hP, ↓reduceIte] at h
      obtain ⟨c, hc, hb, hbP⟩ := Action.mem_projectList h
      exact ⟨.consequence hc hb, hbP⟩

theorem Action.mem_projectList : ∀ {tx : List Action} {b : Action},
    b ∈ Action.projectList P tx → ∃ a ∈ tx, b ⊑ a ∧ b.HasInformeeIn P
  | [], b, h => by simp [Action.projectList] at h
  | a :: as, b, h => by
    simp only [Action.projectList, List.mem_append] at h
    rcases h with h | h
    · obtain ⟨hb, hbP⟩ := Action.mem_project h
      exact ⟨a, List.mem_cons_self .., hb, hbP⟩
    · obtain ⟨c, hc, hb, hbP⟩ := Action.mem_projectList h
      exact ⟨c, List.mem_cons_of_mem _ hc, hb, hbP⟩
end

/-- Every root action of a projection is a subaction of a root action of the
transaction, and `P` contains one of its informees. -/
theorem Transaction.mem_project {tx : Transaction} {b : Action} (h : b ∈ tx.project P) :
    ∃ a ∈ tx, b ⊑ a ∧ b.HasInformeeIn P :=
  Action.mem_projectList h

theorem Action.project_sub_projectList {a : Action} {cs : List Action} (ha : a ∈ cs)
    {c : Action} (hc : c ∈ Action.project P a) : c ∈ Action.projectList P cs := by
  induction cs with
  | nil => cases ha
  | cons d ds ih =>
    simp only [Action.projectList, List.mem_append]
    rcases List.mem_cons.1 ha with rfl | ha
    · exact .inl hc
    · exact .inr (ih ha)

theorem Action.sub_project {a b : Action} (hb : b ⊑ a) (hbP : b.HasInformeeIn P) :
    ∃ c ∈ Action.project P a, b ⊑ c := by
  induction hb with
  | refl =>
    refine ⟨b, ?_, .refl _⟩
    cases b <;> simp [Action.project, hbP]
  | @consequence c n cs hc hbc ih =>
    by_cases hP : (Action.exercise n cs).HasInformeeIn P
    · exact ⟨Action.exercise n cs, by simp [Action.project, hP], .consequence hc hbc⟩
    · obtain ⟨d, hd, hbd⟩ := ih
      refine ⟨d, ?_, hbd⟩
      simp only [Action.project, hP, ↓reduceIte]
      exact Action.project_sub_projectList hc hd

/-- Every subaction with an informee in `P` is part of the projection to `P`:
it is a subaction of one of the projection's root actions. -/
theorem Transaction.sub_project {tx : Transaction} {a b : Action} (ha : a ∈ tx) (hb : b ⊑ a)
    (hbP : b.HasInformeeIn P) : ∃ c ∈ tx.project P, b ⊑ c := by
  obtain ⟨c, hc, hbc⟩ := Action.sub_project hb hbP
  exact ⟨c, Action.project_sub_projectList ha hc, hbc⟩

end LedgerModel
