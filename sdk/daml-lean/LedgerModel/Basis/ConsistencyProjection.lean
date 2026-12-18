/-
Consistency and projection (LMD:517-602): projections preserve consistency
for stakeholders, and signatories check consistency on projections.

The argument of LMD:533-540: the nodes of a projection are a sublist of the
nodes of the original, in the same execution order, and the projection to `P`
keeps every node with an informee in `P`. Internal consistency for a contract
depends only on the relative order of the nodes on that contract.
-/
import LedgerModel.Basis.Consistency
import LedgerModel.Basis.Privacy
import LedgerModel.Basis.WellFormedness

namespace LedgerModel

/-! ## Internal consistency on lists of nodes -/

section
variable {cid : ContractId}

theorem internallyConsistentFor_nil : InternallyConsistentFor [] cid := by
  intro i _ hi; simp at hi

/-- Internal consistency, one node at a time: the first node `n` on `cid` comes
before every other node on `cid`, so none of them is a Create, and `n` does
not consume `cid`. -/
theorem internallyConsistentFor_cons {n : Node} {ns : List Node} :
    InternallyConsistentFor (n :: ns) cid ↔
      InternallyConsistentFor ns cid ∧
        (n.cid = cid → ∀ m ∈ ns, m.cid = cid → ¬ m.IsCreate ∧ ¬ n.Consumes) := by
  constructor
  · intro h
    refine ⟨fun i j hi hj hij hci hcj => ?_, fun hn m hm hmc => ?_⟩
    · have := h (i + 1) (j + 1) (by simp; omega) (by simp; omega) (by omega)
        (by simpa using hci) (by simpa using hcj)
      simpa using this
    · obtain ⟨k, hk, rfl⟩ := List.getElem_of_mem hm
      have := h (k + 1) 0 (by simp; omega) (by simp) (by omega) (by simpa using hmc)
        (by simpa using hn)
      simpa using this
  · intro ⟨h, hn⟩ i j hi hj hij hci hcj
    match i, j with
    | 0, 0 => exact absurd rfl hij
    | 0, _ + 1 => exact ⟨fun _ => by omega, fun _ => by omega⟩
    | i + 1, 0 =>
      have := hn (by simpa using hcj) _ (List.getElem_mem (by simp at hi; omega))
        (by simpa using hci)
      exact ⟨fun hc => absurd (by simpa using hc) this.1,
        fun hc => absurd (by simpa using hc) this.2⟩
    | i + 1, j + 1 =>
      have := h i j (by simp at hi; omega) (by simp at hj; omega) (by omega)
        (by simpa using hci) (by simpa using hcj)
      simp only [List.getElem_cons_succ]
      exact ⟨fun hc => by have := this.1 hc; omega, fun hc => by have := this.2 hc; omega⟩

/-- Internal consistency carries over to sublists, as their execution order is
the restriction of the original one (LMD:533-538). -/
theorem InternallyConsistentFor.sublist {ns₁ ns₂ : List Node} (hs : ns₁.Sublist ns₂)
    (h : InternallyConsistentFor ns₂ cid) : InternallyConsistentFor ns₁ cid := by
  induction hs with
  | slnil => exact h
  | cons _ _ ih => exact ih (internallyConsistentFor_cons.1 h).1
  | cons_cons _ hs ih =>
    have ⟨h₁, h₂⟩ := internallyConsistentFor_cons.1 h
    exact internallyConsistentFor_cons.2
      ⟨ih h₁, fun hn m hm hmc => h₂ hn m (hs.subset hm) hmc⟩

/-- Internal consistency for `cid` depends only on the nodes on `cid`. -/
theorem internallyConsistentFor_filter (ns : List Node) :
    InternallyConsistentFor ns cid ↔
      InternallyConsistentFor (ns.filter fun n => n.cid == cid) cid := by
  induction ns with
  | nil => simp
  | cons n ns ih =>
    by_cases hn : n.cid = cid
    · rw [List.filter_cons_of_pos (by simpa using hn), internallyConsistentFor_cons,
        internallyConsistentFor_cons, ← ih]
      simp only [List.mem_filter, beq_iff_eq, and_imp]
      exact and_congr_right fun _ => imp_congr_right fun _ =>
        ⟨fun h m hm hmc _ => h m hm hmc, fun h m hm hmc => h m hm hmc hmc⟩
    · rw [List.filter_cons_of_neg (by simpa using hn), internallyConsistentFor_cons, ← ih]
      exact ⟨fun h => h.1, fun h => ⟨h, fun hc => absurd hc hn⟩⟩

/-- Two lists with the same nodes on `cid`, in the same order, are internally
consistent for `cid` alike. -/
theorem internallyConsistentFor_congr {ns₁ ns₂ : List Node}
    (h : (ns₁.filter fun n => n.cid == cid) = ns₂.filter fun n => n.cid == cid) :
    InternallyConsistentFor ns₁ cid ↔ InternallyConsistentFor ns₂ cid := by
  rw [internallyConsistentFor_filter ns₁, internallyConsistentFor_filter ns₂, h]

end

/-! ## Nodes of projections -/

theorem Action.nodesList_append (xs ys : List Action) :
    Action.nodesList (xs ++ ys) = Action.nodesList xs ++ Action.nodesList ys := by
  induction xs with
  | nil => rfl
  | cons a as ih => simp only [List.cons_append, Action.nodesList, ih, List.append_assoc]

section
variable {P : Party → Prop} [DecidablePred P]

mutual
/-- The nodes of a projection are a sublist of the original nodes. -/
theorem Action.project_nodes_sublist :
    ∀ a : Action, (Action.nodesList (Action.project P a)).Sublist a.nodes
  | .create n => by
    by_cases hP : (Action.create n).HasInformeeIn P <;>
      simp [Action.project, Action.nodesList, Action.nodes, hP]
  | .fetch n => by
    by_cases hP : (Action.fetch n).HasInformeeIn P <;>
      simp [Action.project, Action.nodesList, Action.nodes, hP]
  | .exercise n cs => by
    by_cases hP : (Action.exercise n cs).HasInformeeIn P
    · simp [Action.project, Action.nodesList, hP]
    · simp only [Action.project, hP, ↓reduceIte, Action.nodes]
      exact (Action.projectList_nodes_sublist cs).cons _

theorem Action.projectList_nodes_sublist :
    ∀ cs : List Action, (Action.nodesList (Action.projectList P cs)).Sublist (Action.nodesList cs)
  | [] => .slnil
  | a :: as => by
    simp only [Action.projectList, Action.nodesList_append, Action.nodesList]
    exact (Action.project_nodes_sublist a).append (Action.projectList_nodes_sublist as)
end

variable (q : Node → Bool)

mutual
/-- If every node selected by `q` has an informee in `P`, the projection keeps
all of them, in the same order (LMD:539). -/
theorem Action.project_nodes_filter :
    ∀ a : Action, (∀ n ∈ a.nodes, q n → n.HasInformeeIn P) →
      (Action.nodesList (Action.project P a)).filter q = a.nodes.filter q
  | .create n, h => by
    by_cases hP : (Action.create n).HasInformeeIn P
    · simp [Action.project, Action.nodesList, hP]
    · have : q (.create n) = false := by
        cases hq : q (.create n)
        · rfl
        · exact absurd (h _ (by simp [Action.nodes]) hq) hP
      simp [Action.project, Action.nodesList, Action.nodes, hP, this]
  | .fetch n, h => by
    by_cases hP : (Action.fetch n).HasInformeeIn P
    · simp [Action.project, Action.nodesList, hP]
    · have : q (.fetch n) = false := by
        cases hq : q (.fetch n)
        · rfl
        · exact absurd (h _ (by simp [Action.nodes]) hq) hP
      simp [Action.project, Action.nodesList, Action.nodes, hP, this]
  | .exercise n cs, h => by
    by_cases hP : (Action.exercise n cs).HasInformeeIn P
    · simp [Action.project, Action.nodesList, hP]
    · have : q (.exercise n) = false := by
        cases hq : q (.exercise n)
        · rfl
        · exact absurd (h _ (by simp [Action.nodes]) hq) hP
      simp only [Action.project, hP, ↓reduceIte, Action.nodes, List.filter_cons, this,
        Bool.false_eq_true]
      exact Action.projectList_nodes_filter cs fun x hx => h x (by simp [Action.nodes, hx])

theorem Action.projectList_nodes_filter :
    ∀ cs : List Action, (∀ n ∈ Action.nodesList cs, q n → n.HasInformeeIn P) →
      (Action.nodesList (Action.projectList P cs)).filter q = (Action.nodesList cs).filter q
  | [], _ => rfl
  | a :: as, h => by
    simp only [Action.projectList, Action.nodesList_append, Action.nodesList, List.filter_append]
    rw [Action.project_nodes_filter a fun x hx => h x (by simp [Action.nodesList, hx]),
      Action.projectList_nodes_filter as fun x hx => h x (by simp [Action.nodesList, hx])]
end

theorem Transaction.project_nodes_sublist (tx : Transaction) :
    (tx.project P).nodes.Sublist tx.nodes :=
  Action.projectList_nodes_sublist tx

theorem Transaction.project_nodes_filter (tx : Transaction)
    (h : ∀ n ∈ tx.nodes, q n → n.HasInformeeIn P) :
    (tx.project P).nodes.filter q = tx.nodes.filter q :=
  Action.projectList_nodes_filter q tx h

end

/-! ## Transactions

LMD states the properties for actions, transactions and ledgers. Actions are
covered as one-action transactions. -/

section
variable {P : Party → Prop} [DecidablePred P] {cid : ContractId}

/-- Projections preserve internal consistency, for every contract
(LMD:523, LMD:538). -/
theorem Transaction.project_internallyConsistentFor {tx : Transaction}
    (h : InternallyConsistentFor tx.nodes cid) :
    InternallyConsistentFor (tx.project P).nodes cid :=
  h.sublist (Transaction.project_nodes_sublist tx)

/-- **Preservation** (LMD:528-540): if the Create of `cid` has an informee in
`P`, i.e. `cid` has a stakeholder in `P` (LMD:936), then projecting to `P`
preserves consistency for `cid`. -/
theorem Transaction.project_consistentFor {tx : Transaction}
    (hst : ∀ n ∈ tx.nodes, n.cid = cid → n.IsCreate → n.HasInformeeIn P)
    (h : ConsistentFor tx.nodes cid) : ConsistentFor (tx.project P).nodes cid := by
  refine ⟨Transaction.project_internallyConsistentFor h.1, fun ⟨n, hn, hnc, hnu⟩ => ?_⟩
  obtain ⟨m, hm, hmc, hmcr⟩ := h.2 ⟨n, (Transaction.project_nodes_sublist tx).subset hn, hnc, hnu⟩
  let q : Node → Bool := fun x => x.cid == cid && decide x.IsCreate
  have hq := Transaction.project_nodes_filter q tx fun x hx hqx => by
    simp only [q, Bool.and_eq_true, beq_iff_eq, decide_eq_true_eq] at hqx
    exact hst x hx hqx.1 hqx.2
  have : m ∈ (tx.project P).nodes.filter q := by
    rw [hq]; exact List.mem_filter.2 ⟨hm, by simp [q, hmc, hmcr]⟩
  exact ⟨m, (List.mem_filter.1 this).1, hmc, hmcr⟩

/-- **Reflection**, for internal consistency (LMD:547-551): if every node on
`cid` has an informee in `P`, the projection to `P` is internally consistent
for `cid` iff the transaction is. -/
theorem Transaction.internallyConsistentFor_iff_project {tx : Transaction}
    (hall : ∀ n ∈ tx.nodes, n.cid = cid → n.HasInformeeIn P) :
    InternallyConsistentFor (tx.project P).nodes cid ↔ InternallyConsistentFor tx.nodes cid :=
  internallyConsistentFor_congr <| Transaction.project_nodes_filter _ tx fun x hx hqx =>
    hall x hx (by simpa using hqx)

/-- **Reflection** (LMD:547-551): if every node on `cid` has an informee in
`P`, consistency of the projection to `P` for `cid` implies consistency of the
transaction for `cid`. -/
theorem Transaction.consistentFor_of_project {tx : Transaction}
    (hall : ∀ n ∈ tx.nodes, n.cid = cid → n.HasInformeeIn P)
    (h : ConsistentFor (tx.project P).nodes cid) : ConsistentFor tx.nodes cid := by
  refine ⟨(Transaction.internallyConsistentFor_iff_project hall).1 h.1,
    fun ⟨n, hn, hnc, hnu⟩ => ?_⟩
  let q : Node → Bool := fun x => x.cid == cid
  have hq := Transaction.project_nodes_filter q tx fun x hx hqx =>
    hall x hx (by simpa [q] using hqx)
  have : n ∈ (tx.project P).nodes.filter q := by
    rw [hq]; exact List.mem_filter.2 ⟨hn, by simp [q, hnc]⟩
  obtain ⟨m, hm, hmc, hmcr⟩ := h.2 ⟨n, (List.mem_filter.1 this).1, hnc, hnu⟩
  exact ⟨m, (Transaction.project_nodes_sublist tx).subset hm, hmc, hmcr⟩

end

/-! ## Ledgers

The nodes of a ledger projection, in execution order, are those of the
projection of all the ledger's transactions in sequence: removing empty
transactions removes no nodes. -/

/-- The nodes of a ledger projection in execution order (LMD:419, LMD:1017). -/
def ProjectedUpdate.nodesList (us : List ProjectedUpdate) : List Node := us.flatMap (·.tx.nodes)

/-- All the ledger's transactions, in sequence. -/
def Ledger.txs (l : Ledger) : Transaction := l.flatMap (·.tx)

theorem Ledger.nodes_eq (l : Ledger) : l.nodes = l.txs.nodes := by
  induction l with
  | nil => rfl
  | cons cm l ih =>
    simp only [Ledger.nodes, Ledger.txs, List.flatMap_cons, Transaction.nodes,
      Action.nodesList_append] at ih ⊢
    rw [ih]

section
variable {P : Party → Prop} [DecidablePred P] {cid : ContractId}

theorem Ledger.project_nodes_eq (l : Ledger) :
    ProjectedUpdate.nodesList (l.project P) = (l.txs.project P).nodes := by
  induction l with
  | nil => rfl
  | cons cm l ih =>
    have hcons : (Ledger.txs (cm :: l)).project P = cm.tx.project P ++ (Ledger.txs l).project P := by
      simp only [Ledger.txs, List.flatMap_cons, Transaction.project, Action.projectList_append]
    rw [hcons, Transaction.nodes, Action.nodesList_append, ← Transaction.nodes, ← Transaction.nodes,
      ← ih]
    cases hp : cm.tx.project P with
    | nil =>
      simp [Ledger.project, hp, ProjectedUpdate.nodesList,
        Transaction.nodes, Action.nodesList]
    | cons a as =>
      simp [Ledger.project, hp, ProjectedUpdate.nodesList]

/-- Projections preserve internal consistency of ledgers, for every contract
(LMD:541). -/
theorem Ledger.project_internallyConsistentFor {l : Ledger}
    (h : InternallyConsistentFor l.nodes cid) :
    InternallyConsistentFor (ProjectedUpdate.nodesList (l.project P)) cid := by
  rw [Ledger.project_nodes_eq]; rw [Ledger.nodes_eq] at h
  exact Transaction.project_internallyConsistentFor h

/-- **Preservation** for ledgers (LMD:528-541). -/
theorem Ledger.project_consistentFor {l : Ledger}
    (hst : ∀ n ∈ l.nodes, n.cid = cid → n.IsCreate → n.HasInformeeIn P)
    (h : ConsistentFor l.nodes cid) :
    ConsistentFor (ProjectedUpdate.nodesList (l.project P)) cid := by
  rw [Ledger.project_nodes_eq]; rw [Ledger.nodes_eq] at h hst
  exact Transaction.project_consistentFor hst h

/-- **Reflection** for ledgers (LMD:547-551). -/
theorem Ledger.consistentFor_of_project {l : Ledger}
    (hall : ∀ n ∈ l.nodes, n.cid = cid → n.HasInformeeIn P)
    (h : ConsistentFor (ProjectedUpdate.nodesList (l.project P)) cid) :
    ConsistentFor l.nodes cid := by
  rw [Ledger.project_nodes_eq] at h; rw [Ledger.nodes_eq] at hall ⊢
  exact Transaction.consistentFor_of_project hall h

/-! ### Stakeholders and signatories

LMD states the hypotheses on the contract's stakeholders and signatories.
With authenticated contract IDs, these are the ones its ID binds. A
Create always records them (`WellFormedFor`), so a stakeholder in `P` is an
informee of the Create. For reflection, every node on the contract must record
them: a node that misstates the signatories does not inform them, and they
cannot see it (LMD:600-601). `WellFormedFor bind P` checks this only for
nodes with an informee in `P`; for the others, it is the assumption that
contract IDs are authenticated. -/

omit [DecidablePred P] in
theorem Node.Bound.hasInformeeIn_of_stakeholder {bind : ContractBinding} {n : Node}
    (hb : n.Bound bind) (hc : n.IsCreate) {p : Party} (hp : P p)
    (hst : p ∈ (bind n.cid).signatories ∨ p ∈ (bind n.cid).observers) : n.HasInformeeIn P := by
  cases n with
  | create n =>
    refine ⟨p, ?_, hp⟩
    simp only [Node.informees, List.mem_append]
    rcases hst with h | h
    · exact .inl (hb.2.1.2 h)
    · exact .inr (hb.2.2.2.2 h)
  | _ => exact absurd hc id

omit [DecidablePred P] in
theorem Node.Bound.hasInformeeIn_of_signatory {bind : ContractBinding} {n : Node}
    (hb : n.Bound bind) {p : Party} (hp : P p) (hsig : p ∈ (bind n.cid).signatories) :
    n.HasInformeeIn P :=
  ⟨p, n.signatories_subset_informees (hb.2.1.2 hsig), hp⟩

/-- **Preservation** for a contract with a stakeholder in `P` (LMD:528-531). -/
theorem Ledger.project_consistentFor_of_stakeholder {bind : ContractBinding} {l : Ledger}
    (hwf : ∀ n ∈ l.nodes, n.IsCreate → n.Bound bind) {p : Party} (hp : P p)
    (hst : p ∈ (bind cid).signatories ∨ p ∈ (bind cid).observers)
    (h : ConsistentFor l.nodes cid) :
    ConsistentFor (ProjectedUpdate.nodesList (l.project P)) cid :=
  Ledger.project_consistentFor (fun n hn hnc hcr =>
    (hwf n hn hcr).hasInformeeIn_of_stakeholder hcr hp (hnc ▸ hst)) h

/-- **Reflection** for a contract with a signatory in `P` (LMD:547-551), if
every node on it records the data its ID binds. -/
theorem Ledger.consistentFor_of_project_of_signatory {bind : ContractBinding} {l : Ledger}
    (hb : ∀ n ∈ l.nodes, n.cid = cid → n.Bound bind) {p : Party} (hp : P p)
    (hsig : p ∈ (bind cid).signatories)
    (h : ConsistentFor (ProjectedUpdate.nodesList (l.project P)) cid) :
    ConsistentFor l.nodes cid :=
  Ledger.consistentFor_of_project (fun n hn hnc =>
    (hb n hn hnc).hasInformeeIn_of_signatory hp (hnc ▸ hsig)) h

end

end LedgerModel
