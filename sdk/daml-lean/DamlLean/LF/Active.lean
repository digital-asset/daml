import LedgerModel.Basis.Structure

/-!
# Stored contracts and the active contracts

A contract as the ledger stores it, and the active contracts as a list of ids with their
contracts, with the one operation the proofs use everywhere: removing a contract id, written
`A - cid` (plan, step 2.0). Its lemmas are here, so that the statements of effect summaries and
the proofs about them do not unfold a `filter`.
-/

namespace DamlLean.LF

open LedgerModel

/-- A contract as stored: untyped, as Canton stores it (design decision 7), with the metadata
computed at creation.
Model: the stored contract of the engine's `ContractInfo` -/
structure Contract where
  templateId : TemplateId
  arg : Value
  signatories : List Party
  observers : List Party
  deriving Repr

/-- The active contracts, newest first. -/
abbrev Active := List (ContractId × Contract)

/-- The active contracts without `cid`: what a consuming exercise of `cid` leaves. -/
def Active.without (A : Active) (cid : ContractId) : Active := A.filter (·.1 != cid)

instance : HSub Active ContractId Active := ⟨Active.without⟩

theorem Active.sub_def (A : Active) (cid : ContractId) : A - cid = A.without cid := rfl

/-- Contract ids are distinct and below the counter `n`: the shape of every reachable set of
active contracts. -/
def Active.WF (A : Active) (n : ContractId) : Prop :=
  (A.map (·.1)).Nodup ∧ ∀ p ∈ A, p.1 < n

namespace Active

variable {A : Active} {cid c : ContractId} {k : Contract}

@[simp] theorem without_nil : ([] : Active) - cid = [] := rfl

theorem without_cons (p : ContractId × Contract) (A : Active) :
    (p :: A) - cid = if p.1 = cid then A - cid else p :: (A - cid) := by
  by_cases h : p.1 = cid <;> simp [sub_def, without, h]

@[simp] theorem mem_without {p : ContractId × Contract} : p ∈ A - cid ↔ p ∈ A ∧ p.1 ≠ cid := by
  simp [sub_def, without]

theorem without_sublist : (A - cid).Sublist A := List.filter_sublist (l := A)

@[simp] theorem lookup_without :
    (A - cid).lookup c = if c = cid then none else A.lookup c := by
  induction A with
  | nil => simp [List.lookup]
  | cons p A ih =>
    obtain ⟨k, d⟩ := p
    rw [without_cons]
    by_cases hk : k = cid
    · subst hk
      simp only [ite_true, ih]
      by_cases hc : c = k
      · simp [hc]
      · have : (c == k) = false := by simpa using hc
        simp [hc, List.lookup, this]
    · simp only [hk, ite_false, List.lookup, ih]
      by_cases hc : c = cid
      · subst hc
        have : (c == k) = false := by simpa using Ne.symm hk
        simp [this]
      · simp [hc]

/-- Removing an id that is not there changes nothing. -/
theorem without_of_not_mem (h : cid ∉ A.map (·.1)) : A - cid = A := by
  rw [sub_def, without, List.filter_eq_self]
  intro q hq; simp only [bne_iff_ne, ne_eq]
  intro he; exact h (he ▸ List.mem_map_of_mem hq)

theorem lookup_mem (h : A.lookup cid = some k) : (cid, k) ∈ A := by
  induction A with
  | nil => simp at h
  | cons p A ih =>
    obtain ⟨j, d⟩ := p
    by_cases hj : cid = j
    · subst hj; simp [List.lookup] at h; subst h; simp
    · have hj' : (cid == j) = false := by simpa using hj
      simp [List.lookup, hj'] at h; exact List.mem_cons_of_mem _ (ih h)

/-- Removing a contract keeps ids well-formed. -/
theorem WF.without {n : ContractId} (h : A.WF n) : (A - cid).WF n :=
  ⟨(without_sublist.map _).nodup h.1, fun p hp => h.2 p (mem_without.mp hp).1⟩

/-- Adding a contract under the counter, and moving the counter on, keeps ids well-formed. -/
theorem WF.cons {n : ContractId} (h : A.WF n) (k : Contract) : Active.WF ((n, k) :: A) (n + 1) := by
  refine ⟨List.nodup_cons.mpr ⟨fun hm => ?_, h.1⟩, fun p hp => ?_⟩
  · obtain ⟨p, hp, rfl⟩ := List.mem_map.mp hm; exact Nat.lt_irrefl _ (h.2 p hp)
  · rcases List.mem_cons.mp hp with rfl | hp
    · exact Nat.lt_succ_self _
    · exact Nat.lt_succ_of_lt (h.2 p hp)

/-- What an abstraction that reads each contract separately (`f`) sees of `A` is what it sees
of the contract at `cid` and of `A - cid`, up to order. The workhorse of refinement proofs. -/
theorem filterMap_perm_without {β : Type} (f : Contract → Option β)
    (hnd : (A.map (·.1)).Nodup) (hl : A.lookup cid = some k) :
    (A.filterMap (f ·.2)).Perm ((f k).toList ++ (A - cid).filterMap (f ·.2)) := by
  induction A with
  | nil => simp at hl
  | cons p A ih =>
    obtain ⟨j, d⟩ := p
    simp only [List.map_cons, List.nodup_cons] at hnd
    rw [without_cons]
    by_cases hj : j = cid
    · subst hj
      have hdk : d = k := by simpa [List.lookup] using hl
      subst hdk
      simp only [↓reduceIte]; rw [without_of_not_mem hnd.1]
      simp only [List.filterMap_cons]
      cases f d <;> simp
    · have hj' : (cid == j) = false := by simpa using Ne.symm hj
      simp [List.lookup, hj'] at hl
      have := ih hnd.2 hl
      simp only [hj, ite_false, List.filterMap_cons]
      cases hd : f d <;> simp only [Option.toList] at this ⊢
      · exact this
      · cases hk : f k <;> simp only [hk] at this ⊢
        · exact this.cons _
        · exact (this.cons _).trans (List.Perm.swap _ _ _)

end Active

end DamlLean.LF
