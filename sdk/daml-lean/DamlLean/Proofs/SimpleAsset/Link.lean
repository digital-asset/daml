import DamlLean.Proofs.SimpleAsset.Refinement

/-!
# The two abstractions agree (phase F, step F.2)

REVIEW(maintainer): a proposed statement. Each refinement could be made easy by its own choice
of abstraction function; this links the two: the supply of an instrument is the sum of the
balances of the parties that own its assets. Stated over a duplicate-free list of parties that
covers the owners, since balances are total functions on parties.
-/

namespace DamlLean.Proofs.SimpleAsset

open LedgerModel DamlLean.LF _root_.SimpleAsset Refinement

theorem sum_map_add' {β : Type} (ps : List β) (f g : β → Nat) :
    (ps.map (fun p => f p + g p)).sum = (ps.map f).sum + (ps.map g).sum := by
  induction ps with
  | nil => simp
  | cons q qs ih => simp only [List.map_cons, List.sum_cons, ih]; omega

theorem sum_map_zero {β : Type} (ps : List β) : (ps.map (fun _ => (0 : Nat))).sum = 0 := by
  induction ps <;> simp_all

/-- In a duplicate-free list that contains `k`, exactly one entry is `k`. -/
theorem sum_ite_eq_one {β : Type} [DecidableEq β] (k : β) (ps : List β) (hnd : ps.Nodup)
    (hmem : k ∈ ps) : (ps.map (fun p => if k = p then 1 else 0)).sum = 1 := by
  induction ps with
  | nil => simp at hmem
  | cons q qs ihq =>
    obtain ⟨hq, hqs⟩ := List.nodup_cons.mp hnd
    by_cases h : k = q
    · subst h
      have : (qs.map (fun p => if k = p then 1 else 0)) = qs.map (fun _ => 0) :=
        List.map_congr_left (fun p hp => by
          have : k ≠ p := fun e => hq (e ▸ hp)
          simp [this])
      simp [this, sum_map_zero]
    · have hm : k ∈ qs := by simpa [h] using hmem
      simp [h, ihq hqs hm]

/-- Counting by a key splits over a duplicate-free list that covers the keys. -/
theorem length_filter_eq_sum {α β : Type} [DecidableEq β] (L : List α) (P : α → Bool) (f : α → β)
    (ps : List β) (hnd : ps.Nodup) (hcov : ∀ x ∈ L, P x = true → f x ∈ ps) :
    (L.filter P).length = (ps.map (fun p => (L.filter (fun x => P x && decide (f x = p))).length)).sum := by
  induction L with
  | nil => simp [sum_map_zero]
  | cons x L ih =>
    have ih' := ih (fun y hy => hcov y (List.mem_cons_of_mem _ hy))
    by_cases hx : P x = true
    · have hmem : f x ∈ ps := hcov x List.mem_cons_self hx
      have e : ∀ p, ((x :: L).filter (fun y => P y && decide (f y = p))).length =
          (if f x = p then 1 else 0) + (L.filter (fun y => P y && decide (f y = p))).length := by
        intro p; by_cases h : f x = p <;> simp [hx, h, Nat.add_comm]
      rw [List.map_congr_left (fun p _ => e p), sum_map_add', sum_ite_eq_one (f x) ps hnd hmem,
        List.filter_cons_of_pos hx, List.length_cons, ih']
      omega
    · simp only [List.filter_cons, hx, Bool.false_and]
      simpa using ih'

theorem cast_sum_map {β : Type} (ps : List β) (g : β → Nat) :
    (ps.map (fun p => (g p : Rat))).sum = (((ps.map g).sum : Nat) : Rat) := by
  induction ps with
  | nil => simp
  | cons q qs ih => simp [ih]

/-- **The link.** The supply of an instrument is the sum of its owners' balances. -/
theorem supply_eq_sum_balances (admin : Party) (name : String) (A : Active) (ps : List Party)
    (hnd : ps.Nodup) (hcov : ∀ a ∈ A.query SimpleAsset, Instr admin name a → a.owner ∈ ps) :
    (supplyOf admin name A).supply = (ps.map (ownershipOf admin name A).balance).sum := by
  simp only [supplyOf, ownershipOf, Active.count]
  rw [length_filter_eq_sum (A.query SimpleAsset) (fun a => decide (Instr admin name a))
    (·.owner) ps hnd (fun x hx h => hcov x hx (by simpa using h))]
  rw [← cast_sum_map]; rfl

end DamlLean.Proofs.SimpleAsset
