import DamlLean.LF.Update

/-!
# The active contracts, typed

The active contracts are untyped (`Active`); specifications and proofs read them through a
template. For a type `α` with a template (`IsTemplate α`, which the generator emits for every
template, with the round trip of its codec):

- `A ? cid`: the contract at `cid`, if it is active, of `α`'s template, and decodes. What
  `exercise` and `fetch` check before they use a contract, in one term.
- `A ⊎ (cid, x)`: `A` with `x` stored under `cid` (a fresh id, hence the disjoint union), with the metadata the template computes. What
  `create` does to the active contracts.
- `A.all α`: the arguments of the active contracts of `α`'s template, newest first; and
  `A.count α P`, how many satisfy `P`, the measure the refinements count with.

With the lemmas that relate them to `-` and to each other, so that effect summaries are stated,
and refinement cases proved, without unfolding a lookup or a filter (plan, step 2.0; the
maintainer's review of 2.0).
-/

namespace DamlLean.LF

open LedgerModel

/-- A type with a template: the type of a template's argument. The generator emits an instance
for every template it translates. -/
class IsTemplate (α : Type) where
  template : Template α
  /-- The codec round-trips (a generated lemma, `<T>.decode_encode`). -/
  decode_encode : ∀ x, template.decode (template.encode x) = some x

/-- The value of an `LF` computation, if it returns one. -/
def LF.value? {α : Type} (x : LF α) : Option α :=
  match x.run with
  | some (.ok a) => some a
  | _ => none

@[simp] theorem LF.value?_ok {α : Type} {x : LF α} {a : α} (h : x.run = some (.ok a)) :
    LF.value? x = some a := by simp [LF.value?, h]

section
variable {α : Type} [IsTemplate α]

/-- The template of `α`. -/
abbrev tpl (α : Type) [IsTemplate α] : Template α := IsTemplate.template

/-- The contract read as an `α`: its argument, if it is of `α`'s template and decodes.
TODO(daml-names): Daml's `fromAnyTemplate`. -/
def Contract.as? (α : Type) [IsTemplate α] (c : Contract) : Option α :=
  if c.templateId = (tpl α).id then (tpl α).decode c.arg else none

/-- The contract `create` stores for `x`: the template's id, the encoded argument, and the
signatories and observers it computes (`[]` if their code fails, which a successful `create`
rules out). -/
def Contract.of (x : α) : Contract :=
  ⟨(tpl α).id, (tpl α).encode x, ((LF.value? ((tpl α).signatories x))).getD [],
    ((LF.value? ((tpl α).observers x))).getD []⟩

namespace Active

/-- The active contract at `cid` as an `α`.
TODO(assertion-lattice): statements about active contracts are equalities and conjunctions of
these views for now. -/
def get? (α : Type) [IsTemplate α] (A : Active) (cid : ContractId) : Option α :=
  (A.lookup cid).bind (Contract.as? α)

/-- `A ? cid`: the active contract at `cid`, typed by what it is compared with. It binds
weaker than `⊎` and `-` and stronger than `=`: `A - c ? d = some x`.

Pitfall: `?` followed by an identifier is also Lean's synthetic hole (`?d`). At the top of a term
Lean tries both readings and keeps the one that elaborates; inside an operand it may not, and
`A ⊎ (n, x) ? n` parses `(n, x) ?n` as an application. Parenthesise: `(A ⊎ (n, x)) ? n`. -/
syntax:60 (name := activeGet) term:61 " ? " term:61 : term
macro_rules (kind := activeGet) | `($A ? $cid) => `(Active.get? _ $A $cid)

/-- `A` with `x` stored under `cid`. -/
def store (A : Active) (p : ContractId × α) : Active := (p.1, Contract.of p.2) :: A

@[inherit_doc] infixl:65 " ⊎ " => Active.store

/-- The arguments of the active contracts of `α`'s template, newest first. -/
def all (α : Type) [IsTemplate α] (A : Active) : List α := A.filterMap (·.2.as? α)

/-- How many of the active contracts of `α`'s template satisfy `P`, as the models count. -/
def count (α : Type) [IsTemplate α] (P : α → Prop) [DecidablePred P] (A : Active) : Rat :=
  (((A.all α).filter (fun x => decide (P x))).length : Rat)

end Active

/-! ## Lemmas -/

@[simp] theorem Contract.as?_of (x : α) : (Contract.of x).as? α = some x := by
  simp [Contract.as?, Contract.of, IsTemplate.decode_encode]

theorem Contract.as?_eq_some {c : Contract} {x : α} :
    c.as? α = some x ↔ c.templateId = (tpl α).id ∧ (tpl α).decode c.arg = some x := by
  unfold Contract.as?; split <;> simp_all

namespace Active
variable {A : Active} {cid n : ContractId} {x : α}

/-- What `exercise` and `fetch` check, as one term. The standard tactic `daml_eff` uses it to
state its goals in the primitives' terms. -/
theorem get?_eq_some : (A.get? α cid = some x) ↔
    ∃ c, A.lookup cid = some c ∧ c.templateId = (tpl α).id ∧ (tpl α).decode c.arg = some x := by
  simp [get?, Option.bind_eq_some_iff, Contract.as?_eq_some]

theorem store_def : A ⊎ (n, x) = (n, Contract.of x) :: A := rfl

@[simp] theorem get?_without : (A - cid).get? α n = if n = cid then none else A.get? α n := by
  simp only [get?, lookup_without]; split <;> rfl

@[simp] theorem all_store : (A ⊎ (n, x)).all α = x :: A.all α := by
  simp [all, store_def]

/-- Adding under the counter keeps ids well-formed. -/
theorem WF.store (h : A.WF n) (x : α) : (A ⊎ (n, x)).WF (n + 1) := h.cons _

/-- `A` holds the contract at `cid` and those of `A - cid`. -/
theorem all_perm_without (hnd : (A.map (·.1)).Nodup) (h : A.get? α cid = some x) :
    (A.all α).Perm (x :: (A - cid).all α) := by
  obtain ⟨c, hl, -⟩ := get?_eq_some.1 h
  have hc : c.as? α = some x := by simpa [get?, hl] using h
  simpa [all, hc] using filterMap_perm_without (·.as? α) hnd hl

@[simp] theorem count_store {P : α → Prop} [DecidablePred P] :
    (A ⊎ (n, x)).count α P = A.count α P + (if P x then 1 else 0) := by
  simp only [count, all_store, List.filter_cons]
  split <;> simp_all [Rat.natCast_add, Rat.add_zero]

/-- Archiving `cid` takes its contract out of the count. -/
theorem count_without {P : α → Prop} [DecidablePred P] (hnd : (A.map (·.1)).Nodup)
    (h : A.get? α cid = some x) :
    A.count α P = (A - cid).count α P + (if P x then 1 else 0) := by
  simp only [count, ((all_perm_without hnd h).filter _).length_eq, List.filter_cons]
  split <;> simp_all [Rat.natCast_add, Rat.add_zero]

theorem count_nonneg {P : α → Prop} [DecidablePred P] : 0 ≤ A.count α P := Rat.natCast_nonneg

@[simp] theorem count_nil {P : α → Prop} [DecidablePred P] : Active.count α P [] = 0 := rfl

end Active
end

end DamlLean.LF
