import DamlLean.LF.Update

/-!
# The active contracts, typed

The active contracts are untyped (`Active`); specifications and proofs read them through a
template. For a type `α` with a template (`IsTemplate α`, which the generator emits for every
template, with the round trip of its codec):

- `A ? cid` (`Active.fetch?`): the contract at `cid`, if it is active, of `α`'s template, and
  decodes. What `exercise` and `fetch` check before they use a contract, in one term.
- `A ⊎ (cid, x)`: `A` with `x` stored under `cid` (a fresh id, hence the disjoint union), with
  the metadata the template computes. What `create` does to the active contracts.
- `A.query α`: the arguments of the active contracts of `α`'s template, newest first; and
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

/-- The contract read as an `α`: its argument, if it is of `α`'s template and decodes. Named
after Daml's `fromAnyTemplate`, which does the same for an `AnyTemplate`. -/
def Contract.fromAnyTemplate (α : Type) [IsTemplate α] (c : Contract) : Option α :=
  if c.templateId = (tpl α).id then (tpl α).decode c.arg else none

/-- The contract `create` stores for `x`: the template's id, the encoded argument, and the
signatories and observers it computes (`[]` if their code fails, which a successful `create`
rules out). -/
def Contract.of (x : α) : Contract :=
  ⟨(tpl α).id, (tpl α).encode x, ((LF.value? ((tpl α).signatories x))).getD [],
    ((LF.value? ((tpl α).observers x))).getD []⟩

namespace Active

/-- The active contract at `cid` as an `α`: Daml's `fetch`, as an option instead of a failure.
TODO(assertion-lattice): statements about active contracts are equalities and conjunctions of
these views for now. -/
def fetch? (α : Type) [IsTemplate α] (A : Active) (cid : ContractId) : Option α :=
  (A.lookup cid).bind (Contract.fromAnyTemplate α)

/-- `A ? cid`: the active contract at `cid`, typed by what it is compared with. It binds
weaker than `⊎` and `-` and stronger than `=`: `A - c ? d = some x`.

Pitfall: `?` followed by an identifier is also Lean's synthetic hole (`?d`). At the top of a term
Lean tries both readings and keeps the one that elaborates; inside an operand it may not, and
`A ⊎ (n, x) ? n` parses `(n, x) ?n` as an application. Parenthesise: `(A ⊎ (n, x)) ? n`. -/
syntax:60 (name := activeFetch) term:61 " ? " term:61 : term
macro_rules (kind := activeFetch) | `($A ? $cid) => `(Active.fetch? _ $A $cid)

/-- The signatories stored with the contract at `cid` (`[]` if none is active): the authority,
besides the controllers, that a choice on it runs with.
TODO(stored-metadata): for reachable states, what the template computes for `A ? cid`. -/
def signatories (A : Active) (cid : ContractId) : List Party :=
  ((A.lookup cid).map (·.signatories)).getD []

/-- `A` with `x` stored under `cid`. -/
def store (A : Active) (p : ContractId × α) : Active := (p.1, Contract.of p.2) :: A

@[inherit_doc] infixl:65 " ⊎ " => Active.store

/-- The arguments of the active contracts of `α`'s template, newest first: Daml Script's
`query`, without the contract ids. -/
def query (α : Type) [IsTemplate α] (A : Active) : List α := A.filterMap (·.2.fromAnyTemplate α)

/-- How many of the active contracts of `α`'s template satisfy `P`, as the models count. -/
def count (α : Type) [IsTemplate α] (P : α → Prop) [DecidablePred P] (A : Active) : Rat :=
  (((A.query α).filter (fun x => decide (P x))).length : Rat)

end Active

/-- **The standard assertion of effect summaries**: the run has the authority of `ps`, the
active contracts `A` and the contract counter `n`. A summary is stated as
`⦃At ps A n⦄ code ⦃fun r ctx s => … ∧ At ps A' n' ctx s⦄`: what holds of `A`, the result and
the authority, and the contracts `A'` and counter `n'` after. That the authority is the same
after is part of the postcondition, so that `vcgen` can chain summaries: it uses the summary of a
choice that the code exercises as a spec (plan, step 2.2).
TODO(assertion-lattice): the contracts and the counter are fixed, not described by a formula. -/
abbrev At (ps : List Party) (A : Active) (n : ContractId) (ctx : Ctx) (s : St) : Prop :=
  ctx.authorizers = ps ∧ s.active = A ∧ s.nextCid = n

/-! ## Lemmas -/

@[simp] theorem Contract.fromAnyTemplate_of (x : α) : (Contract.of x).fromAnyTemplate α = some x := by
  simp [Contract.fromAnyTemplate, Contract.of, IsTemplate.decode_encode]

theorem Contract.fromAnyTemplate_eq_some {c : Contract} {x : α} :
    c.fromAnyTemplate α = some x ↔ c.templateId = (tpl α).id ∧ (tpl α).decode c.arg = some x := by
  unfold Contract.fromAnyTemplate; split <;> simp_all

namespace Active
variable {A : Active} {cid n : ContractId} {x : α}

/-- What `exercise` and `fetch` check, as one term. The standard tactic `daml_eff` uses it to
state its goals in the primitives' terms. -/
theorem fetch?_eq_some : (A.fetch? α cid = some x) ↔
    ∃ c, A.lookup cid = some c ∧ c.templateId = (tpl α).id ∧ (tpl α).decode c.arg = some x := by
  simp [fetch?, Option.bind_eq_some_iff, Contract.fromAnyTemplate_eq_some]

/-- What `exercise` and `fetch` check, folded into one term. -/
theorem fetch?_of_lookup {c : Contract} (hl : A.lookup cid = some c) (ht : c.templateId = (tpl α).id)
    (hd : (tpl α).decode c.arg = some x) : A.fetch? α cid = some x :=
  fetch?_eq_some.2 ⟨c, hl, ht, hd⟩

theorem signatories_of_lookup {c : Contract} (h : A.lookup cid = some c) :
    A.signatories cid = c.signatories := by
  simp [signatories, h]

theorem store_def : A ⊎ (n, x) = (n, Contract.of x) :: A := rfl

@[simp] theorem fetch?_without : (A - cid).fetch? α n = if n = cid then none else A.fetch? α n := by
  simp only [fetch?, lookup_without]; split <;> rfl

theorem fetch?_store {β : Type} [IsTemplate β] :
    (A ⊎ (n, x)).fetch? β cid = if cid = n then (Contract.of x).fromAnyTemplate β else A.fetch? β cid := by
  by_cases h : cid = n
  · subst h; simp [fetch?, store_def]
  · simp [fetch?, store_def, List.lookup, h, show (cid == n) = false by simpa using h]

theorem without_store : A ⊎ (n, x) - cid = if cid = n then A - cid else A - cid ⊎ (n, x) := by
  by_cases h : cid = n
  · subst h; simp [store_def, without_cons]
  · simp [store_def, without_cons, h, Ne.symm h]

theorem without_comm {c d : ContractId} : A - c - d = A - d - c := by
  simp only [sub_def, without, List.filter_filter]; congr 1; funext p; exact Bool.and_comm _ _

/-- Archiving a contract other than the one just stored commutes with storing it. -/
theorem without_store_of_ne (h : cid ≠ n) : A ⊎ (n, x) - cid = A - cid ⊎ (n, x) := by
  simp [store_def, without_cons, Ne.symm h]

/-- Archiving the contract just stored. -/
@[simp] theorem without_store_self : A ⊎ (n, x) - n = A - n := by
  simp [store_def, without_cons]

theorem fetch?_store_of_ne {β : Type} [IsTemplate β] (h : cid ≠ n) :
    (A ⊎ (n, x)).fetch? β cid = A.fetch? β cid := by
  simp [fetch?, store_def, List.lookup, show (cid == n) = false by simpa using h]

@[simp] theorem fetch?_store_self : (A ⊎ (n, x)) ? n = some x := by
  simp [fetch?, store_def]

/-- The ids of well-formed active contracts are below the counter. -/
theorem WF.lt_of_get? {β : Type} [IsTemplate β] {y : β} (h : A.WF n) (hg : A.fetch? β cid = some y) :
    cid < n := by
  obtain ⟨c, hl, -⟩ := fetch?_eq_some.1 hg
  exact h.2 _ (lookup_mem hl)

/-- The counter is not the id of a well-formed active contract. -/
theorem WF.without_self (h : A.WF n) : A - n = A :=
  without_of_not_mem fun hm => by
    obtain ⟨p, hp, he⟩ := List.mem_map.1 hm
    exact Nat.lt_irrefl _ (he ▸ h.2 p hp)

@[simp] theorem query_store : (A ⊎ (n, x)).query α = x :: A.query α := by
  simp [query, store_def]

/-- Adding under the counter keeps ids well-formed. -/
theorem WF.store (h : A.WF n) (x : α) : (A ⊎ (n, x)).WF (n + 1) := h.cons _

/-- `A` holds the contract at `cid` and those of `A - cid`. -/
theorem query_perm_without (hnd : (A.map (·.1)).Nodup) (h : A.fetch? α cid = some x) :
    (A.query α).Perm (x :: (A - cid).query α) := by
  obtain ⟨c, hl, -⟩ := fetch?_eq_some.1 h
  have hc : c.fromAnyTemplate α = some x := by simpa [fetch?, hl] using h
  simpa [query, hc] using filterMap_perm_without (·.fromAnyTemplate α) hnd hl

@[simp] theorem count_store {P : α → Prop} [DecidablePred P] :
    (A ⊎ (n, x)).count α P = A.count α P + (if P x then 1 else 0) := by
  simp only [count, query_store, List.filter_cons]
  split <;> simp_all [Rat.natCast_add, Rat.add_zero]

/-- Archiving `cid` takes its contract out of the count. -/
theorem count_without {P : α → Prop} [DecidablePred P] (hnd : (A.map (·.1)).Nodup)
    (h : A.fetch? α cid = some x) :
    A.count α P = (A - cid).count α P + (if P x then 1 else 0) := by
  simp only [count, ((query_perm_without hnd h).filter _).length_eq, List.filter_cons]
  split <;> simp_all [Rat.natCast_add, Rat.add_zero]

/-- Storing a contract of another template does not change the count. -/
theorem count_store_other {β : Type} [IsTemplate β] {y : β} {P : α → Prop} [DecidablePred P]
    (hne : (tpl β).id ≠ (tpl α).id) : (A ⊎ (n, y)).count α P = A.count α P := by
  have hc : (Contract.of y).fromAnyTemplate α = none := by simp [Contract.fromAnyTemplate, Contract.of, hne]
  simp [count, query, store_def, hc]

/-- Archiving a contract of another template does not change the count. -/
theorem count_without_other {β : Type} [IsTemplate β] {y : β} {P : α → Prop} [DecidablePred P]
    (hnd : (A.map (·.1)).Nodup) (h : A.fetch? β cid = some y) (hne : (tpl β).id ≠ (tpl α).id) :
    (A - cid).count α P = A.count α P := by
  obtain ⟨c, hl, ht, -⟩ := fetch?_eq_some.1 h
  have hp := filterMap_perm_without (·.fromAnyTemplate α) hnd hl
  have hc : c.fromAnyTemplate α = none := by simp [Contract.fromAnyTemplate, ht, hne]
  simp only [hc, Option.toList, List.nil_append] at hp
  simp only [count, query, (hp.filter _).length_eq]

theorem count_nonneg {P : α → Prop} [DecidablePred P] : 0 ≤ A.count α P := Rat.natCast_nonneg

@[simp] theorem count_nil {P : α → Prop} [DecidablePred P] : Active.count α P [] = 0 := rfl

end Active
end

end DamlLean.LF
