import DamlLean.Proofs.SimpleAsset.Effects
import DamlLean.LF.System

/-!
# What a command of `SimpleAsset` does, for runs

From the effect summaries: a successful run of any command the package accepts is a create,
a transfer (by `Transfer` or `Give`), a `Present` (no change) or an archive, with the authority
each needs. Proofs about commits of `SimpleAsset.package` start here.
-/

namespace DamlLean.Proofs.SimpleAsset

open LedgerModel DamlLean.LF _root_.SimpleAsset

/-- The four effects a command of `SimpleAsset.package` can have on the active contracts and
the counter, from `A` and `n` to `A'` and `n'`, with authority `ps`. -/
inductive Eff (ps : List Party) (A : Active) (n : ContractId) :
    Active → ContractId → Prop
  /-- A create: a new contract `a` under the next id, if its signatory, the issuer, is among
  the authorizers. -/
  | create (a : SimpleAsset) : a.issuer ∈ ps → Eff ps A n (A ⊎ (n, a)) (n + 1)
  /-- `Transfer` (and `Give`) on the active asset `a` at `cid`, by its owner: `cid` is
  archived, and a copy with owner `o` is created under the next id. -/
  | transfer (cid : ContractId) (a : SimpleAsset) (o : Party) :
      A ? cid = some a → a.owner ∈ ps → Eff ps A n (A - cid ⊎ (n, { a with owner := o })) (n + 1)
  /-- `Present`: a non-consuming exercise; the contracts and the counter stay as they are. -/
  | present : Eff ps A n A n
  /-- `Archive` on the active asset `a` at `cid`, by its issuer: `cid` is removed. -/
  | archive (cid : ContractId) (a : SimpleAsset) :
      A ? cid = some a → a.issuer ∈ ps → Eff ps A n (A - cid) n

/-- A successful run of a command that `SimpleAsset.package` accepts has one of the four
effects. -/
theorem commandEffects : CommandEffects SimpleAsset.package Eff := by
  intro cmd u ps s s' hres hrun
  rcases Command.resolve_ok hres with ⟨tid, α, T, chs, x, he, rfl⟩ |
      ⟨tid, α, T, chs, he, sc, hsc, cid, b, rfl⟩ <;>
    simp only [SimpleAsset.package, SimpleAsset.entry, Option.ite_none_right_eq_some,
      Option.some.injEq] at he <;>
    obtain ⟨-, he⟩ := he <;> cases he
  · obtain ⟨_, hi, -, -, h1, h2⟩ := Update.post_of_eff (create_eff x) hrun
    rw [h1, h2]; exact .create _ hi
  · simp only [List.mem_cons, List.not_mem_nil, or_false] at hsc
    rcases hsc with rfl | rfl | rfl | rfl
    · obtain ⟨_, a, hg, ho, -, -, h1, h2⟩ := Update.post_of_eff (transfer_eff cid b) hrun
      rw [h1, h2]; exact .transfer _ a _ hg ho
    · obtain ⟨_, a, -, -, -, -, -, h1, h2⟩ := Update.post_of_eff (present_eff cid b) hrun
      rw [h1, h2]; exact .present
    · obtain ⟨_, a, hg, ho, -, -, h1, h2⟩ := Update.post_of_eff (give_eff cid b) hrun
      rw [h1, h2]; exact .transfer _ a _ hg ho
    · obtain ⟨_, a, hg, hi, -, h1, h2⟩ := Update.post_of_eff (archive_eff cid b) hrun
      rw [h1, h2]; exact .archive _ a hg hi

/-- The effects keep contract ids well-formed. -/
theorem eff_wf {ps : List Party} {A A' : Active} {n n' : ContractId}
    (he : Eff ps A n A' n') (h : A.WF n) : A'.WF n' := by
  cases he with
  | present => exact h
  | archive => exact h.without
  | create a _ => exact h.store _
  | transfer _ _ _ _ _ => exact h.without.store _

end DamlLean.Proofs.SimpleAsset
