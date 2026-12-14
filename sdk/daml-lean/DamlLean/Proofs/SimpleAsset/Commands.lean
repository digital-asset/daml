import DamlLean.Proofs.SimpleAsset.Effects

/-!
# What a command of `SimpleAsset` does, for runs

From the effect summaries: a successful run of any command the package accepts is a create,
a transfer (by `Transfer` or `Give`), a `Present` (no change) or an archive, with the authority each needs. Proofs about
commits of `SimpleAsset.package` start here.
-/

namespace DamlLean.Proofs.SimpleAsset

open LedgerModel DamlLean.LF _root_.SimpleAsset

theorem decode_encode (a : SimpleAsset) : SimpleAsset.decode (SimpleAsset.encode a) = some a := by
  cases a; rfl

@[simp] theorem transfer_name : SimpleAsset.Choices.Transfer.name = "Transfer" := rfl
@[simp] theorem present_name : SimpleAsset.Choices.Present.name = "Present" := rfl
@[simp] theorem give_name : SimpleAsset.Choices.Give.name = "Give" := rfl
@[simp] theorem archive_name : SimpleAsset.Choices.Archive.name = "Archive" := rfl

/-- The four effects a command of `SimpleAsset.package` can have on the active contracts and
the counter, from `A` and `n` to `A'` and `n'`, with authority `ps`. -/
inductive Eff (ps : List Party) (A : List (ContractId × Contract)) (n : ContractId) :
    List (ContractId × Contract) → ContractId → Prop
  /-- A create: a new contract `a` under the next id, if its signatory, the issuer, is among
  the authorizers. -/
  | create (a : SimpleAsset) : a.issuer ∈ ps → Eff ps A n ((n, stored a) :: A) (n + 1)
  /-- `Transfer` (and `Give`) on the active `SimpleAsset` contract `cid`, by its owner: `cid` is
  archived, and a copy with owner `o` is created under the next id. -/
  | transfer (cid : ContractId) (c : Contract) (a : SimpleAsset) (o : Party) :
      A.lookup cid = some c → c.templateId = SimpleAsset.templateId →
      SimpleAsset.decode c.arg = some a → a.owner ∈ ps →
      Eff ps A n ((n, stored { a with owner := o }) :: A.filter (·.1 != cid)) (n + 1)
  /-- `Present`: a non-consuming exercise; the contracts and the counter stay as they are. -/
  | present : Eff ps A n A n
  /-- `Archive` on the active `SimpleAsset` contract `cid`, by its issuer: `cid` is removed. -/
  | archive (cid : ContractId) (c : Contract) (a : SimpleAsset) :
      A.lookup cid = some c → c.templateId = SimpleAsset.templateId →
      SimpleAsset.decode c.arg = some a → a.issuer ∈ ps →
      Eff ps A n (A.filter (·.1 != cid)) n

/-- `x` and then `pure ()`, as `resolve` wraps a command. -/
theorem run_discard {α : Type} {x : Update α} {ps : List Party} {s s' : St}
    (h : (do let _ ← x; pure () : Update Unit).run ps s = some (.ok ((), s'))) :
    ∃ a, x.run ps s = some (.ok (a, s')) := by
  obtain ⟨a, s₁, hx, hp⟩ := Update.run_bind_ok h
  obtain ⟨-, rfl⟩ := Update.run_pure_ok hp
  exact ⟨a, hx⟩

/-- A successful run of a command that `SimpleAsset.package` accepts has one of the four
effects. -/
theorem command_eff {cmd : Command} {u : Update Unit} {ps : List Party} {s s' : St}
    (hres : cmd.resolve SimpleAsset.package = .ok u) (hrun : u.run ps s = some (.ok ((), s'))) :
    Eff ps s.active s.nextCid s'.active s'.nextCid := by
  have pre : (fun (_ : Ctx) (t : St) => t.active = s.active ∧ t.nextCid = s.nextCid) ⟨ps⟩ s :=
    ⟨rfl, rfl⟩
  cases cmd with
  | create tid arg =>
    simp only [Command.resolve, SimpleAsset.package] at hres
    split at hres <;> try contradiction
    rename_i h; split at h <;> cases h
    simp only [SimpleAsset.entry] at hres
    split at hres <;> try contradiction
    cases hres
    obtain ⟨r, hx⟩ := run_discard hrun
    obtain ⟨hi, -, h1, h2⟩ := Update.run_ok_of_triple (create_eff _ _ _) pre hx
    rw [h1, h2]; exact .create _ hi
  | exercise tid cid ch arg =>
    simp only [Command.resolve, SimpleAsset.package] at hres
    split at hres <;> try contradiction
    rename_i h; split at h <;> cases h
    simp only [SimpleAsset.entry] at hres
    split at hres <;> try contradiction
    rename_i sc hf
    simp only [List.find?, transfer_name, present_name, give_name, archive_name] at hf
    by_cases h1 : ("Transfer" == ch) = true
    · simp only [h1] at hf; cases hf
      split at hres <;> try contradiction
      cases hres
      obtain ⟨_, hrun⟩ := run_discard hrun
      obtain ⟨c, a, hl, ht, hd, ho, -, h1, h2⟩ :=
        Update.run_ok_of_triple (transfer_eff _ _ _ _) pre hrun
      rw [h1, h2]; exact .transfer _ c a _ hl ht hd ho
    simp only [h1] at hf
    by_cases h2 : ("Present" == ch) = true
    · simp only [h2] at hf; cases hf
      split at hres <;> try contradiction
      cases hres
      obtain ⟨_, hrun⟩ := run_discard hrun
      obtain ⟨c, a, -, -, -, -, -, -, h1, h2⟩ :=
        Update.run_ok_of_triple (present_eff _ _ _ _) pre hrun
      rw [h1, h2]; exact .present
    simp only [h2] at hf
    by_cases hg : ("Give" == ch) = true
    · simp only [hg] at hf; cases hf
      split at hres <;> try contradiction
      cases hres
      obtain ⟨_, hrun⟩ := run_discard hrun
      obtain ⟨c, a, hl, ht, hd, ho, -, h1, h2⟩ :=
        Update.run_ok_of_triple (give_eff _ _ _ _) pre hrun
      rw [h1, h2]; exact .transfer _ c a _ hl ht hd ho
    simp only [hg] at hf
    by_cases h3 : ("Archive" == ch) = true
    · simp only [h3] at hf; cases hf
      split at hres <;> try contradiction
      cases hres
      obtain ⟨_, hrun⟩ := run_discard hrun
      obtain ⟨c, a, hl, ht, hd, hi, h1, h2⟩ :=
        Update.run_ok_of_triple (archive_eff _ _ _ _) pre hrun
      rw [h1, h2]; exact .archive _ c a hl ht hd hi
    simp [h3] at hf

end DamlLean.Proofs.SimpleAsset
