import DamlLean.Proofs.SimpleAsset.Commands
import DamlLean.LF.System

/-!
# `SimpleAsset` refines the supply and ownership models (plan step 1.5)

**The abstraction functions and the two statements are a PROPOSAL, awaiting review.**

An instrument is an issuer, its admin, and an asset name. Every active `SimpleAsset` contract
of the instrument counts 1. The supply model sees their number; the ownership model sees, per
party, the number it owns. Neither model's other component is used: `SimpleAsset` has no
approvals to mint and no delegations, so `mintable` and `delegated` are 0.

The statements: on a ledger on which only `SimpleAsset` is vetted, every commit is zero or more
steps of each model by the commit's requesters.
-/

namespace DamlLean.Proofs.SimpleAsset

open LedgerModel DamlLean.LF _root_.SimpleAsset Refinement

/-! ## The abstraction functions (for review) -/

/-- The asset a contract holds, if it is a `SimpleAsset` of instrument `(admin, name)`. -/
def ofInstrument (admin : Party) (name : String) (c : Contract) : Option SimpleAsset :=
  if c.templateId = SimpleAsset.templateId then
    match SimpleAsset.decode c.arg with
    | some a => if a.issuer = admin ∧ a.asset = name then some a else none
    | none => none
  else none

/-- The assets of instrument `(admin, name)` among the active contracts. -/
def assets (admin : Party) (name : String) (A : List (ContractId × Contract)) : List SimpleAsset :=
  A.filterMap (ofInstrument admin name ·.2)

/-- Supply: the number of the instrument's assets; nothing is approved to mint. -/
def supplyAbs (admin : Party) (name : String) (s : LedgerState) : Supply.State :=
  ⟨(assets admin name s.active).length, fun _ => 0⟩

/-- Ownership: each party's balance is the number of the instrument's assets it owns; nothing
is delegated. -/
def ownershipAbs (admin : Party) (name : String) (s : LedgerState) : Ownership.State :=
  ⟨fun p => ((assets admin name s.active).filter (·.owner = p)).length, fun _ => 0⟩

/-! ## The statements (for review) -/

/-- **The supply model.** A ledger with only `SimpleAsset` vetted refines the supply model of
each instrument, with the issuer as admin. -/
def SupplyRefinement : Prop :=
  ∀ admin name, Refines (ledgerSystem SimpleAsset.package) (supply admin) (supplyAbs admin name)

/-- **The ownership model.** The same ledger refines the ownership model of each instrument,
with the issuer as admin. -/
def OwnershipRefinement : Prop :=
  ∀ admin name,
    Refines (ledgerSystem SimpleAsset.package) (ownership admin) (ownershipAbs admin name)

/-! ## Lemmas -/

theorem steps_trans {σ : Type} {S : System σ} {ps : List Daml.Party} {a b c : σ}
    (h₁ : S.Steps ps a b) (h₂ : S.Steps ps b c) : S.Steps ps a c := by
  induction h₁ with
  | refl => exact h₂
  | cons h _ ih => exact .cons h (ih h₂)

theorem steps_one {σ : Type} {S : System σ} {ps : List Daml.Party} {a b : σ}
    (h : S.step a ps b) : S.Steps ps a b := .cons h (.refl _)

/-- Contract ids are distinct and below the counter. -/
def WF (A : List (ContractId × Contract)) (n : ContractId) : Prop :=
  (A.map (·.1)).Nodup ∧ ∀ p ∈ A, p.1 < n

theorem lookup_mem {A : List (ContractId × Contract)} {cid : ContractId} {c : Contract}
    (h : A.lookup cid = some c) : (cid, c) ∈ A := by
  induction A with
  | nil => simp at h
  | cons p A ih =>
    obtain ⟨k, d⟩ := p
    by_cases hk : cid = k
    · subst hk; simp [List.lookup] at h; subst h; simp
    · have hk' : (cid == k) = false := by simpa using hk
      simp [List.lookup, hk'] at h; exact List.mem_cons_of_mem _ (ih h)

theorem filter_ne_wf {A : List (ContractId × Contract)} {n cid : ContractId} (h : WF A n) :
    WF (A.filter (·.1 != cid)) n := by
  refine ⟨?_, fun p hp => h.2 p (List.mem_filter.mp hp).1⟩
  exact (List.filter_sublist.map _).nodup h.1

theorem eff_wf {ps : List Party} {A A' : List (ContractId × Contract)} {n n' : ContractId}
    (he : Eff ps A n A' n') (h : WF A n) : WF A' n' := by
  cases he with
  | present => exact h
  | archive => exact filter_ne_wf h
  | create a _ =>
    refine ⟨List.nodup_cons.mpr ⟨fun hm => ?_, h.1⟩, fun p hp => ?_⟩
    · obtain ⟨p, hp, rfl⟩ := List.mem_map.mp hm; exact Nat.lt_irrefl _ (h.2 p hp)
    · rcases List.mem_cons.mp hp with rfl | hp
      · exact Nat.lt_succ_self _
      · exact Nat.lt_succ_of_lt (h.2 p hp)
  | transfer cid c a o _ _ _ _ =>
    have hf := filter_ne_wf (cid := cid) h
    refine ⟨List.nodup_cons.mpr ⟨fun hm => ?_, hf.1⟩, fun p hp => ?_⟩
    · obtain ⟨p, hp, rfl⟩ := List.mem_map.mp hm; exact Nat.lt_irrefl _ (hf.2 p hp)
    · rcases List.mem_cons.mp hp with rfl | hp
      · exact Nat.lt_succ_self _
      · exact Nat.lt_succ_of_lt (hf.2 p hp)

/-- Removing the contract at `cid` removes its asset, if any, and nothing else. -/
theorem assets_filter_perm {admin : Party} {name : String} {A : List (ContractId × Contract)}
    {cid : ContractId} {c : Contract} (hnd : (A.map (·.1)).Nodup) (hl : A.lookup cid = some c) :
    (assets admin name A).Perm
      ((ofInstrument admin name c).toList ++ assets admin name (A.filter (·.1 != cid))) := by
  induction A with
  | nil => simp at hl
  | cons p A ih =>
    obtain ⟨k, d⟩ := p
    simp only [List.map_cons, List.nodup_cons] at hnd
    by_cases hk : cid = k
    · subst hk
      simp [List.lookup] at hl; subst hl
      have hA : A.filter (·.1 != cid) = A := by
        rw [List.filter_eq_self]
        intro q hq; simp only [bne_iff_ne, ne_eq]
        intro he; exact hnd.1 (he ▸ List.mem_map_of_mem hq)
      simp [assets, List.filterMap_cons, hA]
      cases ofInstrument admin name d <;> simp
    · have hk'' : (cid == k) = false := by simpa using hk
      simp [List.lookup, hk''] at hl
      have := ih hnd.2 hl
      have hk' : (k != cid) = true := by simp [bne_iff_ne]; exact Ne.symm hk
      simp only [assets, List.filterMap_cons, List.filter_cons, hk', ite_true] at this ⊢
      cases hd : ofInstrument admin name d <;> simp only [Option.toList] at this ⊢
      · exact this
      · cases ho : ofInstrument admin name c <;> simp only [ho] at this ⊢
        · exact this.cons _
        · exact (this.cons _).trans (List.Perm.swap _ _ _)

theorem ofInstrument_stored {admin : Party} {name : String} (a : SimpleAsset) :
    ofInstrument admin name (stored a) =
      if a.issuer = admin ∧ a.asset = name then some a else none := by
  simp [ofInstrument, stored, decode_encode]

theorem ofInstrument_of_decode {admin : Party} {name : String} {c : Contract} {a : SimpleAsset}
    (ht : c.templateId = SimpleAsset.templateId) (hd : SimpleAsset.decode c.arg = some a) :
    ofInstrument admin name c = if a.issuer = admin ∧ a.asset = name then some a else none := by
  simp [ofInstrument, ht, hd]

theorem perm_filter_length {α : Type} {l r : List α} {x : Option α} (P : α → Bool)
    (h : l.Perm (x.toList ++ r)) :
    (l.filter P).length = (x.toList.filter P).length + (r.filter P).length := by
  rw [(h.filter P).length_eq, List.filter_append, List.length_append]

theorem rat_succ (k : Nat) : ((k + 1 : Nat) : Rat) = (k : Rat) + 1 := by
  simp [Rat.natCast_add]

/-! ## Commits -/

/-- A commit of `SimpleAsset.package` keeps contract ids well-formed, and is zero or more steps
of `S` by its requesters, if every effect is, under the abstraction `f` of the active
contracts. -/
theorem commit_steps {α : Type} (S : System α) (f : List (ContractId × Contract) → α)
    (hf : ∀ ps A n A' n', Eff ps A n A' n' → WF A n → S.Steps ps (f A) (f A'))
    {s s' : LedgerState} {req : CommitReq} {cm : Commit} (hwf : WF s.active s.nextCid)
    (h : s.commit SimpleAsset.package req = .ok (s', cm)) :
    WF s'.active s'.nextCid ∧ S.Steps req.requesters (f s.active) (f s'.active) := by
  obtain ⟨us, st, hres, hrun, ha, -, hn, -⟩ := LedgerState.commit_ok h
  have := runCommands_inv
    (fun t => WF t.active t.nextCid ∧ S.Steps req.requesters (f s.active) (f t.active))
    (cmds := us) (auths := req.requesters)
    (fun u hu t t' ⟨hw, hs⟩ hr => by
      obtain ⟨c, -, hc⟩ := hres u hu
      have he := command_eff hc hr
      exact ⟨eff_wf he hw, steps_trans hs (hf _ _ _ _ _ he hw)⟩)
    ⟨hwf, .refl _⟩ hrun
  rw [ha, hn]; exact this

/-- Every reachable ledger has well-formed contract ids. -/
theorem reachable_wf {s : LedgerState} (h : (ledgerSystem SimpleAsset.package).Reachable s) :
    WF s.active s.nextCid := by
  induction h with
  | init => exact ⟨by simp [ledgerSystem, LedgerState.empty], by simp [ledgerSystem, LedgerState.empty]⟩
  | step _ hstep ih =>
    obtain ⟨_, _, _, hc⟩ := hstep
    exact (commit_steps (S := ⟨(), fun _ _ _ => True⟩) (fun _ => ())
      (fun _ _ _ _ _ _ _ => .refl _) ih hc).1

/-! ## The supply model -/

/-- The supply abstraction of a list of active contracts. -/
def supplyOf (admin : Party) (name : String) (A : List (ContractId × Contract)) : Supply.State :=
  ⟨(assets admin name A).length, fun _ => 0⟩

theorem supply_eff {admin : Party} {name : String} {ps : List Party}
    {A A' : List (ContractId × Contract)} {n n' : ContractId}
    (he : Eff ps A n A' n') (hwf : WF A n) :
    (supply admin).Steps ps (supplyOf admin name A) (supplyOf admin name A') := by
  cases he with
  | present => exact .refl _
  | create a hi =>
    by_cases hc : a.issuer = admin ∧ a.asset = name
    · simp only [supplyOf, assets, List.filterMap_cons, ofInstrument_stored, hc, and_self,
        ite_true, List.length_cons]
      refine steps_one ⟨admin, hc.1 ▸ hi, ?_⟩
      have := Supply.Step.mint (admin := admin) ⟨((assets admin name A).length : Rat), fun _ => 0⟩
        1 (by decide)
      simpa [assets, rat_succ] using this
    · simp only [supplyOf, assets, List.filterMap_cons, ofInstrument_stored, hc, ite_false]
      exact .refl _
  | transfer cid c a o hl ht hd ho =>
    have hp := assets_filter_perm (admin := admin) (name := name) hwf.1 hl
    rw [ofInstrument_of_decode ht hd] at hp
    have : (assets admin name ((n, stored { a with owner := o }) :: A.filter (·.1 != cid))).length
        = (assets admin name A).length := by
      rw [hp.length_eq]
      simp only [assets, List.filterMap_cons, ofInstrument_stored, List.length_append]
      split <;> simp_all [Nat.add_comm]
    simp only [supplyOf, this]; exact .refl _
  | archive cid c a hl ht hd hi =>
    have hp := assets_filter_perm (admin := admin) (name := name) hwf.1 hl
    rw [ofInstrument_of_decode ht hd] at hp
    simp only [supplyOf, hp.length_eq, List.length_append]
    by_cases hc : a.issuer = admin ∧ a.asset = name
    · simp only [hc, and_self, ite_true, Option.toList, List.length_singleton]
      refine steps_one ⟨a.issuer, hi, ?_⟩
      have hle : (1 : Rat) ≤ ((1 + (assets admin name (A.filter (·.1 != cid))).length : Nat) : Rat) := by
        have := Rat.natCast_nonneg (a := (assets admin name (A.filter (·.1 != cid))).length)
        simp only [Rat.natCast_add]; grind
      have := Supply.Step.burn (admin := admin)
        ⟨((1 + (assets admin name (A.filter (·.1 != cid))).length : Nat) : Rat), fun _ => 0⟩
        a.issuer 1 (by decide) hle
      have heq : ((1 + (assets admin name (A.filter (·.1 != cid))).length : Nat) : Rat) - 1 =
          ((assets admin name (A.filter (·.1 != cid))).length : Rat) := by
        simp only [Rat.natCast_add]; grind
      rw [heq] at this; exact this
    · simp only [hc, ite_false, Option.toList, List.length_nil, Nat.zero_add]; exact .refl _

/-- `SimpleAsset` refines the supply model. -/
theorem supplyRefinement : SupplyRefinement := by
  intro admin name
  refine ⟨?_, ?_⟩
  · simp [supplyAbs, ledgerSystem, LedgerState.empty, assets, supply, Supply.State.init]
  · rintro s ps s' hs ⟨req, cm, rfl, hc⟩
    exact (commit_steps _ (supplyOf admin name) (fun _ _ _ _ _ he hw => supply_eff he hw)
      (reachable_wf hs) hc).2

/-! ## The ownership model -/

/-- How many of the assets `p` owns. -/
def cnt (L : List SimpleAsset) (p : Party) : Rat := ((L.filter (·.owner = p)).length : Rat)

theorem cnt_cons (a : SimpleAsset) (L : List SimpleAsset) (p : Party) :
    cnt (a :: L) p = (if a.owner = p then 1 else 0) + cnt L p := by
  unfold cnt
  by_cases h : a.owner = p <;> simp [h, Rat.natCast_add] <;> grind

theorem cnt_perm {L L' : List SimpleAsset} (h : L.Perm L') : cnt L = cnt L' := by
  funext p; unfold cnt; rw [(h.filter _).length_eq]

theorem cnt_nonneg (L : List SimpleAsset) (p : Party) : 0 ≤ cnt L p := Rat.natCast_nonneg

/-- The ownership abstraction of a list of active contracts. -/
def ownershipOf (admin : Party) (name : String) (A : List (ContractId × Contract)) :
    Ownership.State :=
  ⟨cnt (assets admin name A), fun _ => 0⟩

theorem step_of_eq {admin : Party} {s t t' : Ownership.State} {ps : List Party}
    (h : Ownership.Step admin s ps t) (e : t = t') : (ownership admin).step s ps t' := e ▸ h

theorem ownershipAbs_eq (admin : Party) (name : String) (s : LedgerState) :
    ownershipAbs admin name s = ownershipOf admin name s.active := rfl

theorem ownership_eff {admin : Party} {name : String} {ps : List Party}
    {A A' : List (ContractId × Contract)} {n n' : ContractId}
    (he : Eff ps A n A' n') (hwf : WF A n) :
    (ownership admin).Steps ps (ownershipOf admin name A) (ownershipOf admin name A') := by
  cases he with
  | present => exact .refl _
  | create a hi =>
    by_cases hc : a.issuer = admin ∧ a.asset = name
    · have hA : assets admin name ((n, stored a) :: A) = a :: assets admin name A := by
        simp [assets, ofInstrument_stored, hc]
      refine steps_one (step_of_eq (Ownership.Step.credit (ownershipOf admin name A) ps a.owner 1
        (by decide)) ?_)
      simp only [ownershipOf, hA, Ownership.State.mk.injEq, and_true]
      funext p; simp only [cnt_cons, Ownership.credit]
      by_cases h : p = a.owner <;> simp [h] <;> grind
    · have hA : assets admin name ((n, stored a) :: A) = assets admin name A := by
        simp [assets, ofInstrument_stored, hc]
      simp only [ownershipOf, hA]; exact .refl _
  | transfer cid c a o hl ht hd ho =>
    have hp := assets_filter_perm (admin := admin) (name := name) hwf.1 hl
    rw [ofInstrument_of_decode ht hd] at hp
    obtain ⟨F, hF⟩ : ∃ F, F = assets admin name (A.filter (·.1 != cid)) := ⟨_, rfl⟩
    rw [← hF] at hp
    by_cases hc : a.issuer = admin ∧ a.asset = name
    · simp only [hc, and_self, ite_true, Option.toList, List.cons_append, List.nil_append] at hp
      have hA' : assets admin name ((n, stored { a with owner := o }) :: A.filter (·.1 != cid)) =
          { a with owner := o } :: F := by
        simp [assets, ofInstrument_stored, hc, hF]
      have hbal : cnt (assets admin name A) = cnt (a :: F) := cnt_perm hp
      let mid : Ownership.State :=
        ⟨Ownership.credit (cnt (a :: F)) a.owner (-1), fun _ => 0⟩
      have h1 : Ownership.Step admin (ownershipOf admin name A) ps mid := by
        have := Ownership.Step.debit (admin := admin) (ownershipOf admin name A) ps a.owner ho 1
          (by decide) (by
            simp only [ownershipOf, hbal, cnt_cons, ite_true]
            have := cnt_nonneg F a.owner; grind)
        simpa [ownershipOf, hbal, mid] using this
      have h2 : Ownership.Step admin mid ps (ownershipOf admin name
          ((n, stored { a with owner := o }) :: A.filter (·.1 != cid))) := by
        refine step_of_eq (Ownership.Step.credit mid ps o 1 (by decide)) ?_
        simp only [ownershipOf, hA', mid, Ownership.State.mk.injEq, and_true]
        funext p; simp only [cnt_cons, Ownership.credit]
        by_cases hpo : p = o <;> by_cases hpa : p = a.owner <;> simp_all <;> grind
      exact .cons h1 (steps_one h2)
    · simp only [hc, ite_false, Option.toList, List.nil_append] at hp
      have hA' : assets admin name ((n, stored { a with owner := o }) :: A.filter (·.1 != cid)) =
          F := by
        simp [assets, ofInstrument_stored, hc, hF]
      simp only [ownershipOf, hA', cnt_perm hp]; exact .refl _
  | archive cid c a hl ht hd hi =>
    have hp := assets_filter_perm (admin := admin) (name := name) hwf.1 hl
    rw [ofInstrument_of_decode ht hd] at hp
    by_cases hc : a.issuer = admin ∧ a.asset = name
    · simp only [hc, and_self, ite_true, Option.toList, List.cons_append, List.nil_append] at hp
      have hbal : cnt (assets admin name A) = cnt (a :: assets admin name (A.filter (·.1 != cid))) :=
        cnt_perm hp
      refine steps_one ?_
      refine step_of_eq (Ownership.Step.seize (ownershipOf admin name A) ps
        (hc.1 ▸ hi) a.owner 1 (by decide) (by
          simp only [ownershipOf, hbal, cnt_cons, ite_true]
          have := cnt_nonneg (assets admin name (A.filter (·.1 != cid))) a.owner; grind)) ?_
      simp only [ownershipOf, hbal, Ownership.State.mk.injEq, and_true]
      funext p; simp only [cnt_cons, Ownership.credit]
      by_cases h : p = a.owner <;> simp [h] <;> grind
    · simp only [hc, ite_false, Option.toList, List.nil_append] at hp
      simp only [ownershipOf, cnt_perm hp]; exact .refl _

/-- `SimpleAsset` refines the ownership model. -/
theorem ownershipRefinement : OwnershipRefinement := by
  intro admin name
  refine ⟨?_, ?_⟩
  · simp only [ownershipAbs, ledgerSystem, LedgerState.empty, assets, ownership,
      Ownership.State.init, List.filterMap_nil, List.filter_nil, List.length_nil]
    rfl
  · rintro s ps s' hs ⟨req, cm, rfl, hc⟩
    simp only [ownershipAbs_eq]
    exact (commit_steps _ (ownershipOf admin name) (fun _ _ _ _ _ he hw => ownership_eff he hw)
      (reachable_wf hs) hc).2

end DamlLean.Proofs.SimpleAsset
