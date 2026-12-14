/-
Validity (LMD:853-872).
-/
import LedgerModel.Basis.Consistency
import LedgerModel.Basis.Conformance
import LedgerModel.Basis.Authorization
import LedgerModel.Basis.WellFormedness

namespace LedgerModel

/-- Contracts whose signatories include a party in `P` (LMD:861). A contract's
signatories are read off any node on it in the ledger; on a well-formed
ledger, they are those its contract ID binds. -/
def Ledger.SignedBy (l : Ledger) (P : Party → Prop) (cid : ContractId) : Prop :=
  ∃ n ∈ l.nodes, n.cid = cid ∧ ∃ p ∈ n.signatories, P p

/-- A ledger is valid for the parties `P` (LMD:857-865), plus well-formedness
for the contract binding `bind` (not in LMD, see `WellFormedFor`; LMD assumes
it, LMD:614-615). -/
structure Ledger.ValidFor (bind : ContractBinding) (m : Model) (P : Party → Prop) (l : Ledger) :
    Prop where
  consistent : ConsistentForSet l.nodes (l.SignedBy P)
  conforms : l.Conforms m
  authorized : ∀ cm ∈ l, ∀ a ∈ cm.tx,
    a.InternallyWellAuthorized ∧ ∀ p ∈ a.requiredAuthorizers, P p → p ∈ cm.requesters
  wellFormed : WellFormedFor bind P l.nodes

/-- LMD:867. -/
def Ledger.Valid (bind : ContractBinding) (m : Model) (l : Ledger) : Prop :=
  l.ValidFor bind m (fun _ => True)

/-- Every node names a signatory, so every contract with a node is signed by
some party. -/
theorem Ledger.signedBy_true {l : Ledger} (hsig : ∀ n ∈ l.nodes, n.signatories ≠ [])
    {n : Node} (hn : n ∈ l.nodes) : l.SignedBy (fun _ => True) n.cid := by
  obtain ⟨p, hp⟩ := List.exists_mem_of_ne_nil _ (hsig n hn)
  exact ⟨n, hn, rfl, p, hp, trivial⟩

/-- Sanity check: validity for all parties is consistency, conformance,
well-authorization of every commit, and well-formedness. -/
theorem Ledger.valid_iff (bind : ContractBinding) (m : Model) (l : Ledger) :
    l.Valid bind m ↔
      Consistent l.nodes ∧ l.Conforms m ∧ (∀ cm ∈ l, cm.WellAuthorized) ∧
        WellFormed bind l.nodes := by
  constructor
  · intro ⟨hcons, hconf, hauth, hwf⟩
    refine ⟨fun cid => ?_, hconf, fun cm hcm a ha => ?_, hwf⟩
    · by_cases hc : l.SignedBy (fun _ => True) cid
      · exact hcons cid hc
      · -- No node is on `cid`, so consistency for `cid` holds vacuously.
        have hnone : ∀ n ∈ l.nodes, n.cid ≠ cid := fun n hn hnc =>
          hc (hnc ▸ Ledger.signedBy_true hwf.1 hn)
        refine ⟨fun i j hi _ _ hic _ => absurd hic (hnone _ (List.getElem_mem hi)), ?_⟩
        intro ⟨n, hn, hnc, _⟩
        exact absurd hnc (hnone n hn)
    · exact ⟨(hauth cm hcm a ha).1, fun p hp => (hauth cm hcm a ha).2 p hp trivial⟩
  · intro ⟨hcons, hconf, hauth, hwf⟩
    exact ⟨fun cid _ => hcons cid, hconf,
      fun cm hcm a ha => ⟨(hauth cm hcm a ha).1, fun p hp _ => (hauth cm hcm a ha).2 hp⟩, hwf⟩

end LedgerModel
