import DamlLean.Proofs.SimpleAsset.Refinement

/-!
# Enabledness (phase F, step F.2): proposed statements, not yet proved

REVIEW(maintainer): proposed statements. The refinements say that every step a ledger takes is
allowed by the models; they hold of a registry that refuses everything. These say that the steps
the models are about can be taken: an owner can always move its asset, an issuer can always mint
and burn. Proving them needs specs that a run succeeds (total correctness), which the effect
summaries do not give (they say nothing when the code throws): step F.2.
-/

namespace DamlLean.Proofs.SimpleAsset

open LedgerModel DamlLean.LF _root_.SimpleAsset Refinement

/-- In every reachable state, the owner of an asset can, alone, move it to anybody: the contract
is archived and an asset like it, owned by the recipient, is active. -/
def OwnerCanTransfer : Prop :=
  ∀ s, (ledgerSystem SimpleAsset.package).Reachable s →
  ∀ (cid : ContractId) (a : SimpleAsset) (q : Party), s.active ? cid = some a →
  ∃ s' cid', (ledgerSystem SimpleAsset.package).step s [a.owner] s' ∧
    s'.active ? cid = none (α := SimpleAsset) ∧ s'.active ? cid' = some { a with owner := q }

/-- In every reachable state, an issuer can, alone, mint one more of its instrument, to anybody. -/
def IssuerCanMint : Prop :=
  ∀ s, (ledgerSystem SimpleAsset.package).Reachable s → ∀ (issuer owner : Party) (name : String),
  ∃ s', (ledgerSystem SimpleAsset.package).step s [issuer] s' ∧
    (supplyOf issuer name s'.active).supply = (supplyOf issuer name s.active).supply + 1 ∧
    (ownershipOf issuer name s'.active).balance owner = (ownershipOf issuer name s.active).balance owner + 1

/-- In every reachable state, the issuer of an asset can, alone, burn it. -/
def IssuerCanBurn : Prop :=
  ∀ s, (ledgerSystem SimpleAsset.package).Reachable s →
  ∀ (cid : ContractId) (a : SimpleAsset), s.active ? cid = some a →
  ∃ s', (ledgerSystem SimpleAsset.package).step s [a.issuer] s' ∧
    (supplyOf a.issuer a.asset s'.active).supply = (supplyOf a.issuer a.asset s.active).supply - 1

end DamlLean.Proofs.SimpleAsset
