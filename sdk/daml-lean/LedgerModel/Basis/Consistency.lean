/-
Consistency (LMD:391-515).
-/
import LedgerModel.Basis.Structure

namespace LedgerModel

/-- Internal consistency for contract `cid` (LMD:448-454), stated on the nodes of an
action, transaction, or ledger in execution order. Node `i` executes before node
`j` iff `i < j` (LMD:417-419); distinct nodes are distinct positions. -/
def InternallyConsistentFor (ns : List Node) (cid : ContractId) : Prop :=
  ∀ (i j : Nat) (hi : i < ns.length) (hj : j < ns.length), i ≠ j →
    ns[i].cid = cid → ns[j].cid = cid →
    (ns[i].IsCreate → i < j) ∧ (ns[j].Consumes → i < j)

/-- Consistency for contract `cid` (LMD:504-508): internally consistent, and a
used contract is also created. -/
def ConsistentFor (ns : List Node) (cid : ContractId) : Prop :=
  InternallyConsistentFor ns cid ∧
    ((∃ n ∈ ns, n.cid = cid ∧ n.Uses) → ∃ n ∈ ns, n.cid = cid ∧ n.IsCreate)

/-- Consistency for a set of contracts (LMD:510). -/
def ConsistentForSet (ns : List Node) (cids : ContractId → Prop) : Prop :=
  ∀ cid, cids cid → ConsistentFor ns cid

def Consistent (ns : List Node) : Prop := ∀ cid, ConsistentFor ns cid

end LedgerModel
