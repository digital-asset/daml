import DamlLean.Target.SimpleDvP
import DamlLean.Proofs.SimpleAsset.Effects

/-!
# Effect summaries of `SimpleDvP`, composed (plan step 2.2)

Formulation C of background, section 6: per choice, what it does to the active contracts and
the counter, with the authority it needs, in the standard form `At ps A n`
(`DamlLean.LF.Contracts`). Each summary is proved by `daml_eff` alone, from the summaries of the
choices it exercises, which `vcgen` uses as specs; no proof here unfolds a callee:

- `Settle` from `SimpleAsset`'s `Transfer` (twice);
- `Accept` from the primitives `fetch` and `create`, and the generated spec `SimpleAsset.eq_spec`
  of the derived `==`;
- `AcceptAndSettle` and `Execute` from `Accept` and `Settle`.

The last two are stated for well-formed ids (`A.WF n`): the new `SimpleDvP` gets the id `n`,
which `Settle` archives again, and only freshness says that this leaves `A` as it was. With
`WF`, the statement is the transaction a Daml developer knows: the proposal (and, for
`Execute`, the `AcceptAndSettleDvP` contract) and both assets are archived, the assets are
recreated with swapped owners, and the `SimpleDvP` contract does not survive.

`A.signatories cid` is the signatories *stored* with a contract: the authority a choice on it
runs with, besides its controllers. For an arbitrary `A` it need not be what the template
computes, so the summaries say who authorizes the transfers in terms of it.
-/

namespace DamlLean.Proofs.SimpleDvP

open Std.WP LedgerModel DamlLean.LF _root_.SimpleDvP
open _root_.SimpleAsset (SimpleAsset)
set_option experimental.vcgen true

/-- `Settle` on `cid`: the `SimpleDvP` contract `d` at `cid` is archived, and both assets are
transferred, each by the actor or a signatory of `d` as stored: the parties of a DvP lend their
authority to its `Settle`. The actor is one of the two parties (the `assert`). -/
@[spec] theorem settle_eff (cid : ContractId) (arg : Settle) (ps : List Party) (A : Active)
    (n : ContractId) :
    ⦃ At ps A n ⦄
    exercise SimpleDvP.template SimpleDvP.Choices.Settle cid arg
    ⦃ fun r ctx s => ∃ (d : SimpleDvP) (a1 a2 : SimpleAsset),
        A ? cid = some d ∧ arg.actor ∈ ps ∧ (arg.actor = d.party1 ∨ arg.actor = d.party2) ∧
        (A - cid) ? d.asset1 = some a1 ∧ a1.owner ∈ arg.actor :: A.signatories cid ∧
        (A - cid - d.asset1 ⊎ (n, { a1 with owner := d.party2 })) ? d.asset2 = some a2 ∧
        a2.owner ∈ arg.actor :: A.signatories cid ∧
        r = (n, n + 1) ∧
        At ps (A - cid - d.asset1 ⊎ (n, { a1 with owner := d.party2 }) - d.asset2
          ⊎ (n + 1, { a2 with owner := d.party1 })) (n + 2) ctx s;
      (fun _ => True, fun _ => True) ⦄ := by
  daml_eff

/-- `Accept` on `cid`: the proposal `p` at `cid` is archived, the asset to allocate is the
expected one (the `fetch` and the `assert`), and a `SimpleDvP` between proposer and counterparty
is created; the counterparty authorizes it. -/
@[spec] theorem accept_eff (cid : ContractId) (arg : Accept) (ps : List Party) (A : Active)
    (n : ContractId) :
    ⦃ At ps A n ⦄
    exercise ProposeSimpleDvP.template ProposeSimpleDvP.Choices.Accept cid arg
    ⦃ fun r ctx s => ∃ p : ProposeSimpleDvP,
        A ? cid = some p ∧ p.counterparty ∈ ps ∧
        (A - cid) ? arg.toBeAllocated = some p.expected ∧ r = n ∧
        At ps (A - cid ⊎ (n, (⟨p.proposer, p.counterparty, p.allocated, arg.toBeAllocated⟩ : SimpleDvP))) (n + 1) ctx s;
      (fun _ => True, fun _ => True) ⦄ := by
  daml_eff

/-- `AcceptAndSettle` on `cid` (non-consuming, but its `Accept` archives the proposal): the
proposal `p` and both assets are archived, and the assets are recreated with swapped owners:
the counterparty receives the allocated asset `a1`, the proposer the expected one. -/
theorem acceptAndSettle_eff (cid : ContractId) (arg : AcceptAndSettle) (ps : List Party)
    (A : Active) (n : ContractId) (hwf : A.WF n) :
    ⦃ At ps A n ⦄
    exercise ProposeSimpleDvP.template ProposeSimpleDvP.Choices.AcceptAndSettle cid arg
    ⦃ fun r ctx s => ∃ (p : ProposeSimpleDvP) (a1 : SimpleAsset),
        A ? cid = some p ∧ p.counterparty ∈ ps ∧
        (A - cid) ? p.allocated = some a1 ∧
        (A - cid - p.allocated) ? arg.toBeAllocated = some p.expected ∧
        r = (n + 1, n + 2) ∧
        At ps (A - cid - p.allocated - arg.toBeAllocated
          ⊎ (n + 1, { a1 with owner := p.counterparty })
          ⊎ (n + 2, { p.expected with owner := p.proposer })) (n + 3) ctx s;
      (fun _ => True, fun _ => True) ⦄ := by
  daml_eff

/-- `Execute` on `cid`: as `AcceptAndSettle`, on the proposal `arg.proposal`, and the
`AcceptAndSettleDvP` contract `e` at `cid` is archived too. The proposal's counterparty is `e`'s
or a signatory of `e` as stored. -/
theorem execute_eff (cid : ContractId) (arg : Execute) (ps : List Party)
    (A : Active) (n : ContractId) (hwf : A.WF n) :
    ⦃ At ps A n ⦄
    exercise AcceptAndSettleDvP.template AcceptAndSettleDvP.Choices.Execute cid arg
    ⦃ fun r ctx s => ∃ (e : AcceptAndSettleDvP) (p : ProposeSimpleDvP) (a1 : SimpleAsset),
        A ? cid = some e ∧ e.counterparty ∈ ps ∧
        (A - cid) ? arg.proposal = some p ∧ p.counterparty ∈ e.counterparty :: A.signatories cid ∧
        (A - cid - arg.proposal) ? p.allocated = some a1 ∧
        (A - cid - arg.proposal - p.allocated) ? arg.toBeAllocated = some p.expected ∧
        r = (n + 1, n + 2) ∧
        At ps (A - cid - arg.proposal - p.allocated - arg.toBeAllocated
          ⊎ (n + 1, { a1 with owner := p.counterparty })
          ⊎ (n + 2, { p.expected with owner := p.proposer })) (n + 3) ctx s;
      (fun _ => True, fun _ => True) ⦄ := by
  daml_eff

end DamlLean.Proofs.SimpleDvP
