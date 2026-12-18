import DamlLean.Target.SimpleDvP
import DamlLean.Proofs.SimpleAsset.Refinement

/-!
# One party moves another's asset, by authority it was lent (plan step 2.3)

The `SimpleAsset` refinements are about a ledger on which only `SimpleAsset` is vetted, and stay
as proved. With the DvP package vetted too, a party can move an asset it does not own, in a
commit that it requests alone: the owner lent its authority by signing a proposal. This file
records one such run, as an `example` that Lean checks by evaluation, and goes no further (phase
4 treats other code).

The run is the setup of `daml/simple-dvp-test/daml/LeanScenarios.daml`: Bank1 issues Alice's
EUR (#0), Bank2 issues Bob's USD (#1), and Alice proposes to swap her EUR for a USD from Bank2
(#2), which she signs. Then Bob alone exercises `AcceptAndSettle`: the `SimpleDvP` it creates
(#3) is signed by Alice and Bob, and its `Settle` transfers Alice's EUR to Bob (#4) and Bob's USD
to Alice (#5). Alice's balance of Bank1's EUR, in the ownership model's abstraction, falls from 1
to 0 in a step that Alice does not take.

So `ledgerSystem` with the DvP package vetted is not a refinement of the ownership model with
the commit's requesters as the parties of a step: the model's debit needs the owner. Phase 4's
proof idea takes the authorizers of the registry's outermost actions as the parties instead;
here those are the actor and the DvP's signatories, Alice among them (`settle_eff`: each asset is
transferred by the actor or a stored signatory of the DvP).
-/

namespace DamlLean.Proofs.SimpleDvP.Lending

open LedgerModel DamlLean.LF DamlLean.Proofs.SimpleAsset
open _root_.SimpleAsset (SimpleAsset)

/-- `SimpleAsset` and `SimpleDvP` vetted. -/
def pkg : Package := _root_.SimpleDvP.package.union _root_.SimpleAsset.package

def assetT := _root_.SimpleAsset.SimpleAsset.templateId
def propT := _root_.SimpleDvP.ProposeSimpleDvP.templateId

def asset (issuer owner what : String) : Value := .record [.party issuer, .party owner, .text what]

/-- The setup: Alice's EUR (#0), Bob's USD (#1), Alice's proposal to swap them (#2). -/
def setup : List CommitReq := [
  ⟨["Bank1"], [.create assetT (asset "Bank1" "Alice" "1 EUR")]⟩,
  ⟨["Bank2"], [.create assetT (asset "Bank2" "Bob" "1 USD")]⟩,
  ⟨["Alice"], [.create propT (.record [.party "Alice", .party "Bob", .contractId 0,
    asset "Bank2" "Bob" "1 USD"])]⟩]

/-- Bob, alone, accepts the proposal and settles, allocating his USD. -/
def bobAcceptsAndSettles : CommitReq :=
  ⟨["Bob"], [.exercise propT 2 "AcceptAndSettle" (.record [.contractId 1])]⟩

/-- The state after a commit, if it succeeds. -/
def after (s : LedgerState) (req : CommitReq) : LedgerState :=
  match s.commit pkg req with
  | .ok (s', _) => s'
  | .error _ => s

/-- A commit that evaluates to success is a step of `ledgerSystem` by its requesters. -/
theorem step_of_isOk {s : LedgerState} {req : CommitReq} (h : (s.commit pkg req).isOk = true) :
    (ledgerSystem pkg).step s req.requesters (after s req) := by
  unfold after
  cases hc : s.commit pkg req with
  | error => simp [hc, Except.isOk, Except.toBool] at h
  | ok p => exact ⟨req, p.2, rfl, by simp [hc]⟩

def s0 : LedgerState := setup.foldl after .empty
def s1 : LedgerState := after s0 bobAcceptsAndSettles

/-- Alice's and Bob's assets. -/
def aliceEUR : SimpleAsset := ⟨"Bank1", "Alice", "1 EUR"⟩
def bobUSD : SimpleAsset := ⟨"Bank2", "Bob", "1 USD"⟩

/-- **The run.** From a reachable state in which Alice owns her EUR, Bob alone takes a step
after which Bob owns it, and Alice's balance of Bank1's EUR falls from 1 to 0. -/
example : ∃ s s', (ledgerSystem pkg).Reachable s ∧ (ledgerSystem pkg).step s ["Bob"] s' ∧
    "Alice" ∉ ["Bob"] ∧
    s.active ? 0 = some aliceEUR ∧ s'.active ? 0 = none (α := SimpleAsset) ∧
    s'.active ? 4 = some { aliceEUR with owner := "Bob" } ∧
    s'.active ? 5 = some { bobUSD with owner := "Alice" } ∧
    (ownershipOf "Bank1" "1 EUR" s.active).balance "Alice" = 1 ∧
    (ownershipOf "Bank1" "1 EUR" s'.active).balance "Alice" = 0 := by
  have r1 := step_of_isOk (s := .empty) (req := setup[0]) (by decide +kernel)
  have r2 := step_of_isOk (s := after .empty setup[0]) (req := setup[1]) (by decide +kernel)
  have r3 := step_of_isOk (s := after (after .empty setup[0]) setup[1]) (req := setup[2])
    (by decide +kernel)
  have hb := step_of_isOk (s := s0) (req := bobAcceptsAndSettles) (by decide +kernel)
  refine ⟨s0, s1, .step (.step (.step .init r1) r2) r3, hb, by decide, ?_⟩
  refine ⟨?_, ?_, ?_, ?_, ?_, ?_⟩ <;> decide +kernel

end DamlLean.Proofs.SimpleDvP.Lending
