import DamlLean.Proofs.SimpleAsset.Refinement

/-!
# Runs through the abstraction functions (phase F, step F.2)

`Refines` holds of any system that never steps, so the refinements of `Refinement.lean` mean
what they are meant to only if the abstraction functions follow the ledger. This file checks, by
evaluation, a run on a ledger with only `SimpleAsset` vetted that takes each kind of step of the
two models: the issuer mints an asset (supply 0 → 1, a credit to its owner), the owner transfers
it (a debit and a credit), the issuer archives it (supply 1 → 0, a seizure); and that the
supply's abstraction moves by the model's `mint` and `burn` steps, taken by the issuer.
-/

namespace DamlLean.Proofs.SimpleAsset.Runs

open LedgerModel DamlLean.LF DamlLean.Proofs.SimpleAsset Refinement

def pkg : Package := _root_.SimpleAsset.package
def assetT := _root_.SimpleAsset.SimpleAsset.templateId
def asset (issuer owner what : String) : Value := .record [.party issuer, .party owner, .text what]

/-- Bank1 issues Alice's EUR (#0); Alice transfers it to Bob (#1); Bank1 archives it. -/
def mintIt : CommitReq := ⟨["Bank1"], [.create assetT (asset "Bank1" "Alice" "EUR")]⟩
def transferIt : CommitReq := ⟨["Alice"], [.exercise assetT 0 "Transfer" (.record [.party "Bob"])]⟩
def archiveIt : CommitReq := ⟨["Bank1"], [.exercise assetT 1 "Archive" (.record [])]⟩

def after (s : LedgerState) (req : CommitReq) : LedgerState :=
  match s.commit pkg req with
  | .ok (s', _) => s'
  | .error _ => s

theorem step_of_isOk {s : LedgerState} {req : CommitReq} (h : (s.commit pkg req).isOk = true) :
    (ledgerSystem pkg).step s req.requesters (after s req) := by
  unfold after
  cases hc : s.commit pkg req with
  | error => simp [hc, Except.isOk, Except.toBool] at h
  | ok p => exact ⟨req, p.2, rfl, by simp [hc]⟩

def s1 : LedgerState := after .empty mintIt
def s2 : LedgerState := after s1 transferIt
def s3 : LedgerState := after s2 archiveIt

abbrev sup (s : LedgerState) := supplyOf "Bank1" "EUR" s.active
abbrev bal (s : LedgerState) (p : Party) := (ownershipOf "Bank1" "EUR" s.active).balance p

/-- **The run**, and how the abstractions follow it. -/
example : (ledgerSystem pkg).Reachable s3 ∧
    -- mint: the supply grows by one, credited to Alice
    (sup .empty).supply = 0 ∧ (sup s1).supply = 1 ∧ bal s1 "Alice" = 1 ∧
    -- transfer: Alice's balance falls, Bob's grows, the supply stays
    (sup s2).supply = 1 ∧ bal s2 "Alice" = 0 ∧ bal s2 "Bob" = 1 ∧
    -- archive: the supply falls by one, seized from Bob
    (sup s3).supply = 0 ∧ bal s3 "Bob" = 0 := by
  have r1 := step_of_isOk (s := .empty) (req := mintIt) (by decide +kernel)
  have r2 := step_of_isOk (s := s1) (req := transferIt) (by decide +kernel)
  have r3 := step_of_isOk (s := s2) (req := archiveIt) (by decide +kernel)
  refine ⟨.step (.step (.step .init r1) r2) r3, ?_⟩
  refine ⟨?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_⟩ <;> decide +kernel

/-- The supply's abstraction moves by the model's steps, taken by the issuer: `mint` on the
first commit, none on the transfer, `burn` on the archive. -/
example : Supply.Step "Bank1" (sup .empty) "Bank1" (sup s1) ∧ sup s2 = sup s1 ∧
    Supply.Step "Bank1" (sup s2) "Bank1" (sup s3) := by
  have e1 : sup s1 = { sup .empty with supply := (sup .empty).supply + 1 } := by
    simp only [supplyOf, Supply.State.mk.injEq, and_true]; decide +kernel
  have e2 : sup s2 = sup s1 := by
    simp only [supplyOf, Supply.State.mk.injEq, and_true]; decide +kernel
  have e3 : sup s3 = { sup s2 with supply := (sup s2).supply - 1 } := by
    simp only [supplyOf, Supply.State.mk.injEq, and_true]; decide +kernel
  refine ⟨e1 ▸ .mint _ 1 (by decide), e2, e3 ▸ .burn _ "Bank1" 1 (by decide) ?_⟩
  rw [e2]; simp only [supplyOf]; decide +kernel

end DamlLean.Proofs.SimpleAsset.Runs
