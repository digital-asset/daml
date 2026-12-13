import DamlLean.Target.SimpleAsset
import DamlLean.LF.Pretty
import DamlLeanTests.Reachable

/-!
# Tests of the Lean ledger model

Run by `check.sh` as `lake exe daml-lean-tests`. Each test runs commits on the ledger model,
prints the transactions, and checks the outcome; the executable fails if a check does.
-/

open LedgerModel DamlLean.LF

namespace DamlLeanTests

def tid := SimpleAsset.SimpleAsset.templateId

def asset (issuer owner : Party) : Value := .record [.party issuer, .party owner, .text "Cash"]

/-- Submit the commits in order from the empty ledger: the final state and the commits, or the
index and error of the first commit that fails. -/
def runAll (pkg : Package) (reqs : List CommitReq) :
    Except (Nat × CommitErr) (LedgerState × List Commit) :=
  reqs.foldlM (init := (LedgerState.empty, [])) fun (s, cms) req =>
    match s.commit pkg req with
    | .ok (s', cm) => .ok (s', cms ++ [cm])
    | .error e => .error (cms.length, e)

structure Test where
  name : String
  reqs : List CommitReq
  /-- `none`: all commits succeed; `some i`: commit `i` fails, and the error matches. -/
  expect : Option (Nat × (CommitErr → Bool))
  /-- A check on the final state when all succeed. -/
  check : LedgerState → Bool := fun _ => true

def isInterp (p : InterpErr → Bool) : CommitErr → Bool
  | .run (.interp e) => p e
  | _ => false

def notActive (cid : ContractId) : CommitErr → Bool :=
  isInterp fun | .contractNotActive c => c == cid | _ => false

def unauthorized : CommitErr → Bool :=
  isInterp fun | .failedAuthorization _ => true | _ => false

def assertionFailed : CommitErr → Bool
  | .run (.throw "DA.Exception.AssertionFailed:AssertionFailed" _) => true
  | _ => false

def badArgument : CommitErr → Bool
  | .preprocess (.badArgument _) => true
  | _ => false

def unknownChoice : CommitErr → Bool
  | .preprocess (.unknownChoice _ _) => true
  | _ => false

def tests : List Test := [
  { name := "transfer"
    reqs := [
      ⟨["Bank"], [.create tid (asset "Bank" "Alice")]⟩,
      ⟨["Alice"], [.exercise tid 0 "Transfer" (.record [.party "Bob"])]⟩,
      ⟨["Bank"], [.exercise tid 1 "Archive" (.record [])]⟩]
    expect := none
    check := fun s => s.active.isEmpty && s.consumed == [1, 0] && s.ledger.length == 3 },
  { name := "two commands in one commit"
    reqs := [⟨["Bank", "Alice"], [.create tid (asset "Bank" "Alice"),
                                  .exercise tid 0 "Transfer" (.record [.party "Bob"])]⟩]
    expect := none
    check := fun s => s.active.map (·.1) == [1] },
  { name := "double spend"
    reqs := [
      ⟨["Bank"], [.create tid (asset "Bank" "Alice")]⟩,
      ⟨["Alice"], [.exercise tid 0 "Transfer" (.record [.party "Bob"])]⟩,
      ⟨["Alice"], [.exercise tid 0 "Transfer" (.record [.party "Carol"])]⟩]
    expect := some (2, notActive 0) },
  { name := "steal"
    reqs := [⟨["Alice"], [.create tid (asset "Bank" "Alice")]⟩]
    expect := some (0, unauthorized) },
  { name := "present by a third party"
    reqs := [
      ⟨["Bank"], [.create tid (asset "Bank" "Alice")]⟩,
      ⟨["Carol"], [.exercise tid 0 "Present" (.record [.party "Carol", .party "Dave"])]⟩]
    expect := some (1, assertionFailed) },
  { name := "the second command of a commit double-spends"
    reqs := [
      ⟨["Bank"], [.create tid (asset "Bank" "Alice")]⟩,
      ⟨["Alice"], [.exercise tid 0 "Transfer" (.record [.party "Bob"]),
                   .exercise tid 0 "Transfer" (.record [.party "Carol"])]⟩]
    expect := some (1, notActive 0) },
  { name := "bad argument"
    reqs := [⟨["Bank"], [.create tid (.record [.party "Bank"])]⟩]
    expect := some (0, badArgument) },
  { name := "unknown choice"
    reqs := [
      ⟨["Bank"], [.create tid (asset "Bank" "Alice")]⟩,
      ⟨["Alice"], [.exercise tid 0 "Steal" (.record [])]⟩]
    expect := some (1, unknownChoice) }]

def runTest (t : Test) : IO Bool := do
  IO.println s!"== {t.name}"
  match runAll SimpleAsset.package t.reqs, t.expect with
  | .ok (s, cms), none =>
    for cm in cms do IO.println cm.pretty
    if t.check s then pure true else IO.println "FAIL: final state" *> pure false
  | .ok (_, cms), some (i, _) =>
    for cm in cms do IO.println cm.pretty
    IO.println s!"FAIL: expected commit {i} to fail" *> pure false
  | .error (i, e), none =>
    IO.println s!"FAIL: commit {i} failed: {repr e}" *> pure false
  | .error (i, e), some (j, p) =>
    IO.println s!"commit {i} fails: {repr e}"
    if i == j && p e then pure true else IO.println "FAIL: unexpected failure" *> pure false

end DamlLeanTests

def main : IO UInt32 := do
  let mut ok := true
  for t in DamlLeanTests.tests do
    ok := (← DamlLeanTests.runTest t) && ok
  IO.println (if ok then "all tests pass" else "SOME TESTS FAIL")
  pure (if ok then 0 else 1)
