import DamlLean.Target.SimpleAsset
import DamlLean.Target.SimpleDvP
import DamlLean.LF.Pretty
import DamlLeanTests.Reachable

/-!
# Tests of the Lean ledger model

Run by `check.sh` as `lake exe daml-lean-tests`. Each test runs commits on the ledger model,
prints the transactions, and checks the outcome; the executable fails if a check does.

`lake exe daml-lean-tests --oracle DIR` writes, for each test that mirrors a Daml Script of
`daml/simple-asset-test/daml/LeanScenarios.daml`, the run in the normalised form of
`tests/oracle/compare.py`, which compares it with the engine's (plan step 1.4).
-/

open LedgerModel DamlLean.LF

namespace DamlLeanTests

def tid := SimpleAsset.SimpleAsset.templateId

def asset (issuer owner : Party) (what := "Cash") : Value :=
  .record [.party issuer, .party owner, .text what]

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
  /-- The Daml Script in a `LeanScenarios.daml` that runs the same scenario on the engine. -/
  script : Option String := none
  /-- The vetted code. -/
  pkg : Package := SimpleAsset.package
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
  { name := "transfer", script := "leanTransfer"
    reqs := [
      ⟨["Bank"], [.create tid (asset "Bank" "Alice")]⟩,
      ⟨["Alice"], [.exercise tid 0 "Transfer" (.record [.party "Bob"])]⟩,
      ⟨["Bank"], [.exercise tid 1 "Archive" (.record [])]⟩]
    expect := none
    check := fun s => s.active.isEmpty && s.consumed == [1, 0] && s.ledger.length == 3 },
  { name := "two commands in one commit", script := "leanTwoCommands"
    reqs := [⟨["Bank", "Alice"], [.create tid (asset "Bank" "Alice"),
                                  .exercise tid 0 "Transfer" (.record [.party "Bob"])]⟩]
    expect := none
    check := fun s => s.active.map (·.1) == [1] },
  { name := "double spend", script := "leanDoubleSpend"
    reqs := [
      ⟨["Bank"], [.create tid (asset "Bank" "Alice")]⟩,
      ⟨["Alice"], [.exercise tid 0 "Transfer" (.record [.party "Bob"])]⟩,
      ⟨["Alice"], [.exercise tid 0 "Transfer" (.record [.party "Carol"])]⟩]
    expect := some (2, notActive 0) },
  { name := "steal", script := "leanSteal"
    reqs := [⟨["Alice"], [.create tid (asset "Bank" "Alice")]⟩]
    expect := some (0, unauthorized) },
  { name := "present by a third party", script := "leanPresentThirdParty"
    reqs := [
      ⟨["Bank"], [.create tid (asset "Bank" "Alice")]⟩,
      ⟨["Carol"], [.exercise tid 0 "Present" (.record [.party "Carol", .party "Dave"])]⟩]
    expect := some (1, assertionFailed) },
  { name := "the second command of a commit double-spends", script := "leanDoubleSpendInCommit"
    reqs := [
      ⟨["Bank"], [.create tid (asset "Bank" "Alice")]⟩,
      ⟨["Alice"], [.exercise tid 0 "Transfer" (.record [.party "Bob"]),
                   .exercise tid 0 "Transfer" (.record [.party "Carol"])]⟩]
    expect := some (1, notActive 0) },
  { name := "steal by transfer", script := "leanStealTransfer"
    reqs := [
      ⟨["Bank"], [.create tid (asset "Bank" "Bob" "1 USD")]⟩,
      ⟨["Alice"], [.exercise tid 0 "Transfer" (.record [.party "Alice"])]⟩]
    expect := some (1, unauthorized) },
  { name := "present an archived asset", script := "leanProjectionReflect"
    reqs := [
      ⟨["Bank"], [.create tid (asset "Bank" "Alice" "1 EUR")]⟩,
      ⟨["Alice"], [.exercise tid 0 "Transfer" (.record [.party "Bob"])]⟩,
      ⟨["Bank"], [.exercise tid 0 "Present" (.record [.party "Bank", .party "Vivian"])]⟩]
    expect := some (2, notActive 0) },
  { name := "present", script := "leanPresent"
    reqs := [
      ⟨["Bank"], [.create tid (asset "Bank" "Alice")]⟩,
      ⟨["Alice"], [.exercise tid 0 "Present" (.record [.party "Alice", .party "Vivian"])]⟩]
    expect := none
    check := fun s => s.active.map (·.1) == [0] },
  { name := "give", script := "leanGive"
    reqs := [
      ⟨["Bank"], [.create tid (asset "Bank" "Alice")]⟩,
      ⟨["Alice"], [.exercise tid 0 "Give" (.record [.party "Bob"])]⟩,
      ⟨["Bob"], [.exercise tid 1 "Give" (.record [.party "Carol"])]⟩]
    expect := none
    check := fun s => s.active.map (·.1) == [2] && s.consumed == [1, 0] },
  { name := "steal by give", script := "leanStealGive"
    reqs := [
      ⟨["Bank"], [.create tid (asset "Bank" "Bob" "1 USD")]⟩,
      ⟨["Alice"], [.exercise tid 0 "Give" (.record [.party "Alice"])]⟩]
    expect := some (1, unauthorized) },
  { name := "bad argument"
    reqs := [⟨["Bank"], [.create tid (.record [.party "Bank"])]⟩]
    expect := some (0, badArgument) },
  { name := "unknown choice"
    reqs := [
      ⟨["Bank"], [.create tid (asset "Bank" "Alice")]⟩,
      ⟨["Alice"], [.exercise tid 0 "Steal" (.record [])]⟩]
    expect := some (1, unknownChoice) }]

/-! ## `SimpleDvP`, with `SimpleAsset` -/

def dvpPkg : Package := SimpleDvP.package.union SimpleAsset.package
def propT := SimpleDvP.ProposeSimpleDvP.templateId
def dvpT := SimpleDvP.SimpleDvP.templateId
def helperT := SimpleDvP.AcceptAndSettleDvP.templateId

/-- Alice's proposal to swap her asset `allocated` for Bob's `1 USD` from Bank2. -/
def proposal (allocated : ContractId) : Value :=
  .record [.party "Alice", .party "Bob", .contractId allocated, asset "Bank2" "Bob" "1 USD"]

/-- `setup` of `LeanScenarios.daml`: Alice's EUR (#0), Bob's USD (#1), the proposal (#2). -/
def dvpSetup : List CommitReq := [
  ⟨["Bank1"], [.create tid (asset "Bank1" "Alice" "1 EUR")]⟩,
  ⟨["Bank2"], [.create tid (asset "Bank2" "Bob" "1 USD")]⟩,
  ⟨["Alice"], [.create propT (proposal 0)]⟩]

def accept (usd : ContractId) : Command := .exercise propT 2 "Accept" (.record [.contractId usd])

def dvpTests : List Test := [
  { name := "DvP: accept, then settle", script := "leanDvpAcceptThenSettle", pkg := dvpPkg
    reqs := dvpSetup ++ [⟨["Bob"], [accept 1]⟩,
      ⟨["Bob"], [.exercise dvpT 3 "Settle" (.record [.party "Bob"])]⟩]
    expect := none
    check := fun s => s.active.map (·.1) == [5, 4] },
  { name := "DvP: accept and settle", script := "leanDvpAcceptAndSettle", pkg := dvpPkg
    reqs := dvpSetup ++ [⟨["Bob"], [.exercise propT 2 "AcceptAndSettle" (.record [.contractId 1])]⟩]
    expect := none
    check := fun s => s.active.map (·.1) == [5, 4] },
  { name := "DvP: the helper contract", script := "leanDvpExecute", pkg := dvpPkg
    reqs := dvpSetup ++ [⟨["Bob"], [.create helperT (.record [.party "Bob"]),
      .exercise helperT 3 "Execute" (.record [.contractId 2, .contractId 1])]⟩]
    expect := none
    check := fun s => s.active.map (·.1) == [6, 5] },
  { name := "DvP: the wrong asset", script := "leanDvpWrongAsset", pkg := dvpPkg
    reqs := dvpSetup ++ [⟨["Bank2"], [.create tid (asset "Bank2" "Bob" "2 USD")]⟩, ⟨["Bob"], [accept 3]⟩]
    expect := some (4, assertionFailed) },
  { name := "DvP: fetch of another's asset", script := "leanDvpFetchOthers", pkg := dvpPkg
    reqs := dvpSetup ++ [⟨["Bank2"], [.create tid (asset "Bank2" "Carol" "1 USD")]⟩, ⟨["Bob"], [accept 3]⟩]
    expect := some (4, unauthorized) },
  { name := "DvP: settle by a stranger", script := "leanDvpSettleByStranger", pkg := dvpPkg
    reqs := dvpSetup ++ [⟨["Bob"], [accept 1]⟩,
      ⟨["Carol"], [.exercise dvpT 3 "Settle" (.record [.party "Carol"])]⟩]
    expect := some (4, assertionFailed) },
  { name := "DvP: create without the other signatory", script := "leanDvpCreateAuthError", pkg := dvpPkg
    reqs := dvpSetup ++ [⟨["Bob"], [.create dvpT
      (.record [.party "Alice", .party "Bob", .contractId 0, .contractId 1])]⟩]
    expect := some (3, unauthorized) },
  { name := "DvP: nested authorization", script := "leanDvpNestedAuthError", pkg := dvpPkg
    reqs := [⟨["Bank1"], [.create tid (asset "Bank1" "Carol" "1 CHF")]⟩,
      ⟨["Bank2"], [.create tid (asset "Bank2" "Bob" "1 USD")]⟩,
      ⟨["Alice"], [.create propT (proposal 0)]⟩,
      ⟨["Bob"], [.exercise propT 2 "AcceptAndSettle" (.record [.contractId 1])]⟩]
    expect := some (3, unauthorized) },
  { name := "DvP: accept twice", script := "leanDvpAcceptTwice", pkg := dvpPkg
    reqs := dvpSetup ++ [⟨["Bob"], [accept 1]⟩, ⟨["Bob"], [accept 1]⟩]
    expect := some (4, notActive 2) }]

def allTests : List Test := tests ++ dvpTests

/-! ## The normalised form of `tests/oracle/compare.py` -/

def normParties (ps : List Party) : String :=
  ", ".intercalate ((ps.mergeSort (fun a b => decide (a ≤ b))).map (s!"'{·}'"))

partial def normAction (indent : String) : Action → List String
  | .create n =>
    [s!"{indent}create {n.templateId.qualifiedName} sig {normParties n.signatories} " ++
      s!"obs {normParties (n.observers.filter (· ∉ n.signatories))} arg {n.arg.pretty} -> #{n.cid}"]
  | .fetch n => [s!"{indent}fetch #{n.cid} ({n.templateId.qualifiedName}) by {normParties n.actors}"]
  | .exercise n cs =>
    let kind := match n.kind with | .consuming => "consuming" | .nonconsuming => "nonconsuming"
    (s!"{indent}exercise {kind} {n.choice.name} on #{n.cid} ({n.templateId.qualifiedName}) " ++
      s!"by {normParties n.actors} arg {n.choiceArg.pretty} -> {n.result.pretty}") ::
      cs.flatMap (normAction (indent ++ "  "))

def normReason : CommitErr → String
  | .run (.interp (.failedAuthorization _)) => "authorization"
  | .run (.interp (.contractNotActive _)) => "notActive"
  | .run (.interp (.contractNotFound _)) => "notFound"
  | .run (.throw ty _) => s!"throw {ty}"
  | .run (.preconditionFailed _ _) => "throw DA.Exception.PreconditionFailed:PreconditionFailed"
  | e => s!"other: {repr e}"

def normalised (t : Test) : List String :=
  let commits (cms : List Commit) := cms.flatMap fun cm => "commit" :: cm.tx.flatMap (normAction "  ")
  match runAll t.pkg t.reqs with
  | .ok (_, cms) => commits cms
  | .error (i, e) =>
    -- The commits before the failing one, then the failure.
    match runAll t.pkg (t.reqs.take i) with
    | .ok (_, cms) =>
      commits cms ++ [s!"failed by {normParties (t.reqs[i]?.map (·.requesters) |>.getD [])}: {normReason e}"]
    | .error _ => ["unreachable"]

def runTest (t : Test) : IO Bool := do
  IO.println s!"== {t.name}"
  match runAll t.pkg t.reqs, t.expect with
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

def main (args : List String) : IO UInt32 := do
  if let ["--oracle", dir] := args then
    IO.FS.createDirAll dir
    for t in DamlLeanTests.allTests do
      if let some name := t.script then
        IO.FS.writeFile s!"{dir}/{name}.txt" ("\n".intercalate (DamlLeanTests.normalised t) ++ "\n")
    return 0
  let mut ok := true
  for t in DamlLeanTests.allTests do
    ok := (← DamlLeanTests.runTest t) && ok
  IO.println (if ok then "all tests pass" else "SOME TESTS FAIL")
  pure (if ok then 0 else 1)
