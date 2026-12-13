/-
Sanity checks: the integrity examples of LMD:243-376 and LMD:843-851 behave as
LMD says.
-/
import LedgerModel.Basis.Validity

namespace LedgerModel.Examples

open Action

-- Lemmas that decide `⊆` on literal party lists.
attribute [local simp] List.cons_subset List.nil_subset List.mem_cons List.mem_append

/-! Helpers for the running example's templates (LMD:19-31).
`SimpleAsset` has the issuer as signatory and the owner as observer,
as the required authorizers table of LMD:732-743 shows. -/

def dvpPkg := "dvp-pkg"
def simpleAsset : TemplateId := { packageId := dvpPkg, qualifiedName := "SimpleDvP:SimpleAsset" }
def simpleDvP : TemplateId := { packageId := dvpPkg, qualifiedName := "SimpleDvP:SimpleDvP" }

def assetArg (issuer owner : Party) (what : String := "1 EUR") : Value :=
  .record [.party issuer, .party owner, .text what]

def asset (cid : ContractId) (issuer owner : Party) (what : String := "1 EUR") : Action :=
  create { cid, templateId := simpleAsset, arg := assetArg issuer owner what,
           signatories := [issuer], observers := [owner] }

/-- A consuming Exercise on contract `cid` with argument `arg`. -/
def exe (cid : ContractId) (tpl : TemplateId) (arg : Value) (choice : String)
    (choiceArg : Value) (actors sigs : List Party) (result : Value) (cs : List Action) :
    Action :=
  exercise { kind := .consuming, cid, interfaceId := none, templateId := tpl,
             choice := { name := choice }, choiceArg, actors, choiceObservers := [],
             result, signatories := sigs, arg } cs

/-- `Transfer` on asset `cid`: the owner is the actor; creates the new asset. -/
def transfer (cid newCid : ContractId) (issuer owner newOwner : Party) : Action :=
  exe cid simpleAsset (assetArg issuer owner) "Transfer" (.record [.party newOwner]) [owner]
    [issuer] (.contractId newCid) [asset newCid issuer newOwner]

/-! ### Unauthorized transfer (LMD:287-305)
Alice requests Bob's transfer. -/

def steal : Commit :=
  { updateId := "TX 1", requesters := ["Alice"],
    tx := [transfer 1 2 "Bank" "Bob" "Alice"] }

example : ¬ steal.WellAuthorized := by
  intro h
  have := (h _ (List.mem_singleton_self _)).2
  simp [steal, Action.requiredAuthorizers, transfer, exe, Action.root, Node.requiredAuthorizers] at this

/-! ### Skip the propose-accept workflow (LMD:307-338)
Bob creates the `SimpleDvP` #3 with Alice as signatory and settles it. -/

/-- Node ④: Bob's `Settle` on #3, with the two `Transfer` legs ⑤ and ⑦. -/
def dvpArg : Value := .record [.party "Alice", .party "Bob", .contractId 1, .contractId 2]

def settle (dvp : ContractId) (asset1Owner : Party) : Action :=
  exe dvp simpleDvP dvpArg "Settle" (.record [.party "Bob"]) ["Bob"] ["Alice", "Bob"]
    (.record [.contractId 5, .contractId 6])
    [transfer 1 5 "Bank1" asset1Owner "Bob", transfer 2 6 "Bank2" "Bob" "Alice"]

def dvpCreate : Action :=
  create { cid := 3, templateId := simpleDvP, arg := dvpArg,
           signatories := ["Alice", "Bob"], observers := [] }

def skip : Commit :=
  { updateId := "TX 2", requesters := ["Bob"], tx := [dvpCreate, settle 3 "Alice"] }

/-- ③ fails: Alice is a signatory but not a requester (LMD:334). -/
example : ¬ skip.WellAuthorized := by
  intro h
  have := (h dvpCreate (by simp [skip])).2
  simp [skip, Action.requiredAuthorizers, dvpCreate, Action.root, Node.requiredAuthorizers] at this

/-- ④ itself is well-authorized: Alice delegates via #3 (LMD:802-806). -/
example : (settle 3 "Alice").WellAuthorized ["Bob"] := by
  simp [Action.WellAuthorized, settle, transfer, exe, asset,
    Action.internallyWellAuthorized_exercise, Action.internallyWellAuthorized_create,
    Action.requiredAuthorizers, Action.root, Node.requiredAuthorizers]

/-! ### Allocate someone else's asset (LMD:340-376)
The first leg transfers Carol's asset; Carol is not in its context. -/

example : ¬ (settle 4 "Carol").InternallyWellAuthorized := by
  simp [settle, transfer, exe, asset,
    Action.internallyWellAuthorized_exercise, Action.internallyWellAuthorized_create,
    Action.WellAuthorized, Action.requiredAuthorizers, Action.root, Node.requiredAuthorizers]

/-! ### Double spend (LMD:243-270)
Alice transfers asset #1 twice. -/

def doubleSpend : Ledger :=
  [ { updateId := "TX 0", requesters := ["Bank"], tx := [asset 1 "Bank" "Alice"] },
    { updateId := "TX 1", requesters := ["Alice"], tx := [transfer 1 2 "Bank" "Alice" "Bob"] },
    { updateId := "TX 2", requesters := ["Alice"], tx := [transfer 1 3 "Bank" "Alice" "Carol"] } ]

/-- Nodes: ① create #1, ② exercise #1, create #2, ④ exercise #1, create #3.
With n₁ = ④ (index 3) and n₂ = ② (index 1), the consuming n₂ does not come
after n₁ (LMD:484). -/
example : ¬ InternallyConsistentFor doubleSpend.nodes 1 := by
  intro h
  have := (h 3 1 (by decide) (by decide) (by decide) (by decide) (by decide)).2 (by decide)
  omega

/-! ## Conformance

A stand-in for the Daml model of LMD:19-31. It reads the controllers from the
contract and choice arguments, as the templates' `controller` clauses do:
`Transfer` is controlled by the asset's owner, `Settle` by its `actor` argument.
`Settle` has exactly two consequences (LMD:276-277). -/

/-- The `i`-th field of a record value, if it is a party. -/
def partyField (v : Value) (i : Nat) : List Party :=
  match v with
  | .record fs =>
    match fs[i]? with
    | some (.party p) => [p]
    | _ => []
  | _ => []

def controllers (tpl : TemplateId) (arg : Value) (choice : ChoiceId) (choiceArg : Value) :
    List Party :=
  if tpl = simpleAsset ∧ choice.name = "Transfer" then partyField arg 1
  else if tpl = simpleDvP ∧ choice.name = "Settle" then partyField choiceArg 0
  else []

def dvpModel : Model
  | .exercise n cs =>
    n.actors =ₛ controllers n.templateId n.arg n.choice n.choiceArg ∧
      (n.choice.name = "Settle" → cs.length = 2)
  | _ => True

attribute [local simp] Action.Conforms dvpModel controllers partyField SameParties

/-- One leg only (LMD:272-281): `Settle` with one consequence does not conform. -/
example : ¬ Transaction.Conforms dvpModel
    [exe 3 simpleDvP dvpArg "Settle" (.record [.party "Bob"]) ["Bob"] ["Alice", "Bob"]
      (.record [.contractId 5]) [transfer 1 5 "Bank1" "Alice" "Bob"]] := by
  intro h
  have := h _ (List.mem_singleton_self _) _ (.refl _)
  simp [exe, simpleDvP] at this

/-! ### Authorization vs. conformance (LMD:843-851)
The first leg names Alice instead of Carol as actor of the transfer of Carol's
asset. The action is well-authorized, but does not conform: the controller of
`Transfer` is the owner, Carol. -/

def aliceForCarol : Action :=
  exe 4 simpleDvP dvpArg "Settle" (.record [.party "Bob"]) ["Bob"] ["Alice", "Bob"]
    (.record [.contractId 5, .contractId 6])
    [ exe 1 simpleAsset (assetArg "Bank1" "Carol" "1 CHF") "Transfer" (.record [.party "Bob"])
        ["Alice"] ["Bank1"] (.contractId 5) [asset 5 "Bank1" "Bob"],
      transfer 2 6 "Bank2" "Bob" "Alice" ]

example : aliceForCarol.WellAuthorized ["Bob"] := by
  simp [Action.WellAuthorized, aliceForCarol, transfer, exe, asset,
    Action.internallyWellAuthorized_exercise, Action.internallyWellAuthorized_create,
    Action.requiredAuthorizers, Action.root, Node.requiredAuthorizers]

example : ¬ Transaction.Conforms dvpModel [aliceForCarol] := by
  intro h
  have := h _ (List.mem_singleton_self _) _ (.consequence (List.mem_cons_self ..) (.refl _))
  simp [exe, assetArg, simpleAsset] at this

/-- With Carol as actor, the leg conforms. -/
example : dvpModel (transfer 1 5 "Bank1" "Carol" "Bob") := by
  simp [transfer, exe, assetArg, simpleAsset]

end LedgerModel.Examples
