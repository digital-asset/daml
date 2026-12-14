import DamlLean.LF.Active
import DamlLean.LF.Monad

/-!
# The `Update` monad and its primitives

`Update` is a standard transformer stack over `LF`, so that `vcgen` applies without custom
instances (`docs/design.md`, design decision 3). This file has what the generated
code calls: templates and choices as data, and `create` and `exercise`, following the engine.
The ledger state between commits, commits and `Reachable` are step 1.3.

Engine references as in `DamlLean.LF.Monad`.
-/

namespace DamlLean.LF

open LedgerModel

/-- The context of a run: the parties whose authority it has. For the root of a commit, the
requesters; inside an exercise, the controllers and the contract's signatories.
Engine: `PartialTransaction.scala:172-176` (`ExercisesContextInfo.authorizers`) -/
structure Ctx where
  authorizers : List Party

/-- The state of a run.
Model: the engine's `PartialTransaction`, reduced to what the examples need -/
structure St where
  /-- The active contracts. A consumed contract is removed. -/
  active : Active
  /-- The contracts consumed so far, to tell `ContractNotActive` from `ContractNotFound`
  (`SBuiltinFun.scala:3768-3779`). -/
  consumed : List ContractId
  /-- The next fresh contract id. -/
  nextCid : ContractId
  /-- The actions of the current context (the commit's root, or the enclosing exercise), newest
  first. -/
  actions : List Action

/-- The update monad.
Model: background, section 4 -/
abbrev Update := ReaderT Ctx (StateT St LF)

/-- Abort with an interpreter error. -/
def failWith {α : Type} (e : InterpErr) : Update α := throw (Err.interp e)

/-- `ps ⊆ qs`, as a `Bool`. -/
def subsetB (ps qs : List Party) : Bool := ps.all (· ∈ qs)

/-- A template, as the generated code describes it.
Model: an LF `template` definition with its compiled helpers -/
structure Template (α : Type) where
  id : TemplateId
  encode : α → Value
  decode : Value → Option α
  signatories : α → LF (List Party)
  observers : α → LF (List Party)
  /-- The `ensure` clause, as damlc compiles it: `true`, or it throws. -/
  ensure : α → LF Bool

/-- A choice of template `α`, with argument `β` and result `γ`.
Model: an LF `choice` inside a `template` definition -/
structure Choice (α β γ : Type) where
  name : String
  consuming : Bool
  controllers : α → β → LF (List Party)
  /-- The choice observers: `observer Just e` in LF; `Just []` when the Daml gives none. -/
  observers : α → β → LF (List Party)
  encodeArg : β → Value
  /-- Read the argument of a command (step 1.3). -/
  decodeArg : Value → Option β
  encodeResult : γ → Value
  /-- The body, given the contract id (`self`), the contract and the argument. -/
  body : ContractId → α → β → Update γ

/-- `create @T arg`.
Engine: `Compiler.scala:923-960` (`compileToContractInfo`: the precondition, then signatories,
then observers); `SBuiltinFun.scala:1625-1675` (`SBUCreate`); `PartialTransaction.scala:364-418`
(`insertCreate`); `AuthorizationChecker.scala:61-94` (`authorizeCreate`). The engine raises
`TemplatePreconditionViolated` when the precondition is `false`; damlc's `ensure` never returns
`false` but throws `PreconditionFailed` itself, so that case does not arise. -/
def create {α : Type} (T : Template α) (arg : α) : Update ContractId := do
  let ok ← (T.ensure arg : LF Bool)
  if !ok then failWith (.templatePreconditionViolated T.id)
  let sigs ← (T.signatories arg : LF (List Party))
  let obs ← (T.observers arg : LF (List Party))
  let ctx ← read
  if !subsetB sigs ctx.authorizers then
    failWith (.failedAuthorization s!"create: signatories {sigs} not all among {ctx.authorizers}")
  if sigs.isEmpty then failWith (.failedAuthorization "create: no signatories")
  let s ← get
  let cid := s.nextCid
  let c : Contract := ⟨T.id, T.encode arg, sigs, obs⟩
  let n : CreateNode := ⟨cid, T.id, c.arg, sigs, obs⟩
  set { s with active := (cid, c) :: s.active, nextCid := cid + 1,
               actions := .create n :: s.actions }
  pure cid

/-- `exercise @T Ch cid arg`, statically bound (no interface, no key).
Engine: `Compiler.scala:533-583` (`translateChoiceBody`: fetch the contract, then controllers,
observers, then begin the exercise, then the body); `SBuiltinFun.scala:3226-3260`
(`fetchTemplate`) and `:3768-3779` (`ensureContractActive`); `SBuiltinFun.scala:1684-1747`
(`SBUBeginExercise`); `PartialTransaction.scala:526-605` (`beginExercises`: consume, then
authorize), `:609-628` (`endExercises`); `AuthorizationChecker.scala:130-162`
(`authorizeExercise`); the body runs with the controllers and signatories as authorizers
(`PartialTransaction.scala:172-176`). The engine also recomputes the contract's metadata when it
fetches it; with one package version this gives what was stored, so it is skipped
(`ASSUMPTIONS.md`, A2). -/
def exercise {α β γ : Type} (T : Template α) (ch : Choice α β γ) (cid : ContractId) (arg : β) :
    Update γ := do
  let s ← get
  let some c := s.active.lookup cid
    | failWith (if cid ∈ s.consumed then .contractNotActive cid else .contractNotFound cid)
  if c.templateId != T.id then failWith (.wronglyTypedContract cid T.id c.templateId)
  let some t := T.decode c.arg | failWith (.decodeFailed cid)
  let ctrls ← (ch.controllers t arg : LF (List Party))
  let obs ← (ch.observers t arg : LF (List Party))
  let ctx ← read
  if ctrls.isEmpty then failWith (.failedAuthorization s!"exercise {ch.name}: no controllers")
  if !subsetB ctrls ctx.authorizers then
    failWith (.failedAuthorization
      s!"exercise {ch.name}: controllers {ctrls} not all among {ctx.authorizers}")
  let outer := s.actions
  set { s with active := if ch.consuming then s.active - cid else s.active,
               consumed := if ch.consuming then cid :: s.consumed else s.consumed,
               actions := [] }
  let r ← withReader (fun _ => ⟨ctrls ++ c.signatories⟩) (ch.body cid t arg)
  let s' ← get
  let n : ExerciseNode :=
    { kind := if ch.consuming then .consuming else .nonconsuming
      cid := cid, interfaceId := none, templateId := T.id, choice := ⟨ch.name⟩
      choiceArg := ch.encodeArg arg, actors := ctrls, choiceObservers := obs
      result := ch.encodeResult r, signatories := c.signatories, observers := c.observers,
      arg := c.arg }
  set { s' with actions := .exercise n s'.actions.reverse :: outer }
  pure r

/-- The acting parties of a fetch: the authorizers that are stakeholders of the contract.
Engine: `AuthorizationChecker.scala:96-111`. -/
def fetchActors (auths : List Party) (c : Contract) : List Party :=
  (auths.filter (· ∈ c.signatories ++ c.observers)).eraseDups

/-- The node a fetch of `c` records. -/
def fetchNode (cid : ContractId) (actors : List Party) (c : Contract) : FetchNode :=
  ⟨cid, none, c.templateId, actors, c.signatories, c.observers, c.arg⟩

/-- `fetch @T cid`: the contract's argument, if the contract is active and of template `T`, and
the authorizers include one of its stakeholders. Records a Fetch node whose actors are the
authorizers that are stakeholders.
Engine: `Compiler.scala:764-795` (`translateFetchTemplateBody`: fetch the contract, then insert
the node); `SBuiltinFun.scala:3226-3260` (`fetchTemplate`) and `:3768-3779`
(`ensureContractActive`), as for `exercise`; `SBuiltinFun.scala:2160-2190`
(`SBUInsertFetchNode`); `PartialTransaction.scala:435-475` (`insertFetch`: `actingParties =
authorizers intersect stakeholders`); `AuthorizationChecker.scala:96-111` (`authorizeFetch`: that
intersection is not empty). The metadata is not recomputed, as for `exercise` (`ASSUMPTIONS.md`,
A2). -/
def fetch {α : Type} (T : Template α) (cid : ContractId) : Update α := do
  let s ← get
  let some c := s.active.lookup cid
    | failWith (if cid ∈ s.consumed then .contractNotActive cid else .contractNotFound cid)
  if c.templateId != T.id then failWith (.wronglyTypedContract cid T.id c.templateId)
  let some t := T.decode c.arg | failWith (.decodeFailed cid)
  let ctx ← read
  let actors := fetchActors ctx.authorizers c
  if actors.isEmpty then
    failWith (.failedAuthorization
      s!"fetch: no stakeholder of {cid} ({c.signatories ++ c.observers}) among {ctx.authorizers}")
  set { s with actions := .fetch (fetchNode cid actors c) :: s.actions }
  pure t

/-- Run an update for the given authorizers from a state: the result and the final state, or
the error, or `none` for divergence. -/
def Update.run {α : Type} (u : Update α) (authorizers : List Party) (s : St) :
    Option (Except Err (α × St)) :=
  ((ReaderT.run u ⟨authorizers⟩).run s).run

end DamlLean.LF
