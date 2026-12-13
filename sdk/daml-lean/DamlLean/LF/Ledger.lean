import DamlLean.LF.Update

/-!
# The ledger model: commands, commits, reachable ledgers

The executable ledger model the generated code runs in (plan, step 1.3). A ledger state holds
the active contracts, untyped, with the metadata stored at creation, and the ledger so far as a
`LedgerModel.Ledger`. A commit has requesters and root commands; it runs the commands in order
with the requesters' authority and, if all succeed, appends the transaction it produced as a
`LedgerModel.Commit`. A failed commit leaves the state as it was.

Commands carry their arguments as `Value`s, as the Ledger API does, and are resolved against a
package table, as the engine's command preprocessor does. The code that may run is the table:
it stands for the vetted packages (`ASSUMPTIONS.md`, A8).

Simplifications are in `ASSUMPTIONS.md`. Engine references as in `DamlLean.LF.Monad`; engine
files outside `speedy/` are relative to `community/daml-lf/engine/src/main/scala/com/digitalasset/daml/lf/engine/`.
-/

namespace DamlLean.LF

open LedgerModel

/-! ## Packages -/

/-- A template as the ledger sees it: how to create a contract from an argument value, and its
choices by name. Reading an argument value can fail; the engine does that in command
preprocessing, before anything runs.
Model: a template of a vetted package, as `CommandPreprocessor` types a command against it -/
structure TemplateImpl where
  create : Value → Option (Update ContractId)
  choice : String → Option (Value → Option (ContractId → Update Value))

/-- The vetted code: the templates by id. -/
abbrev Package := TemplateId → Option TemplateImpl

/-- A template and its choices as a `TemplateImpl`. A choice of template `α` with argument and
result types hidden. -/
structure SomeChoice (α : Type) where
  {β γ : Type}
  ch : Choice α β γ

/-- The `TemplateImpl` of a typed template and its choices. -/
def Template.impl {α : Type} (T : Template α) (chs : List (SomeChoice α)) : TemplateImpl where
  create v := (create T ·) <$> T.decode v
  choice name := (chs.find? (·.ch.name == name)).map fun ⟨ch⟩ v =>
    (fun b cid => ch.encodeResult <$> exercise T ch cid b) <$> ch.decodeArg v

/-- Errors of command preprocessing: the command does not fit the vetted code.
Engine: `refinement/CommandPreprocessor.scala:175-230` (`Error.Preprocessing`) -/
inductive PreprocessErr where
  | unknownTemplate (tid : TemplateId)
  | unknownChoice (tid : TemplateId) (choice : String)
  | badArgument (tid : TemplateId)
  deriving Repr

/-! ## Commands and commits -/

/-- A root command, as submitted through the Ledger API: arguments as values. No
`ExerciseByKey` (keys are not in scope), no `CreateAndExercise` (it is a create followed by an
exercise on the new contract), no exercise through an interface.
Engine: `refinement/CommandPreprocessor.scala:181-201`; `speedy/compiler/Compiler.scala:1187-1191` -/
inductive Command where
  | create (tid : TemplateId) (arg : Value)
  | exercise (tid : TemplateId) (cid : ContractId) (choice : String) (arg : Value)
  deriving Repr

/-- A commit request: the submitting parties (`actAs`) and the root commands.
Engine: `Engine.scala:131` (`submit`: the submitters, the commands) -/
structure CommitReq where
  requesters : List Party
  commands : List Command
  deriving Repr

/-- Why a commit fails. -/
inductive CommitErr where
  | preprocess (e : PreprocessErr)
  | run (e : Err)
  /-- The commands diverged. -/
  | diverged
  deriving Repr

/-- Resolve a command against the vetted code.
Engine: `refinement/CommandPreprocessor.scala:175-230` -/
def Command.resolve (pkg : Package) : Command → Except PreprocessErr (Update Unit)
  | .create tid arg =>
    match pkg tid with
    | none => .error (.unknownTemplate tid)
    | some t =>
      match t.create arg with
      | none => .error (.badArgument tid)
      | some u => .ok (do let _ ← u; pure ())
  | .exercise tid cid ch arg =>
    match pkg tid with
    | none => .error (.unknownTemplate tid)
    | some t =>
      match t.choice ch with
      | none => .error (.unknownChoice tid ch)
      | some f =>
        match f arg with
        | none => .error (.badArgument tid)
        | some u => .ok (do let _ ← u cid; pure ())

/-- The ledger state between commits.
Model: the active contract set of the participant, plus the ledger of `LedgerModel` -/
structure LedgerState where
  /-- The active contracts: template id, argument and the metadata stored at creation. -/
  active : List (ContractId × Contract)
  /-- The contracts consumed so far. -/
  consumed : List ContractId
  /-- The next fresh contract id (`ASSUMPTIONS.md`, A4). -/
  nextCid : ContractId
  /-- The commits so far, oldest first, as `LedgerModel.LedgerOk` reads them. -/
  ledger : Ledger

/-- The empty ledger. -/
def LedgerState.empty : LedgerState := ⟨[], [], 0, []⟩

/-- The run state a commit starts from. -/
def LedgerState.toSt (s : LedgerState) : St := ⟨s.active, s.consumed, s.nextCid, []⟩

/-- Run the root commands in order, all with the requesters' authority.
Engine: `Engine.scala:554-580` (`interpretCommands`: `committers = submitters`);
`speedy/compiler/Compiler.scala:341-345` (`compileCommands`: the commands in sequence, in one
transaction) -/
def runCommands : List (Update Unit) → Update Unit
  | [] => pure ()
  | c :: cs => do c; runCommands cs

/-- Submit a commit: preprocess the commands, run them in sequence from the current state with
the requesters as authorizers, and append the transaction. The update id is the commit's
position in the ledger. -/
def LedgerState.commit (pkg : Package) (s : LedgerState) (req : CommitReq) :
    Except CommitErr (LedgerState × Commit) := do
  let cmds ← (req.commands.mapM (Command.resolve pkg)).mapError .preprocess
  match (runCommands cmds).run req.requesters s.toSt with
  | none => .error .diverged
  | some (.error e) => .error (.run e)
  | some (.ok ((), st)) =>
    let cm : Commit :=
      { updateId := s!"tx{s.ledger.length}", tx := st.actions.reverse
        requesters := req.requesters }
    .ok (⟨st.active, st.consumed, st.nextCid, s.ledger ++ [cm]⟩, cm)

/-- The ledger states that commits can reach from the empty ledger, with the vetted code `pkg`.
Any parties may request any commit (`ASSUMPTIONS.md`, A5 and A7). -/
inductive Reachable (pkg : Package) : LedgerState → Prop
  | empty : Reachable pkg .empty
  | commit {s s' : LedgerState} {req : CommitReq} {cm : Commit} :
      Reachable pkg s → s.commit pkg req = .ok (s', cm) → Reachable pkg s'

end DamlLean.LF
