import LedgerModel.Basis.Structure

/-!
# Printing transactions

A readable rendering of `LedgerModel` transactions and commits, for tests and for comparing
with the engine's output (plan, step 1.4). Records are positional, as `LedgerModel.Value` is.
-/

/-! The functions extend `LedgerModel`'s types, so that dot notation works. -/

namespace LedgerModel

partial def Value.pretty : Value → String
  | .unit => "{}"
  | .bool b => toString b
  | .int64 i => toString i
  | .date d => s!"date {d}"
  | .timestamp t => s!"time {t}"
  | .numeric m s => s!"{m}e-{s}"
  | .party p => s!"'{p}'"
  | .text s => s!"\"{s}\""
  | .contractId c => s!"#{c}"
  | .optional none => "None"
  | .optional (some v) => s!"Some {v.pretty}"
  | .list vs => "[" ++ ", ".intercalate (vs.map Value.pretty) ++ "]"
  | .map es => "Map [" ++ ", ".intercalate (es.map fun (k, v) => s!"{k.pretty} -> {v.pretty}") ++ "]"
  | .textMap es => "TextMap [" ++ ", ".intercalate (es.map fun (k, v) => s!"{k} -> {v.pretty}") ++ "]"
  | .record fs => "{" ++ "; ".intercalate (fs.map Value.pretty) ++ "}"
  | .variant c v => s!"{c} {v.pretty}"
  | .enum c => c

def prettyParties (ps : List Party) : String := ", ".intercalate (ps.map (s!"'{·}'"))

def TemplateId.pretty (t : TemplateId) : String := s!"{t.packageId}:{t.qualifiedName}"

/-- One line per node, children indented, in execution order. -/
partial def Action.prettyLines (indent : String) : Action → List String
  | .create n =>
    [s!"{indent}#{n.cid} {prettyParties n.signatories} create {n.templateId.pretty} with {n.arg.pretty}" ++
      s!" (observers {prettyParties n.observers})"]
  | .fetch n =>
    [s!"{indent}{prettyParties n.actors} fetch #{n.cid} ({n.templateId.pretty})"]
  | .exercise n cs =>
    let kind := match n.kind with | .consuming => "consuming" | .nonconsuming => "nonconsuming"
    let obs := if n.choiceObservers.isEmpty then "" else s!" (choice observers {prettyParties n.choiceObservers})"
    (s!"{indent}{prettyParties n.actors} exercise {kind} {n.choice.name} on #{n.cid} " ++
      s!"({n.templateId.pretty}) with {n.choiceArg.pretty} -> {n.result.pretty}{obs}") ::
      cs.flatMap (Action.prettyLines (indent ++ "  "))

def Commit.pretty (cm : Commit) : String :=
  "\n".intercalate
    (s!"{cm.updateId} requested by {prettyParties cm.requesters}" :: cm.tx.flatMap (Action.prettyLines "  "))

end LedgerModel
