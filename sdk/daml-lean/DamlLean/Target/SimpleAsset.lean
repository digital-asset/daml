import DamlLean.LF.Builtins
import DamlLean.Stdlib.Phase1
import DamlLean.LF.Ledger

/-!
# `SimpleAsset`: the Lean the generator should produce (step 1.2)

Written by hand from the LF of `daml/simple-asset` (`notes/simple-asset.lf.txt`, cited as
`lf:<line>`). The generator (step 1.7) is to produce this, up to layout.

Conventions it fixes:
- One Lean namespace per LF module (`SimpleAsset`); LF names kept verbatim in `«…»`.
- Only what the template reaches is translated (`notes/simple-asset-lf.md`): 15 of 114 items.
- Records become structures with `encode`/`decode` to `LedgerModel.Value`, fields positional.
- Every expression is in `LF` or `Update`; `let` stays `let`, `case` becomes `match`.
- A template becomes a `Template` value `<T>.template`, each choice a `Choice` value
  `<T>.Choices.<choice>`: choice values cannot share the names of the choice-argument types.
- Templates are identified by package *name* and qualified name, not package id, so that the
  generated Lean does not change when the DAR's id does (recommendation 6).
-/

namespace SimpleAsset

open LedgerModel DamlLean.LF

/-! ## Types -/

/-- lf:9-10 -/
structure SimpleAsset where
  issuer : Party
  owner : Party
  asset : String
  deriving Repr, DecidableEq

/-- lf:8 -/
structure Transfer where
  newOwner : Party
  deriving Repr, DecidableEq

/-- lf:7 -/
structure Present where
  actor : Party
  viewer : Party
  deriving Repr, DecidableEq

def SimpleAsset.encode (r : SimpleAsset) : Value := .record [.party r.issuer, .party r.owner, .text r.asset]
def SimpleAsset.decode : Value → Option SimpleAsset
  | .record [.party issuer, .party owner, .text asset] => some ⟨issuer, owner, asset⟩
  | _ => none

def Transfer.encode (r : Transfer) : Value := .record [.party r.newOwner]
def Transfer.decode : Value → Option Transfer
  | .record [.party newOwner] => some ⟨newOwner⟩
  | _ => none
def Present.encode (r : Present) : Value := .record [.party r.actor, .party r.viewer]
def Present.decode : Value → Option Present
  | .record [.party actor, .party viewer] => some ⟨actor, viewer⟩
  | _ => none

/-- The template's id: package name and `Module:Entity`. -/
def SimpleAsset.templateId : TemplateId := ⟨"simple-asset", "SimpleAsset:SimpleAsset"⟩

/-! ## The template's clauses -/

/-- lf:184-188 -/
def «$csignatory» (this : SimpleAsset) : LF (List Party) := do
  let ds : Party := this.issuer
  DA.Internal.Template.Functions.«$ctoParties» ds

/-- lf:368-372 -/
def «$cobserver» (this : SimpleAsset) : LF (List Party) := do
  let ds1 : Party := this.owner
  DA.Internal.Template.Functions.«$ctoParties» ds1

/-- lf:375-376 -/
def «$censure» (_this : SimpleAsset) : LF Bool := pure true

/-- The template's `ensure` (lf:774-783). The `false` branch throws `PreconditionFailed` with
the message `$$sc_SimpleAsset_2 ($$sc_SimpleAsset_1 this)`, i.e. `"Template precondition
violated: " <> show this`; the message is not computed (`ASSUMPTIONS.md`, A1). -/
def ensure (this : SimpleAsset) : LF Bool := do
  match ← «$censure» this with
  | true => pure true
  | false => throw (Err.preconditionFailed SimpleAsset.templateId (SimpleAsset.encode this))

/-- The template (lf:771-773). -/
def SimpleAsset.template : Template SimpleAsset where
  id := SimpleAsset.templateId
  encode := SimpleAsset.encode
  decode := SimpleAsset.decode
  signatories := «$csignatory»
  observers := «$cobserver»
  ensure := ensure

/-! ## The choices' pieces, as damlc's specialiser lifted them -/

/-- `Transfer`'s controller (lf:725-730). -/
def «$$sc_SimpleAsset_3» (this : SimpleAsset) (_arg : Transfer) : LF (List Party) := do
  let ds1 : Party := this.owner
  DA.Internal.Template.Functions.«$ctoParties» ds1

/-- `create @SimpleAsset` (lf:731-733). -/
def «$$sc_SimpleAsset_4» (this : SimpleAsset) : Update ContractId :=
  create SimpleAsset.template this

/-- `Transfer`'s body (lf:734-738). -/
def «$$sc_SimpleAsset_5» (_self : ContractId) (this : SimpleAsset) (arg : Transfer) :
    Update ContractId := do
  let ds3 : Party := arg.newOwner
  «$$sc_SimpleAsset_4» { this with owner := ds3 }

/-- `Present`'s controller (lf:739-743). -/
def «$$sc_SimpleAsset_6» (_this : SimpleAsset) (arg : Present) : LF (List Party) := do
  let ds3 : Party := arg.actor
  DA.Internal.Template.Functions.«$ctoParties» ds3

/-- `Present`'s choice observer (lf:744-748). -/
def «$$sc_SimpleAsset_7» (_this : SimpleAsset) (arg : Present) : LF (List Party) := do
  let ds4 : Party := arg.viewer
  DA.Internal.Template.Functions.«$ctoParties» ds4

/-- `assert @Update $fCanAssertUpdate` (lf:749-752). -/
def «$$sc_SimpleAsset_8» (b : Bool) : Update Unit := DA.Internal.Assert.assert_Update b

/-- `Present`'s body (lf:753-764). -/
def «$$sc_SimpleAsset_9» (_self : ContractId) (this : SimpleAsset) (arg : Present) :
    Update SimpleAsset := do
  let ds : Party := this.issuer
  let ds1 : Party := this.owner
  let ds3 : Party := arg.actor
  let _ ← «$$sc_SimpleAsset_8»
    (match EQUAL_Party ds3 ds with
     | true => true
     | false => EQUAL_Party ds3 ds1)
  pure this

/-- `Archive`'s controller: the signatories (lf:765-767). -/
def «$$sc_SimpleAsset_10» (this : SimpleAsset) (_ds : DA.Internal.Template.Archive) :
    LF (List Party) :=
  «$csignatory» this

/-- `Archive`'s body (lf:768-770). -/
def «$$sc_SimpleAsset_11» (_ds : ContractId) (_ds1 : SimpleAsset)
    (_ds2 : DA.Internal.Template.Archive) : Update Unit :=
  pure ()

/-! ## The choices (lf:784-798) -/

def SimpleAsset.Choices.Transfer : Choice SimpleAsset Transfer ContractId where
  name := "Transfer"
  consuming := true
  controllers := «$$sc_SimpleAsset_3»
  observers := fun _ _ => pure []
  encodeArg := Transfer.encode
  decodeArg := Transfer.decode
  encodeResult := .contractId
  body := «$$sc_SimpleAsset_5»

def SimpleAsset.Choices.Present : Choice SimpleAsset Present SimpleAsset where
  name := "Present"
  consuming := false
  controllers := «$$sc_SimpleAsset_6»
  observers := «$$sc_SimpleAsset_7»
  encodeArg := Present.encode
  decodeArg := Present.decode
  encodeResult := SimpleAsset.encode
  body := «$$sc_SimpleAsset_9»

def SimpleAsset.Choices.Archive : Choice SimpleAsset DA.Internal.Template.Archive Unit where
  name := "Archive"
  consuming := true
  controllers := «$$sc_SimpleAsset_10»
  observers := fun _ _ => pure []
  encodeArg := DA.Internal.Template.Archive.encode
  decodeArg := DA.Internal.Template.Archive.decode
  encodeResult := fun _ => .unit
  body := «$$sc_SimpleAsset_11»

/-! ## The package -/

/-- The template with its choices, for commands. -/
def SimpleAsset.impl : TemplateImpl :=
  SimpleAsset.template.impl
    [⟨SimpleAsset.Choices.Transfer⟩, ⟨SimpleAsset.Choices.Present⟩, ⟨SimpleAsset.Choices.Archive⟩]

/-- The package's templates by id: the vetted code when this package alone is on the ledger. -/
def package : Package := fun tid =>
  if tid = SimpleAsset.templateId then some SimpleAsset.impl else none

end SimpleAsset
