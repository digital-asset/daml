/-
Identifiers and values.

Concrete types, so that examples can be evaluated. Definitions must not depend
on the representation of parties and contract IDs beyond equality.
-/

namespace LedgerModel

/-- Sets of parties are lists, read up to membership (`∈`, `⊆`). -/
abbrev Party := String

abbrev ContractId := Nat

/-- A template is identified by the package that defines it and its qualified
name (`Module:Entity`). LMD:64: the template ID identifies the Daml code. -/
structure TemplateId where
  packageId : String
  qualifiedName : String
  deriving DecidableEq, Repr

/-- Interfaces are defined in packages, like templates. -/
structure InterfaceId where
  packageId : String
  qualifiedName : String
  deriving DecidableEq, Repr

/-- A choice name. Choices are scoped by their template or interface. -/
structure ChoiceId where
  name : String
  deriving DecidableEq, Repr

/-- Daml-LF serializable values, after the Daml-LF value spec version 2.1
(Canton `v3.7.3`, `community/daml-lf/spec/value.rst:229-254`).
The model never needs to look inside a value; a definition that matches on
`Value` is a sign that it inspects data it should not. For the same reason,
`Value` has no `DecidableEq` (deriving it fails anyway, due to `map`). -/
inductive Value where
  | unit
  | bool (b : Bool)
  | int64 (i : Int)
  /-- Days since the epoch. -/
  | date (days : Int)
  /-- Microseconds since the epoch. -/
  | timestamp (micros : Int)
  /-- `mantissa * 10^(-scale)`; the spec encodes it as a decimal string. -/
  | numeric (mantissa : Int) (scale : Nat)
  | party (p : Party)
  | text (s : String)
  | contractId (cid : ContractId)
  | optional (v : Option Value)
  | list (vs : List Value)
  | map (entries : List (Value × Value))
  | textMap (entries : List (String × Value))
  /-- Fields are positional; the record ID is unused (`value.rst:436-449`). -/
  | record (fields : List Value)
  | variant (constructor : String) (v : Value)
  | enum (constructor : String)
  deriving Repr

end LedgerModel
