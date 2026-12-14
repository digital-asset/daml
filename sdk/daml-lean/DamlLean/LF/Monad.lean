import LedgerModel.Basis.Basic

/-!
# The failure monad

Every translated LF expression runs in `LF`: it returns a value, fails, or diverges
(`docs/lf-embedding/README.md`, recommendation 2; background, section 1).

Engine references are to github.com/digital-asset/canton, branch
`main-open-source-2026-12-02.07` (commit `8690455b`), relative to
`community/daml-lf/interpreter/src/main/scala/com/digitalasset/daml/lf/speedy/`. The cited files
are identical there to the Canton snapshot that `daml` pins.
-/

namespace DamlLean.LF

open LedgerModel

/-- Errors of the interpreter: they abort the transaction and cannot be caught.
Engine: `SBuiltinFun.scala` and `PartialTransaction.scala`, at the lines cited where each is
raised. -/
inductive InterpErr where
  /-- `IE.FailedAuthorization`: a node lacks the authority it needs
  (`AuthorizationChecker.scala:61-162`). -/
  | failedAuthorization (msg : String)
  /-- `IE.ContractNotActive`: the contract was consumed earlier in the transaction
  (`SBuiltinFun.scala:3768-3779`). -/
  | contractNotActive (cid : ContractId)
  /-- `IE.ContractNotFound` (`SBuiltinFun.scala:3776`). -/
  | contractNotFound (cid : ContractId)
  /-- `IE.WronglyTypedContract`: the contract is of another template
  (`SBuiltinFun.scala:3241-3244`). -/
  | wronglyTypedContract (cid : ContractId) (expected actual : TemplateId)
  /-- The stored argument does not decode at the template's type. The engine reports a
  translation error here (`importCreateArg`, `SBuiltinFun.scala:3251`); with one package version
  it cannot happen for values this model stored itself. -/
  | decodeFailed (cid : ContractId)
  /-- `IE.TemplatePreconditionViolated`: the `ensure` clause returned `false`
  (`SBuiltinFun.scala:2732-2741`). damlc's `ensure` throws instead of returning `false`, so code
  compiled by damlc does not reach this. -/
  | templatePreconditionViolated (tid : TemplateId)
  deriving Repr

/-- What stops a run.
Model: the outcomes of the engine's `Control.Error` and of Daml `throw` -/
inductive Err where
  /-- A Daml exception, raised by `throw` (`SBThrow`, `SBuiltinFun.scala:2744-2752`): the
  exception's type (`Module:Name`) and its payload. Catchable in Daml; no `try` is translated
  yet. -/
  | throw (exceptionType : String) (payload : Value)
  /-- The Daml exception `DA.Exception.PreconditionFailed:PreconditionFailed` that damlc's
  `ensure` clause throws when its predicate is false, for a contract of template `tid` with
  argument `arg`. The exception's message, `"Template precondition violated: " <> show arg`,
  is not computed: see `ASSUMPTIONS.md`, A1. -/
  | preconditionFailed (tid : TemplateId) (arg : Value)
  /-- An error of the interpreter. -/
  | interp (e : InterpErr)
  deriving Repr

/-- Success, failure (`Err`), or divergence (`none`). `partial_fixpoint` needs the `Option`
layer for recursive definitions.
Model: background, section 1 -/
abbrev LF := ExceptT Err Option

end DamlLean.LF
