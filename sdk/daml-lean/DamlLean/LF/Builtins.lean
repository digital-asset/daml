import DamlLean.LF.Monad
import DamlLean.LF.Attr

/-!
# LF builtins

The builtins the current examples use, by hand: the trusted base (`docs/design.md`,
design decision 4). Each cites the engine code it follows (paths as in `DamlLean.LF.Monad`).
LF's builtin names are kept, with the type argument after an underscore.
-/

namespace DamlLean.LF

open LedgerModel

/-- `EQUAL @Party`: parties are equal as identifier strings. Pure and total.
Engine: `SBEqual`, `SBuiltinFun.scala:1334-1343` (`svalue.Equality.areEqual`) -/
@[daml_gen] def EQUAL_Party (a b : Party) : Bool := a == b

/-- `EQUAL @Text`: texts are equal as strings. Pure and total.
Engine: as `EQUAL_Party` -/
@[daml_gen] def EQUAL_Text (a b : String) : Bool := a == b

end DamlLean.LF
