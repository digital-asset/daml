import DamlLean.LF.Monad
import DamlLean.LF.Attr

/-!
# LF builtins

The builtins the current examples use, by hand: the trusted base (`docs/design.md`,
design decision 4). Each cites the engine code it follows (paths as in `DamlLean.LF.Monad`).
LF's builtin names are kept, with the type argument after an underscore where the meaning
depends on it.
-/

namespace DamlLean.LF

open LedgerModel

/-- `EQUAL @Party`: parties are equal as identifier strings. Pure and total.
Engine: `SBEqual`, `SBuiltinFun.scala:1334-1343` (`svalue.Equality.areEqual`) -/
@[daml_gen] def EQUAL_Party (a b : Party) : Bool := a == b

/-- `EQUAL @Text`: texts are equal as strings. Pure and total.
Engine: as `EQUAL_Party` -/
@[daml_gen] def EQUAL_Text (a b : String) : Bool := a == b

/-- `FOLDR @a @b f z xs`: `f` applied from the last element of `xs` to the first, starting from
`z`. The function is one into `LF`, since it may throw or call other code; then the first
failure, from the end of the list, is the result. Kept polymorphic, without type suffixes: its
types do not change its meaning.
Engine: `SBFoldr` (`SBuiltinFun.scala`), which pushes `KFoldr` (`Speedy.scala`); `KFoldr`
applies the function to the element at `lastIndex - 1` and the accumulator, then continues. -/
@[daml_gen] def FOLDR {α β : Type} (f : α → β → LF β) (z : β) (xs : List α) : LF β :=
  xs.foldrM f z

end DamlLean.LF
