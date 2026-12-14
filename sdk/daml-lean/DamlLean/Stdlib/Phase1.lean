import DamlLean.LF.Update
import DamlLean.LF.Attr

/-!
# The standard library, as far as `SimpleAsset` reaches it

By hand, in the shape the generator should give `daml-stdlib` 3.5.2 (package `8801f4e3…`) and
`daml-prim`: one Lean namespace per LF module, LF names in `«…»`. Sources are the LF of those
packages as `dpm damlc inspect` prints it, cited by module and definition name.

The one liberty: `assert` is given only at `Update`, with the dictionary `$fCanAssertUpdate`
inlined, because type classes are phase 2's topic (`plan.md`, step 2.1). See `JOURNAL.md`,
step 1.2.
-/

open LedgerModel DamlLean.LF

namespace DA.Internal.Template.Functions

/-- `$ctoParties : Party -> List Party = \(p : Party). cons @Party p (nil @Party)`, the
`IsParties Party` instance's method.
LF: daml-stdlib, `DA.Internal.Template.Functions:$ctoParties` -/
@[daml_gen] def «$ctoParties» (p : Party) : LF (List Party) := pure [p]

end DA.Internal.Template.Functions

namespace DA.Internal.Template

/-- `record @serializable Archive = {}`, the argument of every template's `Archive` choice.
LF: daml-stdlib, `DA.Internal.Template:Archive` -/
structure Archive where
  deriving Repr

def Archive.encode (_ : Archive) : Value := .record []
def Archive.decode : Value → Option Archive
  | .record [] => some ⟨⟩
  | _ => none

end DA.Internal.Template

namespace DA.Internal.Assert

/-- `assert @Update $fCanAssertUpdate`: `assertMsg "Assertion failed"`, whose `false` branch is
`$cassertFail`, which throws `AssertionFailed {message = msg}`.
LF: daml-stdlib, `DA.Internal.Assert:assert`, `assertMsg`, `$fCanAssertUpdate`, `$cassertFail`;
daml-prim, `DA.Exception.AssertionFailed:AssertionFailed` -/
@[daml_gen] def assert_Update (b : Bool) : Update Unit :=
  match b with
  | true => pure ()
  | false => throw (Err.throw "DA.Exception.AssertionFailed:AssertionFailed"
      (.record [.text "Assertion failed"]))

end DA.Internal.Assert

namespace DA.Internal.Prelude

/-- `concat @Party`: `$cmconcat2 @Party`, which is `$dmmconcat @(List Party) ($fMonoid[] @Party)`,
that is `foldr (++) []` (`GHC.Base:foldr` of daml-prim, `$fSemigroup[]`, whose `<>` is `++`).
Written as a right fold, as the LF computes it; `concat_Party_eq` links it to `List.flatten`.
LF: daml-stdlib, `DA.Internal.Prelude:concat`, `$cmconcat2`, `$dmmconcat`, `$fMonoid[]`,
`$fSemigroup[]`, `++` -/
@[daml_gen] def concat_Party (xss : List (List Party)) : LF (List Party) :=
  pure (xss.foldr (· ++ ·) [])

end DA.Internal.Prelude
