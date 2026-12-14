import DamlLean.Target.SimpleAsset

/-!
# The standard library, linked to Lean's functions

The generator translates the standard-library definitions that the examples reach, at the types
they use (`DamlLean.Target.SimpleAsset`, which holds them for all target packages): `concat
@Party` is five definitions down to the builtin `FOLDR`, `assert @Update` six down to the
throw. Each lemma here states one in terms of Lean's function, in the simp set `daml_gen` as a
pre-rewrite (`↓`), so that proofs that unfold the generated code see `xss.flatten` instead of
the chain.
-/

open LedgerModel DamlLean.LF

namespace DamlLean.Stdlib

/-- `$ctoParties` (`IsParties Party`'s `toParties`) is the singleton. -/
@[daml_gen ↓] theorem toParties_eq (p : Party) :
    DA.Internal.Template.Functions.«$ctoParties» p = pure [p] := rfl

/-- `(++) @Party` is `List.append`. -/
@[daml_gen ↓] theorem append_Party_eq (xs ys : List Party) :
    DA.Internal.Prelude.«++_Party» xs ys = pure (xs ++ ys) := by
  simp only [DA.Internal.Prelude.«++_Party», GHC.Base.foldr_Party_List_Party, FOLDR,
    List.foldrM_pure]
  simp

/-- `concat @Party` is `List.flatten`. -/
@[daml_gen ↓] theorem concat_Party_eq (xss : List (List Party)) :
    DA.Internal.Prelude.concat_Party xss = pure xss.flatten := by
  simp only [DA.Internal.Prelude.concat_Party, DA.Internal.Prelude.«$cmconcat2_Party»,
    DA.Internal.Prelude.«$dmmconcat_List_Party», GHC.Base.foldr_List_Party_List_Party, FOLDR,
    append_Party_eq, List.foldrM_pure]
  congr 1; induction xss <;> simp_all

/-- `assert @Update` returns or throws `AssertionFailed "Assertion failed"`. -/
@[daml_gen ↓] theorem assert_Update_eq (b : Bool) :
    DA.Internal.Assert.assert_Update b =
      if b then pure () else throw (Err.throw "DA.Exception.AssertionFailed:AssertionFailed"
        (.record [.text "Assertion failed"])) := by
  cases b <;> rfl

end DamlLean.Stdlib
