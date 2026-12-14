import Lean

/-!
# The simp sets of generated code

- `daml_gen` holds every definition the generator emits and the hand-written standard library:
  `simp only [daml_gen]` unfolds the code of a choice down to the primitives (`create`,
  `exercise`, `fetch`), without naming damlc's lifted definitions (plan, step 2.0).
- `daml_tpl` holds the templates and choices, as `Template` and `Choice` values. Kept apart so
  that a proof can unfold the choice it is about and leave the choices that it exercises folded,
  for `vcgen` to use their effect summaries (plan, step 2.2).

Registered in a module of their own, as Lean requires.
-/

register_simp_attr daml_gen
register_simp_attr daml_tpl
