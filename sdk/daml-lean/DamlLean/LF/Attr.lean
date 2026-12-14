import Lean

/-!
# The simp set of generated code

`daml_gen` holds every definition the generator emits and the hand-written standard library:
`simp only [daml_gen]` unfolds the code of a choice down to the primitives (`create`,
`exercise`, `fetch`), without naming damlc's lifted definitions (plan, step 2.0). Registered in a
module of its own, as Lean requires.
-/

register_simp_attr daml_gen
