# Technical debt

Cleanups and improvements that were postponed, one section per topic. The code marks each place
with `TODO(<topic>)` (`git grep 'TODO('`). Rules: [AGENTS.md](AGENTS.md), "Postponed work".

## vcgen

Frictions with Lean's `vcgen` (Lean 4.36), found in phase 1:

- `Std.WP.Spec.withReader_ReaderT` exists but is not registered as a spec; `DamlLean/LF/Run.lean`
  registers it by hand. Find out why, and fix it here or upstream.
- `vcgen` generates auxiliary declarations (`exercise.match_1.congr_eq_1._sparseCasesOn_2`) that
  clash when two modules generate them independently, so `Proofs/SimpleAsset/Effects.lean` must
  import `DamlLean.LF.Effects`. Worth reporting upstream.
- Structure projections must be unfolded before `vcgen` runs. Since step 2.0 the standard tactic
  `daml_eff` does this through the simp set `daml_gen`, so proofs no longer list the definitions.

## generator-names

damlc numbers the definitions it lifts out of a template (`$$sc_SimpleAsset_N`) in source order,
so a new choice renames everything after it, and proofs that name them break (journal, step
1.8). Since step 2.0 no proof names them (they unfold through `daml_gen`); the names still change
in the generated diff. Plan, step 2.5, has the fix.
