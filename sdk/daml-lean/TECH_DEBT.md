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
- Structure projections must be unfolded before `vcgen` runs.

## proof-infrastructure

The proofs are about to grow (plan, step 2.0). Removing a contract id from the active contracts,
`A.filter (·.1 != cid)`, is everywhere in the statements and proofs; a primitive with notation
and its own lemmas would make both easier to read and to automate.

## generator-names

damlc numbers the definitions it lifts out of a template (`$$sc_SimpleAsset_N`) in source order,
so a new choice renames everything after it, and proofs that name them break (journal, step
1.8). Plan, phase 2, has the options.
