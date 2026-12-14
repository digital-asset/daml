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
- `create` and `fetch` are `vcgen` specs (`create_gen`, `fetch_gen`), so `daml_eff` does not
  unfold them; `exercise` is still unfolded, but only for the choice a summary is about: the
  choices its body exercises are used through their summaries (step 2.2). Unfolding leaves the
  raw checks (lookup, template id, decode) among the hypotheses, which the tactic `daml_fold`
  turns back into `A ? cid = some t`. A spec for it must be in weakest-precondition form,
  so that `vcgen` continues into the choice body: the precondition is the body's `wp`, from the
  state after consumption, with the controllers' and signatories' authority. A first attempt
  (`Triple (exercise …) (fun ctx s => ∀ c t ctrls obs, … → wp (ch.body …) (…) … ⟨…⟩ {…})`,
  proved by `vcgen [exercise, …]` with the body as `wp` of itself) times out in `vcgen`. With
  it, the clash of auxiliary declarations above should go too.
- Structure projections must be unfolded before `vcgen` runs. Since step 2.0 the standard tactic
  `daml_eff` does this through the simp set `daml_gen`, so proofs no longer list the definitions.

## generator-names

damlc numbers the definitions it lifts out of a template (`$$sc_SimpleAsset_N`) in source order,
so a new choice renames everything after it, and proofs that name them break (journal, step
1.8). Since step 2.0 no proof names them (they unfold through `daml_gen`); the names still change
in the generated diff. Plan, step 2.5, has the fix.

## generator-linking

The generator translates packages that reference each other together (step 2.1): it follows
what the templates of all of them reach, orders choices with definitions, and calls a choice of
another package directly. That is static linking, and sound because LF names called code by
package id. Code bound at run time needs each package translated on its own, with exercises of
other packages' choices going through the vetted package table (`Package`): different versions
of a package chosen by vetting (plan step 3.3) and interface choices (step 4.5). The same change
would allow recursion through the choice table and make a package's translation independent of
which others are translated with it (now `SimpleAsset.lean` holds `$c==` only because
`SimpleDvP` reaches it).

## daml-names

Name the Lean views of contracts after the Daml functions with the same meaning, so that Daml
developers can read the statements: `Contract.as?` is Daml's `fromAnyTemplate`; `Active.get?`
(`A ? cid`) is a `fetch` that does not fail; `Active.all` resembles `query`. Asked in the review
of PR #23743 (`DamlLean/LF/Contracts.lean`).

## assertion-lattice

Statements about active contracts are written with the views of `DamlLean/LF/Contracts.lean`
(`A ? cid = some a`, `s.active = A ⊎ (n, a)`), joined by `∧` and `∃`. Find an assertion
language for them that composes: a lattice of assertions on active contracts (separation-logic
style: "`cid` holds `a`" and "the rest is `A`"), with the effect summaries stated in it. Asked in
the review of PR #23743 (`DamlLean/LF/Run.lean`, `Update.post_of_eff`).

Step 2.2 composed summaries without it: the standard assertion `At ps A n` fixes the contracts
as a term, and a composed summary is that term rewritten. What it cost: lemmas on `-`, `⊎` and
`?` (`without_store`, `get?_store`, `without_comm`), and side conditions on ids (`asset2 ≠ n + 1`)
that `grind` derives from `A.WF n` (`WF.lt_of_get?`). In separation-logic style these would be
disjointness, for free. Worth taking up when the side conditions make `daml_eff` slow (now 3 s
for the four `SimpleDvP` summaries) or fail.

## stored-metadata

A summary over an arbitrary `A` can only speak of the signatories *stored* with a contract
(`Active.signatories`), which a choice's body runs with; they need not be what the template
computes for the decoded argument. So `execute_eff` says the proposal's counterparty is `e`'s
counterparty or a stored signatory of `e`, where the code makes it `e.counterparty`. An
invariant of reachable states, that stored metadata is what the template computes (part of
`Active.WF` or of the code model), would let summaries say the latter. Not needed until a
property depends on it (step 2.3 or phase 4).

## function-specs

`SimpleAsset.eq_spec` (damlc's derived `==` is equality) is written by hand, so that summaries
of code that compares records are proved without the field-by-field `match`. The generator could
emit it with every derived `Eq` instance, as it emits `decode_encode` (plan, step 2.4).
