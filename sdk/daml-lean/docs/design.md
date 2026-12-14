# The design of the embedding, and why

How Daml-LF gets into Lean, how the specs and proofs are organised, and the open risks: the
design decisions behind this directory, each with a link to its reasons in
[background.md](background.md). The [README](../README.md) says what is here and how far it
got; [START.md](START.md) states the long-term goal; [plan.md](plan.md) has the steps.

**Status.** Written on 2026-12-13, before phase 0, from the Daml-LF spec, the compiler and the
Lean sources, prior art, and one small Lean check. Phase 1 has since tried decisions 1-3 and 8
on one template of 25 lines, and they held; "End of phase 1" in [JOURNAL.md](../JOURNAL.md) has
the details. Decisions 4-7 are untried. Review is welcome, in particular from people who know
damlc, the Daml-LF engine, or Lean's verification tooling.

The properties to prove are refinements of two abstract models (`SupplyModel.lean` and
`OwnershipModel.lean`, under [`DamlLean/Models/`](../DamlLean/Models)):

- the supply model: the admin controls the supply;
- the ownership model: a balance falls only by its owner's steps, by executors within what the
  owner delegated, or by the admin.

`Refinement.lean`, next to them, defines what "refines" means for both.

## Design decisions

1. **Generate Lean from the DAR.** One Lean definition per Daml-LF definition, as ordinary Lean
   functions (a shallow embedding). Generated files are never edited; proofs import them. Read the
   LF in the DAR, not a higher level inside the compiler: it is what ships, it needs no source,
   and it is the only level where templates and choices exist as such. Build the generator in
   damlc, on a branch of the `daml` repository, from the start: damlc has the LF decoder and can
   already reconstruct type classes from LF.
   ([background §2](background.md#2-shallow-deep-or-both-and-what-lf-makes-hard))

2. **Model failure with a monad, in pure code too.** Every translated function returns a result,
   a failure, or diverges (`ExceptT Err Option`), as Aeneas does for Rust. Lean-style junk values
   (`x / 0 = 0`) are unsound here: registries guard their invariants with failing pure code, and
   nearly all Daml arithmetic can overflow. The monad costs little: a safety property only speaks
   about transactions that succeed, so failing paths are discharged automatically.
   ([background §1](background.md#1-pure-fragment-exception-monad-or-junk-values))

3. **Make `Update` a standard monad transformer stack and use Lean's `vcgen`.** Then Lean's
   verification-condition generator and its support for general recursion work without custom
   instances (checked first on a toy ledger, then in phase 1). `vcgen` is
   still experimental and changing, so keep our specs behind a thin layer of our own.
   ([background §4](background.md#4-vcgen))

4. **Build the standard library in two parts.** Write the 68 stable LF builtins by hand in Lean,
   as the trusted base, each with a lemma into Lean's own `List`, `Option`, `Int` and `Rat`.
   Translate Daml's standard library like any other package and prove its link to Lean's
   functions, so that it needs no trust.
   ([background §5](background.md#5-standard-library))

5. **Formulate specs in three layers.**
   - *Properties* are refinements of small abstract machines: the supply and ownership models
     above. People review them, registries share them.
   - *Choices* get one effect summary each: which contracts the transaction creates and consumes,
     stated over the templates of the package version that defines the choice. Interface views
     are too coarse for this: they hide the internal state the proofs need. Properties follow
     from the summaries without re-reading the code. A summary is stated with the standard
     assertion `At` and is a `vcgen` spec; the summary of a choice that exercises others is
     proved from theirs.
   - *Functions* get exact-value specs where they are recursive, shared or in the standard
     library, and are unfolded otherwise.

   ([background §6](background.md#6-formulating-the-specs))

6. **Let the proofs follow the code.** While a version is in development its DAR changes with
   every PR, so the generated Lean must not depend on the package id and is regenerated in place.
   A PR may leave proofs open, never statements; the gate lists the open proofs; a release requires
   none. Specs and summaries sit in one hand-owned file per Daml module, next to the generated
   one. At release a script copies the working copy to a versioned directory; that snapshot is
   kept while the version is vetted
   ([layout](background.md#file-layout-and-what-is-frozen-at-a-release)).
   ([background §3](background.md#3-changes-to-the-source-and-proofs-that-survive-them))

7. **Handle upgrades once, in the ledger model.** The ledger state holds contracts as untyped
   values, as Canton stores them, from the first model on, and reachability is defined over that
   state and the set of vetted versions. Each version's choices are verified in that version's own
   types. Generated lemmas show that every reachable contract decodes at the newest version, so
   invariants and abstraction functions are written once, over the newest templates. A new version
   then costs two small compatibility proofs besides its own choices, and nothing is re-proved for
   old versions.
   ([background §3](background.md#a-version-is-released-and-the-next-one-upgrades-it))

8. **Check the model from two sides.** Canton's Daml-LF engine is the reference for semantics
   (at the version that `daml` pins):
   run the same tests through the generated Lean and through the engine and compare the
   transactions. The Daml-LF spec has not kept up with LF 2.x and serves as inspiration only.
   Independently, prove that every ledger the Lean model can reach is valid in the sense of the
   ledger model of the Canton documentation, using its existing Lean formalisation.
   ([background §7](background.md#7-what-keeps-the-model-honest))

## Open risks

- **The type translation.** Daml-LF allows things Lean does not: data types without a positivity
  check, impredicative polymorphism, and builtins such as generic equality that inspect a value
  of any type. Type classes arrive as records of thunks. How often real contract code runs into
  these is not measured.
- **The shape of the specs.** Effect summaries are strong statements. How well they survive real
  code changes, and how large they get for Amulet's choices, is not known.
- **The upgrade model.** The untyped-state design is worked out on paper only; choice arguments,
  variants and the choice of version at interface exercises are not yet examined.
- **Other code.** An app (a set of packages) has its refinement proved for the app alone. The
  idea for other code is agreed (parties can delegate their own authority, so a step's parties
  are those who authorize the app's outermost actions); it is stated in Lean for review
  (`LF/Actions.lean`, `RefinesByActions`) and checked on one run, but not proved.
- **Cost of change.** How much proof repair an ordinary PR, an upgrade and an SDK bump cause.
- **Tooling churn.** `vcgen` replaced `mvcgen` in Lean 4.35 and is still being renamed.
- **Building damlc.** Whether damlc can be built from source where the agent works, and
  whether the engine's transactions can be observed there, is not tried. Phase 0 tries both.
- **Scale.** Lean's build time for a package of Amulet's size.
