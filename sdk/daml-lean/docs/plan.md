# Embedding Daml-LF in Lean: the steps

The steps towards the goal stated in [START.md](START.md), following the
[design](design.md). Like the design, this is an initial foray (2026-12-13) and
will profit from review and refinement; expect the later phases to change with what the earlier
ones teach.

**Status (2026-12-14): phases 0, 1 and 2 are done** ([JOURNAL.md](../JOURNAL.md)). Their steps
below are kept as they were set, as the record of what was asked; the journal says where the
outcome differed. Next: phase F (proposed; REVIEW(maintainer)).

## How the plan is built

- **Small code first.** Every part of the pipeline (generator, builtin library, ledger model,
  specs, proofs, gate) first meets one template of 25 lines. Problems of design show up there in
  hours. Problems of scale come later, one at a time.
- **One new difficulty per phase.** Phase 0 is the setup. Phase 1 is the pipeline. Phase 2 is
  more of the language. Phase 3 is several versions of a package. Phase 4 is a real token next
  to other code. Phase 5 is scale.
- **Know the output before you automate it.** In each phase, first write by hand the Lean you
  want, prove something with it, and only then make the generator produce it.
- **The generator covers what the current example needs, and nothing else.** When it meets an LF
  construct it does not know, it stops with a clear error. Do not translate ahead.
- **The engine is the reference for semantics.** What a Daml program does is what Canton's
  Daml-LF engine does with it. Read its source when in doubt, cite file and line, and settle
  disagreements by running it. The Daml-LF specification has not kept up with LF 2.x; use it,
  and the ledger-model documentation, as inspiration and for vocabulary.
- **Two independent checks on the Lean ledger model.** Against the engine, by running the same
  scripts through both (step 1.4). Against the declarative ledger model, by proving that every
  ledger the Lean model can reach is valid in its sense (step 1.6).
- **Every step ends with something that runs** and a short journal entry: what was done, what
  was learned, what should change in these documents.

## Where the work lives

Everything is built on **one branch of the `daml` repository**, taken from its most recent
upstream `main`. The generator ends up in damlc, so this is where it lives in the long run too;
progress is easy to share with open-source contributors; damlc is easy to change; and the
examples of the early phases become the generator's unit and integration tests. There is no
separate repository to set up.

The repositories named here are listed, with links, in
[the directory's README](../README.md#related-repositories).

| What | Where | Notes |
|---|---|---|
| Lean libraries (builtins, ledger model, property models), examples, specs and proofs, the gate, the rules, the journal, these documents | one new directory on the branch; `sdk/daml-lean/` unless a better place is found | Self-contained: nothing else in the repository depends on it, so the branch is easy to keep up with upstream. |
| The generator | inside damlc, next to the code it reuses | The only part that touches existing code. Keep the hook into damlc small. |
| The Lean build | a Lake package in the new directory, **to the side of Bazel** | The gate script calls `lake` itself. Put Lean under Bazel only if that turns out to be easy; do not spend a phase on it. |
| The Daml of phases 1 to 3 | vendored into the new directory, changed where required | Each example has a `SOURCE.md` next to its code: where it came from (repository, commit, path) and every change made to it, with the reason. |
| The Daml of phases 4 to 6 | the DARs of Splice's releases, as published (the Splice repository keeps them under `daml/dars/`) | Not vendored and not changed: the proofs are about what ships. Large generated Lean is produced by the gate, not checked in. |
| The reference for semantics | the Canton version that the branch's `daml` pins (`sdk/bazel/versions/canton.version.bzl`; at the time of writing a snapshot of commit `ef9dd45c`; on 2026-12-13, when the branch was made, `fcef04fb`), directory `community/daml-lf`. Cite its public open-source snapshot nearest to the pin (now [`main-open-source-2026-12-02.07`](https://github.com/digital-asset/canton/tree/main-open-source-2026-12-02.07/community/daml-lf), whose cited files are identical to the pin's) | Read only. It is also the engine that `daml`'s own tests run, so the code read and the code run agree. |

**Optimise for the speed of the proof of concept.** No ceremony beyond the rules in
[AGENTS.md](../AGENTS.md). The branch will fall behind `main`: do not rebase or merge on your
own; say when it starts to hurt.

Once these documents are copied to the branch (step 0.2), that copy is the one to maintain.

## What was taken from earlier work

Two earlier pieces of work, neither public, went into phase 0 (step 0.2):

- **The experiment**, `daml-lean-verification-experiment`: a Lean mirror of two test tokens,
  written by hand, with proofs, and the abstract models. It taught what the [design](design.md)
  says, and the design departs from most of what it did. From it came the models and
  `Prelude.lean` (now under `DamlLean/`), these documents, and its list of the ways the mirror
  deviated from Canton (`DEVIATIONS.md`), which [ASSUMPTIONS.md](../ASSUMPTIONS.md) went through
  as a checklist. Its informal refinement proofs for five registries are worth asking the
  maintainer for in phase 6: they show what the abstraction functions of real registries look
  like.
- **`dar-distribution-design`**: a Lean formalisation of the detailed ledger model of the Canton
  documentation, now under `LedgerModel/` ([its README](../LedgerModel/README.md)), copied under
  Apache 2.0 with the agreement of the maintainer, who owns it.

**The models are given, and may be wrong.** They are the property statements, and the maintainer
owns them. Their role in phases 1 to 4 is to be tried on small code: if a model cannot express
what `SimpleAsset` or `SimpleDvP` does, or allows what should be forbidden, that is a finding to
report with the example, not something to adjust on the way. They use `Rat` for amounts and
`String` for parties; an abstraction function maps the generated types to these.

## The example code

| Code | Source | Size | Brings |
|---|---|---|---|
| `SimpleAsset` | already in `daml`: `sdk/docs/source/overview/explanations/ledger-model/daml/SimpleAsset.daml` | 1 template of 25 lines with 2 choices; the 120-line file also holds four test scripts | `create`, a consuming and a non-consuming choice, `assert`, party equality |
| `SimpleDvP` | `SimpleDvP.daml`, same directory | 3 templates, 4 choices, 90 lines, plus scripts | nested `exercise`, `fetch`, contract ids in payloads, tuples, record equality through `Eq`, a second module |
| `SimpleAsset` v2 | made in phase 3, following `cf-docs`, `docs-main/appdev/modules/m6-writing-first-upgrade.mdx` | one new `Optional` field, one new choice | upgrades |
| `TestTokenV1` | Splice's released DAR (`splice-test-token-v1`) | small | amounts, lists, interfaces, the token standard |
| `TradingAppV2` | Splice's released DAR (`splice-token-test-trading-app-v2`) | small | other code that settles trades with a registry's tokens |
| Amulet | Splice's released DARs | large | the real target |

The first two are the examples of the ledger-model documentation, which also explains their
transactions step by step. Vendor them: copy the templates into a package of their own, with
the scripts in a test package, so that the DAR to translate depends only on the standard
library and the earlier examples, and log that change in the example's `SOURCE.md`.

## Reviews

The maintainer reviews at the points below. Only some of them block.

- **Blocking: stop and wait for the answer.** Permission for a download (0.3). Every property
  statement: an abstraction function, a refinement statement, a
  change to a model, to `Refinement.lean` or to `LedgerModel`. The end of each phase.
- **Not blocking: report, and go on unless told otherwise.** The layout of the new directory, the
  adapted rules, the positions in `ASSUMPTIONS.md`, the intermediate specs, the generated Lean.
  From phase 2 on, at the end of each phase: the proof-infrastructure measures of step 2.0,
  with what to improve next.

While waiting, do the steps that do not depend on the answer, and say which you did.

## Phase 0: setup

Goal: a place to work in which the rules are clear, the tools run and the gate passes, before
there is anything to prove. Keep it minimal; every later phase adds to the gate what it needs.

| Step | Do | Done when |
|---|---|---|
| 0.1 Branch | In `daml`, fetch upstream and create the branch from the most recent upstream `main`. Create the new directory. | The branch exists, with the directory and a one-paragraph README that says what it is for. |
| 0.2 Contents and rules | Copy in what the table above marks, recording for each file the repository and commit it came from. One Lake package, one Lean toolchain. Install the rules template as the directory's `AGENTS.md` and fill in its bracketed names. Start `JOURNAL.md`, `ASSUMPTIONS.md` and the proof-debt file, all empty. Fix what the copied documents say about their old location: links to the model files, the models' references to files left behind, and the table above. | `lake build` builds the models, `Refinement.lean` and `LedgerModel`. |
| 0.3 Tools | Make these work from a fresh shell: a Lean toolchain of 4.36 or later (the ledger model needs it); a JDK (Daml Script tests need one); `dpm`. Write the steps down in the new directory so that they can be repeated. **Before downloading a release (a toolchain, a JDK, an SDK), ask, and wait for permission.** | `lean`, `java` and `dpm` run from a fresh shell; an empty Daml package builds and its empty test suite passes. |
| 0.4 The proof of concept, on the new Lean | Port `poc/VcgenPoc.lean` from Lean 4.35 to the chosen version. | It builds; the journal says what had to change. This is a first measure of how fast `vcgen` moves. |
| 0.5 Build damlc | Build damlc from source on the branch (the plan assumed a Nix-based `dev-env`; it turned out to be Bazel through `bazelisk`, see the journal). Downloads need permission, as in 0.3. | The built damlc compiles the empty Daml package of 0.3, or the journal says exactly where the build stops. Steps 1.1 to 1.6 do not need it: they can use the damlc that `dpm` installs. |
| 0.6 An engine oracle | Find out how to obtain, from a Daml Script run, the transactions the engine produced, as trees of nodes with their arguments and parties. Record the command, and which engine version it runs; if it is not the Canton version that `daml` pins, note the difference. | One script's transactions are in a file. If no way is found, say so; the worked transactions of the ledger-model documentation then serve as the first oracle. |
| 0.7 Gate | Write `check.sh` in the new directory, with what exists so far: the Lean build without warnings; `sorry` only where the proof-debt file lists it; the Daml build and tests. | It passes on the directory as it is, and fails when a `sorry` is added to a definition. |

Steps 0.5 and 0.6 are spikes: they find out early whether two things the plan relies on are
practical where the work is done. A negative result is a result; report it and do not work around it.

End of phase (blocking): the branch as set up, and the outcome of the two spikes.

## Phase 1: the whole pipeline, on `SimpleAsset`

Goal: one template goes through every stage, from DAR to a proved property that the gate checks.
There is one package version, but the ledger state already holds untyped values, as Canton
stores them, so that phase 3 adds versions without changing the foundations.

| Step | Do | Done when | Teaches |
|---|---|---|---|
| 1.1 Look at the LF | Build the DAR. Read its LF (`damlc inspect`) next to the Daml. | The journal lists every LF definition of the module, with the Daml it comes from or the reason the compiler added it. | What the generator's input really looks like. |
| 1.2 The target, by hand | Write the Lean the generator should produce for `SimpleAsset`: its types with `encode` and `decode` to `LedgerModel.Value`, and the two choices in the failure monad and the `Update` stack. Write the few builtins it needs, each citing the engine code it follows. | It builds. | The shape of generated code; whether the monad and the stack are pleasant to use. |
| 1.3 The ledger model | Write a new, executable ledger model. The state maps contract ids to template name, `Value` and stored metadata. A commit has requesters and root commands, and produces a `LedgerModel.Commit`. `Reachable` is defined over it. Follow the engine. Go through `DEVIATIONS.md` as a checklist and record each position in `ASSUMPTIONS.md`. | A Lean test runs a transfer and prints its transaction. | Whether the untyped state is workable from the start. |
| 1.4 Compare with the engine | Run the scripts' scenarios in the Lean model too, and compare with the oracle of 0.6: transactions node by node, and failures. | The same scenarios succeed and fail in both, with the same transactions. | Whether the Lean ledger model does what the engine does; what a differential test needs. |
| 1.5 First proofs | State and prove the effect summaries of `Transfer` and `Present` with `vcgen`. Then instantiate `Refinement.Refines` for the supply model and for the ownership model, with every asset counting 1 and the issuer as admin: propose the abstraction functions and the two statements, wait for review, then prove them. | Both refinements are proved without `sorry`, or a mismatch with a model or with `Refinement.lean` is reported with its example. | Whether effect summaries and `vcgen` work as recommended; the first test of the models against code. |
| 1.6 Valid ledgers | Prove, once and for any contract code: every ledger the Lean ledger model can reach is valid in the sense of `LedgerModel` (consistent, well-authorized, well-formed, and conformant to the contract model that the code induces). The inductive definition of validity is the convenient target. **Limit: three sessions.** If it is not proved by then, report what is proved, what is missing and why, and go on. | The theorem is proved without `sorry`, or the mismatch is reported with the run that shows it, or the limit is reached and reported. | Whether the operational model and the declarative ledger model agree; which side is wrong where they do not. |
| 1.7 Generator, first version | In damlc, make the generator produce the Lean of step 1.2 from the DAR. | The proofs of 1.5 pass on its output unchanged. The generated Lean is checked in; comparing it with a fresh run is the generator's first test. | How to read LF; what has to be recovered (names, classes, locations). |
| 1.8 The loop | Add to the gate: regenerate and compare, the lock file, the axioms of the proved statements. Then change the Daml (add a choice), regenerate, and repair. Read background, section 3, first. | The gate fails on the changed Daml until the generated Lean is regenerated, and then names the proofs to repair. | What a change costs; whether the generated Lean is stable. |

Statements to review (blocking): the abstraction functions and refinement statements of 1.5.
End of phase (blocking): what phase 1 taught, including any finding about the models, about
`Refinement.lean` or about `LedgerModel`.

Out of scope in phase 1: `SimpleDvP`, a second package version, standard-library functions that
`SimpleAsset` does not use, and any generality in the generator beyond `SimpleAsset`.

## Phase 2: more of the language, on `SimpleDvP`

Goal: the generator and the specs handle code that calls other code. Same order as phase 1:
hand-written target, engine comparison, proofs, generator, gate.

| Step | Do | Teaches |
|---|---|---|
| 2.0 Proof infrastructure | Before the proofs grow, review the libraries and proofs of phase 1 for readability and automation, starting from `TECH_DEBT.md` (topics `proof-infrastructure` and `vcgen`). First define how to tell that automation is good enough and proofs build fast enough, for example: the share of effect summaries and refinement cases that one standard tactic script closes, lines of proof per line of Daml, and `lake build` time per proof module. Record phase 1's numbers as a baseline. Then add what the numbers call for, at least a primitive for removing a contract id from the active contracts, with notation and lemmas. | What the proofs need besides the code; a baseline that later phases are measured against. |
| 2.1 Translate | Extend target and generator to `SimpleDvP`. | Nested exercises and recursion through the choice table; type classes and generic equality, through `fetchedAsset == expected`; references between modules; the first standard-library functions. |
| 2.2 Compose specs | Prove the summary of `Settle` from the summary of `Transfer`, and of `AcceptAndSettle` from `Accept` and `Settle`. Do it in the competing formulations (direct, effect summary, and separation logic if the first two are painful; background, section 6). | Which formulation composes; this decides the spec shape for everything later. |
| 2.3 Properties | The refinements of `SimpleAsset` are about `SimpleAsset` alone, and stay as proved. With the DvP package on the ledger, record as a Lean `example` the run in which one party, by accepting a proposal, moves the other's asset in a commit that it requests alone: the owner lent its authority by signing the proposal. Do not go further; phase 4 treats other code. | The first case of other code acting for an owner. |
| 2.4 Standard library | For each standard-library function the example uses: translate it, and prove the lemma that links it to Lean's function. | The cost per library function; whether dictionaries can be turned back into classes (answered: not needed, since specialising by type removes them; journal, step 2.4). |
| 2.5 Stable names (conditional) | Postponed until one of the observations listed under `generator-names` in `TECH_DEBT.md` is made; the round-trip lemmas are generated since step 2.0. damlc numbers the definitions it lifts out of a template in source order (`$$sc_SimpleAsset_N`), so a new choice renames those after it (journal, step 1.8). Add a renaming pass to the generator that makes the names as stable as possible: by the template, choice and clause each definition comes from, and by order only among those that share a name. Add proof-repair instructions to `AGENTS.md` whose first pass realigns the numbers when the order of definitions in the source changes. Also generate each template's round-trip lemma, `decode (encode x) = some x`, which `codeModel` relies on implicitly and which `SimpleAsset` proves by hand. | How much proof repair a reordering costs. |

End of phase (blocking): the chosen spec formulation, the list of LF features met so far
with how each was translated, and the measures of 2.0 against the baseline.

## Phase F: foundations and early probes (REVIEW(maintainer): proposed after the review of phases 0–2)

Goal: settle, before upgrades and real registries pile proofs on them, the questions that decide
whether the end goal is reachable, and that phases 0–2 did not touch: whether the refinements say
what they are meant to, whether the ledger system has its final shape, and whether the real code
(Amulet, its versions, its loops and amounts) fits the models and the translation. Most steps are
statements or measurements, not large proofs. Motivated by the independent review recorded in the
journal ("Independent review of phases 0–2"), findings A1–A6 and B1–B7.

| Step | Do | Done when | Teaches |
|---|---|---|---|
| F.0 Close the reviews | The maintainer accepts or rejects every item marked `REVIEW(maintainer)` (the statements of 1.5 and the code model of 1.6 among them). | No statement that later steps build on is unreviewed. | (B1) |
| F.1 Probes, no proofs | (a) Run the generator in a report-only mode on the Amulet DAR and its dependencies: the LF constructs, builtins and type features used, and which the generator rejects (moved forward from 5.1). (b) Replay MainNet history through the supply abstraction (moved forward from before phase 6; scan data in BigQuery). (c) Diff the LF of two consecutive released `splice-amulet` versions and classify the changes against background, section 3. Downloads: ask first. | Three short reports, each with what it changes in the plan. | Whether LF, the models and the upgrade story fit the real code, before proofs depend on them (A2, A4, A6). |
| F.2 What the refinements mean | For `SimpleAsset`: an executable run per step of each model, taken through the abstraction functions; a lemma that links the two abstractions (the supply's holdings are the ownership balances); enabledness: the owner can always move its asset, the issuer can always mint and burn (propose the statements, blocking). | The runs are checked `example`s, the link and enabledness are proved. | That the abstraction functions carry the meaning, since `Refines` alone is weak (B2). |
| F.3 Stored metadata | The abstraction functions count only contracts whose stored signatories and observers the template recomputes; prove that every reachable contract satisfies this, and restate the refinements and summaries on it. | The refinements pass again with the stricter counting. | Soundness against look-alike packages and stale metadata (B4; `stored-metadata`). |
| F.4 Validity for several packages | `WellBehaved` is preserved by `Package.union`; `SimpleDvP`'s code is well-behaved, nested exercises included; `reachable_valid` for both packages. | Proved without `sorry`. | Step 1.6 for code that calls other code (B6, A11). |
| F.5 The final ledger system, early | State, as statements only, the forms of 3.3 (vetted versions, per party, over time) and 4.3 (an app is a set of packages; steps are the app's outermost actions, each with its authorizers). Restate `SimpleAsset`'s refinements on them, and prove the lifted ownership statement for the app `SimpleAsset` with `SimpleDvP` vetted beside it (the run of 2.3 is its first instance). | The statements are agreed (blocking); the lifted ownership statement is proved for the two packages. | Whether the agreed proof idea of phase 4 works, before the refinements are proved again in phases 3 and 4 (A1, B3). |
| F.6 Honest parties | State validity for honest parties (`ValidFor P` of `LedgerModel`): commits whose requesters are outside `P` need not follow the code. State what the refinements promise then (an honest owner's balance falls only by its own steps, by those it delegated to, or by the admin), and prove it for `SimpleAsset`. | The statement is agreed (blocking) and proved for `SimpleAsset`. | The threat model of Canton rather than A7's (A5, B7). |
| F.7 Loops and amounts | Vendor a small template whose choice iterates in `Update` over held contract ids (`forA`), archives them and sums `Numeric 10` amounts with rounding into one new holding; translate it, state and prove its summary and both refinements. | Proved; proof size and check time against phase 2's measures. | The cost of the shape of every token-standard choice, apart from interfaces (A3). |

End of phase (blocking): the three reports of F.1 and what they change, the agreed statements of
F.2, F.5 and F.6, and the measures of F.7.

## Phase 3: upgrades, on `SimpleAsset` v2

Goal: several versions of a package on one ledger. The state is already untyped; what is new is
that a contract is read by code of another version. Read background, section 3, first.

| Step | Do | Done when |
|---|---|---|
| 3.1 Make the upgrade | Release `SimpleAsset` as v1. Make v2: a new `Optional` field and a new choice that sets it. Check it with the upgrade checker; run a script in which v1 and v2 code use each other's contracts. | You have seen an upgrade, a downgrade, and a downgrade that fails. |
| 3.2 Freeze | Write the `freeze` script and freeze v1 (background, section 3, "File layout"). | v1 and the working copy build side by side. |
| 3.3 Several versions | `Reachable` takes the set of vetted versions, and a commit picks the version it runs (one way to model vetting, from `dar-distribution-design`: each party has, at each ledger time, its own contract model (the actions of the code it vetted); a commit is well-vetted if every subaction is in the model of each of its required confirmers at the commit's time; well-vetting replaces conformance in validity, and one model shared by all parties gives back conformance). Re-prove step 1.6: `LedgerModel`'s well-formedness asks nodes on a contract to agree on its template id and argument, which upgrades break as stated; propose the adjusted definition (blocking). When a party checks only its projection against its own model, that model must be closed under subactions: `codeModel_subactionClosed` shows it for one package; extend it to the models of several versions. | The proofs of phases 1 and 2 pass again, and reachable ledgers are valid under the adjusted definition. |
| 3.4 The typed view | Generate `upcast` and its lemmas. Prove that every reachable contract decodes at v2. | The theorem is proved for the two versions. |
| 3.5 Properties across versions | Prove the two compatibility obligations, and from them the refinements of phase 1 for a ledger on which v1 and v2 are both vetted. | The same refinement statements as in phase 1 hold, now over v2's templates. |
| 3.6 Stable names, decided (REVIEW(maintainer)) | With the generated diff of v1 against v2 in hand, decide whether step 2.5's renaming pass is needed (`TECH_DEBT.md`, `generator-names`). | Done, or recorded as not needed with the diff as evidence. |

End of phase (blocking): the ledger model with several versions, and the cost of the new version
in proof lines, split into generated and hand-written.

## Phase 4: the token standard, and other code on the same ledger

Goal: the first real registry, `TestTokenV1`, refines both models; and its refinement stays valid
when other Daml code is vetted next to it by all parties. The other code to test the formulations
on is the trading app of the token standard's examples (`TradingAppV2`; check first which test
token its allocations work with, and use `TestTokenV2` if it has to be that one).

**The proof idea (agreed 2026-12-13).** Prove the refinement against the registry alone, on a
ledger where only its packages are vetted. Then accept that parties can delegate their own
authority: a choice on a contract of other code runs with the authority of that contract's
signatories and can exercise the registry's choices with it. So once other code is vetted, the
parties of a step are those who authorize the registry's outermost actions in the commit; when
only the registry is vetted, these are the commit's requesters. Other code is not restricted. A
party that signs a foreign contract has lent its authority to it, and the models, which allow a
step to any group that includes the parties it needs, say the same.

*Clarified by the maintainer, 2026-12-14:* the unit is an *app*, a set of packages, not a
registry: read "the registry's outermost actions" above as the outermost actions on the
templates of the app's packages (`DamlLean/LF/Actions.lean`, `App`, `appActions`).

| Step | Do | Done when | Teaches |
|---|---|---|---|
| 4.1 `TestTokenV1` | Generate it from Splice's released DAR (a download; ask first) and prove the two refinements, over its own packages. | Both refinements are proved without `sorry`. | Interfaces, and the token standard's shapes; amounts and loops are met in F.7 (REVIEW(maintainer)); proof size, with Stage 1 of the experiment as a rough comparison. |
| 4.2 Packages in the ledger model | `Reachable` takes the set of vetted packages; the app's packages are a subset of it. Generate the trading app. | The proofs of 4.1 are statements about the app's packages alone, and still pass; a trading-app settlement runs in the Lean model. | What a ledger with foreign code needs. |
| 4.3 State non-interference | Propose the statement (blocking): the ledger with any vetted set, seen as a system whose steps are the app's outermost actions with their authorizers, refines the models. | The statement is agreed. | Whether the agreed idea can be stated simply. |
| 4.4 Prove it once | Prove the lifting theorem for any app: its refinement over its own packages implies the statement of 4.3. The authorization rule of the ledger model (step 1.6) is the likely main lemma. | The theorem is proved without `sorry`; the test token next to the trading app is an instance. | The cost of other code per app: ideally none. |
| 4.5 Interfaces | State and prove *interface non-interference*. Inwards: other packages can implement the registry's interfaces, so the contracts that count for an instrument must be identifiable. The token standard was designed for this without requiring it explicitly: the `admin` party identifies the contracts that count. (REVIEW(maintainer): the earlier premise, that the admin makes no commit on other packages, is false for Splice, whose DSO commits on governance and naming packages; and an interface view's `admin` is computed by the implementing template, so a foreign template can claim any admin.) Identify the contracts that count by the admin being among their *stored signatories*, which the ledger authenticates, and state what the registry then assumes of the admin's own commits. Outwards: where registry code exercises an interface choice, it runs whatever code implements it; list those places. | The statement is agreed (blocking) and proved for the test token. | What a registry has to assume of its admin, and of the interfaces it calls. |

`SimpleDvP` is a first, small case of other code (step 2.3); it is recorded there and not
pursued before this phase.

End of phase (blocking): the agreed non-interference statements and the lifting theorem.

## Phase 5: scale

Goal: find out what breaks when the code gets large. The architecture is fixed by now; each step
measures one thing.

| Step | Do | Measures |
|---|---|---|
| 5.1 Coverage | (REVIEW(maintainer): a first inventory moves to F.1.) Run the generator, without proofs, on the Amulet DAR and everything it depends on. | The share of definitions Lean accepts, and why the rest fail (positivity, universes, generic builtins). Decides whether LF remains the level to generate from (background, section 2). |
| 5.2 Build | Build all generated Lean of 5.1. | Build time and memory. |
| 5.3 History | Replay a series of real Splice commits to one package, and one SDK bump. | The size of the generated diff and of the repair per commit. |
| 5.4 Differential tests | Automate the comparison of step 1.4 for whole test suites. | How much of the translation the existing tests cover. |
| 5.5 A real upgrade | Take two released versions of a Splice package from `daml/dars/` and run phase 3 on them, without the properties. | Whether the generated upgrade lemmas go through for real type changes. |

Before the Amulet proofs of phase 6, replay MainNet history through the supply model's
abstraction function, to test the model before proving against it (background, section 6).
(REVIEW(maintainer): a first replay moves to F.1; repeat it here with the full abstraction of phase 6.)

## Phase 6: Amulet

The supply and ownership refinements for Amulet, then for a second registry that imports the
models. This is also where the proofs move next to the Daml code they are about, in Splice;
the generator and the Lean libraries stay with damlc. Plan it after
phase 5; its shape depends on what was measured there.

## Kicking off

Point a new session at [START.md](START.md); it is written to be the only thing a session needs
to be told:

```
Read sdk/daml-lean/docs/START.md and take up the work where it stands.
```

One session per step, or per phase for the short ones. Later sessions find their place from the
journal on the branch.

## What each phase decides

| After phase | Decided |
|---|---|
| 0 | The rules and the layout of the directory; whether damlc can be built and the engine observed. |
| 1 | Is the pipeline workable at all; the shape of generated code; whether the Lean ledger model agrees with the engine and with the declarative ledger model; whether the models and the definition of refinement fit real code. |
| 2 | The spec formulation; how type classes are translated. |
| 3 | The ledger model with versions; the layout of versions. |
| 4 | Whether the models fit a token-standard registry; what its refinement means when other code is vetted. |
| 5 | Whether to generate from LF or from GHC Core; whether the approach scales to Amulet. |
