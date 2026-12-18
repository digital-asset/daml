# Working in this directory

The rules for working on `sdk/daml-lean`, for people and coding agents alike. Deliberately short:
add a rule only when its absence has caused a problem, and say which. Paths are relative to this
directory.

"The maintainer" below is the person who leads this work and reviews it:
[@meiersi-da](https://github.com/meiersi-da).

## Purpose

`docs/START.md` states the goal this work is for;
`docs/plan.md` has the steps. Read `START.md` at the start of every session.

## The loop

1. Find the next step: the last entry of `JOURNAL.md` says where the work stands.
2. Do that step and nothing beyond it. In particular, the generator and the libraries cover
   what the current example needs; anything else fails with a clear error.
3. Run the gate (below).
4. Add a journal entry and commit. One step, or one coherent part of it, per commit.
5. Report at every review point; stop at the blocking ones (`plan.md`, "Reviews").

## Who owns what

- **The maintainer owns the property statements**: the abstract models, the definition of
  refinement, and every invariant, abstraction function and refinement statement. Propose them with
  all the definitions they depend on, then wait. Never edit an agreed statement to make a proof go
  through.
- **Mark what awaits the maintainer with `REVIEW(maintainer)`**, next to the statement or plan text: every
  proposed property statement, and every proposed change to `docs/`. `git grep -n "REVIEW(maintainer)"`
  lists them all, and `check.sh` prints how many are open. Only the maintainer removes a marker,
  by accepting the item (or asking an agent to remove it after accepting).
- **A statement that turns out false is a result.** Show the counterexample and stop. The same
  holds when a model cannot express what the code does, or permits what it should not.
- **Generated files are never edited by hand.** Change the generator, or report the problem.
- **Agents own** the generator, the libraries, the intermediate specs and the proofs.
- **The generator lives in damlc**; keep its hook into existing code small. Its output for the
  small examples is checked in, and the gate regenerates and compares: the examples are the
  generator's tests.
- **Vendored Daml** has a `SOURCE.md` next to it: where it came from, and every change made to
  it, with the reason. Released DARs are used as published.
- `docs/` is the maintainer's. Propose changes to it in the journal and the report.

## Definitions and proofs

- No `sorry` in a definition, ever. No stubs and no plausible-looking placeholders.
- `sorry` in a proof is allowed only for a property that has been stated and is being worked
  on, and each one is listed in [`PROOF_DEBT.md`](PROOF_DEBT.md).
- No new axioms. Once there are agreed theorems, the gate checks the axioms they depend on.
- Every property comes with an executable run showing it is not vacuous: the model can take the
  steps the property talks about.
- Test before proving. A translation is compared with the Daml engine on the example's scripts
  before anything is proved about it.

## Semantics

- **Canton's Daml-LF engine is the reference** for what Daml code does: `community/daml-lf` in
  [digital-asset/canton](https://github.com/digital-asset/canton), at the snapshot that
  [README.md](README.md) names. When the behaviour of a builtin, a conversion or an `Update` is
  in doubt, read the engine and cite file and line next to the Lean definition; where it can be
  run, run it.
- The Daml-LF specification lags behind LF 2.x. Use it and the ledger-model documentation for
  structure and vocabulary, not as the authority.
- `LedgerModel` is the declarative ledger model. Its definitions are the maintainer's; if a
  reachable ledger is not valid by them, report which side is wrong and why.

## The ledger model's assumptions

Wherever the Lean ledger model is simpler than Canton (amounts, time, contract ids, privacy,
which packages are vetted, who submits), record it in `ASSUMPTIONS.md`: what, why, whether it
makes the model reach more states or fewer, and what it does to each property proved so far.

## Postponed work

When you notice a cleanup or improvement that does not belong to the current step, do not do it
and do not lose it: put `TODO(<topic>): <what>` at the place in the code it concerns, and make
sure [`TECH_DEBT.md`](TECH_DEBT.md) has an entry for `<topic>` that says what the concern is and
what would settle it. Remove the `TODO`s and the entry when the work is done. (Added after
review comments asked for such notes in several places.)

## The gate

[`check.sh`](check.sh) must pass before every commit. It calls `lake` itself; the Lean side is not part of
the Bazel build unless that proves easy. From phase 0: the Lean build without
warnings other than the listed proof debt; `sorry` only where [`PROOF_DEBT.md`](PROOF_DEBT.md) lists it;
the Daml build and Daml Script tests. Added when they exist: the Lean tests; regeneration of the
generated files with no difference; the axioms of the agreed theorems. If a tool is missing, say
so in the report; do not skip the step silently.

To keep the gate fast (seconds, not minutes), the steps that depend only on the Daml under
`daml/` (the DAR builds, the Daml Script tests, the engine's side of the comparison) run when
that Daml changed since their last pass, and are otherwise reused from `.gate-cache/`; the
engine runs reuse the damlc already built. The Lean side of the comparison always runs. Run
`./check.sh --full` after changing damlc outside the generator, the engine, the SDK version, or
`tests/oracle/`, and before every review point. No CI runs `check.sh`: the cached steps are seen
again only with `--full` (the repository's CI builds damlc, not this gate).

## Tools and downloads

Agents: ask the person you work for, and wait for permission, before downloading a release: of
a tool (a Lean toolchain, a JDK, an SDK) or of Splice's DARs. Write down how each tool was set
up, so that the setup can be repeated ([README.md](README.md), "Building and checking").

Bazel: `sdk/.bazelrc` keeps its local caches in `sdk/.bazel-cache`, inside the checkout, so a
new git worktree builds damlc cold, which takes about an hour. `generate.sh` and
`tests/oracle/json-run.sh` therefore call [`share-bazel-cache.sh`](share-bazel-cache.sh), which,
in a linked worktree without caches of its own, links them to the main worktree's. Work in the
main worktree when you can; in a linked one, expect a first build of some minutes, as Bazel's
output base is per checkout. (Added after a review session lost an hour to a cold build.)

An output base takes about 17 GB once damlc and the script service are built, so a new worktree
can fill the disk. Do not let a new worktree start its own: point it at an existing one whose
checkout is not building, by linking its entry in `~/.cache/bazel/_bazel_agent/` (named by the
hash of the workspace path; `bazel info output_base` prints it) to that output base, after
`bazel shutdown` in the other checkout. Two checkouts must not build in one output base at once.
(Added after a second worktree filled the sandbox's root disk.)

## Speed

This is a proof of concept: optimise for getting it delivered, with no ceremony beyond the
rules here. Do not rebase onto or merge upstream `main` on your own; say when the branch has
fallen too far behind.

## The journal

`JOURNAL.md`, newest entry last. Per step: what was asked, what was done, what was learned, what
was decided and by whom, what awaits review. Keep entries short and factual; a reader who was
not there should be able to pick up the work from the last three.

## Git

Every commit carries a DCO sign-off (`git commit -s`), as everywhere in `daml`. Commit messages
start with `daml-lean:` and say what changed and why in one line.

## When to stop and ask

- At every blocking review point of the plan.
- Before a download (above).
- When a step's "done when" cannot be met.
- When the next step would need a decision these documents do not make.
- Not for anything else: pick the simplest option, note it in the journal, and go on.
