# Working in this directory

Copy this file into the work's directory on the `daml` branch as `AGENTS.md` in phase 0 and fill
in the bracketed names. It is deliberately short: add a rule only when its absence has caused a
problem, and say which. Paths below are relative to that directory.

## Purpose

`docs/lf-embedding/START.md` states the goal this work is for;
`docs/lf-embedding/plan.md` has the steps. Read `START.md` at the start of every session.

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
- **A statement that turns out false is a result.** Show the counterexample and stop. The same
  holds when a model cannot express what the code does, or permits what it should not.
- **Generated files are never edited by hand.** Change the generator, or report the problem.
- **Agents own** the generator, the libraries, the intermediate specs and the proofs.
- **The generator lives in damlc**; keep its hook into existing code small. Its output for the
  small examples is checked in, and the gate regenerates and compares: the examples are the
  generator's tests.
- **Vendored Daml** has a `SOURCE.md` next to it: where it came from, and every change made to
  it, with the reason. Released DARs are used as published.
- `docs/lf-embedding/` is the maintainer's. Propose changes to it in the journal and the report.

## Definitions and proofs

- No `sorry` in a definition, ever. No stubs and no plausible-looking placeholders.
- `sorry` in a proof is allowed only for a property that has been stated and is being worked
  on, and each one is listed in [the proof-debt file].
- No new axioms. Once there are agreed theorems, the gate checks the axioms they depend on.
- Every property comes with an executable run showing it is not vacuous: the model can take the
  steps the property talks about.
- Test before proving. A translation is compared with the Daml engine on the example's scripts
  before anything is proved about it.

## Semantics

- **Canton's Daml-LF engine is the reference** for what Daml code does: `community/daml-lf` in
  `canton-private`, at the Canton version that `daml` pins (`sdk/bazel/versions/canton.version.bzl`).
  When the behaviour of a builtin, a conversion or an `Update` is in doubt, read the engine and
  cite file and line next to the Lean definition; where it can be run, run it.
- The Daml-LF specification lags behind LF 2.x. Use it and the ledger-model documentation for
  structure and vocabulary, not as the authority.
- `LedgerModel` is the declarative ledger model. Its definitions are the maintainer's; if a
  reachable ledger is not valid by them, report which side is wrong and why.

## The ledger model's assumptions

Wherever the Lean ledger model is simpler than Canton (amounts, time, contract ids, privacy,
which packages are vetted, who submits), record it in `ASSUMPTIONS.md`: what, why, whether it
makes the model reach more states or fewer, and what it does to each property proved so far.

## The gate

[`check.sh`] must pass before every commit. It calls `lake` itself; the Lean side is not part of
the Bazel build unless that proves easy. From phase 0: the Lean build without
warnings other than the listed proof debt; `sorry` only where [the proof-debt file] lists it;
the Daml build and Daml Script tests. Added when they exist: the Lean tests; regeneration of the
generated files with no difference; the axioms of the agreed theorems. If a tool is missing, say
so in the report; do not skip the step silently.

## Tools and downloads

Ask, and wait for permission, before downloading a release: of a tool (a Lean toolchain, a JDK,
an SDK) or of Splice's DARs. Write down how each tool was set up, so that the setup can be
repeated.

## Speed

This is a proof of concept: optimise for getting it delivered. Commit in the maintainer's name,
as the workspace's rules say, with no extra ceremony. Do not rebase onto or merge upstream `main`
on your own; say when the branch has fallen too far behind.

## The journal

`JOURNAL.md`, newest entry last. Per step: what was asked, what was done, what was learned, what
was decided and by whom, what awaits review. Keep entries short and factual; a reader who was
not there should be able to pick up the work from the last three.

## Git

The workspace's instructions govern branches, identity, sign-off and how work is handed back;
they are not repeated here. Commit messages say what changed and why in one line.

## When to stop and ask

- At every blocking review point of the plan.
- Before a download (above).
- When a step's "done when" cannot be met.
- When the next step would need a decision these documents do not make.
- Not for anything else: pick the simplest option, note it in the journal, and go on.
