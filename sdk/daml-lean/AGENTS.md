# Working in this directory

The rules for working on `sdk/daml-lean`, for people and coding agents alike. Deliberately short:
add a rule only when its absence has caused a problem, and say which. Paths are relative to this
directory.

"The maintainer" below is the person who leads this work and reviews it:
[@meiersi-da](https://github.com/meiersi-da).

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
  on, and each one is listed in [`PROOF_DEBT.md`](PROOF_DEBT.md).
- No new axioms. Once there are agreed theorems, the gate checks the axioms they depend on.
- Every property comes with an executable run showing it is not vacuous: the model can take the
  steps the property talks about.
- Test before proving. A translation is compared with the Daml engine on the example's scripts
  before anything is proved about it.

## Semantics

- **Canton's Daml-LF engine is the reference** for what Daml code does: `community/daml-lf` in
  Canton ([digital-asset/canton](https://github.com/digital-asset/canton)), at the Canton
  version that `daml` pins (`sdk/bazel/versions/canton.version.bzl`).
  When the behaviour of a builtin, a conversion or an `Update` is in doubt, read the engine and
  cite file and line next to the Lean definition; where it can be run, run it. Cite the public
  open-source snapshot of Canton nearest to the pin (branches `main-open-source-*`), after
  checking that the cited file is the same there; [README.md](README.md) names the one in use.
- The Daml-LF specification lags behind LF 2.x. Use it and the ledger-model documentation for
  structure and vocabulary, not as the authority.
- `LedgerModel` is the declarative ledger model. Its definitions are the maintainer's; if a
  reachable ledger is not valid by them, report which side is wrong and why.

## The ledger model's assumptions

Wherever the Lean ledger model is simpler than Canton (amounts, time, contract ids, privacy,
which packages are vetted, who submits), record it in `ASSUMPTIONS.md`: what, why, whether it
makes the model reach more states or fewer, and what it does to each property proved so far.

## The gate

[`check.sh`](check.sh) must pass before every commit. It calls `lake` itself; the Lean side is not part of
the Bazel build unless that proves easy. From phase 0: the Lean build without
warnings other than the listed proof debt; `sorry` only where [`PROOF_DEBT.md`](PROOF_DEBT.md) lists it;
the Daml build and Daml Script tests. Added when they exist: the Lean tests; regeneration of the
generated files with no difference; the axioms of the agreed theorems. If a tool is missing, say
so in the report; do not skip the step silently.

## Tools and downloads

Agents: ask the person you work for, and wait for permission, before downloading a release: of
a tool (a Lean toolchain, a JDK, an SDK) or of Splice's DARs. Write down how each tool was set
up, so that the setup can be repeated ([README.md](README.md), "Building and checking").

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
