# Start here

The entry point for a session that takes up this work. Read this file first; it says what the
work is for, what to read next, and where to begin.

Status: an initial foray (2026-12-13). The goal is settled; the recommendation, the plan and the
models are proposals that will profit from review and refinement. Part of the job is to find out
where they are wrong. Phases 0 and 1 of the plan were done on 2026-12-13; the journal says what
they taught.

## The long-term goal

**Lean proofs of a Daml package's key correctness properties are maintained side by side with
its Daml code, as a normal part of developing it.**

What that means when it is reached:

- *Side by side.* The proofs live in the repository of the Daml code. A change to the Daml and
  the repair of its proofs go through the same review and CI, and a release requires the proofs
  to be complete.
- *Shared properties.* What it means for a token-standard registry to be correct is defined
  once, in Splice, as small abstract models. Splice proves that Amulet and its test tokens
  refine them. Other registries (the [DA registry](https://docs.digitalasset.com/registry/releases/daml-models),
  [Circle's stablecoin](https://github.com/circlefin/stablecoin-canton)) import the same models,
  prove the same refinements, and add properties of their own.
- *About what ships.* The theorems are about the Daml-LF in the released DAR, and they hold on
  a ledger where several versions of a package are in use at once.
- *Affordable.* Agents do most of the proving and repairing; people review property statements
  and decide when a proof cannot be repaired.

Nobody expects the first phases to get near this. They exist to find a way of working that can
get there. So judge every decision by two questions: does it still make sense for Amulet, with
upgrades, kept up over years of changes? And is it the smallest thing that teaches something
now? When the two pull apart, take the small step and write down what it leaves open.

## What exists

| File | What it is |
|---|---|
| [README.md](README.md) | The recommendation, in brief: how to get Daml-LF into Lean and how to organise specs and proofs. |
| [plan.md](plan.md) | Where the work lives, what to take from earlier work, and the phases and steps, from one template to Amulet. |
| [background.md](background.md) | The options behind each recommendation. Read a section when the plan sends you there or when you doubt a recommendation. |
| [AGENTS.md](../../AGENTS.md) | The rules of engagement for the work. |
| [poc/VcgenPoc.lean](poc/VcgenPoc.lean) | A toy that shows the failure monad and `vcgen` working (written for Lean 4.35; builds unchanged on 4.36). |
| `SupplyModel.lean`, `OwnershipModel.lean` (in `sdk/daml-lean/DamlLean/Models/`) | The two abstract models: the property statements to prove refinements of. The supply model is proposed, the ownership model agreed; neither has been proved against code. |
| `Refinement.lean`, same directory | What "refines" means: a proposal, awaiting review. |
| `sdk/daml-lean/LedgerModel/` (copied from `dar-distribution-design`, which is not public) | A Lean formalisation of the ledger model of the Canton documentation. Its types describe transactions; its notion of a valid ledger is a check on ours. |
| Canton, `community/daml-lf`, at the Canton version that `daml` pins | Canton's Daml-LF engine: the reference for what Daml code does. |
| `daml` | The compiler. **All of the work is built on one branch of it**: the generator inside damlc, the Lean libraries, the examples and the proofs in a directory of their own. It also holds the first examples. |

The repositories named here are listed, with links, in
[the directory's README](../../README.md#related-repositories).

The rest of `daml-lean-verification-experiment` is an earlier experiment with a different
approach (a mirror of the Daml written by hand). It will mislead you if you browse it. `plan.md`
has a table of the few parts worth a look, and why.

## What to do

1. Read [README.md](README.md), then [plan.md](plan.md) as far as the end of phase 1, then the
   three model files, then of [background.md](background.md) sections 1, 2 and 4 (the embedding),
   6 (specs) and 7 (the engine and the ledger model). Section 3 (changes and upgrades) is needed
   from step 1.8 on.
2. Find out where you are in the plan: the last entry of [JOURNAL.md](../../JOURNAL.md) says
   which step was done last.
3. Do the next step. One step at a time, in the plan's order, under the rules of
   [AGENTS.md](../../AGENTS.md).
4. Stop where the plan's section "Reviews" says a review blocks, and whenever a step's "done
   when" cannot be met. Say what you found; do not work around it.

The work lives on one branch of `daml`, in `sdk/daml-lean/`, and is a proof of concept:
optimise for getting it delivered. The early examples are
there to find the way of working and to become the generator's tests; the proofs of Splice's
packages will end up next to their Daml code. Ask before downloading a release of a tool or of
Splice's DARs. Nothing else needs asking before starting.

## How to report

At the end of a session, and at each review point:

- what was done, with the commit;
- what was learned, especially anything that contradicts the recommendation, the plan or a
  model, with the example that shows it;
- what should change in these documents, as a proposal;
- the next step.

Disagreement with these documents is wanted. They were written before any of this was tried.
