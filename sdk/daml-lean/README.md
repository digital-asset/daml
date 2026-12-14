# daml-lean

A proof of concept for proving properties of Daml packages in [Lean 4](https://lean-lang.org):

- a generator in damlc (`damlc lean`) that translates the Daml-LF of a DAR into Lean;
- the Lean libraries the generated code needs: a failure monad, `Update` as a monad transformer
  stack, builtins, and an executable ledger model that follows Canton's Daml-LF engine;
- proofs that a small example refines two abstract models of a token registry (supply and
  ownership), and that every ledger the Lean model can reach is valid in the sense of the ledger
  model of the Canton documentation.

It was built step by step along [a plan](docs/plan.md), towards a long-term goal stated in
[docs/START.md](docs/START.md): proofs of a Daml package's key properties, maintained next to its
Daml code. The plan explains why the work is ordered as it is; read it to follow how this was
built, or to take up the work. To review a part of the result, "Where to start reading" below is
enough.

Nothing else in the repository depends on this directory. The Lean side is a Lake package
(`lake build`), outside Bazel; the generator is a Haskell library under
[`compiler/daml-lf-lean`](../compiler/daml-lf-lean).

## Status

Experimental, and not part of any release. Branch: `meiersi/daml-lean-verification-poc`. As of 2026-12-14, phases 0 and 1 of
[the plan](docs/plan.md) are done, on `SimpleAsset`, a template of 25 lines from
the ledger-model documentation:

- `damlc lean` generates [`DamlLean/Target/SimpleAsset.lean`](DamlLean/Target/SimpleAsset.lean)
  from the DAR; the gate regenerates it and fails on a difference.
- The Lean ledger model and the engine agree on 11 Daml Script scenarios, transaction by
  transaction and failure by failure.
- Phase 2 is under way, on `SimpleDvP`, three templates that settle a swap of two
  `SimpleAsset`s: it is translated ([`DamlLean/Target/SimpleDvP.lean`](DamlLean/Target/SimpleDvP.lean))
  and agrees with the engine on 9 more scenarios. Progress is in [JOURNAL.md](JOURNAL.md).
- The supply and ownership refinements are proved for `SimpleAsset`, and so is the validity of
  every reachable ledger, for any code that keeps the ledger model's run invariant (which code
  built from the primitives does; [ASSUMPTIONS.md](ASSUMPTIONS.md), A11). No `sorry`; only
  Lean's standard axioms.
- Of the property statements, the ownership model is agreed. The supply model, the definition of
  refinement and the statements for `SimpleAsset` are proposals awaiting the maintainer's
  review, marked `REVIEW(maintainer)` in the source (`git grep -n "REVIEW(maintainer)"` lists every open item).

What phase 1 taught, and what is open, is at the end of [JOURNAL.md](JOURNAL.md) ("End of
phase 1"). The code, the proofs and the documents were written by AI coding agents (Claude Fable 5.2
for the design and the plan, Claude Opus 5.5 for the build), working step by step under the
rules in [AGENTS.md](AGENTS.md). The maintainer,
[@meiersi-da](https://github.com/meiersi-da), steered the work through planning and reviews
only: setting the goal and the plan, deciding the property statements, and reviewing each
phase. The journal records every step, with what was decided and by whom.

## Where to start reading

Review is welcome on any part; you do not need to read everything. Pick by interest:

| Interest | Read |
|---|---|
| Overview (20 minutes) | This file; the design decisions and open risks, [docs/design.md](docs/design.md); "End of phase 1" in [JOURNAL.md](JOURNAL.md). |
| The properties | [`DamlLean/Models/`](DamlLean/Models): the supply and ownership models and what "refines" means; [`Proofs/SimpleAsset/Refinement.lean`](DamlLean/Proofs/SimpleAsset/Refinement.lean): the abstraction functions and the statements for `SimpleAsset`. |
| Lean and verification | [`DamlLean/LF/`](DamlLean/LF): `Monad`, `Update`, `Ledger`, then `Effects`, `Run` and `Validity`; the proofs in [`DamlLean/Proofs/SimpleAsset/`](DamlLean/Proofs/SimpleAsset); the use of `vcgen` there. |
| damlc and Daml-LF | The generator, [`compiler/daml-lf-lean/src/DA/Daml/LF/Lean.hs`](../compiler/daml-lf-lean/src/DA/Daml/LF/Lean.hs); its input, [`daml/simple-asset/`](daml/simple-asset), and output, [`DamlLean/Target/SimpleAsset.lean`](DamlLean/Target/SimpleAsset.lean); what the LF of that template contains, [`notes/simple-asset-lf.md`](notes/simple-asset-lf.md). Step 1.7 of the journal lists what the generator had to recover from LF. |
| The engine's semantics | [`DamlLean/LF/Update.lean`](DamlLean/LF/Update.lean) and [`Ledger.lean`](DamlLean/LF/Ledger.lean), which cite the engine code they follow; [ASSUMPTIONS.md](ASSUMPTIONS.md), where the Lean ledger model is simpler than Canton; the differential test, [`tests/oracle/`](tests/oracle) and [`LeanScenarios.daml`](daml/simple-asset-test/daml/LeanScenarios.daml). |
| The plan and its reasons | [docs/plan.md](docs/plan.md): phases 0 and 1 to see how this was built, phases 2 to 6 for what comes next; [background.md](docs/background.md) is reference, best read by section. |
| The long term | [docs/engine-connection.md](docs/engine-connection.md): a research note on connecting the running engine to the proofs; not part of the plan. |

Safe to skip: the files marked as generated in [.gitattributes](.gitattributes).

## Layout

| Path | What |
|---|---|
| `DamlLean/LF/` | The Lean side of the embedding: failure monad, `Update`, builtins, the executable ledger model, effect summaries, validity. |
| `DamlLean/Target/` | Generated Lean, with the standard-library definitions the examples use. Never edited by hand. |
| `DamlLean/Models/` | The abstract models: the property statements. |
| `DamlLean/Proofs/` | The proofs about the examples, and the lemmas linking the standard library to Lean's functions (`Stdlib.lean`). |
| `LedgerModel/` | The declarative ledger model of the Canton documentation, copied ([its README](LedgerModel/README.md)). |
| `daml/` | The vendored Daml examples and their tests ([daml/SOURCE.md](daml/SOURCE.md)). |
| `tests/` | Lean tests of the ledger model, and the comparison with the engine ([tests/oracle](tests/oracle/README.md)). |
| `gate/` | Lean programs used by `check.sh`: the `sorry` and axiom checks. |
| `docs/` | The goal ([START.md](docs/START.md)), the design, the plan, its background, and a research note on the engine. |
| `AGENTS.md`, `JOURNAL.md`, `ASSUMPTIONS.md`, `PROOF_DEBT.md`, `TECH_DEBT.md` | The rules of the work, its log, the simplifications of the ledger model, the open `sorry`s (none), and postponed cleanups and improvements. |

## Building and checking

Tools:

- [elan](https://github.com/leanprover/elan); it installs the Lean version in `lean-toolchain`
  (v4.36.0). No other Lean dependencies.
- `dpm`, Daml's package manager, with SDK 3.5.8 (the `sdk-version` in the `daml.yaml` files),
  for building and testing the Daml packages.
- A JDK, for Daml Script tests.
- Bazel, through `bazelisk`, to build the generator and damlc from this checkout. A cold build of
  damlc takes about an hour.
- A UTF-8 locale: damlc's bundled glibc needs `en_US.UTF-8` in
  `/usr/lib/locale/locale-archive` to write transaction output. The scripts set `LANG`.

Commands, from this directory:

```sh
lake build                    # the Lean libraries and proofs
lake exe daml-lean-tests      # the Lean tests of the ledger model
./generate.sh                 # regenerate DamlLean/Target/ and dars.lock from the Daml
./check.sh                    # the gate: what every commit must pass (seconds when daml/ is unchanged)
./check.sh --full             # also redo the Daml builds, tests and engine runs it caches
./check.sh --no-daml          # the Lean steps only, for iterating
```

`check.sh` lists its steps at the top. The engine comparison builds damlc, daml-script and the
script service from this checkout ([`tests/oracle/json-run.sh`](tests/oracle/README.md)), because the released
ones do not fit this branch's damlc. The Daml steps depend only on `daml/`, so `check.sh` runs
them when that changed and otherwise reuses their last result from `.gate-cache/`; the engine
runs reuse the damlc already built, unless `--full`.

## Related repositories

The documents name these repositories:

| Name | Where | What for |
|---|---|---|
| `daml` | this repository | The compiler, and this directory. |
| Canton | [digital-asset/canton](https://github.com/digital-asset/canton), `community/daml-lf` | The Daml-LF engine, the reference for semantics. Engine citations (file and line) are to the open-source snapshot [`main-open-source-2026-12-02.07`](https://github.com/digital-asset/canton/tree/main-open-source-2026-12-02.07/community/daml-lf) (commit `8690455b`). The cited files are identical there to the Canton snapshot that `daml` pins (`sdk/bazel/versions/canton.version.bzl`). |
| `daml-lean-verification-experiment` | not public | An earlier experiment that mirrored Daml in Lean by hand ("the experiment" in the documents). Origin of the models and of `docs/`. |
| `dar-distribution-design` | not public | Origin of `LedgerModel/`, copied with its owner's agreement under Apache 2.0. |
| `cf-docs` | [canton-network/cf-docs](https://github.com/canton-network/cf-docs) | The ledger-model documentation that `LedgerModel/` formalises (cited as `LMD:<line>`, at commit `53f281d`). |
| Splice | [canton-network/splice](https://github.com/canton-network/splice) | Amulet and the token standard: the eventual targets (phases 4 to 6). |

## Contributing

Comments and questions are welcome, here or on the pull request. Pull requests are not: to keep
the build coherent, the maintainer decides what goes into this directory.

You are welcome to carry the work further in your own fork: to continue along [the plan](docs/plan.md),
or to change the plan where you see a better way. What matters is reaching the long-term goal
in [docs/START.md](docs/START.md); tell the maintainer what you find. The rules in
[AGENTS.md](AGENTS.md) are how this directory was built; the most important ones: the maintainer
owns the property statements, generated files are never edited by hand, and `./check.sh` passes
before every commit.

To work on the next step with a coding agent, point it at [docs/START.md](docs/START.md); it is
written to be the only thing a session needs to be told.
