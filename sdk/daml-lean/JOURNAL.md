# Journal

The log of the work, written by the agents doing it, step by step (AGENTS.md). Entries about
installing tools and network access describe the environment in which the work was done; how to
set up your own is in [README.md](README.md). `doris/lf-embedding` is the name of the working
branch in that environment; it is published as `meiersi/daml-lean-verification-poc`.

Newest entry last. Per step: what was asked, what was done, what was learned, what was decided and
by whom, what awaits review (AGENTS.md).

## 2026-12-13 — 0.1 Branch, 0.2 Contents and rules

- Branch `doris/lf-embedding` of `daml`, from upstream `main` at `ca7cdc0cc3` (2026-12-11).
  Directory `sdk/daml-lean/`.
- Copied the brief, the models, `Prelude.lean` and the ledger model (`Basis/`, `Validation/`);
  `SOURCES.md` lists origin, commit and changes per file. Installed `AGENTS.md` from the template.
  `ASSUMPTIONS.md` and `PROOF_DEBT.md` start empty.
- One Lake package `daml-lean` with libraries `LedgerModel`, `DamlLean` (the models) and
  `VcgenPoc` (the toy of `docs/lf-embedding/poc/`). `lake build`: 23 jobs, no warnings.
- Learned:
  - **The ledger model builds on Lean 4.35.0** without change or warning, although its own
    toolchain says 4.36.0 and the plan says it needs 4.36. So the package is pinned to 4.35.0,
    which is installed; no toolchain download is needed for phase 0. Proposal: drop "4.36 or
    later (the ledger model needs it)" from step 0.3, and move to a newer Lean only when a proof
    needs it (the `vcgen` churn argues for few, deliberate bumps).
  - The Canton pin moved: it is `sdk/bazel/versions/canton.version.bzl`, no longer
    `sdk/canton/canton_version.bzl`. On this branch it is `3.9.0-snapshot.20261211…vfcef04fb`,
    i.e. `canton-private` commit `fcef04fb`, which the workspace clone has. Fixed in the copied
    plan and `AGENTS.md`.
- Awaits review (not blocking): the layout (`DamlLean/` for the Lean side of the embedding,
  `LedgerModel/` as copied, the brief under `docs/lf-embedding/`).

## 2026-12-13 — 0.4 The proof of concept, on the new Lean

- The chosen Lean is 4.35.0, the version the PoC was written for, so nothing had to change. The
  PoC is now a library of the Lake package, so the gate builds it.
- Learned: no measure yet of how fast `vcgen` moves; that comes with the first toolchain bump.

## 2026-12-13 — 0.3 Tools (partly), 0.7 Gate (partly)

- `dpm` is now on the path (`/etc/sandbox-persistent.sh`: `export PATH="$HOME/.dpm/bin:$PATH"`).
  It has SDK 3.5.8 cached (damlc and daml-script 3.5.2, canton-open-source 3.5.15); no download.
- `daml/smoke/`: an empty Daml package with one no-op script. `dpm build` passes; `dpm test`
  stops with `Failed to run java`. **No JDK is installed; installing one needs permission**
  (proposed: `sudo apt-get install -y default-jdk-headless`, OpenJDK 21 from Debian trixie).
- `check.sh`: the Lean build without warnings other than "declaration uses `sorry`"; the `sorry`
  check; `dpm build` and `dpm test` for each package under `daml/`. The `sorry` check is
  `gate/Sorries.lean`, a Lean program that lists every declaration of the package whose type or
  value uses `sorryAx` (auxiliary declarations under their owner's name); the gate fails on any
  definition in the list, on a theorem not in `PROOF_DEBT.md`, and on an entry of
  `PROOF_DEBT.md` that no longer uses `sorry`. Tried all three by hand; each fails as intended.
  Note: imported theorem bodies are only visible with `value? (allowOpaque := true)`.
- Gate status: passes with `--no-daml`; fails without it, saying `java not found`. Step 0.3's and
  0.7's "done when" wait on the JDK.
- Setup, to repeat it: elan with Lean 4.35.0 (preinstalled); `dpm` as above; `lake build` in this
  directory; `./check.sh`.

## 2026-12-13 — Waiting

- Asked the maintainer for permission to install a JDK (unblocks 0.3, 0.6, 0.7), and separately
  for the downloads of `daml`'s Nix dev-env (0.5, spike; possibly tens of GB, 35 GB free).
- Found for 0.6, not yet tried: `dpm test --transactions-output FILE` (and `--table-output`)
  writes the transactions of a script run. It runs the Daml Script service of damlc 3.5.2, so its
  engine is that of SDK 3.5.x, not the Canton commit that the branch pins (`fcef04fb`); to be
  confirmed once Java runs.
- Next: with the JDK, finish 0.3 and 0.7, then 0.6 on `SimpleAsset`'s scripts; 0.5 when
  permitted. Then the end-of-phase review.

## 2026-12-13 — 0.3 Tools, 0.7 Gate: done

- The maintainer permitted both downloads. JDK: `sudo apt-get install -y default-jdk-headless`
  (OpenJDK 21.0.13). Its trust store `/etc/ssl/certs/java/cacerts` was not created by the install
  (dpkg stopped on an unrelated, pre-existing failure of the `fish` package); `sudo
  update-ca-certificates -f` created it, including the sandbox proxy's CA.
- `daml/smoke` builds and its test passes; `./check.sh` passes in full. Steps 0.3 and 0.7 are done.

## 2026-12-13 — 0.6 An engine oracle: works, with limits

- `dpm test --transactions-output DIR` writes the transaction trees of each script as HTML;
  `spikes/engine-oracle/extract.py` turns them into text. The six scripts of `SimpleAsset.daml`
  are in `spikes/engine-oracle/transactions/`. The README there has the command and the limits.
- It first failed with `commitAndReleaseBuffer: invalid argument (invalid character)`: damlc ships
  its own glibc, which reads locales only from `/usr/lib/locale/locale-archive`; there was none.
  Fixed with `sudo apt-get install locales; sudo localedef -i en_US -f UTF-8 en_US.UTF-8` and
  `LANG=en_US.UTF-8` (in `/etc/sandbox-persistent.sh` and `check.sh`).
- Limits, for step 1.4: failed submissions are not in the output (only committed transactions);
  root nodes show the actor, not the requesters; party ids get a random suffix per run;
  values are pretty-printed Daml. Comparing needs a small parser and a normalisation of party ids.
- The engine is that of damlc 3.5.2 (SDK 3.5.8), **not** the pinned Canton `fcef04fb`. Running the
  pinned engine needs the damlc of this branch (0.5).

## 2026-12-13 — 0.5 Build damlc: blocked on network approvals

- The plan's premise is out of date: `daml` no longer builds with Nix. `dev-env/bin/dade-assist`
  and `ci/dev-env-install.sh` are placeholders; the build is Bazel 8.9.0 through `bazelisk` with
  bzlmod, plus a read-only remote cache (`sdk/.bazelrc`). The README still describes Nix.
- Installed `bazelisk` 1.29.0 (linux-arm64: the sandbox is aarch64), sha256 checked as in
  `ci/dev-env-install.sh`, to `~/.local/bin`. Bazel itself is fetched from GitHub
  (`BAZELISK_BASE_URL`), since `releases.bazel.build` is not allowed. `~/.bazelrc` points
  Bazel's JVM at the system trust store, for the proxy's CA.
- `bazel build //compiler/damlc:damlc` stops at module resolution: `bcr.bazel.build` needs a
  network approval. Probing the hosts named in `sdk/MODULE.bazel` and `sdk/bazel*/`: pending
  approvals for `bcr.bazel.build`, `bazel-cache.da-ext.net`, `mirror.bazel.build`,
  `downloads.haskell.org`, `api.haskell.build`, `ftp.gnu.org`, `gmplib.org`, and others;
  default-denied: `www.haskell.org`, `zlib.net`, `sourceware.org`, `mirrors.kernel.org`.
  More hosts may show up once module resolution passes.
- Next: with the approvals, rerun the build (log in the job's tmp; command above), then
  record where it stops or that the built damlc compiles `daml/smoke`.

## 2026-12-13 — 0.5 Build damlc: second attempt

- The maintainer allowed the hosts listed above. `bazel build //compiler/damlc:damlc --keep_going`
  now resolves modules and loads 1,037 packages (5.5 min), then fails in the loading phase on
  three fetches: `lsp-types` and `zip` from `http://hackage.haskell.org` (plain HTTP, port 80:
  needs approval; HTTPS to the same host is allowed), and GHC's LLVM backend from
  `conda.anaconda.org`. Also refused, not yet fatal: `cdn.azul.com` (Bazel's remote JDKs),
  `go.dev`, `golang.google.cn`.
- Next: with these approved, rerun. Asked the maintainer.

## 2026-12-13 — 0.5 Build damlc: running

- With the five hosts approved, the build passes loading and analysis and runs (14,484 actions).
  The GHC bindist and many outputs come from the remote cache; the Haskell libraries of the
  Stackage snapshot are compiled locally (`HaskellCabalLibrary … linux-sandbox`), one to two
  minutes each, presumably because the cache has few aarch64 results. Hours rather than minutes.
  Disk: 34 GB free before, 22 GB at about 92%. No errors so far. Left running on the side.

## 2026-12-13 — End of phase 0: for review (blocking)

The branch as set up: `sdk/daml-lean/` on `doris/lf-embedding`, from upstream `main` at
`ca7cdc0cc3`. `./check.sh` passes: Lean build without warnings, the `sorry` check, `daml/smoke`
built and tested.

Outcome of the spikes:
- **0.6 engine oracle: yes, with limits.** `dpm test --transactions-output` gives the transaction
  trees of every script (`spikes/engine-oracle/`). Missing: failed submissions, requesters, stable
  party ids, machine-readable values. It runs SDK 3.5.x's engine, not the pinned Canton.
- **0.5 damlc from source: possible, slow.** No Nix any more: Bazel through `bazelisk`. It needs
  about 25 network approvals (now granted) and, on this aarch64 sandbox, compiles most Haskell
  dependencies locally. Outcome of the build pending.

Proposed changes to the documents:
1. Step 0.3: drop "Lean 4.36 or later (the ledger model needs it)"; the ledger model builds on
   4.35.0. Bump Lean only when a proof needs it.
2. Step 0.5 and the open risk "Building in the sandbox": `daml` builds with Bazel and bzlmod,
   not Nix; list the hosts to approve, and expect hours on aarch64. Upstream's `sdk/README.md`
   still describes Nix and `dade assist`.
3. Plan table "Where the work lives": the Canton pin is in `sdk/bazel/versions/canton.version.bzl`
   (done on the branch's copy).
4. Step 1.4: plan for the oracle's limits. Failures are compared as "the script's `tryCommands`
   fails", not node by node; requesters come from the script, not the output; a small parser
   with party-id normalisation is part of the step. To compare against the pinned engine, run the
   scripts with this branch's damlc once it builds.
5. Not blocking: the layout (`DamlLean/`, `LedgerModel/`, `docs/lf-embedding/`, `spikes/`, `gate/`).

Next: step 1.1, look at the LF of `SimpleAsset` (needs only the damlc that `dpm` installs).

## 2026-12-13 — Review of phase 0: Lean bumped to 4.36.0

- Maintainer: use the most recent Lean release, since `vcgen` is under active development; the
  layout is to be reviewed later. Proposal 1 of the phase-0 review is thereby rejected.
- Newest stable release: v4.36.0 (2026-11-16); v4.37.0-rc2 exists as a release candidate. Took
  the stable one. `releases.lean-lang.org` is not allowed, so elan cannot download it; installed
  from the GitHub release instead, which serves the same archive:
  `lean-4.36.0-linux_aarch64.zip` (sha256 `3f738f79…9118bab6`, from the release's asset digest),
  unpacked into `~/.elan/toolchains/leanprover--lean4---v4.36.0`. elan then lists it.
- `lean-toolchain` of the package and of `docs/lf-embedding/poc/` set to v4.36.0. Everything
  builds unchanged and without warnings, `VcgenPoc` included: the 4.35 → 4.36 step cost nothing.
  `./check.sh` passes.

## 2026-12-13 — Phase 0 reviewed; 1.1 Look at the LF

- The maintainer approved starting phase 1 (2026-12-13). Layout review later.
- Vendored `SimpleAsset` as `daml/simple-asset` (template) and `daml/simple-asset-test`
  (scripts, with the template's DAR as a data dependency); replaced `daml/smoke`.
  `daml/SOURCE.md` lists the changes. **Finding:** upstream's `SimpleAsset.daml` has grown
  since the plan was written: #23679 added a `Lock` choice and a second template `LockedAsset`
  with ledger time. Removed for phase 1, which is about `SimpleAsset` with `Transfer` and
  `Present`; proposed as material for phase 2. The four remaining scripts pass.
- Read the LF (`notes/simple-asset-lf.md`, the dump in `notes/simple-asset.lf.txt`): Daml-LF 2.2,
  114 items for 29 lines of Daml. About 15 carry the code's meaning, all reachable from the
  template's clauses; the rest is class machinery (to/from `Any`, `Has*` instances,
  `GetField`/`SetField`), derived `Show` and `Eq`, and export metadata.
- Learned, for step 1.2 and the generator:
  - Translate from the template and follow references; that skips about 85% of the module.
  - The `ensure` failure message calls `show this` and so reaches derived `Show`, though the
    branch is dead here. Proposal: treat the message as opaque `Text` or translate `Show`;
    decide in 1.2.
  - A type-class dictionary appears already in phase 1: `assert` is called with
    `$fCanAssertUpdate`. It is a constant and can be inlined for now.
  - Choices carry explicit `observer Just […]` and `authority Nothing`; the compiler adds an
    `Archive` choice to every template.
- Next: step 1.2, the target by hand.

## 2026-12-13 — 1.2 The target, by hand

- `DamlLean/LF/Monad.lean`: `Err` (Daml exceptions, the `PreconditionFailed` of `ensure`,
  interpreter errors) and `LF := ExceptT Err Option`. `DamlLean/LF/Builtins.lean`: `EQUAL @Party`.
  `DamlLean/LF/Update.lean`: `Update := ReaderT Ctx (StateT St LF)`, templates and choices as
  data (`Template`, `Choice`), and `create` and `exercise` following the engine at `fcef04fb`,
  file and line cited: evaluation order, authorization (signatories ⊆ authorizers and non-empty
  for create; controllers non-empty and ⊆ authorizers for exercise), consumption, the body's
  authorizers (controllers and signatories), errors (`ContractNotActive` vs `ContractNotFound`).
  `create` and `exercise` build `LedgerModel.Action`s directly; `St` holds the active contracts as
  untyped `Value`s.
- `DamlLean/Stdlib/Phase1.lean`: `$ctoParties`, `Archive`, and `assert` at `Update`, by hand in the
  shape the generator should give the standard library.
- `DamlLean/Target/SimpleAsset.lean`: the Lean the generator should produce. The 15 reachable LF
  definitions, one Lean definition each, LF names kept in `«…»`, `lf:<line>` cited; records with
  `encode`/`decode`; the template as a `Template` value and the three choices (with the
  compiler's `Archive`) as `Choice` values.
- Tried by hand (scratch, not checked in; step 1.3 adds the tests): create and transfer succeed
  and give the expected actions; Alice cannot create the bank's asset; `Present` by a third
  party fails the `assert`; a double spend fails with `ContractNotActive`. `vcgen` infers
  `WPMonad Update` and proves "`Present` leaves the active contracts unchanged" with `vcgen` and
  `simp_all` alone.
- Decided (simplest option, per AGENTS.md):
  - The `ensure` failure message is not computed (`ASSUMPTIONS.md`, A1): `show` would pull in
    ~20 definitions for a message, on a branch that is dead here.
  - `assert` is written at `Update` with its dictionary inlined; translating dictionaries is
    phase 2's question.
  - Template ids carry the package name, not the id (A3).
  - Choice values live in `<Template>.Choices.<name>`: as `SimpleAsset.Transfer` they clashed
    with the choice-argument type of the same name.
- Learned: the monad and the stack are pleasant so far; the generated code reads close to the
  LF. Pure code in `LF` costs a `do` per definition and nothing else here.
- Next: step 1.3, the ledger model: commits with requesters, `Reachable`, the `DEVIATIONS.md`
  checklist, a Lean test.

## 2026-12-13 — 1.3 The ledger model

- Asked: "continue with step 1.3".
- Done:
  - `DamlLean/LF/Ledger.lean`: the vetted code as a `Package` (templates by id; commands typed
    against it as the engine's `CommandPreprocessor` does, so a bad argument or unknown choice is
    a preprocessing error); `Command` (create, exercise; arguments as `Value`s, as the Ledger
    API has them); `CommitReq` with several requesters and several root commands, run in
    sequence in one transaction with all requesters as authorizers; `LedgerState` (active
    contracts untyped with stored metadata, consumed ids, the counter, and the ledger so far as a
    `LedgerModel.Ledger`, oldest first, as `LedgerOk` reads it); `LedgerState.commit`, atomic;
    `Reachable pkg`.
  - Choices got `decodeArg`; `Template.impl` turns a typed template and its choices into the
    untyped entry; `SimpleAsset.package` is the generated package table.
  - `DamlLean/LF/Pretty.lean` prints transactions. `tests/`: library `DamlLeanTests` and
    executable `daml-lean-tests` (8 scenarios: transfer, two commands in a commit, double spend,
    steal, `Present` by a third party, double spend inside a commit, bad argument, unknown
    choice), and a `Reachable` example closed by `rfl`. The gate builds and runs them.
  - `ASSUMPTIONS.md`: A4-A10 and a position on each of D1-D11. Lifted: D4 (results), D9
    (several requesters), D10 (several commands). D8 became a parameter.
- Learned:
  - The untyped state is workable from the start: the typed code meets it only at
    `exercise`'s `decode` and at command preprocessing, and the transfer's transaction has the
    engine oracle's shape (create; exercise with a child create; archive).
  - `Reachable` over concrete commits closes by `rfl`, given the requests explicitly.
- For step 1.6, not decided yet: `Reachable pkg` takes any `Package`, and a `TemplateImpl` is
  arbitrary Lean in `Update`, which could `set` the state directly. "Every reachable ledger is
  valid, for any contract code" is false for such code. 1.6 needs a restriction: code that
  touches the state only through `create` and `exercise` (an invariant each primitive
  preserves, or a predicate on the code). I will propose the form when 1.6 starts.
- Next: step 1.4, comparing with the engine oracle.

## 2026-12-13 — 1.4 Compare with the engine

- Asked: go ahead up to and including step 1.7.
- Done:
  - `daml/simple-asset-test/daml/LeanScenarios.daml`: 9 Daml Scripts, one per Lean test that has
    an engine counterpart (transfer, create-and-exercise, double spend across and inside a
    commit, steal by create and by transfer, `Present` by a third party and on an archived
    asset, `Present` that succeeds). Failures use `trySubmit` and `debug` the error.
  - `tests/oracle/compare.py` normalises the engine's output (party suffixes, contract ids in
    creation order, positional records, failure reasons). `daml-lean-tests --oracle DIR` prints
    the Lean runs in the same form. `check.sh` runs both and fails on a difference.
  - Result: all 9 scenarios give the same transactions, node by node, and the same failures.
- Learned:
  - The oracle's limits from phase 0 mostly go away with `trySubmit`. Failed submissions are
    listed with their `actAs`, and the error can be traced. What remains: the engine is SDK
    3.5.x's, not the pinned Canton's; values are pretty-printed (enough for records of
    primitives; nested values will need more parsing); exercise results, choice observers and
    the consuming flag are not shown, so they are not compared.
  - Across commits, the engine reports a consumed contract as "contract not found (NotActive)".
    The model's `contractNotActive` is compared as the same reason.
  - Privacy (A5) shows up: a non-stakeholder's exercise fails with `NotVisible` in the engine.
    The scripts add `readAs` a stakeholder; noted in `ASSUMPTIONS.md`, A5.
- Next: step 1.5.

## 2026-12-13 — 1.5 First proofs

- Asked: go ahead up to and including 1.7. The plan makes the abstraction functions and the two
  refinement statements a blocking review. The maintainer's instruction to go on through 1.7
  is not that review, so the statements are marked "PROPOSAL, awaiting review", and the proofs
  were done against them. If the review changes them, the proofs are redone.
- Done:
  - `DamlLean/LF/Run.lean`: from a `vcgen` triple and a successful `Update.run` to the
    postcondition (`Update.run_ok_of_triple`); runs of binds, maps, `runCommands` and commits
    decomposed. Registers Lean's `Spec.withReader_ReaderT` as a spec, which `vcgen` needs for
    `exercise` and Lean does not register.
  - `DamlLean/Proofs/SimpleAsset/Effects.lean`: effect summaries of `create`, `Transfer`,
    `Present` and `Archive`, as triples on the active contracts and the counter, with the
    authority each needs. Each is `simp only [definitions]; vcgen; simp_all`, through the real
    `exercise` and `create`; `Present` adds one case split for its `assert`'s `||`.
  - `DamlLean/Proofs/SimpleAsset/Commands.lean`: a successful command of the package is one of
    the four effects (`command_eff`).
  - `DamlLean/LF/System.lean` (for review): the ledger as a `Refinement.System`; a step is a
    successful commit by its requesters.
  - `DamlLean/Proofs/SimpleAsset/Refinement.lean`, for review: an instrument is an issuer (the
    admin) and an asset name. `supplyAbs` is the number of active assets of the instrument;
    `ownershipAbs` is, per party, the number it owns; `mintable` and `delegated` are 0. The
    statements `SupplyRefinement` and `OwnershipRefinement` are `Refines` for every instrument,
    on a ledger with only `SimpleAsset` vetted. Both are proved (`supplyRefinement`,
    `ownershipRefinement`), axioms `propext`, `Classical.choice`, `Quot.sound`.
- Mapping found: create of a counted asset = supply `mint` by the issuer, ownership `credit`;
  `Transfer` = nothing for supply, `debit` by the owner then `credit` for ownership; `Archive` =
  supply `burn`, ownership `seize` by the admin (the issuer is the only signatory, so it can
  archive); `Present` = nothing. No mismatch with a model or with `Refinement.lean`.
- Learned:
  - Effect summaries with `vcgen` work as recommended: no hand-written proof steps for the
    choices, and the generic `exercise`/`create` primitives go through `vcgen` unchanged.
  - The rest is ordinary list and arithmetic reasoning (permutations of the active list, `Rat`
    by `grind`). It needs one invariant: contract ids are distinct and below the counter.
  - Std.WP has no rule of consequence for this stack, so composition of commands happens on
    runs, after the adequacy lemma, not in triples. That was easy, and keeps triples for code.
- Awaiting review: the abstraction functions, `ledgerSystem`, and the two statements.
- Next: step 1.6.

## 2026-12-13 — 1.6 Valid ledgers

- Done, in the first of the three sessions allowed:
  - `DamlLean/LF/Effects.lean`: effect summaries of `create` and `exercise` for any template and
    choice, by `vcgen`. The template's and choice's code stay arbitrary programs, through two run
    specs (`LF.spec_run`, `Update.spec_run`: "whatever the code returns").
  - `DamlLean/LF/Validity.lean`, for review:
    - `codeModel pkg`, the contract model the code induces: a create conforms if a vetted
      template computes its signatories and observers and passes `ensure`; an exercise
      conforms if a vetted choice computes its actors and observers and a run of its body
      produces its consequences and result.
    - `Inv` and `Preserves`: the run invariant (the current context's actions are a valid
      `TxOk` transaction from where the context started) and the code that keeps it.
    - `Disciplined pkg`: templates filed under their ids; every choice body keeps `Inv`.
    - `reachable_valid`: for disciplined code, every reachable ledger is `Ledger.Valid` for
      `codeModel pkg`. The proof goes through `LedgerOk` and `Ledger.validInd_iff`.
  - `DamlLean/Proofs/SimpleAsset/Valid.lean`: `SimpleAsset` is disciplined, so its reachable
    ledgers are valid.
  - The package table became typed (`PkgTemplate`: a template and its choices) instead of
    closures: the contract model needs the template's functions. `resolve` types commands
    against it. 1.5's proofs needed only small adjustments.
  - All main theorems use the axioms `propext`, `Classical.choice`, `Quot.sound` only.
- No mismatch between the Lean ledger model and `LedgerModel`. Two small points:
  - The model's authorization context of consequences is `signatories ++ actors`, the
    engine's (and ours) `actors ++ signatories`. A context is read as a set; the proof uses
    `TxOk.mono`.
  - The Lean model produces no fetch nodes yet.
- Found: `vcgen` on `exercise` generates auxiliary declarations
  (`exercise.match_1.congr_eq_1._sparseCasesOn_2`). Two modules that generate them
  independently cannot be imported together. Worked around by importing one into the other.
  Worth reporting upstream if it recurs.
- `ASSUMPTIONS.md`: A11 (discipline).
- Awaiting review: `codeModel`, `Disciplined`.
- Next: step 1.7.

## 2026-12-13 — 1.7 Generator, first version

- Done. `compiler/daml-lf-lean` (Haskell library, `DA.Daml.LF.Lean`) translates the main
  package of a DAR. `damlc lean DAR -o FILE` is its hook into damlc (one command, about 15
  lines in `DA.Cli.Damlc`). `daml-lf-lean-bin` is a standalone binary of the same function.
  It builds in a few minutes, against ~an hour for damlc, so the scripts use it.
- `DamlLean/Target/SimpleAsset.lean` is now generated. The proofs of 1.5 and 1.6 pass on it
  unchanged: no proof file changed in this step. The hand-written file and the generated one
  differ only in layout, doc comments, the order of the structures (LF order) and one fresh
  name (`x1` for the eta-expanded argument of `$$sc_SimpleAsset_8`, which was `b`).
- `generate.sh` writes the generated files. `generate.sh --check` regenerates into a
  temporary directory and diffs against the checked-in files: the generator's first test.
  It fails on a hand edit of the generated file (checked by mutating it). Adding it to the
  gate is step 1.8.
- The full `//compiler/damlc:damlc` build now passes with the hook (step 0.5's build,
  finished). `damlc lean` gives the same file byte for byte.
- How LF is read: `readDalfs`, then `decodeArchive DecodeAsMain`, then the AST of
  `daml-lf-ast`, with locations removed. What the templates reach is found by a depth-first
  walk from each template's clauses and then from its choices. That walk also gives the
  definition order Lean needs: a definition comes after what it calls, and `create @T` needs
  `T.template`.
- What had to be recovered:
  - **Arity.** A definition's parameters come from its type, not its lambdas. damlc puts
    `let`s between lambdas (`\this. let ds1 = … in \arg. …`), and sometimes has fewer
    lambdas than arrows (`$$sc_SimpleAsset_8 = assert @Update $fCanAssertUpdate`). The
    generator floats the `let`s into the body and eta-expands.
  - **Pure versus monadic.** A subexpression with no call, update or throw stays a Lean
    term. Calls are bound with `←`, or `(← …)` as arguments.
  - **Classes.** Type arguments are appended to the name and dictionaries (`$f…`) are
    dropped: `assert @Update $fCanAssertUpdate` becomes `DA.Internal.Assert.assert_Update`
    and `EQUAL @Party` becomes `EQUAL_Party`. This only names the instance. The Lean of
    those names is the hand-written `DamlLean.Stdlib`, and the generator does not check that
    it exists; Lean does.
  - **`ensure`.** damlc's `PreconditionFailed` throw is recognised and translated without its
    message (A1). The message's definitions (`$$sc_SimpleAsset_1`, `_2`, `Show`) are then
    not reached.
  - **Names.** They are kept verbatim, in `«…»` when Lean needs it, prefixed `_` when unused
    (the gate fails on Lean's unused-variable warning). Choice and template values get the
    names the hand-written target chose.
  - **Locations.** damlc gives line 0 to the definitions it derives, so only templates
    carry a Daml line.
- Everything else fails with "not supported yet (plan.md, phase 1 covers SimpleAsset
  only)", for example:
  - more than one module, variants, nested records, other builtins;
  - keys, interfaces, authorizers;
  - choice clauses that are not a definition applied to `this` and the argument.
- `docs/lf-embedding/` is unchanged.
- Next: step 1.8.
- After 1.7, at the maintainer's suggestion: `damlc test --transactions-json DIR` dumps the
  script service's response per script as JSON, failures included
  (`spikes/engine-oracle/README.md`, "JSON output"). No Canton change was needed.
  `spikes/engine-oracle/json-run.sh` runs it with this checkout's damlc, daml-script and script
  service, because the released ones do not fit. The gate still compares against the HTML.
  Proposal: switch to the JSON once a damlc built from this branch is cheap to get.

## 2026-12-13 — 1.8 The loop

Part 1, the gate:

- Step 1 of `check.sh` is now `generate.sh --check`: the generated Lean, and the new
  `dars.lock`, must be what the generator gives for the Daml under `daml/`.
  - `dars.lock` records, for each generated file, the DAR it was made from (name, version,
    package id).
  - The generated Lean does not depend on the package id; the lock does. So a Daml change that
    leaves the Lean unchanged still shows up in the diff.
  - The package id of a `dpm build` is reproducible, so the check does not flicker.
- Step 4 is the axioms of the theorems in `gate/theorems.txt` (`gate/Axioms.lean`): only
  `propext`, `Classical.choice` and `Quot.sound` are allowed. It lists the main theorems of 1.5
  and 1.6; the 1.5 statements are still awaiting review.
- The engine comparison reads the JSON of `damlc test --transactions-json`, as the maintainer
  asked, and is stricter than before:
  - creates also show their observers;
  - exercises also show consuming or nonconsuming, and the result.

  All 9 scenarios are still the same. `dpm test` with the released SDK still runs on every
  package.


Part 2, a change to the Daml:

- Added the choice `Give` to `SimpleAsset` (`daml/SOURCE.md`). It is `Transfer` with the
  recipient as a choice observer, so both properties of 1.5 still hold.
- The gate on the changed Daml:
  1. Before regenerating, step 1 fails. The diff of the generated Lean is the change: the
     `Give` record and its codec, three new definitions, the new `Choice`, the entry, and a new
     package id in `dars.lock`.
  2. After `./generate.sh`, the Lean build fails and names the proofs to repair:
     `Proofs/SimpleAsset/Effects.lean:88` (`archive_eff`) and
     `Proofs/SimpleAsset/Valid.lean:29` (`disciplined`). The engine comparison, with two new
     scenarios `leanGive` and `leanStealGive`, already passes: 11 the same. That is the test
     before the proof.
  3. Repair: `give_eff` (the same proof as `transfer_eff`), a `Give` case in `command_eff`
     mapped to the existing `Eff.transfer`, a `Give` case in `disciplined`, and the new names in
     `archive_eff`. About 40 lines in three proof files, no change to a statement, to `Eff`, or
     to the refinement proofs. The gate passes.
- What a change costs:
  - **The generated Lean is stable where the source is**: `Transfer`, `Present` and the
    template are untouched in the diff.
  - **One instability:** damlc numbers the definitions it lifts out of a template
    (`$$sc_SimpleAsset_N`) in source order. A new choice shifts the numbers of everything after
    it: `Archive`'s pieces went from `_10`/`_11` to `_13`/`_14`. `archive_eff` broke only
    because it names them.
  - Two remedies for phase 2:
    - the generator could also emit stable aliases (`SimpleAsset.Choices.Archive.controller`,
      `….body`) for proofs to use;
    - proofs could unfold through the `Choice` fields instead of the lifted names.

## 2026-12-13 — End of phase 1 (blocking review)

What phase 1 taught:

- **The embedding works for SimpleAsset end to end.**
  - The generator in damlc produces the Lean from the DAR.
  - The engine and the Lean model agree on 11 scenarios, node by node and failure by failure.
    The comparison is now made on damlc's JSON and is stricter than at 1.4: it also checks
    observers, the consuming flag and exercise results.
  - The supply and ownership refinements are proved, and every reachable ledger is valid for
    `LedgerModel`. No `sorry`, standard axioms only.
- **The models:**
  - No mismatch with the supply or ownership model, or with `Refinement.lean`.
  - The mapping of 1.5 (create = mint/credit, `Transfer` = debit/credit, `Archive` = burn/seize
    by the issuer) is natural.
  - The abstraction functions and the two statements still await review.
- **`LedgerModel`:**
  - No mismatch between the operational Lean model and the declarative ledger model.
  - Authorization contexts are compared as sets: the model uses `signatories ++ actors`, the
    engine uses `actors ++ signatories`.
  - The Lean model has no fetch nodes yet.
- **`vcgen`** (Lean 4.36):
  - Effect summaries are one `simp only [definitions]; vcgen; simp_all` each, through the
    generic `create` and `exercise`.
  - Three frictions:
    - structure projections must be unfolded before `vcgen`;
    - `Spec.withReader_ReaderT` must be registered by hand;
    - auxiliary declarations that `vcgen` generates clash across modules (worked around).
  - The last two are worth reporting upstream.
- **The generator:**
  - Reading LF needs: arity from types, `let`s floated out from between lambdas,
    eta-expansion, a split between pure terms and monadic calls, recognition of damlc's
    `PreconditionFailed` pattern, and class dictionaries dropped in favour of names per
    instance.
  - The one stability problem is damlc's numbering of lifted definitions (step 1.8, "What a
    change costs").
- **Engine oracle:**
  - The JSON route needs the damlc of this branch, and with it a daml-script and script service
    built from the same checkout, because the released 3.5.x ones do not fit. A cold build is
    about an hour.
  - The reason for a failed `trySubmit` is still only in `debug` output. Making it a proto field
    needs a small change in canton-private and in daml.
- **Proposals for the maintainer**, for `docs/lf-embedding/`:
  - background, section 3: add the lifted-definition renumbering to the table of what a change
    breaks;
  - plan: phase 2's generator should give proofs stable names for a choice's pieces.

Awaiting review (blocking): this end-of-phase report, and the statements of 1.5 (abstraction
functions, `ledgerSystem`, `SupplyRefinement`, `OwnershipRefinement`). Not blocking: `codeModel`
and `Disciplined` (1.6), the layout, and the gate's new parts (`dars.lock`, `gate/theorems.txt`).

## 2026-12-14 — Review of the shared snapshot (PR #23740, maintainer's draft review)

Asked: address the maintainer's review of the branch as shared for collaborators.

Decided by the maintainer:

- `ledgerSystem` (`DamlLean/LF/System.lean`) is reviewed.
- Pull requests are not accepted; others are welcome to continue along the plan, or to change
  it, in their own forks.
- Removed as no longer needed: the `vcgen` toy (`poc/`), the engine-oracle spike (its
  `json-run.sh` moves to `tests/oracle/`), the `damlc inspect` dump, `SOURCES.md`.
- `docs/lf-embedding/` becomes `docs/`; the recommendation becomes `docs/design.md`, framed as
  the design decisions and their status.
- Renamed: `Inv` → `RunValid`, `Preserves` → `PreservesRunValid`, `Disciplined` → `WellBehaved`.
- Postponed work is tracked by `TODO(<topic>)` and `TECH_DEBT.md` (AGENTS.md, "Postponed work").
- Projections are added to `LedgerModel` as another validation lens on it
  (`Basis/ConsistencyProjection.lean`); a theorem applying them to reachable ledgers was dropped
  as adding nothing.

Done:

- `LedgerModel/` is updated to the original at `f8614a5`: informees and projection, consistency
  under projection (preservation for stakeholders, reflection for signatories), and authenticated
  contract IDs as a contract binding. Exercise and Fetch nodes record the contract's observers;
  the Lean model's exercise nodes now do too.
- **Statement change:** `LedgerModel`'s validity is now relative to a contract binding (the data
  a contract id stands for). `reachable_valid` concludes `s.ledger.Valid s.ledger.createBinding
  (codeModel pkg)`: the binding is the data each contract's Create records, as the maintainer
  decided over the weaker `∃ bind`. `wellFormed_createBinding` shows that consistent nodes that
  agree on their contracts' data record what their Creates bind.
- Asked: does `codeModel` need to be closed under projection, and where? Projections consist
  of subactions, so the property that matters is closure under subactions
  (`LedgerModel.Model.SubactionClosed`, LMD:635). It is not needed yet because `LedgerModel`'s
  conformance checks every subaction, not only the root actions (LMD:620): a projection of a
  conformant ledger conforms with no assumption on the model. It holds anyway for well-behaved
  code (`codeModel_subactionClosed`: a body's run keeps `RunValid`, so its consequences conform).
  It becomes necessary where conformance is checked on roots only, or on a projection alone:
  when each party validates its own projection against the code it vetted (step 3.3).
- Plan: step 2.0 (proof infrastructure, with measures of automation and build time, and a check
  at the end of each phase) and step 2.5 (stable names for damlc's lifted definitions, by a
  renaming pass, with proof-repair instructions; generated round-trip lemmas).

Awaiting review: the changed statement of `reachable_valid`.

## 2026-12-14 — Phase 2 starts; 2.0 Proof infrastructure

Asked: the maintainer started phase 2 on a new branch, stacked on the shared snapshot.

**The measures** (`gate/measures.py`, run at the end of every phase):

- *Automation:* the share of effect summaries that the standard tactic `daml_eff` closes alone
  (counted by the script), and the share of refinement cases (one per constructor of a package's
  `Eff` and model) that one tactic closes (counted by hand).
- *Size:* hand-written lines under `Proofs/` per line of Daml template code; statements,
  definitions and proofs together, comments and blank lines not counted.
- *Build time:* seconds to re-check each proof module with its imports built
  (`lake env lean <file>`).

| Measure | Phase 1 (baseline) | After 2.0 |
|---|---|---|
| Effect summaries closed by one standard tactic | 0 of 5 (4 to 7 lines each, each naming the lifted definitions it unfolds) | 5 of 5 (`daml_eff [stored]`) |
| Refinement cases closed by one tactic | 2 of 8 (`Present`: `.refl`) | 2 of 8 |
| Proof lines per Daml line | 477 / 30 = 15.9 | 405 / 30 = 13.5 |
| Re-check time per proof module | 0.2 to 0.5 s | 0.5 to 0.8 s |

Build time is no concern at this size; Lean 4.36 elaborates in parallel.

Done:

- **`A ⊖ cid`** (`DamlLean/LF/Active.lean`): the active contracts without `cid`, with its lemmas
  (`lookup_without`, `mem_without`, `without_of_not_mem`, `WF.without`, `WF.cons`, and
  `filterMap_perm_without`: an abstraction that reads contracts one by one sees `A` as the
  contract at `cid` plus `A ⊖ cid`). `Contract` and `Active.WF` moved there from `Update.lean`
  and the refinement proofs. `exercise`, the effect summaries and the proofs use it.
- **The simp set `daml_gen`**: the generator puts every definition, template and choice it emits
  in it, and the hand-written standard library and builtins are in it too. `simp only
  [daml_gen]` unfolds a choice down to the primitives without naming damlc's numbered
  definitions. No proof names them any more; this takes the sting out of the renumbering of
  step 1.8 for proofs (step 2.5 still makes the names stable).
- **The tactic `daml_eff [lemmas]`** (`DamlLean/LF/Tactics.lean`): unfold, `vcgen`, destructure
  the standard precondition, `simp_all [lemmas]`, then `grind`, which splits the `match`es that
  `||` becomes (what `present_eff` did by hand).

Learned:

- The effect summaries were not hard; their cost was the list of definitions to unfold. A simp
  set emitted by the generator removes it.
- What the numbers call for next: the refinement cases (6 of 8 by hand, 20 to 40 lines each, the
  same arithmetic on counts repeated per model) and the per-package dispatch `command_eff`
  (12 lines per choice, all alike). Both grow with every choice; `SimpleDvP` will show by how much.

Next: step 2.1.

## 2026-12-14 — 2.1 Translate `SimpleDvP`

Done:

- **The example.** `daml/simple-dvp` (the three templates of the ledger-model documentation's
  `SimpleDvP.daml`) and `daml/simple-dvp-test` (its scripts, unchanged, and 9 scenarios in
  `LeanScenarios.daml`); [daml/SOURCE.md](daml/SOURCE.md) lists the changes. Decided: `simple-dvp`
  is its own package with a data dependency on `simple-asset`, not one package with both, so that
  `SimpleAsset`'s package and its proved refinements stay as they are, and so that step 2.3 has
  "the DvP package on the ledger" next to the asset package. This departs from the plan's "depends
  only on the standard library"; *proposed for `docs/plan.md`*: "depends only on the standard
  library and the earlier examples".
- **The generator** (`compiler/daml-lf-lean`) translates several DARs together:
  `daml-lf-lean-bin DAR MODULE OUT [DAR MODULE OUT …]`, one Lean module per target package, each
  importing the target modules it references. Definitions, templates and choices are emitted in
  one dependency order (choices interleaved, since a choice body can exercise a choice of an
  earlier template); a cycle through choices is reported as "recursion through the choice table",
  unsupported. `generate.sh` runs it once for both packages; `dars.lock` has a line per package.
  The generator was extended directly, without a hand-written target first: the shape of phase 1
  carried over, and the new pieces were library primitives.
- **What `SimpleDvP` brought, and how each is translated:**

  | LF feature | Translation |
  |---|---|
  | `fetch` (`fetchedAsset <- fetch allocated`) | New primitive `fetch T cid` in `Update.lean`, following the engine: acting parties are the authorizers that are stakeholders, at least one (citations in its docstring); a fetch node is recorded. |
  | Nested exercises, across packages (`Settle` exercises `SimpleAsset`'s `Transfer`) | `exercise T.template T.Choices.C cid arg`, as at the top level; the generator orders the choices. |
  | `==` on a record (`fetchedAsset == expected`) | Not generic: damlc specialises it to the derived `$c==` of `SimpleAsset`, plain LF, translated like any definition (it now appears in `SimpleAsset.lean`, reached from `SimpleDvP`). Text equality is a new builtin `EQUAL_Text`. |
  | Type classes | Reach LF already specialised, except dictionary-passing standard-library functions; `concat` on parties is the only one met, by hand in `Stdlib/Phase1.lean` (`concat_Party`). |
  | A tuple result (`(ContractId SimpleAsset, ContractId SimpleAsset)`) | `DA.Types:Tuple2` becomes `α × β`; the result encodes as a record of two contract ids. |
  | A record in a record (`expected : SimpleAsset` in `ProposeSimpleDvP`) | Decoding of nested records in the codec (`let f ← T.decode f`). |
  | References between modules and packages | One Lean namespace per template as before; `import` of the other target module. |
  | An impure list literal (signatories `[proposer] ++ toParties …`) | `[(← a), (← b)]`. |

- **Validity for fetch** (`Validity.lean`): `codeModel` now has a case for fetch nodes (vetted
  template, the argument decodes, the actors are some of the stakeholders, at least one; *for
  review*, with the rest of the code model), `fetch_gen` summarises the primitive, and
  `fetch_preserves` shows it keeps `RunValid`. `daml_eff` unfolds `fetch` too.
- **Tests.** 9 Lean tests of `SimpleDvP` (`tests/DamlLeanTests/Main.lean`; a test now names its
  package); the oracle prints fetch nodes; `check.sh` compares every `daml/*` with a
  `LeanScenarios.daml`. Lean and the engine agree on all 20 scenarios.

Learned:

- The engine and the Lean model agreed on the first run for every DvP scenario, fetch actors
  included. The DvP code lends authority as the plan expected: Bob's `Accept` creates a
  `SimpleDvP` signed by Alice and Bob, whose `Settle` then transfers Alice's asset (step 2.3).
- Visibility: in the scripts, Bob needs Alice's asset disclosed; the Lean model has no privacy
  (A5), so the scenarios use `readAs` instead.

Next: the maintainer's draft review on PR #23743 asks for another pass on the proof
infrastructure first; then step 2.2.

## 2026-12-14 — 2.0, second pass: proof infrastructure after `SimpleDvP`

Asked: the maintainer's draft review of PR #23743 asks for a primitive for a fetch with its
decode (`?`) and one for storing a contract (`+`), for the other common patterns around active
contracts, lookups and assertions, and for the generic parts of the refinement cases: "avoid
overbuilding, but reap the low hanging fruit". Decided by the maintainer (asked in the session):
plain `+`, `?` and `-`. `⊕` is Lean's `Sum`, so it could not pair with `⊖`, and `⊖` became `-`.

Done:

- **Typed active contracts** (`DamlLean/LF/Contracts.lean`). The generator emits, per record, the
  round trip `<T>.decode_encode` (from step 2.5), and per template an `IsTemplate` instance. On
  them:
  - `A ? cid = some a`: the contract at `cid` is active, of `a`'s template, and decodes to `a`.
    It replaces the three facts (lookup, template id, decode) in every summary and effect.
    `?` binds weaker than `+`, `-` and stronger than `=`; `?_` stays a hole.
  - `A + (n, a)`: `a` stored under `n`, with the metadata its template computes. It replaces the
    per-package `stored`.
  - `A - cid`: was `A ⊖ cid`.
  - `A.all α` and `A.count α P`, the arguments of a template's contracts and how many satisfy
    `P`, with `count_store` and `count_without`: what refinement cases count with.
- **Commands, once.** `Command.resolve_ok` (`Run.lean`): a command that resolves is a create of a
  vetted template or an exercise of one of its choices. Lookups in the vetted code are now done
  once, for every package. `Update.post_of_eff` applies an effect summary to a command's run.
  `Validity.command_preserves` uses `resolve_ok` too.
- **Commits, once.** `CommandEffects pkg E`, `commit_steps`, `reachable_wf` and
  `refines_of_effects` (`System.lean`). A package states what its commands do (`E`) and shows
  that each effect keeps ids well-formed and is model steps; the rest is generic.
- **SimpleAsset proofs rewritten on these.** `Commands.lean` is the effects and a dispatch of one
  line per choice; `Refinement.lean` is one case per effect and model.
- **Assertions**: nothing new was needed; `assert` unfolds through `daml_gen`, and a summary
  states its condition (`present_eff`).
- `gate/measures.py`: the ratio is now per package (with `SimpleDvP` in, the total mixed them).

**For review**: `SupplyRefinement` and `OwnershipRefinement` now state the abstraction as
`fun s => supplyOf admin name s.active`, counting with `Active.count`, instead of `supplyAbs` over
`assets`. Same meaning, new wording, in the statements marked `PROPOSAL`.

| Measure | Phase 1 | After 2.0 | Now |
|---|---|---|---|
| Effect summaries closed by `daml_eff` alone | 0 of 5 | 5 of 5 | 5 of 5 |
| Refinement cases closed by one line | 2 of 8 | 2 of 8 | 3 of 8; the others 5 to 12 lines (were 20 to 40) |
| Dispatch `command_eff` | 60 lines | 60 lines | 20 lines |
| Proof lines per Daml line, SimpleAsset | 477 / 30 = 15.9 | 405 / 30 = 13.5 | 227 / 30 = 7.6 |
| Re-check time per proof module | 0.2 to 0.5 s | 0.5 to 0.8 s | 0.5 to 0.8 s |

Learned:

- What a package must prove is now its effects (`Eff`, `commandEffects`) and, per model, one case
  per effect; everything about commits is generic. What is left in a case is the model's step and
  its arithmetic (a `grind` after the counts are rewritten).
- Not done, to avoid overbuilding: a tactic for the refinement cases (the steps differ per model
  and per effect, and five cases do not show the pattern yet); `SimpleDvP` in 2.2 and 2.3 will.

Next: step 2.2.

## 2026-12-14 — 2.0, second pass: further review comments

Asked: the maintainer's draft review of PR #23743 has six more comments. Decided by the
maintainer: counting through `Active.count` is fine for the refinement statements.

Done, and answers:

- **Joint translation (`Lean.hs`): why is it fine?** Because LF references are static: a package
  names the code it calls by package id, so `SimpleDvP`'s exercise of `Transfer` runs exactly the
  `SimpleAsset` it was compiled against, as with static linking. Independent translation is
  needed where code is bound at run time: a package version chosen by vetting (plan step 3.3) and
  interface choices (step 4.5). There, exercises of other packages' choices must go through the
  vetted package table. Recorded as `TODO(generator-linking)` in the generator and in
  TECH_DEBT.md, which also notes a side effect of today's joint translation: what lands in
  `SimpleAsset.lean` depends on which packages are translated with it (`$c==`).
- **The hash-map notation `m[k]?` for `A ? cid`: not used.** Two reasons. `Active` is a list and
  a contract id is a `Nat`, so `A[cid]?` already means the list's `cid`-th element: it would
  typecheck and mean something else. And Lean's `GetElem?` fixes the element type by the
  collection and index types, while `A ? cid` is typed by what it is compared with
  (`= some (a : SimpleAsset)`). It would fit with typed contract ids (`ContractId SimpleAsset`, as
  in Daml) and `Active` as its own type: a larger change, not made. A pitfall of `?`, now
  documented at its definition: `? n` is also Lean's synthetic hole `?n`; inside an operand,
  `A ⊎ (n, x) ? n` parses wrongly and needs parentheses.
- **Disjoint union for storing: yes.** `A ⊎ (n, x)` replaces `A + (n, x)`. The id is always fresh
  (`Active.WF`), so the union is disjoint.
- **Names aligned with Daml: tech debt** (`daml-names`): `Contract.as?` is `fromAnyTemplate`,
  `A ? cid` a `fetch` that does not fail, `Active.all` like `query`.
- **The primitives' summaries as `vcgen` specs: done for `create` and `fetch`.** `create_gen` and
  `fetch_gen` are `@[spec]`; `daml_eff` no longer unfolds them, and all five summaries still
  close with it. `exercise` needs a spec in weakest-precondition form, so that `vcgen` continues
  into the choice body; a first attempt timed out in `vcgen` and is recorded under `vcgen` in
  TECH_DEBT.md, with what to try.
- **An assertion lattice for active contracts: tech debt** (`assertion-lattice`), to be taken up
  when step 2.2 composes summaries.

Next: step 2.2.

## 2026-12-14 — 2.2 Compose specs

Asked: prove the summary of `Settle` from that of `Transfer`, and of `AcceptAndSettle` from
`Accept` and `Settle`, in the competing formulations of background, section 6.

Done:

- **Effect summaries (formulation C) compose** (`Proofs/SimpleDvP/Effects.lean`). `Settle`,
  `Accept`, `AcceptAndSettle` and `Execute` each have a summary, proved by `daml_eff` alone from
  the summaries of the choices they exercise, which `vcgen` uses as specs. No proof unfolds a
  callee. The composed summaries read as the transaction: for `AcceptAndSettle`, the proposal and
  both assets are archived and the assets recreated with swapped owners; the `SimpleDvP` created
  in between does not survive.
- **What composition needed:**
  1. *Authority in pre- and postcondition.* Summaries are stated with the standard assertion
     `At ps A n` (authority, contracts, counter; `DamlLean/LF/Contracts.lean`), also after the
     run. Without it, `vcgen` loses the link between the contexts of two consecutive calls (a
     `ReaderT` context does not change, but a spec's postcondition must say so).
  2. *Callees left folded.* The generator now puts templates and choices in a simp set of their
     own, `daml_tpl`, apart from the code (`daml_gen`). `daml_eff` unfolds the `exercise` the
     summary is about, then its choice and template, then the code: the nested
     `exercise SimpleAsset.template Transfer …` stays as it is, for its summary.
  3. *Summaries as `@[spec]`*, all of them, including `SimpleAsset`'s.
  4. *A closer that reasons with the views.* After `vcgen`, the callees' postconditions are
     `∃`s over the views. `daml_eff` falls back, when the closer of phase 1 fails, to: take the
     `∃`s and `∧`s apart (new tactic `daml_split`), fold the raw checks of the outer `exercise`
     into `A ? cid = some t` (new tactic `daml_fold`), and `grind` with lemmas on `-`, `⊎` and `?`
     (`without_store`, `get?_store`, `without_comm`, …) and the bound `WF.lt_of_get?`.
  5. *Freshness.* `AcceptAndSettle` and `Execute` are stated for `A.WF n`: the `SimpleDvP` gets
     id `n`, which `Settle` archives again, and only freshness says this leaves `A` as it was.
     The side conditions (`asset2 ≠ n + 1`, …) are what `grind` spends its time on.
  6. *A spec of a function.* `SimpleAsset.eq_spec`: damlc's derived `==` is equality, used by
     `Accept`'s `fetchedAsset == expected` instead of the field-by-field `match`.
- **The direct formulation (A)** (`Proofs/SimpleDvP/Direct.lean`), for the supply model: "the
  choice keeps the supply of every instrument", as an invariant of the run (`Sup`). `Settle`'s
  composes from `Transfer`'s, `AcceptAndSettle`'s from `Accept`'s and `Settle`'s, by chaining. The
  leaves are derived from their summaries (5 to 8 lines each): proving them from the code would
  repeat the summaries' proofs.
- **Separation logic (D): not tried.** The plan asks for it only if the first two are painful,
  and they are not. Where it would pay is item 5: the id side conditions are disjointness in
  separation-logic terms (TECH_DEBT.md, `assertion-lattice`).

Learned:

| | C: effect summary | A: direct (supply) |
|---|---|---|
| Composition | `daml_eff` alone, 1 line per summary | `vcgen` with the callees' specs, 5 to 10 lines |
| Per property | nothing: one summary serves every property | one spec per choice and property, plus frame lemmas for other templates (`count_store_other`, `count_without_other`) per abstraction |
| `vcgen` | instantiates everything from the precondition | the instrument must be given by hand |
| Cost moved to | the library: view lemmas, two small tactics, `WF` | each property |
| Ownership | the summaries say who authorizes each transfer | needs abstract steps with the authority of the body that runs them (step 2.3) |

- **Recommendation (for the end-of-phase decision):** keep the effect summary as the spec shape,
  as background, section 6, recommends, now with two rules: summaries are stated with `At` and
  registered as `vcgen` specs, and a choice's summary is proved from its callees' summaries.
  Property-level specs, where a property wants them, are derived from summaries.
- **A statement of mine was false**, which shows a limit of summaries over arbitrary states: I
  first stated that in `Execute` the proposal's counterparty is the `AcceptAndSettleDvP`'s
  counterparty, as the code makes it. But the body runs with the controllers and the *stored*
  signatories, which for an arbitrary `A` need not be what the template computes. The summaries
  now speak of stored signatories (`A.signatories cid`); an invariant of reachable states would
  give back the stronger statement (TECH_DEBT.md, `stored-metadata`).
- `Settle`'s summary records that each asset is transferred by the actor or a stored signatory
  of the DvP: the lending of authority that step 2.3 is about.

Changed (not property statements): the standard precondition of every summary is now `At ps A
n` (was `s.active = A ∧ s.nextCid = n`, with the authority in the postcondition as
`ctx.authorizers`); `Update.post_of_eff` takes summaries in that form. The generator emits
`@[daml_tpl]` for templates and choices (4 + 11 lines of the generated Lean change).
`gate/measures.py` now counts summaries marked `@[spec]` and names the `SimpleDvP` package right.

*Proposed for `docs/design.md`*, design decision 5: "A choice's summary is stated with the
standard assertion `At` and is a `vcgen` spec; the summary of a choice that exercises others is
proved from theirs."

| Measure | Phase 1 | After 2.0 | Now |
|---|---|---|---|
| Effect summaries closed by `daml_eff` alone | 0 of 5 | 5 of 5 | 9 of 9 |
| Proof lines per Daml line, SimpleAsset | 15.9 | 7.6 | 7.7 (`eq_spec`) |
| Proof lines per Daml line, SimpleDvP (summaries and direct specs) | | | 122 / 58 = 2.1 |
| Re-check time per proof module | 0.2 to 0.5 s | 0.5 to 0.8 s | 0.5 to 0.8 s; `SimpleDvP/Effects` 3.1 s |

Next: step 2.3.

## 2026-12-14 — Tech debt `daml-names`

Asked: the maintainer chose, after 2.2, to settle `daml-names` before step 2.3, so that the
statements of the rest of the phase use the final names. The names were left to me; easy to
change at the end-of-phase review.

Done: the views of `DamlLean/LF/Contracts.lean` are named after the Daml functions with the same
meaning: `Contract.as?` is `Contract.fromAnyTemplate`, `Active.get?` (`A ? cid`) is
`Active.fetch?`, `Active.all` is `Active.query`, and their lemmas accordingly. The notation
`A ? cid` stays. No statement changes meaning.

## 2026-12-14 — 2.3 Properties: other code acting for an owner

Asked (plan): with the DvP package on the ledger, record as a Lean `example` the run in which
one party, by accepting a proposal, moves the other's asset in a commit that it requests alone.

Done: `Proofs/SimpleDvP/Lending.lean`. With `SimpleAsset` and `SimpleDvP` vetted, from the
reachable state after the setup of `LeanScenarios.daml` (Alice's EUR #0, Bob's USD #1, Alice's
proposal #2), Bob alone takes a step of `ledgerSystem` (`AcceptAndSettle`) after which #0 is
archived, Bob owns a copy of Alice's EUR (#4) and Alice one of Bob's USD (#5); Alice's balance
of Bank1's EUR in the ownership abstraction falls from 1 to 0. Lean checks it by kernel
evaluation (`decide +kernel`, standard axioms only); the reachability and the step are built
from `step_of_isOk`, a commit that evaluates to success is a step by its requesters.

Learned:

- As the plan expected: with other code vetted, `ledgerSystem` does not refine the ownership
  model when the parties of a step are the commit's requesters; Alice's debit is in a step that
  Bob takes. Phase 4's idea, the authorizers of the registry's outermost actions as the parties,
  fits: here the `Transfer` of #0 runs inside `Settle`, with Bob and the DvP's signatories,
  Alice among them, as authorizers. `settle_eff` (step 2.2) already states that authority.
- Evaluating the model in the kernel is cheap at this size (1 s for four commits), so concrete
  runs can be recorded as checked `example`s next to the proofs, not only as tests.

Next: step 2.4.

## 2026-12-14 — 2.4 Standard library

Asked (plan): translate each standard-library function the examples use, prove the lemma that
links it to Lean's function; measure the cost per function, and say whether dictionaries can be
turned back into classes.

Done:

- The generator translates library calls as *instances*: the called definition at the call's
  closed type arguments (appended to the name, `concat @Party` is `concat_Party`), with its
  leading static arguments substituted, and so on down to builtins. Static are closed
  dictionaries (definitions whose type is a class synonym or struct) and closed functions (a
  lambda or a partial application). A small reducer (`red`) then does type and term beta,
  projection from known structs (inlining a dictionary to project from it), and `ubind x =
  upure v` as `let`. Dictionaries thus disappear; the instances are first-order definitions in
  `daml_gen`, emitted into the first target package's file with `_root_` names, together with
  the library records the code reaches (`Archive`, `AssertionFailed`). Two instances with the
  same name (the same definition and types, different function arguments) are an error.
- New LF features: type abstraction and application, struct construction and projection (in
  the reducer only), lambdas as arguments of `FOLDR`, the builtin `FOLDR` (in
  `LF/Builtins.lean`, as `List.foldrM` with a function into `LF`, citing `SBFoldr`/`KFoldr`),
  `throw` of any record exception, and `upure` as a call.
- `DamlLean/Stdlib/Phase1.lean` is gone: nothing of the library is written by hand any more.
- `Proofs/Stdlib.lean`: the link lemmas, as `@[daml_gen ↓]` pre-rewrites so that unfolding
  proofs see Lean's functions; `Proofs/SimpleAsset/Effects.lean` imports them. The effect
  proofs needed no change.

Cost per function (generated instances, link-lemma proof lines):

| Function | Instances | Proof |
|---|---|---|
| `toParties @Party` (`signatory p`) | 1 | `rfl` |
| `(++) @Party` | 2 (`++`, `foldr` with a lambda) | 3 lines |
| `concat @Party` | 4 more (`concat`, `$cmconcat2`, `$dmmconcat`, `foldr` with `++`) | 4 lines |
| `assert @Update` | 6 (`assert`, `assertMsg`, `$cassertFail`, `$cthrow`, the throw, `pure`) | `cases b <;> rfl` |

The generator grew by about 300 lines; the cost of a further first-order library function is
now its link lemma, typically an induction.

Learned:

- Under coherence the dictionaries are determined by the types, so specialising by type is
  sound and loses nothing; a function argument is not, which is why it is part of the instance
  but not of its name, and collisions are rejected rather than renamed.
- Classes back: possible for first-order classes (`Eq`, `Monoid (List a)`: a Lean class per
  dictionary synonym, an instance per `$f…`), but not worth it here. Every call the templates
  reach is at closed types, and the specialised definitions are first-order, which `simp`,
  `vcgen` and `daml_eff` handle without instance resolution. The higher-kinded dictionaries
  (`Action m`, `CanAssert m` at `Update`) have polymorphic, partial methods, which would need
  classes over `Type → Type` whose methods are functions into `LF`, unlike Lean's `Monad`.
  Recommendation: keep specialisation; revisit if a proof must be generic in a class.
- `$cthrow`'s throw is a pure `throw` at type `Update t`; the translation throws when the update
  runs. Here they coincide, because `$cthrow` binds `upure ()` first, so the throw is evaluated
  while the update runs, as in the engine.
- The library functions all live in the first target's file even when only a later package
  uses them (`concat_Party` in `SimpleAsset.lean`); a separate generated module would be
  tidier, but `damlc lean` writes one file per DAR.

Next: step 2.5.

## 2026-12-14 — Tech debt `function-specs`; step 2.5 postponed

Asked: the maintainer judged step 2.5 (stable names for damlc's lifted definitions) not worth
doing now, since `vcgen` and `daml_eff` skip those definitions, and asked to postpone it until a
particular difficulty is observed; and to do the generated `eq_spec`.

Done:

- The generator emits `@[daml_gen ↓] theorem R.eq_spec : «$c==» a b = pure (decide (a = b))`
  with every derived `==` on a record `R` of the target packages, with a generic proof (`cases`,
  `simp only [daml_gen, R.mk.injEq]`, `congr 1; grind`). It does so only for the shape damlc
  derives (both sides' fields bound in order, then a chain of builtin `EQUAL`s); a hand-written
  instance gets no specification rather than a proof that fails. The hand-written
  `SimpleAsset.eq_spec` is gone; no other proof changed.
- 2.5 postponed: `TECH_DEBT.md`, `generator-names`, lists the three observations that would
  bring it back (a proof that must name a lifted definition; renumbering that hides changes in
  review, likely with phase 3's upgrades; a proof that names a numbered method such as `$c==1`).
  The round-trip lemmas that 2.5 also asks for are generated since step 2.0 (`decode_encode`).
- `gate/measures.py` counts `Proofs/Stdlib.lean` on its own (22 lines) rather than per package.

Measures: proof lines per Daml line, SimpleAsset 7.5 (7.7 before), SimpleDvP 2.9 (with step
2.3's checked example); effect summaries closed by `daml_eff` alone, 9 of 9.

Proposed for `docs/plan.md`, step 2.5: make it conditional on the observations above, keeping the
round-trip lemmas as done.

Next: the end-of-phase review (the `exercise` spec stays optional; see below).

Later, at the maintainer's question: two further items of tech debt from step 2.4,
`stdlib-polymorphism` (instances at every type argument multiply with each new type) and
`dalf-sharing` (statically linked packages, the library and later interface packages, are
translated once per generator run rather than once; for interfaces a matter of soundness).
Both in `TECH_DEBT.md`, with `TODO`s in the generator.

## 2026-12-14 — End of phase 2 (blocking review)

Phase 2 is done, with step 2.5 postponed by the maintainer (entry above); the optional `vcgen`
spec of `exercise` stated with `A ? cid` (which would retire `daml_fold`) was not tried. Asked
for by the plan: the chosen spec formulation, the LF features met so far and how each is
translated, and the measures of 2.0 against the baseline.

**Spec formulation: effect summaries (formulation C of background, section 6).** Per choice,
what it does to the active contracts and the counter, with the authority it needs, as a `vcgen`
spec in the standard form `⦃ At ps A n ⦄ … ⦃ ∃ …, … ∧ At ps A' n' ⦄`. Rules that made it work:
the post restates `At` so that `vcgen` chains callees; templates and choices are in their own
simp set `daml_tpl`, so `daml_eff` unfolds only the outer choice and uses the callees'
summaries; a summary is stated on stored metadata (`A.signatories cid`), not on what the
template computes, unless an invariant says they agree (`stored-metadata`). All 9 summaries
close with `daml_eff` alone. The direct formulation (A) works for the supply property but needs
its own spec per property; separation logic (D) was not needed at this size. Recommendation:
keep C as the default, with direct specs derived from summaries per property (as `Direct.lean`
does). Proposed for `docs/design.md`, decision 5: see step 2.2.

**LF features met, and their translation** (phases 1 and 2):

| LF feature | Translation |
|---|---|
| Records of builtins, contract ids, other records | Lean structures, `encode`/`decode` to `Value`, generated `decode_encode` |
| `DA.Types:Tuple2` | `α × β` |
| Templates (signatories, observers, `ensure`), no keys or interfaces | `Template` value `T.template`, `IsTemplate` instance |
| Choices (consuming, controllers, observers, body) | `Choice` value `T.Choices.C`, in a package table |
| `let`, `case` on Bool/List/Optional/enums, record construction, projection, update | `let`, `match`, structure syntax; pure subterms stay terms |
| `upure`, `ubind`, `create`, `fetch`, `exercise` (nested, across packages) | `Update` monad primitives following the engine (`Update.lean`) |
| `ensure`'s `PreconditionFailed` throw | `Err.preconditionFailed` (A1) |
| `throw` of other exceptions (`AssertionFailed`, via `assert`) | `Err.throw "<type>" (encode payload)` |
| Builtins `EQUAL @Party`/`@Text`, `FOLDR` | `Builtins.lean`, citing the engine |
| Derived `==` | Plain LF (damlc specialises it), plus a generated `eq_spec` |
| Type classes: dictionaries of the standard library | Instances at closed types with dictionaries and function arguments reduced away (2.4) |
| Type abstraction/application, structs, lambdas | Only inside the reducer and as `FOLDR` arguments |
| Standard library (`toParties`, `concat`, `++`, `assert`, `Archive`) | Generated (2.4), linked to Lean's functions in `Proofs/Stdlib.lean` |

Not met yet: keys, interfaces, variants, Optional/Map values, numeric types, time, `try/catch`,
user-defined polymorphic functions.

**Measures** (`gate/measures.py`):

| Measure | Phase 1 (baseline) | After 2.0 | End of phase 2 |
|---|---|---|---|
| Proof lines per Daml line, SimpleAsset | 477 / 30 = 15.9 | 405 / 30 = 13.5, then 7.6 | 226 / 30 = 7.5 |
| Proof lines per Daml line, SimpleDvP | | | 167 / 58 = 2.9 (summaries, direct specs, the checked example of 2.3) |
| Effect summaries closed by `daml_eff` alone | | | 9 of 9 |
| Re-check time per proof module | 0.2 to 0.5 s | 0.5 to 0.8 s | 0.5 to 1.0 s; `SimpleDvP/Effects` 3.1 s |
| Standard-library link lemmas | (by hand, 0 proved) | | 22 lines for 4 functions |

The second package cost a fifth of the first per Daml line: composition reuses `SimpleAsset`'s
summaries, and the infrastructure of 2.0 carried over.

**Findings for the maintainer:**

- With other code vetted, the commit's requesters are not the parties of an ownership step
  (2.3): Bob alone debits Alice through her signed DvP. Phase 4's idea, the authorizers of the
  registry's outermost actions, fits; `settle_eff` already states that authority.
- Summaries can only speak of stored metadata (2.2, the false first `execute_eff`):
  `stored-metadata`.
- Tech debt opened in this phase that matters for the next: `dalf-sharing` (statically linked
  packages, interface packages included, translated per run; a soundness matter for
  interfaces), `stdlib-polymorphism`, `generator-linking`, `assertion-lattice`.
- The gate takes 5 to 7 minutes, almost all on the Daml side: each package is built twice, the
  scripts run twice, and any generator change relinks damlc for the engine comparison. Changes to
  `check.sh` that would halve it are listed in the conversation of this entry; not made.

**Proposed for `docs/`** (collected):

1. `plan.md`, 2.1: "depends only on the standard library and the earlier examples".
2. `design.md`, decision 5: summaries in the `At` form as `vcgen` specs, composed from callees'.
3. `plan.md`, 2.5: conditional on the observations listed under `generator-names`.
4. `plan.md`, 2.4: the question "whether dictionaries can be turned back into classes" answered
   (no need: specialisation; 2.4 entry).

Stopped here, as the plan requires.

## 2026-12-14 — A faster gate; the docs proposals of phase 2 applied

Asked: the maintainer accepted the four proposals for `docs/` of the end-of-phase report, and
asked for a fast gate, trading some protection against agents' mistakes for speed, and to skip
relinking damlc locally (CI builds it).

Done:

- `docs/`: plan 0 (the examples depend on the standard library and the earlier examples), 2.4
  (the classes question answered), 2.5 (conditional); design decision 5 (summaries in the `At`
  form as `vcgen` specs, composed from callees').
- `check.sh`: the DAR builds, the Daml Script tests and the engine's side of the comparison
  depend only on `daml/` (and `json-run.sh`); they run when the hash of those sources differs
  from that of their last pass, kept in `.gate-cache/` with the engine's JSON, and are reused
  otherwise. The Lean side of the comparison and `compare.py` always run, against the cached
  JSON. Each package is built once (`generate.sh` reuses the DARs, `DAML_LEAN_SKIP_DPM_BUILD`).
  `json-run.sh` reuses the damlc, daml-script and script service already built
  (`JSON_RUN_REUSE_BUILD`), so a generator change no longer relinks damlc. `--full` redoes all.
  Each stage prints its time.
- What is given up: a change to damlc outside the generator, to the engine or to the SDK is
  not seen until `--full` or CI; agents do not change those here. AGENTS.md says when to run
  `--full`.

Measured: the gate took 5 to 7 minutes; now 48 s with `daml/` changed (DAR builds 5 s, script
tests 14 s, engine runs 23 s, the rest Lean), and 7 s without, the Lean being built. Most of the
old time was Bazel relinking damlc for the engine runs. A generator change adds the generator's
own Bazel build (about 1.5 minutes), not damlc's.

## 2026-12-14 — Independent review of phases 0–2; mechanical fixes

Asked: the maintainer had a fresh agent review, read-only and without the agent's own
assessment, (A) the likelihood that the plan reaches `docs/START.md`'s goal and (B) the property
statements and plan changes the maintainer accepted. Then: do the mechanical fixes, make the
open review items easy to find, draft the plan changes, and work on the statements' problems.

The review (summary; findings B1–B11 are cited by number below and in the sources):
A: unlikely as sequenced (15–25% to the full goal, 50–60% to phase 4); risks: `Reachable` and
`ledgerSystem` to be re-architected late (3.3, 4.3); generator coverage and trust measured last;
proof cost on loops and `Numeric` untested; Amulet's fit to the models checked late; threat
model narrower than Canton (A7) with no step lifting it; upgrades tried only on a toy.
B1 the blocking statement reviews were never closed; B2 the refinements get their strength from
unchecked abstraction functions; B3 the commit-level refinements cannot be 4.4's premise; B4
same-name packages and unchecked stored metadata; B5 4.5's premise false for Splice; B6 validity
not re-established for the union with `SimpleDvP`; B7 no step for A7; B8 failing builtins would
become total terms; B9 no CI runs the gate; B10 2.5's measure dropped; B11 harmless differences.

Done (mechanical):

- One marker for everything that awaits the maintainer, `REVIEW(maintainer)`, replacing
  `PROPOSAL`/"for review"/"awaiting review"; `git grep -n "REVIEW(maintainer)"` lists them,
  `check.sh` prints the count, AGENTS.md has the rule (B1).
- `Refinement.lean`: the "Not vacuous" example's docstring said the opposite of what it shows;
  now it says `Refines` alone is weak and the abstraction carries the meaning (B2).
- Generator: only literals and `EQUAL` are pure builtins; any other is a call into `LF` (B8).
- AGENTS.md: no CI runs `check.sh`; run `--full` before every review point (B9; the entry
  "A faster gate" said "CI builds it", which holds for damlc, not for this gate).
- ASSUMPTIONS.md, A3: same-name packages and unchecked stored metadata (B4).
- `gate/theorems.txt`: the phase-2 summaries, direct specs and two stdlib lemmas (B6, last point).

Then: the plan changes drafted in `docs/plan.md`, all marked `REVIEW(maintainer)`: a new phase
F between phases 2 and 3 (F.0 close the reviews; F.1 three probes without proofs: Amulet LF
inventory, MainNet supply replay, diff of two `splice-amulet` versions; F.2 runs, link and
enabledness for the refinements; F.3 counting by stored metadata; F.4 validity for several
packages; F.5 the final ledger system early, with the lifted ownership statement for
`SimpleAsset` with `SimpleDvP`; F.6 honest parties; F.7 loops and amounts); 3.6 decides 2.5;
4.1 no longer meets amounts and loops first; 4.5 identifies counted contracts by stored
signatories; 5.1 and the MainNet replay start in F.1. The status line says phase 2 is done.
Rationale: front-load what decides reachability of the goal, while the proofs are small.

## 2026-12-14 — Work on the review's findings about the statements

Asked: the maintainer asked me to work, in my view, on the problems the review found with the
statements, the main goal being to maximise the chance of reaching the end goal. Statements stay
the maintainer's: new ones are proposals marked `REVIEW(maintainer)`; proofs are mine.

Done:

- **B6, validity for several packages** (plan F.4): `Proofs/SimpleDvP/Valid.lean`. Every choice
  body of `SimpleAsset` and `SimpleDvP`, vetted together, keeps the run invariant, nested
  exercises included (`Settle` through `Transfer`, `AcceptAndSettle` and `Execute` through
  `Accept` and `Settle`); so `reachable_valid` holds for the union. New: `lift_preserves` (an
  `LF` computation inside an update keeps the run state). No change to `codeModel` or
  `WellBehaved` was needed; the bodies are taken in call order, so no induction on the run.
- **B2, what the refinements mean** (plan F.2), three parts:
  - `Proofs/SimpleAsset/Runs.lean`: a checked run on a ledger with only `SimpleAsset` vetted
    through the abstraction functions: mint (supply 0 → 1, credit to the owner), transfer (debit
    and credit, supply unchanged), archive (supply 1 → 0); and the supply's abstraction moves by
    the model's `mint` and `burn`, taken by the issuer.
  - `Proofs/SimpleAsset/Link.lean` (statement for review): the supply is the sum of the owners'
    balances, over any duplicate-free list of parties that covers the owners; proved.
  - `Proofs/SimpleAsset/Enabled.lean` (statements for review, not proved): the owner can always
    transfer, the issuer can always mint and burn. Proving them needs specs of success, which
    the effect summaries do not give.
- **B3, B4, B5, A5**: in the plan (F.3, F.5, F.6, 4.5), as drafted above; no code yet. F.5 is the
  one I would do next: it tests the agreed proof idea of phase 4 (registry actions with their
  authorizers as the steps) on `SimpleAsset` with `SimpleDvP`, before phases 3 and 4 prove the
  refinements again in the current shape.

## F.5 The final ledger system, early: statements (for review) and a checked run

Asked: "Let's do F.5." Then the maintainer clarified: the unit is not a registry's actions
but the actions of an *app*, a set of packages. Recorded under the agreed proof idea in the plan
(phase 4); F.5 and 4.2–4.4 say "app".

Done (statements marked `REVIEW(maintainer)`; nothing general proved yet, by design):

- `LF/Actions.lean`: `Action.applyTo` / `applyAll` (an action's effect on the active
  contracts); `App` (package ids) and `App.owns`; `appActions` (the app's outermost actions in a
  transaction, each with its authorizers: the requesters at the root, the exercised contract's
  signatories and the actors inside other code's exercises); `Active.restrict`; `ActionSteps`;
  `RefinesByActions` (form of 4.3); `Vetting` and `ReachableV` (a sketch of the form of 3.3:
  each party vets its own packages; a commit runs its first requester's code; every action
  conforms to the code of each required authorizer).
- `Proofs/SimpleDvP/Actions.lean`: the Lending commit of 2.3 (Bob alone requests, Alice's
  balance falls), seen by the app `SimpleAsset`'s actions: a fetch and two `Transfer`s, each
  authorized by Alice and Bob; along them every falling balance is authorized by its owner; and
  the app actions' effect on the app's contracts equals the commit's. Checked by
  `decide +kernel`. Restated targets `SupplyByActions` and `OwnershipByActions` for the app
  `SimpleAsset` with `SimpleDvP` vetted beside it.

Learned: definitions over the nested `Action` type compiled by well-founded recursion block
`decide +kernel`; writing them as mutual structural recursion
(`termination_by structural`) fixes that.

Next (blocking): the maintainer agrees on `App`, `appActions`, `RefinesByActions` and
`ReachableV`. Then `commit_restrict` (a commit's effect on the app's contracts is its app actions'
effect) and the proof of `OwnershipByActions`.

## design.md says app

The maintainer approved the proposal: `docs/design.md`'s open question on other code now speaks
of an app (a set of packages) and its outermost actions, and says the statement exists in Lean
for review (F.5) but is not proved.
