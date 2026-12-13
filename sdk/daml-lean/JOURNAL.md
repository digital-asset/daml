# Journal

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
