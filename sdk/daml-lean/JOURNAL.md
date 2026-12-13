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
