# Sources

Where the files of this directory that were not written here come from (step 0.2 of
`docs/lf-embedding/plan.md`). Repositories are named as they sit under the workspace's `repos/`
directory. Copied on 2026-12-13.

| Here | From | Commit | Changes |
|---|---|---|---|
| `docs/lf-embedding/` | `daml-lean-verification-experiment`, `docs/lf-embedding/` (branch `doris/lf-embedding-plan`) | `41d1793` | References to the old locations of the models, the ledger model and the Canton pin updated; a note on the copy after the plan's table "What to take from earlier work"; the kick-off line points here. |
| `AGENTS.md` | `docs/lf-embedding/AGENTS.template.md`, as above | `41d1793` | Bracketed names filled in; the installation note replaced. |
| `DamlLean/Prelude.lean` | `daml-lean-verification-experiment`, `SpliceLean/Daml/Prelude.lean` | `41d1793` | References to `DEVIATIONS.md` name the experiment. Its `Daml:` and `Spec:` citations are relative to that repository's `_refs/`. |
| `DamlLean/Models/SupplyModel.lean`, `OwnershipModel.lean`, `Refinement.lean` | `daml-lean-verification-experiment`, `SpliceLean/Sidequest/` | `41d1793` | Imports renamed; references to the experiment's `JOURNAL.md` and to `DetailedOwnershipModel.lean` (left there) name the experiment. Statements unchanged. |
| `LedgerModel/Basis/`, `LedgerModel/Validation/`, `LedgerModel/Basis.lean`, `LedgerModel/Validation.lean` | `dar-distribution-design`, `lean/LedgerModel/` | `02f9ff8` | None. Apache 2.0, by agreement of the maintainer, who owns it. |
| `LedgerModel/README.md` | `dar-distribution-design`, `lean/README.md` | `02f9ff8` | A note on what was copied. |
| `LedgerModel.lean` | written here | | Imports `Basis` and `Validation` only (the original also imports `PartyVetting` and `AppInstances`). |
