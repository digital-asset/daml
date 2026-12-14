# Sources

Where the files of this directory that were not written here come from (step 0.2 of
`docs/lf-embedding/plan.md`). Copied on 2026-12-13. The repositories:

- `daml-lean-verification-experiment`:
  [meiersi/daml-lean-verification-experiment](https://github.com/meiersi/daml-lean-verification-experiment).
- `dar-distribution-design`: a design repository of the maintainer's, not public.

| Here | From | Commit | Changes |
|---|---|---|---|
| `docs/lf-embedding/` | `daml-lean-verification-experiment`, `docs/lf-embedding/` | `41d1793` | References to the old locations of the models, the ledger model and the Canton pin updated; a note on the copy after the plan's table "What to take from earlier work"; the kick-off line points here. |
| `AGENTS.md` | `docs/lf-embedding/AGENTS.template.md`, as above | `41d1793` | Bracketed names filled in; the installation note replaced. Since rewritten to stand alone; the template is no longer kept here. |
| `DamlLean/Prelude.lean` | `daml-lean-verification-experiment`, `SpliceLean/Daml/Prelude.lean` | `41d1793` | References to `DEVIATIONS.md` name the experiment. Its `Daml:` and `Spec:` citations are relative to that repository's `_refs/`. |
| `DamlLean/Models/SupplyModel.lean`, `OwnershipModel.lean`, `Refinement.lean` | `daml-lean-verification-experiment`, `SpliceLean/Sidequest/` | `41d1793` | Imports renamed; references to the experiment's `JOURNAL.md` and to `DetailedOwnershipModel.lean` (left there) name the experiment. Statements unchanged. |
| `LedgerModel/Basis/`, `LedgerModel/Validation/`, `LedgerModel/Basis.lean`, `LedgerModel/Validation.lean` | `dar-distribution-design`, `lean/LedgerModel/` | `02f9ff8` | References to the original's design questions dropped from comments. Apache 2.0, by agreement of the maintainer, who owns it. |
| `LedgerModel/README.md` | `dar-distribution-design`, `lean/README.md` | `02f9ff8` | A note on what was copied; trimmed to the copied parts, design-question references replaced by their content. |
| `LedgerModel.lean` | written here | | Imports `Basis` and `Validation` only (the original also imports `PartyVetting` and `AppInstances`). |
