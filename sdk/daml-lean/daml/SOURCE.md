# Source of `simple-asset` and `simple-asset-test`

From this repository, `sdk/docs/source/overview/explanations/ledger-model/daml/SimpleAsset.daml`,
at upstream commit `ca7cdc0cc3` (last changed in `08d42adc69`, "add snippets for ledger model time
section", #23679).

Changes, each with its reason:

- **Split into two packages.** The template is in `simple-asset/daml/SimpleAsset.daml`, the
  scripts in `simple-asset-test/daml/SimpleAssetTest.daml`, which takes the template's DAR as a
  data dependency. Reason: the DAR to translate depends only on the standard library (plan, "The
  example code").
- **`Lock` and template `LockedAsset` removed**, with the scripts `lockUnlock` and
  `lockExhibitUnlock`. Reason: phase 1 is about one template with `Transfer` and `Present`, as
  the plan describes `SimpleAsset`; `Lock` was added upstream (#23679) after the plan was
  written, and brings a second template, multi-party controllers and ledger time
  (`isLedgerTimeGT`). A candidate for phase 2.
- **Imports** that only the removed parts or the scripts needed (`DA.Time`, `DA.Date`) dropped
  from the template module; the test module imports `SimpleAsset`. The `SNIPPET` comments are
  kept in the scripts.

The template and the four remaining scripts are otherwise unchanged.
- **Choice `Give` added** (plan step 1.8: "change the Daml (add a choice), regenerate, and
  repair"). It is `Transfer` with the new owner as a choice observer, so that both properties of
  step 1.5 still hold and only proofs need repair.

# Source of `simple-dvp` and `simple-dvp-test`

From this repository, `sdk/docs/source/overview/explanations/ledger-model/daml/SimpleDvP.daml`,
at upstream commit `ca7cdc0cc3` (last changed in `3b58113d07`, "update copyright", #23157).

Changes, each with its reason:

- **Split into two packages, as `SimpleAsset`.** The templates `ProposeSimpleDvP`, `SimpleDvP`
  and `AcceptAndSettleDvP` are in `simple-dvp/daml/SimpleDvP.daml`; the scripts (`setup`,
  `simpleDvp`, `simpleDvpHelperContract`, `createAuthError`, `nestedAuthError`) in
  `simple-dvp-test/daml/SimpleDvPTest.daml`, unchanged.
- **`simple-dvp` depends on `simple-asset`** (a data dependency on its DAR) instead of on the
  standard library only, as the plan's "The example code" asks. Reason: the DvP code exercises
  `SimpleAsset`'s `Transfer`; one package with both would change the package of `SimpleAsset`
  and with it the phase 1 refinements, and plan step 2.3 speaks of "the DvP package on the
  ledger". The generator translates both DARs together.
- **Imports** that only the scripts needed (`Daml.Script`, `Daml.Script.Internal`, `DA.Either`,
  `DA.Optional`) dropped from the template module.

The templates are otherwise unchanged.
