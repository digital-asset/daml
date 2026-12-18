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
