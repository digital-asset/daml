# Release of Daml SDK DAML_VERSION

INFO: Note that the **"## Until YYYY-MM-DD (Exclusive)" headers**
below should all be Tuesdays to align with the weekly release
schedule, i.e. if you add an entry effective at or after the first
header, prepend the new date header that corresponds to the
Wednesday after your change.

## Until 2026-12-08 (Exclusive)
- Daml Stdlib: `0.0 ** y` in `DA.Math` now fails with a `GeneralError` for a
  negative `y`. Before, it returned `0.0`. This change can break code that
  uses `0.0 ** y` with a negative `y`. (PR #23669)

## Until 2026-12-01 (Exclusive)
- Daml Stdlib: `exp x` in `DA.Math` now returns `0.0` for `x < -24.0`. Before,
  it failed with an `ArithmeticError` for `x <= -64.0`. The result does not
  change for inputs that worked before. (PR #23671)

## Until 2026-11-24 (Exclusive)
- Add support for package-ids in the `upgrades` daml.yaml field and CLI flag
- The default version of Daml-LF is now 2.4. A Daml project that does not
  specify an LF version now compiles to LF 2.4. (PR #23645)

## Until 2026-11-17 (Exclusive)
- Data-dependencies: newtypes are now reconstructed as newtypes rather than
  single-field records, so e.g. `deriving newtype` works on them. This only
  applies to packages compiled with this SDK version or later.
- Daml Script: fixed the backwards-compatibility pattern synonyms for submit
  errors (e.g. `ContractNotFound`, `UpgradeError`) not being importable,
  notably through data-dependencies. They are now exported as constructors of
  `AnySubmitError`, `AnyUpgradeErrorType`, etc.

## Until 2026-11-10 (Exclusive)
- Fixed Js Codegen @daml/types version generation

## Until 2026-11-03 (Exclusive)
- Fixed `build-options` in `daml.yaml` being partially ignored by commands other
  than `build` (e.g. `dpm test`, Daml Studio): any option listed after a
  build-only option such as `--output` was silently dropped. Command-line flags
  are now applied on top of `build-options`.

## Until 2026-10-27 (Exclusive)
- Daml Script / Daml Test / Daml Studio: `--ide-ledger-protocol-version` and
  `script-service.protocol-version` now accept `v37`; `v35` is no longer
  accepted. The default (`latest`) is now the latest stable protocol version of
  the bundled Canton, and the IDE ledger now uses that protocol version's
  interpretation config.
- Transitive dependencies resolved through DPM are no longer added as direct
  data-dependencies when building (this caused spurious unused-dependency
  errors, notably for daml-script). Daml Studio now locates them itself.

## Until 2026-10-13 (Exclusive)
- The following daml-script libraries are no longer published to Maven Central:
  `com.daml:daml-script-runner`, `com.daml:script-converter` and
  `com.daml:auth-utils`.

## Until 2026-09-29 (Exclusive)
### Improved daml test output
- Test summary now appears at the end of output, making pass/fail results
  immediately visible
- Summary header shows pass/fail counts (e.g., "Test Summary: 2 failed, 3
  passed")
- When tests fail, only failed tests are shown in the summary to focus attention
  on what needs fixing
- Colored output is auto-detected based on terminal capabilities
- Coverage statistics are now hidden by default; use --show-coverage to display
  them
- Test file paths in the summary are now relative to the project root for
  readability
- Tests are grouped by file, with cleaner formatting for multiple tests in the
  same file
- Simplified diagnostic output: removed verbose LSP formatting, now shows just
  the file path, script name, and error message

## Until 2026-09-15 (Exclusive)

- TypeScript codegen bugfix: `templateIdWithPackageId` / `interfaceIdWithPackageId` now use the bare
  package-id reference (`<package-id>:Module:Entity`) instead of a `#`-prefixed value, matching
  the identifiers returned by the ledger (e.g. interface-view `interfaceId`) and the Java codegen.
- Daml Codegen: `peer-dependencies` changed to camelCase `peerDependencies`, matching the expected reference in [NPM](https://docs.npmjs.com/cli/v9/configuring-npm/package-json?v=true#peerdependencies).

## Until 2026-09-08 (Exclusive)

- Daml-script now supports cross-sdk dependencies, via data-dependencies.
  - Breaking source changes include:
    - `SubmitError`, `UpgradeErrorType`, `CryptoErrorType`, `ExternalCallErrorType`, `DevErrorType` have been renamed to `Any<X>` respectively. They now use an `IsX` typeclass which provides `fromX` and `toX` functions for each error type. Pattern synonyms have been provided to mostly preserve the existing source syntax, but some fields had to be renamed to be unique. See `sdk/daml-script/daml/daml-script/Daml/Script/Internal/Questions/Submit/Error/Compatibility.daml`
  - Cross-sdk support is only possible when all versions of daml-script are >= 3.6.0. A 3.6.X script cannot depend on a 3.5.X script.
  - The runner must also be updated to a version that supports cross-sdk dependencies, it should always be atleast as up-to-date as the highest version of daml-script being used.

- 2.4 is now stable
- 2.5-staging introduced
- `external_call` moved to 2.4
- Daml Script: `--ide-ledger-protocol-version` now accepts `v36`

## UNTIL 2026-07-29 (Exclusive)
 - The default version of Daml-LF, released in 3.5, has been bumped to 2.3
   according to our strategy of making an lf verison default the release _after_
   it was released. 2.3 being default means any daml project that does not
   specify an lf version will output to lf 2.3 by default.

## Until 2026-07-15 (Exclusive)
- Daml Stdlib: add `(:|)` and `(<|)` synonyms for `DA.NonEmpty`, and define `Show`
  using the same representation (PR #22460)

## Until 2026-07-08 (Exclusive)
- Add external calls (LF 2.dev only): the `EXTERNAL_CALL` builtin and the feature-gated
  `DA.ExternalCall` stdlib module for calling participant-configured extension services
- Daml Script: new `ExternalCallError` submit error (`PreparationFailed`, `ExecutionFailed`,
  `InvalidOutput`), only raised by the above (LF 2.dev only)

## Until 2026-07-01 (Exclusive)
- Fix error in toDNS implementation in DA.Logic (issue #23119)

## Until 2026-06-29 (Exclusive)
- Fix error in toNNF implementation in DA.Logic (issue #23123)

## Until 2026-06-24 (Exclusive)
- Fix Logic.reduce incorrectly merging nested Disjunction as Conjunction (issue #23037)

## Until 2026-05-19 (Exclusive)
- Fix error in sin/cos implementation in DA.Math (issue #23027)

## Until 2026-05-12 (Exclusive)
- Always enable multi-ide support in Dpm Studio, remove option to disable.

## Until 2026-05-05 (Exclusive)
- Removed daml assistant
- `dpm build` now infers `--all` when invoked from a directory that contains a `multi-package.yaml` but no `daml.yaml`, instead of erroring out.

## Until 2026-04-14 (Exclusive)
- Added --list-scripts-json flag to `dpm script`, for listing all script names in a DAR
- Update to DPM 1.0.12

## Until 2026-03-31 (Exclusive)
- Codegen-java: Added support for `UnknownTrailingFieldPolicy` in the generated `fromCreatedEvent()` method.
- Support NUCK in IDE ledger
- Add --ide-ledger-protocol-version flag to Daml Script CLI runner
- Add `script-service.protocol-version` to daml.yaml for Daml Test and Daml Studio
- (From 2.10 keys to 3.5) Renamed daml-script `queryContractKey` to `queryByKey`. Added `queryNByKey` and `queryAllByKey`

## Until 2026-03-24 (Exclusive)
- Daml Script: Handle new EffectfulRollback errors from the Ledger API
- Moved Contract keys and LookupNByKey to 2.3-staging (from 2.dev)

## Until 2026-03-17 (Exclusive)

- Codegen-java: Added support for `UnknownTrailingFieldPolicy` in the generated `valueDecoder()` and `fromJson()` methods.

## Until 2026-03-10 (Exclusive)
- `DA.Crypto.Text` is now marked as stable
- Added `explicit-serializable` build option to opt in to explicit `Serializable` instances

## Until 2025-12-11 (Exclusive)
- Changed java codegen to drop methods deprecated since 2.3.0. 
  Given template `Pizza` and choice `Bake`, Following methods will no longer be generated:
  ```
  createAndExerciseArchive(Archive arg)
  createAndExerciseArchive()
  createAndExerciseBake(Pizza_Bake arg)
  createAndExerciseBake(String pizzaiolo)
  exerciseByKeyArchive(PizzaKey key, Archive arg)
  exerciseByKeyArchive(PizzaKey key)
  exerciseByKeyBake(PizzaKey key, Pizza_Bake arg)
  exerciseByKeyBake(PizzaKey key, String pizzaiolo)
  ```

## Until 2025-12-04 (Exclusive)
- Added `templateIdWithPackageId` in generated typescript instances of `Template` and `InterfaceCompanion`.

## Until 2025-10-16 (Exclusive)
- `unsafeFromInterface` method in `HasFromInterface` type class is deprecated.
  Its new implementation throws an error at run time. User should use the upgrade-aware `fromInterface` instead.
  `UNSAFE_FROM_INTERFACE` primitive is removed, starting from Daml LF 2.2 included.


## Until 2025-09-18 (Exclusive)
- typescript codegen has been changed to produce the interface definitions that use package id rather than package name.
  Following definition
  ```
  exports.Token = damlTypes.assembleInterface(
    '41d34898b0a96f443eef3fa59e0ca61465caa5e1c2ca24ecb8e7de5e1ba611f5:Main:Token',
    function () { return exports.EmptyInterfaceView; },
    {
    ...
  ```
  becomes
  ```
  exports.Token = damlTypes.assembleInterface(
    '#tokens:Main:Token',
    function () { return exports.EmptyInterfaceView; },
    {
  ```
