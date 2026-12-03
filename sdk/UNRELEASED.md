# Release of Daml SDK DAML_VERSION

INFO: Note that the **"## Until YYYY-MM-DD (Exclusive)" headers**
below should all be Tuesdays to align with the weekly release
schedule, i.e. if you add an entry effective at or after the first
header, prepend the new date header that corresponds to the
Wednesday after your change.

## Until 2026-11-17 (Exclusive)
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
