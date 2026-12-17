# Release of Daml SDK DAML_VERSION

INFO: Note that the **"## Until YYYY-MM-DD (Exclusive)" headers**
below should all be Tuesdays to align with the weekly release
schedule, i.e. if you add an entry effective at or after the first
header, prepend the new date header that corresponds to the
Wednesday after your change.

## Until 2026-12-22 (Exclusive)
- Added the `damlc unpack-dar` command, which writes a DAR's source and
  dependencies into a directory that `damlc build` can rebuild.
- Added the `damlc verify` command for checking that a DAR was built from the
  source it carries.
- Added the `--safe` flag to `damlc build`, which refuses build options that a
  DAR verification does not permit.

## Until 2026-12-15 (Exclusive)
- Drop incremental builds - the flag is now disabled, and all code relating to
  handling on-disk incremental builds has been moved.
- JavaScript codegen: `@daml/types` now imports the lodash functions it uses
  individually, so bundlers no longer include all of lodash. The lodash part
  of a minified bundle shrinks from 71 kB to 31 kB.

### Daml Stdlib
- `roundNumeric` in `DA.Numeric` no longer fails with `fromSome: None` when
  asked to round to at least the scale of its argument. It now returns the value
  unchanged. When the rounding unit `10^(-n)` is larger than every number of
  that scale, it now throws an `ArithmeticError` (or returns 0 for a zero
  input). (Issue #23538)
- Daml Stdlib: `roundNumeric` in `DA.Numeric` now rounds correctly with
  `RoundingHalfUp` and `RoundingHalfDown`. Before, it gave the wrong result
  for inputs that are one unit of their own scale away from a tie. For
  example, `roundNumeric 0 RoundingHalfUp (1.49 : Numeric 2)` returned `2.0`.
  It now returns `1.0`. This change can alter results in code that relied on
  the old behavior. (Issue #23710)
- `zipFormulas` in `DA.Logic` now fails if two matching conjunctions or
  disjunctions have a different number of elements. Before, it dropped the extra
  elements.
- Daml Stdlib: `minstd_uniform_rand` in `DA.Random` implements uniform random sampling
  using a rejection sampling algorithm.

## Until 2026-12-08 (Exclusive)
- Build: migrated the Bazel build from `WORKSPACE` to Bzlmod (`MODULE.bazel`), and from Bazel 7 to Bazel 8.
- Daml Stdlib: `0.0 ** y` in `DA.Math` now fails with a `GeneralError` for a
  negative `y`. Before, it returned `0.0`. This change can break code that
  uses `0.0 ** y` with a negative `y`. (PR #23669)
- Daml Stdlib: `next 0` in `DA.Random` now always returns `1`. This change ensures `next` now has no fixed 
  points and can break code that uses `minstd_initFromTime` and `minstd_rand` to get a random number. (PR #23670)

## Until 2026-12-01 (Exclusive)
- Daml Stdlib: `exp x` in `DA.Math` now returns `0.0` for `x < -24.0`. Before,
  it failed with an `ArithmeticError` for `x <= -64.0`. The result does not
  change for inputs that worked before. (PR #23671)

## Until 2026-11-24 (Exclusive)
- Add support for package-ids in the `upgrades` daml.yaml field and CLI flag
- The default version of Daml-LF is now 2.4. A Daml project that does not
  specify an LF version now compiles to LF 2.4. (PR #23645)
