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
- Daml Stdlib: `exp x` in `DA.Math` now returns `0.0` for `x < -24.0`. Before,
  it failed with an `ArithmeticError` for `x <= -64.0`. The result does not
  change for inputs that worked before. (PR #23671)
- Daml Stdlib: `toDateUTC` in `DA.Date` now returns the correct date for a time
  before 1970-01-01T00:00:00Z. Before, it returned the next day for such a time
  if the time was not exactly midnight. (PR #23672)
- Daml Stdlib: `DA.Random` now warns that its generator is predictable. Do not
  use it where a party must not predict the result, for example for
  cryptography, lotteries, or secret codes. The behavior does not change.
  (PR #23670)

## Until 2026-11-17 (Exclusive)
- Data-dependencies: newtypes are now reconstructed as newtypes rather than
  single-field records, so e.g. `deriving newtype` works on them. This only
  applies to packages compiled with this SDK version or later.
