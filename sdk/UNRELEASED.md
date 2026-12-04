# Release of Daml SDK DAML_VERSION

INFO: Note that the **"## Until YYYY-MM-DD (Exclusive)" headers**
below should all be Tuesdays to align with the weekly release
schedule, i.e. if you add an entry effective at or after the first
header, prepend the new date header that corresponds to the
Wednesday after your change.

## Until 2026-11-17 (Exclusive)
- Data-dependencies: newtypes are now reconstructed as newtypes rather than
  single-field records, so e.g. `deriving newtype` works on them. This only
  applies to packages compiled with this SDK version or later.
