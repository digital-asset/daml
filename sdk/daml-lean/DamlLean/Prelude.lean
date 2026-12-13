/-!
# Daml built-in types

The Daml primitive types the targets use, as Lean types. Each choice of
representation that differs from Daml is an entry in `DEVIATIONS.md` of
`daml-lean-verification-experiment`, where this file comes from.
-/

namespace Daml

/-- A party. Daml parties are opaque identifier strings, compared by equality.
Spec: canton/community/daml-lf/spec/daml-lf-2.rst:L572 -/
abbrev Party := String

/-- Ledger time: microseconds since the epoch. The Daml range bounds are not
modelled (the experiment's DEVIATIONS.md, D2).
Spec: canton/community/daml-lf/spec/daml-lf-2.rst:L564-L568 -/
abbrev Time := Int

/-- A time difference in microseconds.
Daml: daml/sdk/compiler/damlc/daml-stdlib-src/DA/Time/Types.daml:L11 -/
abbrev RelTime := Int

/-- `Decimal` (`Numeric 10`) as an exact rational: no scale, no rounding, no
overflow (the experiment's DEVIATIONS.md, D1).
Spec: canton/community/daml-lf/spec/daml-lf-2.rst:L621 -/
abbrev Decimal := Rat

/-- Daml `Text`.
Spec: canton/community/daml-lf/spec/daml-lf-2.rst:L569 -/
abbrev Text := String

/-- `show` on a party: the party id in single quotes.
Daml: daml/sdk/compiler/damlc/daml-stdlib-src/DA/Internal/LF.daml:L58 -/
def showParty (p : Party) : Text := "'" ++ p ++ "'"

end Daml
