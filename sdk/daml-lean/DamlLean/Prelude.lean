/-!
# Daml built-in types

The Daml primitive types the models use, as Lean types. Each choice of
representation that differs from Daml is a deviation of the earlier,
hand-written experiment this file comes from (D1, D2); `ASSUMPTIONS.md`, at the
end, says where this directory stands on each.
-/

namespace Daml

/-- A party. Daml parties are opaque identifier strings, compared by equality.
Spec: canton/community/daml-lf/spec/daml-lf-2.rst:L572 -/
abbrev Party := String

/-- Ledger time: microseconds since the epoch. The Daml range bounds are not
modelled (D2 in `ASSUMPTIONS.md`).
Spec: canton/community/daml-lf/spec/daml-lf-2.rst:L564-L568 -/
abbrev Time := Int

/-- A time difference in microseconds.
Daml: daml/sdk/compiler/damlc/daml-stdlib-src/DA/Time/Types.daml:L11 -/
abbrev RelTime := Int

/-- `Decimal` (`Numeric 10`) as an exact rational: no scale, no rounding, no
overflow (D1 in `ASSUMPTIONS.md`).
Spec: canton/community/daml-lf/spec/daml-lf-2.rst:L621 -/
abbrev Decimal := Rat

/-- Daml `Text`.
Spec: canton/community/daml-lf/spec/daml-lf-2.rst:L569 -/
abbrev Text := String

/-- `show` on a party: the party id in single quotes.
Daml: daml/sdk/compiler/damlc/daml-stdlib-src/DA/Internal/LF.daml:L58 -/
def showParty (p : Party) : Text := "'" ++ p ++ "'"

end Daml
