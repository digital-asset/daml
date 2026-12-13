# The LF of `SimpleAsset` (step 1.1)

`dpm damlc inspect daml/simple-asset/.daml/dist/simple-asset-0.0.1.dar` (damlc 3.5.2, SDK 3.5.8):
Daml-LF 2.2, package `c0914b57…`, one module. The full output is
[`simple-asset.lf.txt`](simple-asset.lf.txt), line numbers below refer to it. The Daml is
`daml/simple-asset/daml/SimpleAsset.daml` (29 lines).

114 items: 3 records, 1 template and 110 definitions. **About 15 of them carry the meaning of the
code**; the rest is class machinery the compiler generates for every template.

## What the code means

| LF | Lines | From the Daml |
|---|---|---|
| `record SimpleAsset = {issuer : Party; owner : Party; asset : Text}` | 9 | the template's fields |
| `record Transfer = {newOwner : Party}`, `record Present = {actor : Party; viewer : Party}` | 7-8 | the choices' arguments |
| `template SimpleAsset this` | 771-798 | the template: `signatory`, `observer`, `ensure`, and three choices, `Transfer` (consuming), `Present` (non-consuming) and `Archive` (consuming, added by the compiler for every template) |
| `$csignatory`, `$cobserver` | 184, 368 | `signatory issuer`, `observer owner`: `[issuer]`, `[owner]` via the standard library's `$ctoParties : Party -> List Party` (`p ↦ [p]`) |
| `$censure` | 375 | no `ensure` clause: constantly `true` |
| `$$sc_SimpleAsset_3` | 725 | `Transfer`'s controller: `[owner]` |
| `$$sc_SimpleAsset_5`, `_4` | 734, 731 | `Transfer`'s body: `create (this with owner = newOwner)` |
| `$$sc_SimpleAsset_6`, `_7` | 739, 744 | `Present`'s controller `[actor]` and choice observer `[viewer]` |
| `$$sc_SimpleAsset_9`, `_8` | 753, 749 | `Present`'s body: `assert (actor == issuer || actor == owner)` (with `EQUAL @Party` and a `case` for `||`), then `upure this`. `_8` is the standard library's `assert` applied to the `CanAssert Update` dictionary |
| `$$sc_SimpleAsset_10`, `_11` | 765, 768 | `Archive`: controller the signatories, body `upure unit` |
| `$$sc_SimpleAsset_1`, `_2` | 721, 723 | the message of the failed precondition: `"Template precondition violated: " <> show this` |

Template-level details that the generator and the ledger model must handle: each choice has
`observer Just […]` (an explicit list of choice observers; `Just []` when there are none) and
`authority Nothing` (no explicit authority: the default). The `ensure` clause is a `case` that
`throw`s `PreconditionFailed` when the predicate is false.

## What the compiler adds, and why

| Group | Count | Why it is there |
|---|---|---|
| `$$sc_SimpleAsset_1` … `_11` | 11 | Not extra code: the pieces of the template's clauses above, lifted to top-level definitions by damlc's specialiser (`$$sc_`). The template refers to them by name. |
| template class instances and methods | 17 | `HasCreate`, `HasFetch`, `HasExercise` (×3), `HasSignatory`, `HasObserver`, `HasEnsure`, `HasArchive`, `HasIsInterfaceType` and their methods: the type classes through which Daml code (e.g. a script, or another template) calls `create`, `fetch`, `exercise`, `signatory`… on this template. Each wraps one LF primitive (`create @SimpleAsset`, `exercise @SimpleAsset Transfer`, …). |
| to/from `Any` | 22 | `HasToAnyTemplate`, `HasFromAnyTemplate`, `HasTemplateTypeRep`, `HasToAnyChoice` and `HasFromAnyChoice` (×3 each), with their `$$sc_` pieces: conversions to and from `Any`, used by Daml Script and interfaces. |
| field selectors `$sel:…` | 6 | record field accessors, one per field |
| `GetField`, `SetField` | 12 | the `HasField` classes behind `r.field` and `r with field = …` in generic code |
| constructor wrappers `$W…` | 3 | GHC's wrappers for the record constructors |
| `Show` | 25 | derived for every template and choice argument; used by the precondition message (`$$sc_SimpleAsset_1`) |
| `Eq` | 9 | derived for every template and choice argument (`==` field by field with `EQUAL`) |
| `$$imports`, `$$explicitExports`, `$$explicitExport0..2` | 5 | metadata for the compiler, encoded as types; their values are `ERROR "undefined"` and never run |

## For the generator

- **Translate from the template, follow references.** The 15 meaningful definitions are exactly
  those reachable from the template's clauses. Starting there, the class machinery, the
  metadata and `Show` (except through the precondition message) are never reached.
- **The precondition message drags in `Show`.** The `ensure` branch that fails is unreachable
  here (`$censure` is `true`), but it calls `show this`, which reaches 25 `Show` definitions and
  `GHC.Show` in `daml-prim`. Options: translate them; or treat the message as opaque `Text`
  (the message does not affect which transactions succeed). To decide in step 1.2.
- **Type classes appear already in phase 1**, through `assert`: `assert @Update
  $fCanAssertUpdate`, where `assert` in `DA.Internal.Assert` calls `assertMsg`, which takes
  `pure` from the dictionary's `Applicative` superclass and `assertFail` (throwing
  `AssertionFailed`) from the dictionary itself. Dictionaries are records of thunks
  (`\(_ : Unit). …`). For phase 1 the dictionary is a constant, so it can be inlined; the general
  question stays with phase 2 as planned.
- **Standard library reached:** `DA.Internal.Template.Functions:$ctoParties`,
  `DA.Internal.Assert:assert`, `assertMsg`, `$fCanAssertUpdate`, `$cassertFail`,
  `DA.Internal.LF:$fActionUpdate` / `$fApplicativeUpdate`; the exception records
  `AssertionFailed` and `PreconditionFailed` from `daml-prim`.
- **LF primitives used:** `create`, `exercise`, `fetch` (in instances only), `ubind`, `upure`,
  `throw`, `EQUAL @Party`, `EQUAL @Text`, `APPEND_TEXT`, `GREATER_EQ @Int64` (in `Show`),
  `to_any`, `from_any`, `type_rep` (in instances only), record construction, projection and
  update, `case` on `Bool` and `Optional`, `let`, type abstraction over `proxy : * -> *`.
- **Names.** LF names carry the compiler's prefixes (`$c`, `$f`, `$$sc_`, `$W`, `$sel:`), with
  quotes, parentheses and `$` in them; they need a mangling scheme for Lean.
