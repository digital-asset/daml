# Embedding Daml-LF in Lean: background and options

Background to [design.md](design.md), which holds the design decisions. This file gives the options
considered for each question, the facts they rest on, and what was not verified. Like the
design, it is an initial foray (2026-12-13) and will profit from review and refinement.

Sources: the Daml-LF spec and engine (`canton`, `community/daml-lf`), damlc (`daml`,
`sdk/compiler`), the Lean 4.35 sources and the 4.36/4.37-rc release notes, and prior art (Aeneas,
Cedar, PlutusCoreBlaster, Verity, ConCert). A small Lean check on a toy ledger (since
removed; phase 1 uses `vcgen` in earnest) built on Lean 4.35.0 with no errors and no `sorry`.
"The experiment" below is `daml-lean-verification-experiment`, an earlier, non-public Lean mirror
of two test tokens, written by hand ([plan.md](plan.md#what-was-taken-from-earlier-work)).

## 1. Pure fragment: exception monad or junk values

**What can fail in pure LF.**

- Arithmetic: `Int64` and `Numeric` overflow, division by zero, out-of-range date and time
  conversions. These throw `ArithmeticError`, which is *catchable*.
- Daml `error` and incomplete pattern matches: damlc compiles them to `throw GeneralError`, also
  catchable (`daml-prim-src/GHC/Err.daml:21`).
- `abort`/`fail` (the LF `ERROR` builtin) and `failWithStatus`: uncatchable.
- Generic comparison of functions or of incomparable contract ids; value nesting over 100.
- Divergence: LF has general recursion and no termination check.

Evaluation is call-by-value, left to right, with strict `let`, so the first failure in that order
wins. There is no pure catch; `try`/`catch` is an `Update`, catches only thrown exceptions, and is
deprecated in the stdlib but still in every stable LF 2.x. Amulet, the token standard, the DA
registry (grep of the Daml source distributed in its DARs) and Circle's stablecoin contain no
`try`/`catch` outside tests (grep).

**Options.**

| | A. Failure monad everywhere | B. Total functions with junk values | C. Junk values plus generated definedness predicates |
|---|---|---|---|
| Faithful | yes, including error order | no | yes, if the predicates are right |
| General recursion | `partial_fixpoint`, no termination proof | a termination proof per function at generation time | same as B |
| Generator | mechanical | needs `Inhabited` for every type; LF has empty types | two translations to trust |
| Lean stdlib lemmas | via spec lemmas | direct | direct |
| Precedent for generated code | Aeneas, hax | none found | none found |

**Why not junk values (B).** Two reasons, each sufficient.

- *Guards.* Registries protect invariants with pure failing code, e.g. `if amount <= 0 then error …`.
  With junk values execution continues past the guard, so the model reaches states Daml cannot, and
  the supply theorem is false in the model although true of the code.
- *Arithmetic.* Nearly all arithmetic can overflow, so almost no pure Daml function is total. B
  either models `Int64` as `Int` and `Numeric` as `Rat` (the experiment's D1) or returns junk on
  overflow. The supply refinement already found a rounding finding (F1), so exact `Numeric`
  matters.

**Why the monad is cheaper than it looks (A).** A safety property says "if the transaction
succeeds, then …". As a triple that is partial correctness: the exception postcondition is `⊤`.
Then every failing path is discharged by `vcgen` without a proof obligation, and the success path
yields exact facts (`r = a + b`, in range). Overflow never has to be ruled out. Non-vacuity ("the
transfer can succeed") stays with executable tests, as in the experiment today.

**The monad.** `LF α := ExceptT Err Option α`, where `none` is divergence and
`Err = throw v | fatal msg`, so `try`/`catch` can be modelled exactly. Plain `Except` does not work:
`partial_fixpoint` needs a bottom element. Checked in the PoC: a recursive function without a
termination proof is accepted, with no extra axioms. Aeneas uses the same three outcomes (`ok`,
`fail`, `div`), with one spec per function so that callers never unfold callees.

**Cost.** Higher-order code becomes monadic (`map f` is `mapM f`), and Lean's `List` lemmas apply
only through spec lemmas (section 5). A later optimisation: the generator infers which definitions
cannot fail (constructors, projections, `Party`/`Text` equality) and emits them as plain functions.

## 2. Shallow, deep, or both; and what LF makes hard

| | Shallow (generated Lean functions) | Deep (AST + interpreter in Lean) |
|---|---|---|
| Proof ergonomics | Lean types, `simp`, `grind`, `vcgen` | proofs go through an interpreter over an untyped value universe |
| Trusted | the generator | one interpreter |
| Coverage of LF | limited by Lean's type theory | everything |
| Upgrades, "the DAR as shipped" | regenerate per package id | the DAR is data; a package set is a map |
| Precedent | Aeneas | PlutusCoreBlaster, EVMYulLean |

ConCert (Coq) and Verity (Lean) do both and connect them by proof or by differential validation.
Recommended staging: shallow first, generated from an AST that Lean can read; the deep semantics
later, as the reference that the shallow definitions are tested (then proved) against.

**LF features that a shallow embedding must solve.** These are the real technical risk.

- **No positivity check.** LF accepts `data T = MkT (T -> Int)`; Lean rejects it. Expected to be
  rare in contract code; needs measuring.
- **Impredicative System F.** `forall` types can instantiate type variables. In Lean that raises
  universe levels; it bites for type-class dictionaries stored in data.
- **Type classes are structs of thunks.** damlc compiles a dictionary to a structural record whose
  fields are `Unit -> method`. Translate faithfully (dictionary passing, ugly but mechanical), or
  re-sugar the standard classes (`Eq`, `Ord`, `Show`, `Functor`, `Additive`) to Lean classes so
  Lean's lemmas apply (nicer, more to trust).
- **Generic builtins.** `EQUAL` and `LESS` have type `∀a. a → a → Bool` and inspect the value;
  damlc uses them for the primitive `Eq`/`Ord` instances and for literal patterns. Lean has no such
  function, so every type variable needs a class constraint (`LFValue α`) in generated code. The
  same holds for `GenMap` keys, `to_any`/`from_any` and `type_rep`.
- **Type-level naturals** (`Numeric n`) are runtime-relevant type arguments.
- **Interfaces** are dynamic dispatch over all implementing templates: a closed-world assumption
  (the experiment's D8, assumption A1 of the supply refinement) or an explicit open-world model.
- **Resource limits** (optional gas budget, transaction limits) only add failures, so ignoring
  them is an over-approximation.

### Which level to generate from

damlc's pipeline, with the levels a generator could read:

```
Daml source
  → preprocessor, GHC parser          (templates are desugared to classes and instances here;
                                        `damlc desugar` prints this level)
  → GHC renamer and type checker      L2: typed surface syntax
  → GHC desugarer, simplifier off     L3: GHC Core
  → convertModule (4,300 lines)       L4: raw LF
  → LF simplifier, serializability    L5: the LF in the DAR
```

| | L2. Typed surface syntax | L3. GHC Core | L5. LF in the DAR |
|---|---|---|---|
| Reads like the source | yes: `do`, `where`, guards, `with` | no: nested `case`, explicit types | no, like Core |
| Language size | very large (all of `HsExpr`, patterns, rebindable syntax) | 9 expression forms, plus coercions | about 30 expression forms |
| Type classes | classes | dictionaries, still marked as classes | structs of thunks, with naming conventions and metadata |
| Templates, choices, interfaces | a mesh of class instances | the same mesh | first-class |
| Builtins | names of `primitive` stubs | the same | resolved |
| What is proved about | a second reading of the source | a second backend beside `convertModule` | the shipped artefact |
| Works without source (third-party DARs, released versions) | no | no | yes |
| Stable under SDK changes | most | medium | least: simplifier and encoding changes show up |

Observations:

- **L5 is the only level where templates and choices exist as such.** Above it they are instances
  of `HasCreate`, `HasExercise` and so on, which `convertModule` reassembles. A generator at L2 or
  L3 has to repeat that reassembly and the mapping of primitives, which is where Daml's meaning
  is defined.
- **L3 buys little over L5.** Both are desugared: no `do`, no `where`, pattern matches compiled.
  What L3 keeps is that dictionaries are recognisably classes and are not yet thunked.
- **Most of that is recoverable from L5.** damlc already reconstructs classes and instances from a
  DALF for data-dependencies (`DataDependencies.hs`, 1,800 lines; `MetadataEncoding.hs` stores what
  the LF itself does not carry). The same reconstruction gives Lean classes, and the generator can
  check each one's shape and fall back to plain dictionaries.
- **L2 is the only level that reads like the source**, and the only one that would make generated
  Lean reviewable against the Daml by eye. It is also the largest and furthest from what runs.
- **L4** is L5 before simplification and has no advantage of its own.

So L5 is the recommended input, for three reasons: the theorems are about the shipped DAR,
it works for packages we have no source for, and templates are first-class. Two things carry over
from the higher levels as *annotations*, which cannot change the meaning: source locations (LF
keeps them per definition and on expressions), and class reconstruction.

L3 becomes the better choice if the coverage measurement ([plan.md](plan.md), step 5.1) shows
that class reconstruction from LF is lossy for real code. Decide after it; the monad, the
`Update` stack and the builtin library are the same either way.

A trust point in favour of reading the DAR: whatever the level, the differential tests run the
compiled DAR on the engine. Generating from L5 makes the compiler irrelevant to the argument;
generating from L2 or L3 adds `convertModule` and the LF simplifier to what the tests must cover.

### Where the generator lives

- **In damlc** (recommended, and where the plan builds it from phase 1, on a branch of the `daml`
  repository): a command that reads a DAR and writes Lean, in Haskell, on
  the existing LF AST and decoder, reusing the data-dependencies reconstruction. `dpm build` can
  then emit the Lean next to the DAR, and the same code could later read L3 if needed.
- *Next to the engine:* a Scala exporter beside `Ast.scala` that dumps the typed AST as JSON for a
  Lean-side generator. Closest to the engine's reading of LF, but without the class
  reconstruction.
- *Lean-native:* decode the DALF protobuf in Lean (Cedar wrote its own decoder). Self-contained,
  but it re-implements interning and per-version decoding (`DecodeV2.scala` is 2,100 lines).

## 3. Changes to the source, and proofs that survive them

Three kinds of change.

### The version under development changes with every PR

In Splice the in-development version of a package (say `splice-amulet` 0.1.18) gets a new package
id with every change; `dars.lock` tracks it, and only released DARs are kept in `daml/dars/`. The
proofs have to follow that DAR without any of its intermediate states being kept.

**Generated Lean must not depend on the package id.**

- Name the Lean namespace after the package name, as SCU itself resolves packages by name.
- Refer to other packages by name too. LF refers to dependencies by package id, so the generator
  resolves ids to names; otherwise a one-line change in `splice-util` rewrites every file that
  depends on it.
- Record the id only in a lock file, like `dars.lock`.

Then the in-development version is regenerated *in place*, a formatting-only change to the Daml
gives no diff, and the diff of the generated Lean in a PR is the list of what changed. Git history
is the only record of earlier states.

**Keep breakage local.**

- One Lean module per Daml module, so `lake` rebuilds only what depends on a change.
- One spec lemma per function is the stable interface. A changed body breaks only its own spec
  proof; callers depend on the spec. This is what keeps Aeneas proofs local.
- Statements, invariants and abstraction functions live in hand-owned files, apart from the proofs.

**What a Daml change can break**, and who repairs it:

| The change | Effect | Repair |
|---|---|---|
| Does not reach the LF (comments, formatting) | none | none |
| A body changes, its spec still holds | that spec's proof | an agent, in the same PR or a follow-up |
| A spec no longer holds, the property still does | spec and the callers' proofs | an agent; the new spec is reviewed |
| The invariant or abstraction function must change (new template, new field) | the refinement proof | a person decides, an agent proves |
| The property no longer holds | nothing can repair it | a bug or an intended change of behaviour: a person decides |

**When the proofs must be whole.** Three policies:

- *Every PR.* CI fails unless the proofs build without `sorry`. Simplest, and the proofs gate
  every Daml change. Workable only if agent repair is fast and reliable.
- *Tracked debt* (recommended). A PR that changes Daml may leave `sorry` in proofs, never in
  statements. CI regenerates, builds, and lists the open proofs in a checked-in debt file, so the
  debt is visible in the diff. A scheduled agent job works the list off. Releasing a version
  requires an empty list, `lake check` (kernel replay, standard axioms only) and unchanged pinned
  statements (`lake comparator`, new in Lean 4.35, can replace the experiment's hand-made pins).
- *At the release candidate only.* No cost during development, but a property that broke weeks
  earlier is found late and repaired all at once.

Under tracked debt a proof that an agent cannot repair is the useful signal: either the property
broke (last row) or a reviewed statement has to change, and both are found within days of the PR.

**SDK bumps** are the same problem at scale: the LF of unchanged source can change (simplifier,
dictionary encoding). Specs confine the damage to spec proofs of the functions whose LF changed.
This is the cost of generating from the DAR instead of from a higher level (section 2), and one of
the things step 5.3 of the plan measures.

### A version is released, and the next one upgrades it

At release, that version's generated Lean, its summaries and their proofs are frozen under a
versioned namespace, like the DAR in `daml/dars/`, and the in-place copy continues as the next
version. From then on several
versions of a package are vetted at once, and a contract created by one is read by another.

**What the engine does** (`ValueTranslator.scala:186-234`). A contract is stored as an untyped
value in normal form, without trailing `None` fields. Code of version `v` that fetches it converts
the value to `v`'s type: missing trailing fields become `None` (upgrade); extra trailing fields
must be `None` and are dropped, or the fetch fails (downgrade). Signatories, observers, key and
`ensure` are recomputed with `v`'s code and compared with what was stored. So a `v1` contract and
a `v2` contract whose new fields are `None` are the same stored value.

**The design: untyped state, typed code, one bridge.**

1. *The ledger state is untyped.* The active contracts map a contract id to a template name
   (package name, not id), a value of one Lean type `Value` in normal form, and the stored
   metadata. `Reachable` is defined over this state and a set of vetted package versions: a
   commit picks a version `v`, decodes its inputs at `v`, runs `v`'s generated code, and encodes
   what it creates. This definition is part of the shared ledger model and does not change when
   a version is added; the set of versions grows.
2. *Each version is verified in its own types.* The generator emits, per serializable type,
   `encode` and `decode` to and from `Value`, with the round-trip lemma. Choice specs are effect
   summaries over that version's templates (section 6). A generic lifting theorem in the ledger
   model turns a summary into a statement about the untyped state. The class that carries
   `encode`/`decode` is the one section 2 already needs for generic equality and ordering.
3. *The newest version is the typed view of the state.* For each pair of consecutive versions
   the generator emits `upcast : T_v → T_{v+1}` (new fields `None`) and proves
   `encode (upcast t) = encode t`. This is the upgrade checker's guarantee, as a theorem. From
   it, by induction over `Reachable`: **every contract in a reachable state decodes at the newest
   version, to exactly one value.** Invariants and abstraction functions are therefore written
   once, over the newest templates.
4. *Old versions connect through `upcast`.* When version `v` reads a contract, the downgrade
   check makes the contract's newest-version view equal to `upcast t` for the `t` it reads; what
   `v` creates is viewed as `upcast` of it. So a summary of a `v` choice becomes a summary over
   the newest templates by mapping `upcast` over its contracts.

**What a new version `n+1` costs.**

| Obligation | Who |
|---|---|
| Codecs, `upcast` and their lemmas for the changed types | generated, proofs included |
| Metadata agrees: signatories, observers and key of `upcast t` at `n+1` equal those of `t` at `n` | automatic where the expressions are unchanged; otherwise a finding, since the engine rejects such contracts |
| The abstraction is conservative: `abs_{n+1} (upcast t) = abs_n t`, likewise the invariant | an agent; a person if it fails |
| Effect summaries and refinement for the choices of `n+1` | as for any change, mostly carried over from development |

- Nothing is re-proved for old versions: their summaries are about frozen code, and when the
  abstraction is conservative their refinement proofs carry over through `upcast`.
- If the abstraction is *not* conservative (a new field changes what old contracts mean), the
  old versions' refinement is re-proved from their summaries, without reading their code again.
- An old version's generated code and summaries are kept while it is vetted and dropped
  afterwards; its contracts remain covered by the typed view. How they are kept is the next
  subsection.
- `ensure` is different: a contract created by `v` need not satisfy the `ensure` of `v+1`, and
  then `v+1` cannot fetch it. That is not a safety problem (the fetch fails) but a contract can
  get stuck; "every reachable contract satisfies the newest `ensure`" is an invariant worth
  stating.

**Why this structure.**

- The untyped state is what Canton stores, so the model's definition has no privileged version
  and no conversion logic of its own beyond `decode`.
- All reasoning about a choice stays typed and within one package version.
- Upgrade reasoning is concentrated in generated lemmas and two small compatibility obligations
  per release, instead of being spread over the choice proofs.

**Not yet examined.**

- Choice arguments and results cross version boundaries too, and need the same treatment.
- Variants and enums gain constructors at the end; `upcast` is an inclusion there, and an old
  version fails to decode a new constructor. Expected to fit, not worked out.
- Which version runs when a choice is exercised through an interface or by a top-level command
  (the package preference), as opposed to a statically bound exercise in Daml code.
- Proof effort for the induction in step 3 when templates nest upgraded types inside lists and
  maps.

### File layout, and what is frozen at a release

Two layout questions are open above: how the hand-owned files are organised next to the generated
ones, and how a released version's files are kept.

**What has which lifetime.**

| Files | Per version? | Owner |
|---|---|---|
| Generated code and codecs, one module per Daml module | yes | generator |
| Function specs and choice effect summaries, with proofs | yes: they are about that version's code and types | agents |
| `upcast` and its lemmas, from the previous version | yes | generator |
| Abstract machines (the supply model) | no, shared across registries | people |
| Invariants, abstraction functions, refinement statements, over the newest templates | no, written once and evolved in place | people |
| Refinement proofs, one per vetted version, and the compatibility proofs | no, but they import every vetted version | agents |

Dependencies run one way: a version's generated code and summaries import only the builtin
library and the versions of the packages it depends on. The properties import the newest version;
the refinement proofs import everything. So a version's files are self-contained and can be frozen.

**Options for granularity of the per-version files.**

- *Mirror the Daml modules* (recommended): `Gen/Splice/Amulet.lean` is generated and
  `Summary/Splice/Amulet.lean` holds the specs and summaries for that module, statement and proof
  together. Easy to find, and a Daml change touches the matching file.
- *One file per choice.* Better for parallel agents and rebuild times; use it for the few large
  modules (`AmuletRules`).
- *Statements and proofs in separate files*, the statement as a `def … : Prop` and the proof as
  a theorem of it. Worth it only where people own the statement: the properties, invariants and
  abstraction functions. Then code ownership rules can protect the statement files, and agents
  edit only proofs. For summaries it doubles the files for no review benefit.

**Options for keeping a released version.**

| | A. Copy at release | B. Version in the path from the start | C. Git tag and Lake dependency | D. Regenerate from the released DAR |
|---|---|---|---|---|
| How | the working copy lives at a fixed path (`Dev/`); at release a script copies it to `V0_1_17/` and renames the namespace | the working copy lives at `V0_1_18/`; a new cycle starts by copying it to `V0_1_19/` | the released state is a tag; later versions require it as a dependency | generated code of released versions is not committed; the build makes it from `daml/dars/` |
| History and PR diffs | continuous on `Dev/` | each cycle starts with a large copy; history is cut | continuous | as A or B for the summaries |
| What gets copied | proved, finished files | files about to change | nothing | summaries only |
| Works in Lean | yes | yes | **no**: two versions of a package have the same module names, and Lake cannot load a package twice | yes, needs the generator in the Lean build |
| Tie to the shipped DAR | CI regenerates from the released DAR and compares | same | same | by construction |

- C fails on module names unless the namespace already carries the version, which makes it B.
- D is the strongest tie to the artefact and can be added to A later; it only concerns the
  generated files. The summaries and their proofs must be kept as source either way.
- Compiled Lean files are not an option for keeping a version: they are specific to a Lean
  release.

**Recommendation.** A, with a script:

```
lean/
  Dev/Gen/…          generated in place on every PR
  Dev/Summary/…      specs, summaries and proofs; proof debt allowed between releases
  Dev/Upcast.lean    generated: from the last release to Dev
  V0_1_17/{Gen,Summary,Upcast}/…   frozen; exists only for vetted versions
  Props/…            invariants, abstraction, refinement statements; over Dev's templates
  Proofs/…           refinement per vetted version; compatibility
```

`freeze 0.1.18` requires an empty debt list, copies `Dev/{Gen,Summary,Upcast}` to `V0_1_18/` with
the namespace renamed, checks that `V0_1_18/Gen` equals what the generator produces from the
released DAR, and builds. Nothing needs repair because of the copy: it is a snapshot of proved
files, and `Dev/` continues as the next version with its `Upcast` now starting from `V0_1_18`.
When a version is no longer vetted, its directory and its refinement proof are deleted.

Two caveats:

- A frozen version is not untouched forever. A Lean upgrade or a change to the builtin library
  can break its proofs, since everything builds with one toolchain. The cost is bounded by the
  number of vetted versions and by summaries depending only on the builtin library's spec lemmas.
- A frozen version imports the frozen versions of the packages it depends on, as its DAR names
  them. Packages that never change (the token-standard APIs, the Daml standard library of an SDK)
  are generated once, in the shared repository.

### The language changes (new LF version)

Stable versions are 2.1 to 2.4; new ones add builtins
and `Update` primitives and are backward compatible. The cost is one Lean definition plus spec
lemmas per new builtin (68 stable builtins today) and a generator case per new AST node.

A finding to plan around: **the LF spec is stale**. `daml-lf-2.rst` is still titled "Daml-LF 1
specification", stops at 1.15, and does not mention `FAIL_WITH_STATUS` or `ledger_time_lt`. The
proto and `Ast.scala` define LF 2.x in practice. So fidelity has to come from differential testing
against Speedy: run the existing Daml Script suites through the executable Lean model and compare
transaction trees. Longer term the Lean reference semantics could become the spec.

## 4. vcgen

Yes, hook up to it, behind a thin layer of our own.

- **Status.** `mvcgen`/`Std.Do` is deprecated since Lean 4.35 in favour of `vcgen`/`Std.WP`, which
  is still marked experimental and was still being renamed in 4.36 and 4.37-rc. Aeneas has not
  finished moving. Expect churn; keep our specs in our own notation over it.
- **What works today** (PoC, Lean 4.35):
  - `Update := ReaderT Env (StateT Ledger LF)` gets its `WPMonad` instance by inference;
  - `⦃pre⦄ mint2 a b ⦃post; ⊤⦄` (the supply changes by `a + b` if the run succeeds) is proved by
    `vcgen` plus `simp`/`grind`, with the failing `ensure` branches discharged automatically.
- **Consequence for the experiment.** Its `Update` is a hand-written function type with
  hand-proved `_ok` lemmas per primitive. As a transformer stack, those lemmas become `@[spec]`
  lemmas and the per-choice case analysis becomes `vcgen`.
- **Open points.**
  - `exercise` is recursive through the choice table; `partial_fixpoint` has instances for the
    stack, but specs for recursive definitions are proved by hand (fixpoint induction).
  - `Std.WP` has frame rules (`vcgen … frames`). The experiment's `Effect`/`Lawful` layer (created
    and consumed contracts) is a hand-rolled frame rule; whether the built-in one replaces it is
    worth a trial.
  - `Std.WP` also accepts non-monadic program types, so a deep embedding could use `vcgen` too.
  - No published large case study on generated code yet; elaboration time on a DAR of Amulet's
    size is unmeasured.

## 5. Standard library

Three layers.

1. **LF builtins and builtin types**: hand-written Lean, the trusted base, shared by everyone.
   - `List`, `Optional`, `Text`, `Party`: Lean's `List`, `Option`, `String`.
   - `Int64`: Lean `Int` with range-checked operations, so `omega` and `grind` apply. Lean's
     `Int64` wraps, which is the wrong semantics.
   - `Numeric n`: scaled `Int` with the spec's rounding, and spec lemmas into `Rat`.
   - `GenMap`, `TextMap`: an ordered map under LF's value order.
   - Each builtin gets a `@[spec]` lemma: on success the result equals the Lean function.
2. **`daml-prim` and `daml-stdlib`** (97 modules, about 10k lines of Daml, already in every DAR):
   translate them like any package, then *prove* spec lemmas that connect the common functions
   (`DA.List`, `DA.Foldable`, `DA.Optional`, `DA.Map`, `DA.Set`) to Lean's. Aeneas hand-writes and
   trusts its model of Rust's stdlib; here nothing needs trusting because the source is LF.
3. **Property libraries** (the supply model, later ownership and its restricted variants), which
   registries import.

Layers 1 and 2 are versioned with the SDK and belong in one shared repository; layer 3 in Splice.

## 6. Formulating the specs

A risk of its own: a spec that is too strong breaks with every code change, one that is too weak
proves nothing or has to be redone for each property, and a wrong one is worse than none. Specs
sit at three levels, with different owners and different options.

### Properties: what a registry promises

Reviewed by people, shared across registries, stable across versions.

| Option | Says | Fits |
|---|---|---|
| Invariant | every reachable state satisfies `I` | "holdings are positive", "locked amounts are backed" |
| Step property | every commit relates the states before and after, given who authorized it | ownership: a balance changes only with the owner's consent |
| Refinement of an abstract machine | an abstraction function maps each commit to steps of a small model | the supply model; the escrow spec of Stage 1 |
| Enabledness | in every reachable state satisfying `P`, some command succeeds | "an instruction can never get stuck" (bug B2) |

- Refinement subsumes the first two and is what registries can share: the model is the property,
  and the table of restricted models is a table of machines.
- The first three are safety properties and need only partial correctness. Enabledness is the
  only one that needs "this run succeeds", so it is the only place where overflow and the other
  failures of section 1 have to be ruled out. Today tests stand in for it.

### Choices: the intermediate layer

Written and repaired by agents; this is where the options differ most.

| Option | The spec of a choice says | For | Against |
|---|---|---|---|
| A. Direct | under the abstraction, the choice is one of these model steps | no intermediate layer; the weakest and so the most stable statement | each property walks the code again; one obligation per choice and property |
| B. State triple | pre- and postcondition on the whole ledger state | the textbook form, what `vcgen` consumes | the postcondition has to say that everything else is unchanged |
| C. Effect summary | the contracts the transaction creates and consumes, as a function of the arguments and the fetched contracts | proved once, every property follows by reasoning about lists of contracts; matches Daml, where a choice *is* its transaction | the strongest statement, so it changes with most behaviour changes |
| D. Separation logic | `cid ↦ c` as a resource: `create` produces it, `archive` consumes it, `fetch` needs it | "everything else unchanged" for free; fits a UTXO ledger; `Std.WP` has frames | untried here; authority and interface dispatch need a design |
| E. Reference function | the body equals a simpler hand-written Lean function | executable, so testable against the engine | a second implementation to maintain |

- The experiment uses C: `Effect` and `Lawful` give what a run creates and consumes, and
  `ownership` and `total_supply` both follow from one lemma about weighted sums
  (`applyCommit_weight`); `total_supply` took 100 to 130 lines, statement included.
- A is cheaper for one property, C from the second property on. A registry has at least supply,
  ownership and escrow, so I expect C to win; D is C with the bookkeeping done by the framework
  (next subsection).
- **State the summary over the templates of the package that defines the choice**, at that
  package's version. Interface views are too coarse: they hide the internal state the proofs
  need (Amulet's expiry and rates, the state of a transfer instruction, what a lock refers to).
  A summary over the package's own templates is a statement about one frozen piece of code, so
  it never has to be re-proved. What the registries share is the layer above: the abstract
  machines, and the definition of what it means to refine one. Upgrades are handled once, in the
  ledger model (section 3).
- Each choice spec needs two more ingredients:
  - *Authority.* The controllers and the signatories of the consumed contracts, because consent
    properties are about who authorized the effect.
  - *Callees it does not know.* A choice that exercises an interface runs code of any vetted
    implementation (finding F4). The spec either assumes closed vetting or takes the callee's
    interface spec as a hypothesis.

### Separation logic, for and against

Option D deserves a closer look, because a Daml ledger looks made for it and still does not fit
in one important way.

**For.**

- *The ledger is a UTXO set.* A contract is created once, never changed, and archived once.
  `cid ↦ c` is exactly such a resource: `create` produces one with a fresh id, a consuming
  exercise uses it up, `fetch` needs it and gives it back.
- *The frame rule.* A spec names only the contracts the choice touches; that the rest of the
  ledger is unchanged follows from the logic. A state triple (B) has to say it, and a summary (C)
  has to carry it through every composition.
- *Daml's consistency rule is disjointness.* `cid ↦ c ∗ cid ↦ c'` is false, so a spec over the
  input holdings `∗ᵢ cidᵢ ↦ hᵢ` excludes the same id appearing twice. With summaries, freshness,
  "no id consumed twice" and "consumed only if active or created here" are side conditions (the
  experiment's `Effect` has seven fields for them).
- *Nested exercises compose.* The callee's triple is framed into the caller's proof. With
  summaries the same step is reasoning about appended and filtered lists.
- *Tooling exists in outline.* `Std.WP` has frames and `vcgen … frames`.

**Against.**

- *Owning a resource is not Daml's notion of permission.* In separation logic, code can touch
  what its precondition hands it. In Daml, code can archive any active contract whose id it knows
  and whose signatories' authority it holds, whether or not the caller passed it. So the frame
  rule is unsound for a callee that runs with borrowed authority, which is finding F4. A sound
  version has to index the footprint by authority ("a callee authorized by `A` cannot touch a
  contract with a signatory outside `A`"). That logic would have to be designed and proved
  sound; it is not off the shelf.
- *Consent is not spatial.* Who authorized an effect is a fact about the context, and the
  ownership property is about exactly that. Separation logic neither helps nor hinders there.
- *The properties are global, the specs local.* Getting from local triples to "the supply is the
  sum over all holdings" needs an adequacy theorem that interprets the whole ledger as one big
  `∗`. That is easy for abstractions that add up over contracts. For invariants that relate
  contracts (every lock refers to a live instruction, there is one rules contract) it needs
  ghost state or explicit invariants, and the logic grows towards Iris.
- *Negative and keyed facts* ("no contract with this key") are not local.
- *Less to gain than usual.* Separation logic earns its keep with aliasing of mutable state.
  Contracts are immutable, so the effect of a transaction is already a canonical object: the
  contracts created and the contracts consumed. Writing that pair down (C) gives framing by
  arithmetic, `state' = state + created − consumed`, and it is the exact effect, where a triple
  may be weaker.
- *The result is an assertion, not data.* Properties, differential tests and the upgrade lifting
  (section 3) consume the lists of created and consumed contracts. From a triple they have to be
  recovered through the adequacy theorem.
- *Maturity.* Frames in `Std.WP` are experimental, the earlier `Std.Do` proof mode was deprecated
  in Lean 4.36, and there is little Lean separation-logic code for agents to learn from.

**Assessment.** D and C say the same thing; they differ in who does the bookkeeping. Keep the
effect summary as the *statement* of a choice spec: it is data, it is what the layers above
consume, and it reads like the transaction a Daml developer knows. Treat separation logic as a
possible *proof technique* for deriving summaries, if phase 2 of the plan shows that the bookkeeping for
nested exercises is the expensive part and `grind` over lists does not handle it. Do not adopt it
before the authority question has an answer.

### Functions

| Option | Use for |
|---|---|
| Exact value: on success the result equals this Lean expression | the stdlib, arithmetic, recursive functions |
| Property only: on success the result satisfies `P` | functions whose exact result is irrelevant or volatile (fee schedules, rounding) |
| No spec, unfold at the call site | small non-recursive helpers |
| Success condition: succeeds exactly when `P` | only what enabledness needs |

Aeneas writes a spec for every function. Here most helpers are small, so the choice is where to
put the boundary: a spec for everything recursive, everything in the stdlib and everything called
from more than one choice, and unfolding for the rest.

### Where the specs are written

- **In Lean, in hand-owned files beside the Daml** (recommended start). Full logic, and nothing
  to build first.
- **As annotations in the Daml source**, carried into Lean by the generator. Lean 4.36 has
  `requires`/`ensures`/`throws` contracts on `do` blocks to target. Keeps spec and code together;
  needs a design for an annotation language and is tied to the source level (section 2).
- **As Daml boolean functions**, translated like any other code. Developers can read them and
  Daml Script can test them, but they cannot quantify or mention the ledger, authority or the
  transaction, so they cover function specs only.

### Checking that a spec is the right one

Proof checks the code against the spec; these check the spec.

- Review and pinning of the property statements, as now.
- Non-vacuity: executable runs that take every model step.
- Mutation: seed a bug in the Daml (drop a guard, flip a sign) and require that a proof breaks.
- **Replay history.** The abstraction function is executable, so it can be run over MainNet's
  update history to check that every real transaction is a step of the model. That tests the
  model and the abstraction before any proof exists. It needs a decoder from the scan data into
  the model's contract types; I have not tried it.

### Recommended combination

1. Properties as refinement of shared abstract machines, plus invariants as needed. Enabledness
   later, for the properties where getting stuck matters.
2. Choices as effect summaries over the templates of their own package version, with authority,
   proved once per choice; properties follow from them without re-reading the code.
3. Functions: exact-value specs at the boundary above, unfolding below it.
4. Specs in Lean first; annotations in Daml once the shapes have settled.

What is not known is how stable effect summaries are under real code changes, and how large they
get for Amulet's choices (fees, rewards, expiry). Phase 2 of the plan compares A, C and D on the same choices.

## 7. What keeps the model honest

A proof is about the Lean model. Two things tie the model to Canton, and they are independent of
each other.

**The engine.** The Daml-LF engine in Canton (`community/daml-lf`: Speedy, the value translator,
the transaction builder) defines what Daml code does. The specification in the same directory is
still titled "Daml-LF 1 specification" and lacks parts of LF 2.x (section 3), so it can inspire
but not decide. In practice:

- each hand-written builtin and each rule of the Lean ledger model cites the engine code it
  follows, at the Canton version that `daml` pins;
- the same scripts run through the engine and through the Lean model, and the transactions are
  compared node by node (differential testing, as Cedar does).

**The declarative ledger model.** The Canton documentation defines when a ledger is valid:
consistent, conformant to the contract model, well-authorized. A Lean formalisation of it exists
(`lean/LedgerModel` in the `dar-distribution-design` repository, which is not public; the parts used are now
in `sdk/daml-lean/LedgerModel/`). The Lean ledger model of this
work is operational: it executes commands and so defines which ledgers are reachable. The check
is one theorem, proved once for any contract code: every reachable ledger is valid.

Is that formalisation suitable? Yes, with two adjustments.

| | |
|---|---|
| Fits | Its `Value` is the untyped Daml-LF value that section 3 keeps in the ledger state. Its nodes follow Canton's and record signatories and arguments, which is what a comparison with the engine needs too. Commits have several requesters and several root actions. Validity can be stated for a set of honest parties. The contract model is any set of actions, so "the actions the generated code can produce" is one. A second, inductive definition of validity walks the ledger with a state of active contracts and is proved equivalent; it is close to an operational model and the natural proof target. No `sorry`, no dependencies. |
| Missing, harmless at first | Ledger time, contract keys, rollback nodes, privacy. |
| To adjust | Well-formedness asks all nodes on a contract to agree on its template id and argument. With upgrades they name different package versions; the definition has to compare by package name and by the value in normal form (phase 3). Its comment already notes this. |
| To add | `Value` has no decidable equality, and an executable model needs one, as does generic equality (section 2). It has to be written by hand. |
| Practical | The repository is private; its owner has agreed to copying `Basis` and `Validation` under Apache 2.0. Its increments on vetting and app instances are a different topic. For phases 3 and 4, its way of modelling party-level vetting is worth taking along: each party has, at each ledger time, its own contract model (the actions of the code it vetted); a commit is well-vetted if every subaction is in the model of each of its required confirmers at the commit's time; well-vetting replaces conformance in validity, and one model shared by all parties gives back conformance. Lean 4.36. |

What the theorem buys: the authorization and activeness rules of the Lean model are checked
against a definition written independently, for another purpose, from the documentation. A
mistake in either shows up as a ledger that one accepts and the other does not. What it does not
buy: anything about the Daml code's behaviour, which only the engine comparison covers.

## 8. Steps

[plan.md](plan.md) orders the work into phases, from a model of one template to Amulet. The
measurements this document refers to are made there: the comparison of spec formulations in phase
2, the upgrade model in phase 3, what other code on the ledger may do in phase 4, and coverage,
build time and the cost of change in phase 5.

## Not verified

- Kiro's and Hax's details come from search summaries; lean-lang.org, arXiv and kiro.dev could not
  be fetched from where this was written. Lean facts were read from the 4.35 sources and the release-note
  sources on GitHub.
- The PoC covers a toy `Update` without authorization, the action tree, or `exercise`; the
  recursive function in it is defined but nothing is proved about it.
- How often target code hits the positivity and universe problems is unknown until step 5.1 of
  the plan runs.
- That class reconstruction from LF is good enough rests on damlc doing it for data-dependencies;
  I have not tried it on Splice's DARs.
- I have not checked how much LF expression-level location information survives in a release
  build.
