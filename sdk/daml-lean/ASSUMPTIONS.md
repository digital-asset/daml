# Assumptions of the Lean ledger model

Where the Lean ledger model is simpler than Canton: what, why, whether it makes the model reach
more states or fewer, and what it does to each property proved so far (AGENTS.md). "The experiment" below is
`daml-lean-verification-experiment`: an earlier Lean mirror of two test tokens, written by hand,
which is not public ([plan](docs/plan.md#what-was-taken-from-earlier-work)). Its `DEVIATIONS.md`
(at `a78d763`) lists the ways that mirror is simpler than Canton, as D1 to D11. Step 1.3 went
through them as a checklist; the positions taken here are at the end, with each entry
summarised, so the file itself is not needed.

**The proved properties** (reassessed 2026-12-14 for each entry, in its "Properties" line):

- *the refinements* (step 1.5): `supplyRefinement` and `ownershipRefinement`, for a ledger on
  which only `SimpleAsset` is vetted;
- *validity* (step 1.6): `reachable_valid`, for any well-behaved vetted code, and its instance for
  `SimpleAsset`.

All of them speak about every successful commit from every reachable state. So an assumption
that lets the model make *more* commits than Canton is sound for them: if Canton's commits are
among the model's, the theorems carry over to Canton. That inclusion is what the engine
comparison (step 1.4) tests; it is not a theorem. An assumption that makes the model make
*fewer* commits limits what the theorems cover.

In short: no entry invalidates a proved theorem for `SimpleAsset`. What they cover is limited by
A7 (participants that run the code), A8 (only `SimpleAsset` vetted, and fixed) and A11
(well-behaved code). A2, A3, A6 and A10 have to be revisited when phases 2 and 3 bring time,
`try` or several versions.

## A1. The `ensure` failure message is not computed (step 1.2)

**What.** damlc compiles a template's `ensure` to `case p of true -> true; false -> throw
PreconditionFailed {message = "Template precondition violated: " <> show this}`. The target
raises `Err.preconditionFailed tid (encode this)` instead: the same exception, carrying the
argument the message is computed from rather than the text.
**Why.** `show this` reaches about 20 definitions of derived `Show` and `GHC.Show` (text
escaping, party rendering, dictionaries), all of them only to produce a message.
**Reach.** The same: the branch fails exactly when the engine's does, and `show` on a template
argument cannot fail or diverge. It differs only for code that catches `PreconditionFailed`
and inspects its message; no `try` is translated.
**Properties.** None. All four theorems concern successful commits, and the failing branch is
the same.

## A2. A fetched contract's metadata is not recomputed (step 1.2)

**What.** When the engine fetches a contract for an exercise it decodes the stored argument at
the code's template type and recomputes `ensure`, signatories and observers, comparing them with
what was stored (`SBuiltinFun.scala:3226-3260`, `importCreateArg`). The model only decodes.
**Why.** With one package version the recomputation gives what was stored.
**Reach.** The same while one version is vetted. Phase 3 (several versions) must add the check.
**Properties.** None with one version. With several, the check can only make commits fail, so the
refinements survive it; `codeModel` (validity) will have to include the check, which is phase
3's re-proof of step 1.6.

## A3. Templates are identified by package name (step 1.2)

**What.** `LedgerModel.TemplateId.packageId` holds the package *name* (`simple-asset`), not the
package id.
**Why.** The generated Lean must not change when the DAR's package id does (design decision 6).
**Reach.** The same while one version of each package is vetted. Phase 3 adds versions.
**Properties.** None with one version. Note for phase 3: the abstraction functions of the
refinements recognise an asset by template id, so they count the contracts of every version of
the package. That is the intended reading, but phase 3 has to state it.
Also (review of phase 2, B4): two vetted packages with the same name shadow each other
(`Package.union` takes the first), and the abstraction functions count every active contract of a
template id that decodes, without checking that its stored signatories are what the template
computes. If Canton lets a participant vet a package with an existing name but other code (not
verified here), a contract created under it would be counted though the registry's code rejects
it. Needed before statements over any vetted set (phase 4): count only contracts whose stored
metadata the template recomputes, or whose package the admin vetted (`TECH_DEBT.md`,
`stored-metadata`, then a soundness matter, not a convenience).

## A4. Contract ids come from a counter (step 1.3; was D3)

**What.** A contract id is a `Nat` from `LedgerState.nextCid`. Canton's ids are hashes with
suffixes.
**Why.** Executable and deterministic; the code uses ids only for equality and lookup.
**Reach.** The same, up to renaming: in both, every create gets an id never used before.
**Properties.** None. The proofs use only freshness: the refinements through the invariant that
active ids are distinct and below the counter (`reachable_wf`), validity through `LedgerModel`'s
consistency. In Canton freshness rests on the collision resistance of the id derivation.

## A5. No privacy (step 1.3; was D5)

**What.** Any commit may exercise any active contract if authorization holds. Canton also needs
the submitting participant to know the contract (stakeholder, divulgence or explicit
disclosure). There is no `readAs`.
**Why.** Privacy enters only when a property depends on it.
**Reach.** More states. Seen in step 1.4: `Present` by a third party fails in the engine with
`NotVisible` before the choice runs; the Lean model runs it and fails at the `assert`. The
comparison scripts give such submitters `readAs` a stakeholder, so that the engine reaches the
same check.
**Properties.** None: more commits, so sound for all the theorems. A property that depends on
who can see a contract when submitting cannot be stated yet.

## A6. No rollback (step 1.3; was D6)

**What.** No `try`/`catch` is translated, so no rollback nodes.
**Why.** `SimpleAsset` catches nothing. A Daml exception aborts the commit (`Err.throw`).
**Reach.** The same for code without `try`. Code with `try` cannot be translated yet.
**Properties.** None: `SimpleAsset` has no `try`, and the generic `reachable_valid` covers only
translated code. With `try`, rollback nodes need to enter `LedgerModel` first; it has none.

## A7. Any parties may request a commit; validity is for all parties (step 1.3; was D7)

**What.** `Reachable` lets any list of parties request any commit, and step 1.6 targets
`Ledger.Valid` (all parties honest). Canton guarantees validity only for the honest parties.
**Why.** As in the experiment (D7), where the maintainer accepted it (2026-11-15): an adversary
already has every party's authority except the honest owner's.
**Reach.** More commits than an honest-only ledger, fewer than a ledger with malicious
participants (whose commits need not follow the code).
**Properties.** More commits, so the theorems are sound for a ledger whose participants all run
the vetted code, whatever their requesters intend. They do not cover a malicious participant's
commits that do not follow the code: for those, Canton guarantees validity only towards the
honest parties. That the ownership property carries over to that setting for an honest owner
(its balance falls only by steps that include it, or by its delegates or the admin) is expected,
not proved.

## A8. The vetted code is a parameter, fixed for the ledger's life (step 1.3; was D8)

**What.** `Reachable pkg` takes the vetted code `pkg : Package` (templates by id); commands
resolve against it. It does not change over time, and every party vets the same code.
**Why.** Phase 1 has one package. Phase 3 makes the vetted versions a parameter of each commit
(plan, step 3.3).
**Reach.** With `pkg` = the target package alone: the experiment's closed package set, an
under-approximation of a ledger running other packages too. Taking `pkg` larger is how other
code comes in (phase 4).
**Properties.** The refinements are stated for `pkg` = `SimpleAsset.package` alone: they say
nothing yet about a ledger with other packages vetted, which is phase 4's lifting theorem.
`reachable_valid` holds for any fixed well-behaved `pkg`, but not for vetting that changes over
time (phase 3).

## A9. Fewer command kinds (step 1.3)

**What.** `Command` has `create` and `exercise` on a template. No `CreateAndExercise` (a create
then an exercise on the new contract, in the same transaction), no `ExerciseByKey`, no exercise
through an interface.
**Why.** `SimpleAsset` has no keys and no interfaces; `CreateAndExercise` can be added when a
test needs it.
**Reach.** Fewer commits. Two root commands, a create and an exercise of the id it gets, reach
the same states as `CreateAndExercise`; the transactions are the same.
**Properties.** None: `CreateAndExercise` is covered as two root commands, and the other kinds do
not apply to `SimpleAsset`.

## A10. No ledger time, no deduplication, no rejected commits on the ledger (step 1.3; D2)

**What.** A commit carries no ledger time, and no command id for deduplication. A commit that
fails leaves no trace. Update ids are `tx<n>`, the commit's position.
**Why.** `SimpleAsset` reads no time; deduplication and rejections are not in `LedgerModel`.
**Reach.** The same for code that reads no time. When code does (`getTime`), the experiment's
D2 applies: each commit picks its time freely, which is more states.
**Properties.** None for `SimpleAsset`, which reads no time. A deduplicated command that Canton
drops is one more commit here, so sound; rejected commits do not touch the ledger in either.
Code that reads time needs the position of D2, which is sound for the same reason.

## Positions on the experiment's deviations (D1 to D11)

| Entry | Position here |
|---|---|
| D1 `Decimal` is an exact rational | Not met: `SimpleAsset` has no `Numeric`. When it is, follow the engine (scale, rounding, overflow) rather than `Rat`, or record a new entry. |
| D2 time is an integer, each commit picks its time | Not met yet; A10. |
| D3 contract ids from a counter | Kept: A4. |
| D4 no exercise results | Lifted: an `ExerciseNode` records its result, as the engine's does. |
| D5 no privacy | Kept: A5. |
| D6 no rollback nodes | Kept: A6. |
| D7 validity for all parties | Kept: A7. |
| D8 closed package set | Generalised: A8. The package set is a parameter. |
| D9 single requester | Lifted: `CommitReq.requesters` is a list; the root commands run with all of them as authorizers (`Engine.scala:572`). |
| D10 single root command | Lifted: `CommitReq.commands` is a list, run in sequence in one transaction (`Compiler.scala:341-345`); a failure in any aborts the commit. |
| D11 shortened failure messages | A1 for `ensure`. Assertion messages are Daml's own (`"Assertion failed"`). An exercise on a contract of the wrong template fails with the engine's `WronglyTypedContract`, not "no controllers". |

## A11. The vetted code is well-behaved (step 1.6)

**What.** `reachable_valid` assumes `WellBehaved pkg`: every template is filed under its own id,
and every choice body keeps the run invariant `RunValid` (the actions of the current context are a
valid transaction from where the context started). Lean code in `Update` could break it (`set`
the state to anything); Daml code cannot, because it reaches the state only through the
primitives, and `create` and `exercise` keep `RunValid` (`create_preserves`, `exercise_preserves`),
as do `pure`, `bind` and `throw`.
**Why.** The theorem is about any contract code, and a shallow embedding cannot say "built
from the primitives" syntactically.
**Reach.** No change: it restricts which Lean code the theorem covers, not what the model does.
Generated code is well-behaved by the lemmas above, one per construct; for `SimpleAsset` this is
`DamlLean.Proofs.SimpleAsset.wellBehaved`. Choices that call each other recursively will need
an induction on the run (phase 2).
**Properties.** `reachable_valid` holds for well-behaved code only.
