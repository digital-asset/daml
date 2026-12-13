# Assumptions of the Lean ledger model

Where the Lean ledger model is simpler than Canton: what, why, whether it makes the model reach
more states or fewer, and what it does to each property proved so far (AGENTS.md). Step 1.3 went
through the experiment's `DEVIATIONS.md` (at `a78d763`) as a checklist; its positions are at the
end. No property is proved yet, so every entry's effect is "none so far".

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
**Properties.** None affected.

## A2. A fetched contract's metadata is not recomputed (step 1.2)

**What.** When the engine fetches a contract for an exercise it decodes the stored argument at
the code's template type and recomputes `ensure`, signatories and observers, comparing them with
what was stored (`SBuiltinFun.scala:3226-3260`, `importCreateArg`). The model only decodes.
**Why.** With one package version the recomputation gives what was stored.
**Reach.** The same while one version is vetted. Phase 3 (several versions) must add the check.
**Properties.** None affected.

## A3. Templates are identified by package name (step 1.2)

**What.** `LedgerModel.TemplateId.packageId` holds the package *name* (`simple-asset`), not the
package id.
**Why.** The generated Lean must not change when the DAR's package id does (recommendation 6).
**Reach.** The same while one version of each package is vetted. Phase 3 adds versions.
**Properties.** None affected.

## A4. Contract ids come from a counter (step 1.3; was D3)

**What.** A contract id is a `Nat` from `LedgerState.nextCid`. Canton's ids are hashes with
suffixes.
**Why.** Executable and deterministic; the code uses ids only for equality and lookup.
**Reach.** The same, up to renaming: in both, every create gets an id never used before.
**Properties.** None so far.

## A5. No privacy (step 1.3; was D5)

**What.** Any commit may exercise any active contract if authorization holds. Canton also needs
the submitting participant to know the contract (stakeholder, divulgence or explicit
disclosure). There is no `readAs`.
**Why.** Privacy enters only when a property depends on it.
**Reach.** More states. Seen in step 1.4: `Present` by a third party fails in the engine with
`NotVisible` before the choice runs; the Lean model runs it and fails at the `assert`. The
comparison scripts give such submitters `readAs` a stakeholder, so that the engine reaches the
same check.
**Properties.** None so far; sound for safety properties.

## A6. No rollback (step 1.3; was D6)

**What.** No `try`/`catch` is translated, so no rollback nodes.
**Why.** `SimpleAsset` catches nothing. A Daml exception aborts the commit (`Err.throw`).
**Reach.** The same for code without `try`. Code with `try` cannot be translated yet.
**Properties.** None so far.

## A7. Any parties may request a commit; validity is for all parties (step 1.3; was D7)

**What.** `Reachable` lets any list of parties request any commit, and step 1.6 targets
`Ledger.Valid` (all parties honest). Canton guarantees validity only for the honest parties.
**Why.** As in the experiment, where the maintainer accepted it (2026-11-15): an adversary
already has every party's authority except the honest owner's.
**Reach.** More commits than an honest-only ledger, fewer than a ledger with malicious
participants (whose commits need not follow the code).
**Properties.** None so far. A property about one owner is expected to carry over.

## A8. The vetted code is a parameter, fixed for the ledger's life (step 1.3; was D8)

**What.** `Reachable pkg` takes the vetted code `pkg : Package` (templates by id); commands
resolve against it. It does not change over time, and every party vets the same code.
**Why.** Phase 1 has one package. Phase 3 makes the vetted versions a parameter of each commit
(plan, step 3.3).
**Reach.** With `pkg` = the target package alone: the experiment's closed package set, an
under-approximation of a ledger running other packages too. Taking `pkg` larger is how other
code comes in (phase 4).
**Properties.** None so far. A property proved for one `pkg` holds for that vetting state.

## A9. Fewer command kinds (step 1.3)

**What.** `Command` has `create` and `exercise` on a template. No `CreateAndExercise` (a create
then an exercise on the new contract, in the same transaction), no `ExerciseByKey`, no exercise
through an interface.
**Why.** `SimpleAsset` has no keys and no interfaces; `CreateAndExercise` can be added when a
test needs it.
**Reach.** Fewer commits. Two root commands, a create and an exercise of the id it gets, reach
the same states as `CreateAndExercise`; the transactions are the same.
**Properties.** None so far.

## A10. No ledger time, no deduplication, no rejected commits on the ledger (step 1.3; D2)

**What.** A commit carries no ledger time, and no command id for deduplication. A commit that
fails leaves no trace. Update ids are `tx<n>`, the commit's position.
**Why.** `SimpleAsset` reads no time; deduplication and rejections are not in `LedgerModel`.
**Reach.** The same for code that reads no time. When code does (`getTime`), the experiment's
D2 applies: each commit picks its time freely, which is more states.
**Properties.** None so far.

## Positions on the experiment's `DEVIATIONS.md`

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

## A11. The vetted code is disciplined (step 1.6)

**What.** `reachable_valid` assumes `Disciplined pkg`: every template is filed under its own id,
and every choice body keeps the run invariant `Inv` (the actions of the current context are a
valid transaction from where the context started). Lean code in `Update` could break it (`set`
the state to anything); Daml code cannot, because it reaches the state only through the
primitives, and `create` and `exercise` keep `Inv` (`create_preserves`, `exercise_preserves`),
as do `pure`, `bind` and `throw`.
**Why.** The theorem is about any contract code, and a shallow embedding cannot say "built
from the primitives" syntactically.
**Reach.** No change: it restricts which Lean code the theorem covers, not what the model does.
Generated code is disciplined by the lemmas above, one per construct; for `SimpleAsset` this is
`DamlLean.Proofs.SimpleAsset.disciplined`. Choices that call each other recursively will need
an induction on the run (phase 2).
**Properties.** `reachable_valid` holds for disciplined code only.
