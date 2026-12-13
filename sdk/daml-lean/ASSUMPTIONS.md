# Assumptions of the Lean ledger model

Where the Lean ledger model is simpler than Canton: what, why, whether it makes the model reach
more states or fewer, and what it does to each property proved so far (AGENTS.md). Step 1.3 goes
through the experiment's `DEVIATIONS.md` as a checklist and adds the rest.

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
