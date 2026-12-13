# Lean model of the ledger model

> Copied from `dar-distribution-design`, `lean/`, at commit `02f9ff8` (see `../SOURCES.md`). Only
> `Basis/` and `Validation/` were copied; `PartyVetting/` and `AppInstances/`, described below,
> stay there. Build with `lake build` from `sdk/daml-lean/`.

A Lean 4 model of the detailed ledger model, as a basis for checking the two design increments formally (Q40).
Source: cf-docs `53f281d`, `docs-main/overview/reference/ledger-model-detailed.mdx`, cited as `LMD:<line>` in the code.

## Build

Lean `v4.36.0` (see `lean-toolchain`), no dependencies.

```sh
cd lean && lake build
```

## Files

All under `LedgerModel/`. Each directory has a file of the same name that imports it, e.g. `import LedgerModel.Basis`.

```text
LedgerModel/
  Basis/          the detailed ledger model: the starting point for the increments
  PartyVetting/   increment 1: party-level vetting
  AppInstances/   increment 2: app instances
  Validation/     frozen: an inductive definition of validity, proved equivalent
```

`Basis/`, the basis for the increments (about 670 lines):

| File | Contents | LMD |
|---|---|---|
| `Basis/Basic.lean` | parties, contract IDs, template/interface/choice IDs, Daml-LF values | 59-92 |
| `Basis/Structure.lean` | nodes, actions, subactions, transactions, commits, ledgers, execution order | 33-213, 404-436 |
| `Basis/WellFormedness.lean` | nodes on a contract agree on its template, signatories and argument (Q44) | not in LMD; 65, 614-615 |
| `Basis/Consistency.lean` | internal consistency, consistency | 438-515 |
| `Basis/Conformance.lean` | contract model, conformance | 603-627 |
| `Basis/Authorization.lean` | required authorizers, authorization context, (internal) well-authorization | 701-812 |
| `Basis/Validity.lean` | validity for a set of parties | 853-872 |
| `Basis/Examples.lean` | the LMD integrity examples, as propositions | 243-376, 843-851 |

`PartyVetting/`, increment 1 (`notes/ledger-model-party-vetting.md`):

| File | Contents |
|---|---|
| `PartyVetting/Definitions.lean` | ledger time (`TimedCommit`), vetting state `V p t`, required confirmers (LMD:1111), well-vetted, validity with well-vetted replacing conformance |
| `PartyVetting/Chain.lean` | paths through consequences; the strong safety claim (Q51) |
| `PartyVetting/Examples.lean` | delegation abuse through an upgrade, stopped by vetting |

`AppInstances/`, increment 2 (`notes/ledger-model-app-instances.md`). The basis is unchanged: labeled actions restate the basis actions with an app label on each node.

| File | Contents |
|---|---|
| `AppInstances/Definitions.lean` | labeled actions (`LAction`) and their erasure to basis actions, label agreement (Q38), vetting states `Vparty` and `Vapp` over whole actions (static linking, Q54), well-vetted, well-composed, validity |
| `AppInstances/GlobalApp.lean` | the special case where every node is in the global app |
| `AppInstances/Safety.lean` | the safety claim within a commit (Q36) |
| `AppInstances/AcrossCommits.lean` | the safety claim across commits (Q53): justified creations, positions of nodes |
| `AppInstances/Examples.lean` | auto-merge through the wallet's own contract (rejected) and through a global-app permission (accepted), deck slides 16-17 |

`Validation/`, frozen: validation of the basis by a second, inductive definition (Q45). Not extended to the increments.

| File | Contents | LMD |
|---|---|---|
| `Validation/Inductive.lean` | inductive validity: walk the ledger with a state of created and active contracts | 857-867 |
| `Validation/NodeLevel.lean` | the walk over nodes decides consistency and well-formedness | 438-515 |
| `Validation/InductiveSound.lean` | inductive validity = validity | 853-872 |

An executable checker with examples checked by `decide` existed up to `ce4e81e`. It needs decidable equality on `Value`, which Lean cannot derive for nested inductives, so it was dropped rather than hand-written.

## Notation

| Notation | Meaning | Definition |
|---|---|---|
| `b ⊑ a`, `b ⊏ a` | `b` is a (proper) subaction of `a` (LMD:118); also `∀ b ⊑ a, …` | `Action.Sub`, `Action.ProperSub` |
| `xs =ₛ ys` | same set of parties, as in the Daml-LF spec | `SameParties` |
| `∅` | the empty state | `State.empty` |
| `ctx ⊢[m] s ⟶[a] s'` | action `a` is valid in authorization context `ctx` for model `m`, from state `s` to `s'` | `ActionOk` |
| `ctx ⊢[m] s ⟶*[tx] s'` | the same for the root actions of a transaction | `TxOk` |
| `⊢[m] s ⟹[l] s'` | the same for the commits of a ledger | `LedgerOk` |
| `s ↝[n] s'`, `s ↝*[ns] s'` | node walk: consistency and well-formedness only | `NodeStep`, `NodesOk` |

Judgments are always written in parentheses, e.g. `(s ↝[n] s₁) → (s₁ ↝*[ns] s₂) → (s ↝*[n :: ns] s₂)`, so that their arrows stand apart from implication; the only exception is a hypothesis type such as `(h : s ↝[n] s₁)`.

Node predicates are propositions: `n.IsCreate`, `n.Uses`, `n.Consumes`.

## Modelling choices

- Concrete types: parties are strings, contract IDs are numbers, template and interface IDs are a package ID plus a qualified name, choice IDs are names. Definitions use only equality on parties and contract IDs.
- Values follow the Daml-LF value spec (records, variants, contract IDs, ...). Only the contract model inspects them.
- Sets of parties are lists, read up to membership.
- Exercise and Fetch nodes record the input contract's signatories (Q41) and argument (Q46). Neither LMD nor Canton records the argument on these nodes; with it, actions are self-contained, so a contract model can compute controllers from it, and conformance is checkable action by action (LMD:694-697).
- The ledger is a list of commits, i.e. already linearized (LMD:205; Q42).
- A contract model is a set of actions (LMD:606). Daml code, including the computation of signatories, observers and controllers, is a property of that set; the examples show it for controllers.
- Transaction conformance checks every subaction (Q43).
- Well-formedness (Q44) is a fourth validity condition, for `P` (Q55): every node names a signatory (checkable by every informee), and nodes on contracts signed by `P` agree on template, signatories and argument (checkable by those signatories). Increment 2 adds label agreement for `P`.
- Inductive validity covers validity for all parties only, not for a set of parties `P`.
- Out of scope for now: privacy (informees, witnesses, projections), contract keys, interfaces, causality across synchronizers.

## Results

Increment 2:

- `LLedger.validFor_global_iff`: if every node is in the global app, validity is that of party-level vetting, with each party's vetting state its global-app part. With one shared model, that is the basis (`TimedLedger.validFor_uniform_iff`).
- `LCommit.authority_chain` (safety claim, Q36): in a commit valid for `P`, if a subaction uses the authority of `q ∈ P`, then along the path from where that authority enters (a root action `q` requested, or an Exercise on a contract `q` signed), every action is vetted (by `q` in the global app, for `A` in app `A`), and `q` consented to every crossing between apps.
- `LLedger.ValidFor.created_justified`, `LLedger.ValidFor.authority_justified` (safety across commits, Q53): in a valid ledger, every use of `q`'s authority traces back, through vetted and consented segments, to a commit `q` requested; segments link through contracts `q` signed, and code acting on such a contract runs in the app it was created in.
- `AppInstances/Examples.lean`: auto-merge through the wallet's own contract is well-authorized but not well-composed; through a global-app permission it is well-composed.

Increment 1:

- `Action.AuthCtx.parent`: the authorization context of a consequence is the set of required confirmers of its parent.
- `TimedCommit.authority_through_vetted_code` (safety claim, Q48): in a commit well-vetted for `P`, a party `p ∈ P` in the authorization context of a consequence vetted its parent. So `p`'s authority flows into an action only through code `p` vetted, or, for a root action, because `p` requested the commit.
- `TimedCommit.authority_used_by_vetted_code` (variant, Q51): an action that uses `p`'s authority (`p` is a required authorizer) was vetted by `p`.
- `TimedCommit.authority_chain_through_vetted_code` (strong safety claim, Q51): in a commit well-vetted and well-authorized for `P`, if a subaction `b` uses the authority of `p ∈ P`, that authority enters at a root action `p` requested or at an Exercise on a contract `p` signed, and `p` vetted every action on the path from there down to `b`.
- `TimedLedger.validFor_uniform_iff`: if all parties share one model at all times, validity with well-vetting is today's validity.
- `PartyVetting/Examples.lean`: a version-2 `Settle` that sends Alice's asset to Carol is well-authorized, through Alice's signature on the DvP, but not well-vetted for Alice, who vetted only version 1.

Basis:

- `Action.internallyWellAuthorized_exercise`: an Exercise action is internally well-authorized iff each consequence is well-authorized in the context of the input contract's signatories plus the actors.
- `Ledger.valid_iff`: validity for all parties is consistency, conformance, well-authorization of every commit, and well-formedness.
- `Ledger.validInd_iff` (frozen part): a ledger is inductively valid iff it is valid (for all parties).
- `Basis/Examples.lean`: unauthorized transfer, skip propose-accept, and allocating Carol's asset are not well-authorized; the `Settle` action in the skip-propose-accept example is well-authorized through delegation; the double spend is inconsistent; one leg only does not conform; and naming Alice instead of the controller Carol is well-authorized but does not conform (LMD:843-851).
