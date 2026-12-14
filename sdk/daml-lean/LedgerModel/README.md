# Lean model of the ledger model

> Copied from `dar-distribution-design`, `lean/`, at commit `02f9ff8`; that
> repository is not public; it is copied under Apache 2.0 with the agreement of its owner, the
> maintainer. Only `Basis/` and `Validation/` were copied; this README is trimmed to
> them. Build with `lake build` from `sdk/daml-lean/`.

A Lean 4 model of the detailed ledger model, written as a basis for checking design changes to it formally.
Source: cf-docs `53f281d`, `docs-main/overview/reference/ledger-model-detailed.mdx`, cited as `LMD:<line>` in the code.

## Files

All under `LedgerModel/`. Each directory has a file of the same name that imports it, e.g. `import LedgerModel.Basis`.

```text
LedgerModel/
  Basis/          the detailed ledger model
  Validation/     frozen: an inductive definition of validity, proved equivalent
```

`Basis/` (about 670 lines):

| File | Contents | LMD |
|---|---|---|
| `Basis/Basic.lean` | parties, contract IDs, template/interface/choice IDs, Daml-LF values | 59-92 |
| `Basis/Structure.lean` | nodes, actions, subactions, transactions, commits, ledgers, execution order | 33-213, 404-436 |
| `Basis/WellFormedness.lean` | nodes on a contract agree on its template, signatories and argument | not in LMD; 65, 614-615 |
| `Basis/Consistency.lean` | internal consistency, consistency | 438-515 |
| `Basis/Conformance.lean` | contract model, conformance | 603-627 |
| `Basis/Authorization.lean` | required authorizers, authorization context, (internal) well-authorization | 701-812 |
| `Basis/Validity.lean` | validity for a set of parties | 853-872 |
| `Basis/Examples.lean` | the LMD integrity examples, as propositions | 243-376, 843-851 |

`Validation/`, frozen: validation of the basis by a second, inductive definition: an independent reading of LMD, close to an operational model.

| File | Contents | LMD |
|---|---|---|
| `Validation/Inductive.lean` | inductive validity: walk the ledger with a state of created and active contracts | 857-867 |
| `Validation/NodeLevel.lean` | the walk over nodes decides consistency and well-formedness | 438-515 |
| `Validation/InductiveSound.lean` | inductive validity = validity | 853-872 |

An executable checker with examples checked by `decide` existed in the original repository. It needs decidable equality on `Value`, which Lean cannot derive for nested inductives, so it was dropped rather than hand-written.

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
- Exercise and Fetch nodes record the input contract's signatories, as Canton does: the authorization context of the consequences needs them (LMD:751). They also record its argument. Neither LMD nor Canton records the argument on these nodes; with it, actions are self-contained, so a contract model can compute controllers from it, and conformance is checkable action by action (LMD:694-697).
- The ledger is a list of commits, i.e. already linearized (LMD:205), which LMD allows up to its section on causality.
- A contract model is a set of actions (LMD:606). Daml code, including the computation of signatories, observers and controllers, is a property of that set; the examples show it for controllers.
- Transaction conformance checks every subaction, not only the root actions (LMD:620); for Daml models the two agree, as they are closed under subactions (LMD:635).
- Well-formedness is a fourth validity condition, for `P`. Without it, nodes on one contract could disagree on its template and signatories, and "contracts signed by `P`" (LMD:861) would be ill-defined. It requires: every node names a signatory (checkable by every informee), and nodes on contracts signed by `P` agree on template, signatories and argument (checkable by those signatories).
- Inductive validity covers validity for all parties only, not for a set of parties `P`.
- Out of scope for now: privacy (informees, witnesses, projections), contract keys, interfaces, causality across synchronizers.

## Results

Basis:

- `Action.internallyWellAuthorized_exercise`: an Exercise action is internally well-authorized iff each consequence is well-authorized in the context of the input contract's signatories plus the actors.
- `Ledger.valid_iff`: validity for all parties is consistency, conformance, well-authorization of every commit, and well-formedness.
- `Ledger.validInd_iff` (frozen part): a ledger is inductively valid iff it is valid (for all parties).
- `Basis/Examples.lean`: unauthorized transfer, skip propose-accept, and allocating Carol's asset are not well-authorized; the `Settle` action in the skip-propose-accept example is well-authorized through delegation; the double spend is inconsistent; one leg only does not conform; and naming Alice instead of the controller Carol is well-authorized but does not conform (LMD:843-851).
