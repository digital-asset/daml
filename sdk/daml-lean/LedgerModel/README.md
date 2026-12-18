# Lean model of the ledger model

> Copied from `dar-distribution-design`, `lean/`, at commit `f8614a5`; that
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

`Basis/` (about 1000 lines with proofs):

| File | Contents | LMD |
|---|---|---|
| `Basis/Basic.lean` | parties, contract IDs, template/interface/choice IDs, Daml-LF values | 59-92 |
| `Basis/Structure.lean` | nodes, actions, subactions, transactions, commits, ledgers, execution order | 33-213, 404-436 |
| `Basis/WellFormedness.lean` | authenticated contract IDs: a contract binding, and nodes record the data their contract ID binds | not in LMD; 65, 614-615 |
| `Basis/Consistency.lean` | internal consistency, consistency | 438-515 |
| `Basis/Conformance.lean` | contract model, conformance | 603-627 |
| `Basis/Authorization.lean` | required authorizers, authorization context, (internal) well-authorization | 701-812 |
| `Basis/Validity.lean` | validity for a set of parties | 853-872 |
| `Basis/Privacy.lean` | informees, projection of actions, transactions and ledgers | 918-1044 |
| `Basis/ConsistencyProjection.lean` | consistency and projection: preservation for stakeholders, reflection for signatories | 517-602 |
| `Basis/Examples.lean` | the LMD integrity examples, as propositions; projections of the DvP settlement; reflection needs a signatory (`Present`) | 243-376, 553-595, 843-851, 969-1013 |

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
- Exercise and Fetch nodes record the input contract's signatories, as Canton does: the authorization context of the consequences needs them (LMD:751). They also record its observers, which projection needs (LMD:939), and its argument. Neither LMD nor Canton records the argument on these nodes; with it, actions are self-contained, so a contract model can compute controllers from it, and conformance is checkable action by action (LMD:694-697).
- The ledger is a list of commits, i.e. already linearized (LMD:205), which LMD allows up to its section on causality.
- A contract model is a set of actions (LMD:606). Daml code, including the computation of signatories, observers and controllers, is a property of that set; the examples show it for controllers.
- Transaction conformance checks every subaction, not only the root actions (LMD:620); for Daml models the two agree, as they are closed under subactions (LMD:635).
- Well-formedness is a fourth validity condition, for `P`, relative to a contract binding that models authenticated contract IDs: every node names a signatory; every Create records the data its contract ID binds, by construction; every other node with an informee in `P` does so too, checked by those informees from the node alone. Agreement between nodes on a contract follows. The frozen inductive validity checks agreement instead, so it equals validity for some binding.
- Inductive validity covers validity for all parties only, not for a set of parties `P`.
- Privacy: informees and projections as in LMD. Witnesses are not defined: they are per node position, and LMD's characterization of projection by witnesses (LMD:1007) is covered by `Transaction.mem_project` and `Transaction.sub_project`.
- Out of scope for now: contract keys, interfaces, causality across synchronizers.

## Results

Basis:

- `Action.internallyWellAuthorized_exercise`: an Exercise action is internally well-authorized iff each consequence is well-authorized in the context of the input contract's signatories plus the actors.
- `Transaction.project_absorb` (LMD:1009): projecting to `Q ⊇ P` and then to `P` is projecting to `P`.
- `Transaction.mem_project`, `Transaction.sub_project`: the root actions of a projection to `P` are subactions with an informee in `P`, and every subaction with an informee in `P` is part of the projection.
- `Transaction.project_internallyConsistentFor`, `Ledger.project_internallyConsistentFor` (LMD:523, 538): projections preserve internal consistency, for every contract.
- `Transaction.project_consistentFor`, `Ledger.project_consistentFor_of_stakeholder` (preservation, LMD:528-541): projecting to `P` preserves consistency for a contract with a stakeholder in `P`.
- `Transaction.consistentFor_of_project`, `Ledger.consistentFor_of_project_of_signatory` (reflection, LMD:547-551): if the projection to `P` is consistent for a contract with a signatory in `P`, so is the ledger, provided every node on the contract records the data its ID binds (authenticated contract IDs). The core form needs only that every node on the contract has an informee in `P`; with it, the projection is internally consistent iff the original is (`Transaction.internallyConsistentFor_iff_project`).
- `Ledger.valid_iff`: validity for all parties is consistency, conformance, well-authorization of every commit, and well-formedness.
- `Ledger.validInd_iff` (frozen part): a ledger is inductively valid iff it is valid (for all parties) for some contract binding.
- `Basis/Examples.lean`: unauthorized transfer, skip propose-accept, and allocating Carol's asset are not well-authorized; the `Settle` action in the skip-propose-accept example is well-authorized through delegation; the double spend is inconsistent; one leg only does not conform; and naming Alice instead of the controller Carol is well-authorized but does not conform (LMD:843-851). The `Present` example (LMD:553-595) is the negative test for reflection: Alice is a stakeholder but not a signatory of #1, her projection is consistent for #1 and the ledger is not; the Bank, a signatory, sees the violation in its projection.
