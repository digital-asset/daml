# Pure-CEK type safety

Progress and preservation for the pure fragment of the CEK machine, proved in
Coq over the Ott-generated definitions.  Complete: both theorems are `Qed`, and
`Print Assumptions` reports each *Closed under the global context* (no admits,
no axioms).

Files: `coq/core/cek_pure_safety.v` (the theorems), `coq/core/cek_poly.v`
(polymorphism support: realized contexts, rigid constants, substitution algebra,
instantiation).  The statements, with the definitions they use (`is_answer`,
`tD_wf`, `tD_ok`), are in `coq/core/cek_statements.v`; see the README for what
to check and how.

## The theorems
```
Theorem progress     : tD_wf tD -> tD_ok tD -> state_ok tD st -> is_answer st \/ exists st', step st st'.
Theorem preservation : tD_wf tD -> tD_ok tD -> state_ok tD st -> step st st' -> state_ok tD st'.
```
- `is_answer`: a value at halt, an `ask` (resolved by the ledger loop, not
  `step`), or an uncaught throw at halt.
- `tD_wf`: data-type names declared once.  `tD_ok`: the table is constant-free
  and closed (`fsk`, hand-written `ftvD`), implements is closed under requires,
  record fields and variant constructors are distinct.
- Stated relationally on `step`.  `step` is in fact a function
  (`step_deterministic` in `cek_equiv.v`), so this loses nothing.

Machine typing (`spec/mtyping.ott`) exists to state and prove safety; it is
not part of the language definition.

## How polymorphism is handled
Erasure drops `\\al:k.-` and `-@t`, so a source derivation is paired with
runtime data at instances of its types.
- **Realized context `rG`** (typed.ott): the source context interleaved with
  `al := t` entries.  `src(rG)` is the derivation's context, `[rG] t` a runtime
  type.  Every kind binding is instantiated at once by a closed type
  (`env_ok_cons_k`); a closure's captured context re-lists kind bindings at the
  instantiation in force (`env_ok_cons_k_again`, `closenv_ok_kind`).
- **Rigid constants `sk`** (common.ott): the runtime stand-in for an abstract
  type variable; entering `\\al` records `al := sk` fresh.  No source rule
  mentions one, and `tsubst` never touches one.
- **gen**: a value at `[sk/al] t` with `sk` fresh is a value at `forall al. t`.
  Instantiation is the lemma `val_ok_inst`, via the sequential substitution
  lemma `val_ok_seq_mut` (a sequence of closed `(s, sk)` pairs, mutual over the
  value-typing block).  `t <: s` is the slack of halt/klet/kbind.
- Hygiene premises in the source rules: `typ_tlam` `al notin ftv(G)`;
  `typ_tapp` `t1 # t2`; the whole-row `[ </ti//i/> ] # [ </tj//j/> ]` on the
  five table-instantiating rules; constant-free binder types on klet/kbind/clo.

## Settled design decisions
- Payload arguments of update ops are `uv` (any update value); only contract
  ids stay narrowed.
- Under/over-application is untypable (`typ_app` is exact-arity).
- `state_ok_throw` requires a well-typed error (`err_ok`) so a catch can bind
  it; try/catch frames carry the source rule's two premises; the try/catch asks
  resolve to unit.
- `embed_expr` is a thunk capturing its environment, typed as the nullary
  closure at `[rG](Update t)`; `bind x <- embed_expr e` runs the body under a
  run-and-bind frame `krunbind` that consumes `Update t` (EvUpdEmbedExpr).
- `get_time` steps `eval --> ret` like every deferred Update action; it becomes
  an ask only when run through `bind`.
- Kinding premises on the result type of `throw` and `case` and the element
  types of `textmap`/`genmap`: without them `typing_fsk` is false.
- Every list lookup in the spec is snoc-shaped while the dot-form folds are
  cons; the proof bridges them by membership (`In` + `NoDup`), no spec change.

## Spec warts, not fixed
- `eq < uv1 == uv2 ; K >`: the keyword `eq` lexes as nonterminal `e` with index
  `q`, so `state_eq` carries a phantom `e` field (`dummy_e` in the proof).
  Renaming the keyword or dropping `q` fixes it; the proof's `state_eq`
  patterns then lose an argument.
- `from_required_interface` asks: `D[T] implements Iface2 with iImpl` binds an
  unused `iImpl` (existential premise).

## Out of scope
The ledger loop that answers `ask` states.  The executable `stepf`
(`coq/core/cek_step.v`) and its equivalence with `step` (`cek_equiv.v`) are
separate from this proof.
