# Connecting the running engine to the Lean proofs

> **A research note, not part of the plan.** Nothing in `docs/lf-embedding/` depends on it, and
> no step of `plan.md` acts on it. Agents working on the plan: do not act on this note either.
> Written 2026-12-13 from a review of the Canton engine, the LF spec in progress, the branch's
> Lean code and the published prior art. Its main route asks what would become possible if
> Canton's engine were to move to Rust; it does not assume that it will. For an engine that
> stays on the JVM, see "Alternatives considered".

## The gap

The proofs are about the Lean generated from a DAR, the hand-written builtins, and the Lean
ledger model. What runs is Canton's Daml-LF engine: Speedy and the transaction builder in
Canton's `community/daml-lf`, about 50k lines of Scala 2.13. Today two things connect
them. The Lean definitions cite the engine code they follow. Daml Script runs are compared node
by node with the engine (`tests/oracle/`). That gives confidence in the model, but it is not
evidence about the engine.

## The LF spec in progress

[digital-asset/daml#23678](https://github.com/digital-asset/daml/pull/23678) ("lf spec: pure
fragment", open, last updated 2026-12-02) specifies the lower level that Daml Gas is to build
on. Its `spec/README.md` is the entry point. Written in Ott, it defines:

- a typed source language: System F-style polymorphism with kinds, records, variants, enums,
  templates and interfaces, updates and exceptions;
- its type erasure;
- a CEK machine over the erased terms.

From this, Ott generates Rocq 9.1 definitions. Proved in Rocq, without axioms: progress,
preservation and safety for machine states typed against the source types, and that an
executable `stepf` coincides with the step relation, so the machine is deterministic. The
statements and the definitions they use are hand-checked; the proof scripts and `stepf` are
AI-generated.

It covers the pure fragment only; updates are announced to follow. The machine stops in an
`ask` state for everything outside the pure fragment: ledger operations, top-level definitions,
interface methods, builtins and try/catch. An outer ledger loop answers these and is not part
of the spec. That is the split Canton's engine already has: `Speedy.CmdMachine` asks
`Question`s, and `TransactionConductor` holds the ledger state and applies the `Question.Cmd`s
(create, fetch or exercise a template or interface, key lookups, external calls, time, try
scopes). The spec has no gas yet. The gas work in Canton (`speedy/gas/GasMeter.scala`) charges per step of Speedy's machine.

## Target picture, if the engine were written in Rust

One executable semantics `S` sits in the middle, and everything is tied to it:

```
 package proofs ──(a)── S: CEK machine + ledger loop, with gas ──(c)── Rust engine ── Canton
                            │
                           (b)
                            │
                       LedgerModel (validity of ledgers)
```

- **`S`** is the CEK machine of the LF spec, extended by the ledger loop that answers its asks
  (builtins, authorization, consumption, rollback, transaction building) and by gas charged per
  machine step.
- **(a) Package proofs to `S`.** For each package, check that the generated shallow Lean
  agrees with `S` on the exact bytes of the DAR; see the next section. This takes the
  generator out of the trusted base.
- **(b) `S` to `LedgerModel`.** Prove once, for all contract code, that every ledger `S` can
  reach is valid. The plan already contains this theorem for its own model; with `S` it
  covers the engine's semantics.
- **(c) `S` to the engine.** An engine written in safe Rust that fits Aeneas could be
  translated by Aeneas into pure Lean, or Rocq; prove that this translation refines `S`, function by
  function. The spec's `stepf` is a natural target for the machine's step. Differential
  testing between the Rust engine and `S` would run from the first day (generated LF programs, the
  engine's test suites, re-interpretation of DevNet and MainNet transactions), so the proofs
  can follow. Cedar took the same approach (Lean model, proofs, millions of differential tests
  a night against the production code) and found 25 bugs before release.
- **Into Canton.** Such an engine could run in the JVM as Wasm through Chicory, which compiles
  Wasm ahead of time to JVM bytecode without JNI, or natively through JNI, first in shadow mode
  next to Speedy. The same Wasm module could let wallets re-interpret a prepared transaction
  before signing.

## Proofs about the bytes that ship

Link (a) can make the theorems hold for the bytes Canton loads, while the proofs stay on the
generated shallow Lean, with its types and `vcgen`. The generator stays, but its output is
checked rather than trusted. Three links:

1. **Bytes to AST.** A decoder written in Lean is part of `S`, and the Rust engine's decoder
   refines it like the rest of the engine. The generator also emits the package's AST as a Lean
   term `pkg`. Check `decode bytes = pkg` once per DAR, and with `sha256 bytes = pkgId` the
   result is tied to the package id that participants vet.
2. **AST to shallow Lean.** Write `denote : Expr → Env → M Value`, a definitional interpreter
   in the failure monad of the shallow embedding, and prove once that it agrees with the CEK
   machine. Then, for each function, prove `denote pkg f = generated f` automatically by
   unfolding: translation validation of the generator.
3. **Shallow Lean to properties.** The proofs, unchanged.

Proving properties directly against `denote pkg`, with no shallow code, was considered and set
aside. The AST has to be emitted as a Lean term anyway, because the kernel cannot decode a large
DAR. Specs over untyped `Value` trees read worse, and typed views of them would need a generator
again. Unfolding the interpreter in every proof is slower and more fragile than unfolding it once
per function in a mechanical check.

Links 1 and 2 are needed only for released DARs. In development the generator can stay trusted,
backed by differential testing. If they turn out too slow, that is the fallback, and nothing in
the proofs changes.

## Order

The ledger loop first. It is small, the most safety-critical part, and closest to
`LedgerModel` (`Validation/Inductive` already walks a ledger operationally). On the Rust route it
would also test Aeneas on our kind of code cheaply. The machine follows once the spec covers updates and gas.

## Known

- The split into machine and ledger loop exists in Canton (`TransactionConductor.scala`,
  `SResult.scala`) and in the LF spec (`ask` states). The engine has a gas meter.
- The pure fragment of the machine is specified and proved type-safe and deterministic, in
  Rocq.
- Aeneas produces Lean (and Rocq) from safe Rust and is used in production verification:
  Microsoft's SymCrypt (SHA-3, ML-KEM). hax's Lean backend now goes through Aeneas as well.
- Rust to Wasm is mature. Chicory runs Wasm on the JVM in pure Java, reached 1.0 and
  continues as Endive under the Bytecode Alliance. Canton targets Java 17, which Chicory
  supports.
- Differential testing against a Lean model works at industrial scale (Cedar).
- A Lean formalisation of the ledger model is on this branch (`LedgerModel/`).

## Not known

- **Rocq or Lean for `S`.** The spec is Rocq; the package proofs and `LedgerModel` are Lean.
  Ott documents no Lean backend. The options are a Lean backend for Ott, translating the
  generated definitions, or maintaining `S` in both provers, checked against each other by
  differential testing of `stepf` and a Lean interpreter. Link (a) wants `S` in Lean; link (c)
  works with either, through Aeneas.
- **The update fragment, the ledger loop and gas** are not yet specified. How the asks are
  answered, and at which granularity gas is charged, decides the shape of `S`. Gas equality
  between the Rust engine and `S` can be proved only if gas is defined per machine step, never
  per Wasm or JVM step.
- **The relation of the spec's machine to Speedy**, which compiles LF to its own closure-converted
  `SExpr` before running it, is not stated anywhere.
- **Aeneas at the scale of an interpreter.** Closures and function pointers are still work in
  progress, there is no `unsafe`, nested loops are partly supported, and `Rc`, hash maps and big
  integers need opaque models with specs. The effort to maintain the proofs as the Rust changes
  is not measured; agents are assumed to carry most of it.
- **The cost of links 1 and 2** at Amulet's size. Checking `decode bytes = pkg` may need
  `native_decide`, which adds Lean's compiler to the trusted base. Unfolding `denote` per
  function may be slow, especially through definition lookups and type-class dictionaries.
  `denote` needs general recursion (`partial_fixpoint`), and the machine's safety needs the
  package to be well typed, so a type checker in Lean, or trust in Canton's validation.
- **Performance and the boundary.** The speed of a Rust engine compiled to Wasm and run under
  Chicory, compared with Speedy, is unknown. So is the cost of converting values at every
  answered ask. The `Question` protocol is `private[lf]` today, not a stable interface between
  languages.
- **Outside `S`:** decoding DARs, the LF type checker, translating Ledger API values,
  serialization, hashing and contract-id derivation, and Canton's conformance check. Each needs
  its own treatment or stays trusted.
- **Coverage of `S`:** upgrades (the view of contracts at a chosen version), contract keys,
  ledger time, rollback and privacy, as in the plan's open risks.

## Alternatives considered

- **Verifying the Scala engine directly.** No tool translates Scala to Lean. Stainless proves
  with SMT solvers, is not connected to Lean, and supports only Scala 3. Hand-written Lean
  mirrors of single Scala components, checked by differential testing, give evidence but no
  proof.
- **Lean as the production code.** Lean compiles to C, then to Wasm and runs under Chicory;
  Wasm is not officially supported by Lean, and the Emscripten build has known limits. Or a new
  Scala code generator from Lean's LCNF, on the model of Isabelle's generator for Scala; no
  prior art exists for Lean. Either way the spec is the code, so there is no refinement proof,
  but both lock the engine into the JVM or Lean's runtime. The better choice if Canton stays on
  the JVM.
- **Corten** (Rust semantics with a weakest-precondition logic, September 2026) works in Rocq.
  It is a candidate for link (c) only if `S` stays in Rocq.

## Sources

- LF spec: [digital-asset/daml#23678](https://github.com/digital-asset/daml/pull/23678),
  [Ott](https://github.com/ott-lang/ott)
- Cedar: [How We Built Cedar](https://arxiv.org/abs/2407.01688),
  [Lean into verified software development](https://aws.amazon.com/blogs/opensource/lean-into-verified-software-development)
- [Aeneas](https://github.com/AeneasVerif/aeneas),
  [SymCrypt with Aeneas](https://www.microsoft.com/en-us/research/?p=1178355),
  [hax](https://github.com/cryspen/hax),
  [Rust-to-Lean experience report](https://arxiv.org/abs/2605.30106)
- [Corten](https://arxiv.org/abs/2609.04372)
- [Chicory](https://github.com/dylibso/chicory),
  [Endive](https://bytecodealliance.org/articles/endive-and-the-next-chapter-of-webassembly-on-the-jvm)
- [Stainless](https://github.com/epfl-lara/stainless),
  [Isabelle code generation](https://isabelle.in.tum.de/dist/Isabelle2025/doc/codegen.pdf),
  [Lean on Wasm (Zulip)](https://leanprover-community.github.io/archive/stream/270676-lean4/topic/wasm.20build.html)
