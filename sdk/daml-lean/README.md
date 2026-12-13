# daml-lean

A proof of concept for proving properties of Daml packages in Lean: a generator in damlc that
translates the Daml-LF of a DAR into Lean, the Lean libraries it needs (builtins, a ledger model),
and proofs that small examples refine two abstract models of a token registry, supply and
ownership. The goal, the recommendation and the plan are in
[docs/lf-embedding/START.md](docs/lf-embedding/START.md); the rules for working here are in
[AGENTS.md](AGENTS.md), where the work stands in [JOURNAL.md](JOURNAL.md). Nothing else in the
repository depends on this directory; the Lean side is a Lake package (`lake build`), outside Bazel.
