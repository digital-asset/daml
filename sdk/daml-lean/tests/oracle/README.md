# The engine comparison

The gate (`check.sh`, step 7) runs the scenarios of
`daml/simple-asset-test/daml/LeanScenarios.daml` twice, on the engine and on the Lean model, and
compares the transactions and failures.

- [`json-run.sh`](json-run.sh) `PACKAGE OUT [DEPENDENCY...]` runs a package's scripts with
  `damlc test --transactions-json OUT` and writes one JSON file per script.
- `lake exe daml-lean-tests --oracle DIR` writes the same scenarios, run on the Lean model.
- [`compare.py`](compare.py) normalises both and compares them; its docstring gives the format.

## The engine's JSON

`damlc test --transactions-json DIR` was added on this branch in `compiler/damlc` (about 40
lines). Each file is the script service's `RunScriptResponse`
(`compiler/script-service/protos/script_service.proto`), which damlc already received and so far
only rendered as HTML. It contains:

- the commits, each with `actAs`, `readAs`, roots and nodes, and structured values;
- each failed `trySubmit` as a `submission_failed` step, with `actAs` and `readAs`;
- `trace_log`, which holds the `debug` output;
- for a script that fails as a whole, its structured error.

The reason a `trySubmit` failed is not in the proto (`SubmissionFailed` has no error field;
`TODO[SW] #18032`). The scenarios therefore `debug` the `SubmitError`, and `compare.py` reads it
from the trace. Making it structured would take a small change in both Canton
(`IdeLedger.SubmissionFailed`) and daml (proto, `Conversions.scala`).

Party ids carry a random suffix per run (`'Alice-901d787a'`); `compare.py` strips it.

## Why it builds damlc

dpm's released stdlib, daml-script and script service do not fit this branch's damlc, so
`json-run.sh` builds all three from this checkout and runs `dpm test` with them as local
components. A cold build takes about an hour; a warm one, minutes.
