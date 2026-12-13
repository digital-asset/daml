# Spike: an engine oracle (plan step 0.6)

How to get, from a Daml Script run, the transactions the engine produced.

```sh
export LANG=en_US.UTF-8          # damlc's bundled glibc needs a UTF-8 locale in /usr/lib/locale/locale-archive
dpm test --transactions-output out/tx      # one HTML file per script
python3 -I extract.py out/tx transactions  # the same as text
```

`transactions/` holds the result for the six scripts of `SimpleAsset.daml`: per committed
transaction, the tree of nodes (create, exercise with actor, choice and argument, children),
with consumption, references and disclosure. What it does not give:

- **Failed submissions.** Only committed transactions are listed. A script that expects a failure
  (`tryCommands`) shows the transactions before it; the failure itself and its reason are not
  in the file.
- **Requesters.** A root node shows the acting party (`'Alice' exercises …`), not the set of
  parties the command was submitted as.
- **Stable identifiers.** Party ids carry a random suffix per run (`'Alice-901d787a'`); contract
  ids are positional (`#1:0`). A comparison has to normalise party ids.
- **Structured values.** Arguments are pretty-printed Daml, not a machine format.

Which engine: the Daml Script service of the damlc that `dpm` runs, damlc 3.5.2 from SDK 3.5.8
(`~/.dpm/cache/components/damlc/3.5.2`). Its engine is that of SDK 3.5.x, **not** the Canton
commit the branch pins (`fcef04fb`, Canton 3.9.0-snapshot). To run the pinned engine, run the
scripts with the damlc built from this branch (step 0.5) or against a Canton sandbox of that
version.

**Update (step 1.4).** Two limits are lifted when a script uses `trySubmit` rather than
`tryCommands`: a failed submission is listed (`submissionFailed actAs: {…}`, so its requesters
are known), and the script can `debug` the `SubmitError`, which appears in the file's trace.
`tests/oracle/compare.py` uses both; the gate runs it on
`daml/simple-asset-test/daml/LeanScenarios.daml`.

## JSON output (2026-12-13)

`damlc test --transactions-json DIR`, added on this branch in `compiler/damlc` (about 40
lines), writes one JSON file per script. Each file is the script service's
`RunScriptResponse` (`compiler/script-service/protos/script_service.proto`), which damlc
already received and so far only rendered as HTML. It contains:

- the commits, each with `actAs`, `readAs`, roots and nodes, and structured values;
- each failed `trySubmit` as a `submission_failed` step, with `actAs` and `readAs`;
- `trace_log`, which holds the `debug` output;
- for a script that fails as a whole, its structured error. The HTML output wrote nothing for
  such scripts.

The reason a `trySubmit` failed is still not in the proto (`SubmissionFailed` has no error
field; `TODO[SW] #18032`), so the `debug` trick stays. Making it structured would take a small
change in both canton-private (`IdeLedger.SubmissionFailed`) and daml (proto,
`Conversions.scala`).

`json-run.sh PACKAGE OUT [DEPENDENCY...]` runs it. dpm's released stdlib, daml-script and
script service do not fit this branch's damlc, so the script builds all three from this checkout
and runs `dpm test` with them as local components. All 13 scripts of `simple-asset-test` pass
this way.

Since step 1.8 the gate's comparison (`tests/oracle/compare.py`) reads this JSON. The gate
therefore builds damlc from source, which takes about an hour on a cold cache and minutes on a
warm one. `extract.py` and the HTML route are no longer used.
