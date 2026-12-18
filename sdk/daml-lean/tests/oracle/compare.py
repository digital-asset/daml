# Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

"""Compare the Lean ledger model with the engine (plan step 1.4; JSON since step 1.8).

Usage: compare.py ENGINE_JSON_DIR LEAN_DIR

ENGINE_JSON_DIR: one `transaction-<script>.json` per script, the script service's
`RunScriptResponse` as `damlc test --transactions-json` writes it
(`json-run.sh`). LEAN_DIR: the same scenarios run on the Lean model, in
the normalised form below, as `lake exe daml-lean-tests --oracle LEAN_DIR` writes them. For
every file in LEAN_DIR, the engine's run of the same name is normalised and the two must be
equal.

Normalised form, one line per committed transaction, node or failed submission:
    commit
      create <Module:Entity> sig <parties> obs <parties> arg <value> -> #<n>
      exercise <consuming|nonconsuming> <Choice> on #<n> (<Module:Entity>) by <parties> arg <value> -> <value>
        ...children, indented by two more
      fetch #<n> (<Module:Entity>) by <parties>
    failed by <parties>: <reason>
Party ids lose their random suffix, parties are sorted, contract ids are numbered in the order
the contracts were created, records are positional, the package is dropped from template ids.
`obs` is the stakeholders that are not signatories. A failed submission names its `actAs`.
Reasons: authorization, notActive, notFound, notVisible, throw <exception type>. The script
service does not report why a `trySubmit` failed, so the engine's reason is read from the
`FAILURE <name>: <error>` lines the scripts trace, in order.
"""
import json, pathlib, re, sys


def party(p):
    return re.sub(r"-[0-9a-f]{8}$", "", p["party"] if isinstance(p, dict) else p)


def parties(ps):
    return ", ".join(sorted(f"'{party(p)}'" for p in ps))


class Run:
    def __init__(self, result):
        self.nodes = {n["node_id"]["id"]: n["node"] for n in result.get("nodes", [])}
        self.cids = {}

    def cid(self, c):
        return f"#{self.cids[c]}" if c in self.cids else c

    def value(self, v):
        s = v["Sum"]
        (k, x), = s.items()
        if k == "record":
            return "{" + "; ".join(self.value(f["value"]) for f in x.get("fields", [])) + "}"
        if k == "party":
            return f"'{party(x)}'"
        if k == "text":
            return json.dumps(x, ensure_ascii=False)
        if k == "contract_id":
            return self.cid(x)
        if k == "unit":
            return "{}"
        if k == "bool":
            return "true" if x else "false"
        if k == "int64":
            return str(x)
        if k == "list":
            return "[" + ", ".join(self.value(e) for e in x.get("elements", [])) + "]"
        if k == "optional":
            return "None" if not x.get("value") else "Some " + self.value(x["value"])
        return f"<{k}>"

    def node(self, nid, depth):
        ind = "  " * depth
        n = self.nodes[nid]
        if "create" in n:
            c = n["create"]
            cid = c["contract_id"]
            self.cids[cid] = len(self.cids)
            sig = [party(p) for p in c["signatories"]]
            obs = [p for p in c["stakeholders"] if party(p) not in sig]
            ti = c["thin_contract_instance"]
            return [f"{ind}create {ti['template_id']['name']} sig {parties(c['signatories'])} "
                    f"obs {parties(obs)} arg {self.value(ti['value'])} -> {self.cid(cid)}"]
        if "exercise" in n:
            e = n["exercise"]
            kind = "consuming" if e.get("consuming") else "nonconsuming"
            head = (f"{ind}exercise {kind} {e['choice_id']} on {self.cid(e['target_contract_id'])} "
                    f"({e['template_id']['name']}) by {parties(e['acting_parties'])} "
                    f"arg {self.value(e['chosen_value'])}")
            children = [l for ch in e.get("children", []) for l in self.node(ch["id"], depth + 1)]
            # The result can name contracts the children create.
            result = self.value(e["exercise_result"]) if e.get("exercise_result") else "?"
            return [f"{head} -> {result}"] + children
        if "fetch" in n:
            f = n["fetch"]
            return [f"{ind}fetch {self.cid(f['contract_id'])} ({f['template_id']['name']}) "
                    f"by {parties(f.get('acting_parties', []))}"]
        return [f"{ind}unknown node: {list(n)}"]


def reason(err):
    if err.startswith("Authorization failure"):
        return "authorization"
    for k in ("NotActive", "NotVisible"):
        if k in err:
            return k[0].lower() + k[1:]
    if "Could not find contract" in err:
        return "notFound"
    m = re.search(r"UNHANDLED_EXCEPTION/([A-Za-z0-9_.:]+)", err)
    if m:
        return "throw " + m.group(1)
    return "other: " + err[:80]


def normalise(response):
    if "result" not in response:
        return [f"script failed: {json.dumps(response)[:200]}"]
    result = response["result"]
    # `debug` shows the message, so it arrives in quotes.
    failures = [reason(m.group(1)) for m in
                (re.match(r'^"FAILURE [^:]*: (.*)"$', t.get("message", ""))
                 for t in result.get("trace_log", [])) if m]
    run, out = Run(result), []
    for step in result.get("script_steps", []):
        s = step["step"]
        if "commit" in s:
            out.append("commit")
            for root in s["commit"]["tx"].get("roots", []):
                out += run.node(root["id"], 1)
        elif "submission_failed" in s:
            out.append(f"failed by {parties(s['submission_failed'].get('actAs', []))}: "
                       f"{failures.pop(0) if failures else '?'}")
    return out


def main(engine_dir, lean_dir):
    ok = True
    files = sorted(pathlib.Path(lean_dir).glob("*.txt"))
    for f in files:
        o = pathlib.Path(engine_dir) / f"transaction-{f.stem}.json"
        if not o.exists():
            print(f"MISSING in the engine's output: {f.stem}"); ok = False; continue
        want = normalise(json.loads(o.read_text())["response"])
        got = f.read_text().splitlines()
        if want == got:
            print(f"same: {f.stem}")
        else:
            ok = False
            print(f"DIFFERENT: {f.stem}\n  engine:\n" + "\n".join("    " + x for x in want) +
                  "\n  lean:\n" + "\n".join("    " + x for x in got))
    print(f"{len(files)} scenarios compared" + ("" if ok else "; SOME DIFFER"))
    return 0 if ok and files else 1


if __name__ == "__main__":
    sys.exit(main(*sys.argv[1:3]))
