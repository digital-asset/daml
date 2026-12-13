"""Compare the Lean ledger model with the engine (plan step 1.4).

Usage: compare.py ORACLE_TXT_DIR LEAN_DIR

ORACLE_TXT_DIR: the engine's transactions, one file per script, as `extract.py` writes them from
`dpm test --transactions-output`. LEAN_DIR: the same scenarios run on the Lean model, in the
normalised form below, as `lake exe daml-lean-tests --oracle LEAN_DIR` writes them. For every
file in LEAN_DIR, the oracle's file of the same name is normalised and the two must be equal.

Normalised form, one line per committed transaction, node or failed submission:
    commit
      create <Module:Entity> sig <parties> arg <value> -> #<n>
      exercise <Choice> on #<n> (<Module:Entity>) by <parties> arg <value>
        ...children, indented by two more
    failed by <parties>: <reason>
Party ids lose their random suffix, parties are sorted, contract ids are numbered in the order
the contracts were created, records are positional, the package is dropped from template ids.
Reasons: authorization, notActive, notFound, notVisible, throw <exception type>; the engine's is
read from the `FAILURE <name>: <error>` lines the scripts trace, in order.
"""
import pathlib, re, sys

PARTY = re.compile(r"'([A-Za-z]+)-[0-9a-f]{8}'")


def split_top(s, sep):
    out, depth, quote, cur = [], 0, False, ""
    i = 0
    while i < len(s):
        c = s[i]
        if quote:
            cur += c
            if c == "\\":
                cur += s[i + 1]; i += 1
            elif c == '"':
                quote = False
        elif c == '"':
            quote = True; cur += c
        elif c in "{[(":
            depth += 1; cur += c
        elif c in "}])":
            depth -= 1; cur += c
        elif depth == 0 and s.startswith(sep, i):
            out.append(cur); cur = ""; i += len(sep); continue
        else:
            cur += c
        i += 1
    out.append(cur)
    return [x.strip() for x in out]


def value(text):
    """A record `f = v; g = w` as `{v; w}`; other values as printed, parties normalised."""
    text = PARTY.sub(r"'\1'", text.strip())
    if not text:
        return "{}"
    fields = split_top(text, "; ")
    if all(re.match(r"^[a-z_][A-Za-z0-9_']* = ", f) for f in fields):
        return "{" + "; ".join(value(f.split(" = ", 1)[1]) for f in fields) + "}"
    return text


def parties(s):
    return ", ".join(sorted(f"'{p}'" for p in re.findall(r"'([A-Za-z]+)(?:-[0-9a-f]{8})?'", s)))


def template(s):
    return s.split("@")[0]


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


STRUCT = re.compile(r"^\s*(TX \d|#\d+:\d+|│|└─>|children:|Active contracts|Return value|Trace:|submissionFailed)")


def normalise(text):
    lines = text.splitlines()
    failures = [reason(m.group(1)) for m in
                (re.search(r'"FAILURE [^:]*: (.*)"$', l) for l in lines) if m]
    out, cids, i = [], {}, 0
    node_id = None
    while i < len(lines):
        l = lines[i]
        if re.match(r"^\s*TX \d", l):
            if i + 1 < len(lines) and "submissionFailed" in lines[i + 1]:
                who = re.search(r"actAs: \{([^}]*)\}", lines[i + 1]).group(1)
                out.append(f"failed by {parties(who)}: {failures.pop(0) if failures else '?'}")
                i += 2; continue
            out.append("commit")
        elif m := re.match(r"^\s*(#\d+:\d+)\s*$", l):
            node_id = m.group(1)
        elif m := re.match(r"^(\s*)└─> (.*)$", l):
            depth = (len(m.group(1)) - 2) // 4 + 1
            head = m.group(2)
            j, val = i + 1, []
            while j < len(lines) and not STRUCT.match(lines[j]):
                if lines[j].strip() != "with":
                    val.append(lines[j].strip())
                j += 1
            v = value(" ".join(val))
            ind = "  " * depth
            if c := re.match(r"^(.*) creates (\S+)$", head):
                cids[node_id] = f"#{len(cids)}"
                out.append(f"{ind}create {template(c.group(2))} sig {parties(c.group(1))} arg {v} -> {cids[node_id]}")
            elif e := re.match(r"^(.*) exercises (\S+) on (#\d+:\d+) \((\S+)\)$", head):
                out.append(f"{ind}exercise {e.group(2)} on {cids.get(e.group(3), e.group(3))} ({template(e.group(4))}) by {parties(e.group(1))} arg {v}")
            else:
                out.append(f"{ind}unknown node: {head}")
            i = j; continue
        i += 1
    return out


def main(oracle_dir, lean_dir):
    ok = True
    files = sorted(pathlib.Path(lean_dir).glob("*.txt"))
    for f in files:
        o = pathlib.Path(oracle_dir) / f.name
        if not o.exists():
            print(f"MISSING in the engine's output: {f.stem}"); ok = False; continue
        want, got = normalise(o.read_text()), f.read_text().splitlines()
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
