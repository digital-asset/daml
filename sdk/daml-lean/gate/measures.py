# Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

"""The proof-infrastructure measures of plan step 2.0, printed as Markdown.

Run from sdk/daml-lean after `lake build`:  python3 -I gate/measures.py [--no-time]

- Daml: non-blank, non-comment lines of each vendored package's templates (daml/<pkg>/daml,
  test packages excluded).
- Proof lines: non-blank, non-comment lines of the hand-written Lean, per file. Statements,
  definitions and proofs are counted together; generated files are not counted. The ratio is
  per package: `Proofs/<Package>/` against the package's template lines.
- Effect summaries: the theorems `*_eff` of each `Proofs/*/Effects.lean`, with the number of
  lines of their proof, and whether the standard tactic `daml_eff` alone closes them (a proof of
  one line that starts with `daml_eff`).
- Build time: wall-clock seconds of `lake env lean <file>` per proof module, with its imports
  already built: the time to re-check that one module after a change to it.

What a "refinement case" is, and whether one tactic closes it, is counted by hand in the
journal; see JOURNAL.md, step 2.0.
"""

import re
import subprocess
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent


def code_lines(text: str, lang: str) -> int:
    """Non-blank lines outside comments."""
    n = 0
    depth = 0  # Lean block comments nest
    for line in text.splitlines():
        s = line.strip()
        if lang == "lean":
            out = []
            i = 0
            while i < len(s):
                if s.startswith("/-", i):
                    depth += 1
                    i += 2
                elif depth and s.startswith("-/", i):
                    depth -= 1
                    i += 2
                elif not depth and s.startswith("--", i):
                    break
                else:
                    if not depth:
                        out.append(s[i])
                    i += 1
            s = "".join(out).strip()
        else:
            if s.startswith("--"):
                s = ""
        if s:
            n += 1
    return n


def daml_lines() -> dict:
    res = {}
    for pkg in sorted((ROOT / "daml").iterdir()):
        if not (pkg / "daml.yaml").exists() or pkg.name.endswith("-test"):
            continue
        res[pkg.name] = sum(code_lines(f.read_text(), "daml") for f in (pkg / "daml").rglob("*.daml"))
    return res


def proof_files() -> list:
    return sorted((ROOT / "DamlLean" / "Proofs").rglob("*.lean"))


INFRA = ["DamlLean/LF/Effects.lean", "DamlLean/LF/Run.lean", "DamlLean/LF/Validity.lean",
         "DamlLean/LF/Active.lean", "DamlLean/LF/Contracts.lean", "DamlLean/LF/System.lean",
         "DamlLean/LF/Tactics.lean"]


def package_of(f: Path) -> str:
    """The Daml package a proof file is about: `Proofs/SimpleAsset/…` is `simple-asset`."""
    d = f.relative_to(ROOT / "DamlLean" / "Proofs").parts[0]
    return re.sub(r"(?<=[a-z])(?=[A-Z][a-z])", "-", d).lower()


def effect_summaries(f: Path) -> list:
    """(name, proof lines, closed by daml_eff) for each `theorem *_eff` of the file."""
    lines = f.read_text().splitlines()
    res = []
    i = 0
    while i < len(lines):
        m = re.match(r"(?:@\[[^\]]*\] )?theorem (\w+_eff)\b", lines[i])
        if not m:
            i += 1
            continue
        j = i
        while not lines[j].rstrip().endswith(":= by"):
            j += 1
        k = j + 1
        body = []
        while k < len(lines) and lines[k].startswith("  "):
            body.append(lines[k])
            k += 1
        body = [b for b in body if b.strip() and not b.strip().startswith("--")]
        closed = len(body) == 1 and body[0].strip().startswith("daml_eff")
        res.append((m.group(1), len(body), closed))
        i = k
    return res


def build_time(f: Path) -> float:
    t = time.monotonic()
    r = subprocess.run(["lake", "env", "lean", str(f.relative_to(ROOT))], cwd=ROOT,
                       stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    if r.returncode != 0:
        sys.exit(f"measures.py: lake env lean {f} failed; run lake build first")
    return time.monotonic() - t


def main() -> None:
    timing = "--no-time" not in sys.argv
    daml = daml_lines()
    print("| Daml package | template lines |\n|---|---|")
    for p, n in daml.items():
        print(f"| {p} | {n} |")
    print()
    print("| Hand-written Lean | lines |" + (" check time (s) |" if timing else "") +
          "\n|---|---|" + ("---|" if timing else ""))
    per_pkg = {}
    stdlib = 0
    for f in proof_files() + [ROOT / p for p in INFRA if (ROOT / p).exists()]:
        n = code_lines(f.read_text(), "lean")
        if "Proofs" in f.parts and f.parent.name == "Proofs":
            stdlib += n  # the standard library's link lemmas, not about one package
        elif "Proofs" in f.parts:
            per_pkg[package_of(f)] = per_pkg.get(package_of(f), 0) + n
        t = f" {build_time(f):.1f} |" if timing else ""
        print(f"| {f.relative_to(ROOT)} | {n} |{t}")
    print()
    for pkg, total in per_pkg.items():
        dl = daml[pkg]
        print(f"Proof lines (Proofs/) per line of Daml, {pkg}: {total} / {dl} = {total / dl:.1f}")
    print(f"Standard-library link lemmas (Proofs/Stdlib.lean): {stdlib} lines")
    print()
    print("| Effect summary | proof lines | `daml_eff` alone |\n|---|---|---|")
    closed = count = 0
    for f in proof_files():
        if f.name != "Effects.lean":
            continue
        for name, n, c in effect_summaries(f):
            count += 1
            closed += c
            print(f"| {f.parent.name}.{name} | {n} | {'yes' if c else 'no'} |")
    print()
    print(f"Effect summaries closed by `daml_eff` alone: {closed} of {count}")


if __name__ == "__main__":
    main()
