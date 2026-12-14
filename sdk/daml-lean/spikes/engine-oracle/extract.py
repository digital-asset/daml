# Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

"""Turn the HTML that `dpm test --transactions-output DIR` writes into plain text, one file per script."""
import html, pathlib, re, sys
src, dst = map(pathlib.Path, sys.argv[1:3])
dst.mkdir(parents=True, exist_ok=True)
for f in sorted(src.glob("transaction-*.html")):
    s = f.read_text()
    s = re.sub(r"<br\s*/?>|</(div|tr|li|p)>", "\n", s)
    s = html.unescape(re.sub(r"<[^>]+>", "", s))
    s = re.sub(r"^\S*\.css", "", s, flags=re.M)  # the stylesheet path, printed before the text
    lines = [l.rstrip() for l in s.splitlines() if l.strip()]
    (dst / (f.stem.removeprefix("transaction-") + ".txt")).write_text("\n".join(lines) + "\n")
