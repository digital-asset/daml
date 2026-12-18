#!/usr/bin/env bash
# Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

# Run a Daml package's scripts with `damlc test --transactions-json` (this branch's damlc) and
# write one JSON file per script: the script service's `RunScriptResponse`, with the
# transactions, their `actAs`/`readAs`, structured values, the `trace_log`, and for a failing
# script its error. See README.md.
#   json-run.sh PACKAGE_DIR OUT_DIR [DATA_DEPENDENCY_PACKAGE_DIR...]
# dpm's released stdlib, daml-script and script service do not fit this branch's damlc (LF 2.4,
# interface files), so all three come from this checkout: damlc, `//daml-script/daml:daml-script`
# and the script service jar that the damlc build includes. The packages are copied to a
# temporary directory and built there with those components; the originals are not touched.
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
sdk=$(cd "$here/../../.." && pwd)
pkg=$(cd "$1" && pwd); out=$2; shift 2
export PATH="$HOME/.dpm/bin:$PATH" LANG=en_US.UTF-8

"$sdk/daml-lean/share-bazel-cache.sh"
bb=$(cd "$sdk" && bazel info bazel-bin 2>/dev/null)
# With JSON_RUN_REUSE_BUILD set (check.sh, except --full), reuse the components already built:
# the engine's side does not depend on the generator, which damlc links, so a generator change
# need not relink damlc here; CI builds damlc.
if [ -z "${JSON_RUN_REUSE_BUILD:-}" ] || [ ! -x "$bb/compiler/damlc/damlc" ] ||
   [ ! -f "$bb/daml-script/daml/daml-script.dar" ] || [ ! -f "$bb/compiler/script-service/server/script-service.jar" ]; then
  (cd "$sdk" && bazel build //compiler/damlc:damlc //daml-script/daml:daml-script \
    //compiler/script-service/server:script_service_jar >/dev/null 2>&1) ||
    { echo "json-run.sh: bazel build failed" >&2; exit 1; }
fi
dpmscript=$(ls -d "$HOME"/.dpm/cache/components/daml-script/* | tail -1)

tmp=$(mktemp -d); trap 'rm -rf "${tmp:?}"' EXIT
mkdir -p "$tmp/damlc/damlc-dist-dpm" "$tmp/daml-script"
cp "$(ls "$HOME"/.dpm/cache/components/damlc/*/component.yaml | tail -1)" "$tmp/damlc/"
printf '#!/bin/sh\nexec %s "$@"\n' "$bb/compiler/damlc/damlc" > "$tmp/damlc/damlc-dist-dpm/damlc"
chmod +x "$tmp/damlc/damlc-dist-dpm/damlc"
cp "$dpmscript/daml-script-binary_distribute.jar" "$tmp/daml-script/"
cp "$bb/compiler/script-service/server/script-service.jar" "$tmp/daml-script/"
cp "$bb/daml-script/daml/daml-script.dar" "$tmp/daml-script/daml-script-2.4.dar"
cat > "$tmp/daml-script/component.yaml" <<YAML
apiVersion: digitalasset.com/v1
kind: Component
spec:
  jar-commands:
    - path: daml-script-binary_distribute.jar
      name: script
      desc: Daml Script Binary
  exports:
    dars:
      conflict-strategy: extend
      paths:
        - ./daml-script-2.4.dar
    script-service:
      conflict-strategy: fail
      paths:
        - ./script-service.jar
YAML

# The package and its data dependencies, side by side as under daml/, built in order.
copy() {
  cp -r "$1" "$tmp/ws/"; local d="$tmp/ws/$(basename "$1")"; rm -rf "${d:?}/.daml"
  sed -i '/^sdk-version/d' "$d/daml.yaml"
  printf 'components:\n  - {name: damlc, path: %s}\n  - {name: daml-script, path: %s}\n' \
    "$tmp/damlc" "$tmp/daml-script" >> "$d/daml.yaml"
  echo "$d"
}
mkdir -p "$tmp/ws"
for dep in "$@"; do d=$(copy "$(cd "$dep" && pwd)"); (cd "$d" && dpm build >/dev/null); done
d=$(copy "$pkg")
mkdir -p "$out"; out=$(cd "$out" && pwd)
(cd "$d" && dpm test --transactions-json "$out")
