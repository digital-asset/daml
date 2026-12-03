#!/usr/bin/env bash
# bazel run //:update_rendered -- copy the freshly built PDF and HTML over the
# checked-in spec.pdf / spec.html at the repository root.
set -euo pipefail
pdf=$(realpath "$1") html=$(realpath "$2")
cd "${BUILD_WORKSPACE_DIRECTORY:?run me with bazel run}"
cp "$pdf" spec.pdf && chmod 644 spec.pdf
cp "$html" spec.html && chmod 644 spec.html
echo "updated spec.pdf and spec.html"
