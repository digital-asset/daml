#!/usr/bin/env bash
# Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

# In a linked git worktree, use the main worktree's Bazel caches. sdk/.bazelrc keeps the disk and
# repository caches in sdk/.bazel-cache, relative to the checkout, so a new worktree would
# otherwise build damlc cold (about an hour). Does nothing in the main worktree, or when the
# worktree already has sdk/.bazel-cache. Called by generate.sh and tests/oracle/json-run.sh.
set -euo pipefail
sdk=$(cd "$(dirname "$0")/.." && pwd -P)
main=$(git -C "$sdk" worktree list --porcelain | sed -n '1s/^worktree //p')
[ -n "$main" ] && [ "$(cd "$main/sdk" 2>/dev/null && pwd -P)" != "$sdk" ] || exit 0
[ -e "$sdk/.bazel-cache" ] || [ -L "$sdk/.bazel-cache" ] && exit 0
[ -d "$main/sdk/.bazel-cache" ] || exit 0
ln -s "$main/sdk/.bazel-cache" "$sdk/.bazel-cache"
echo "share-bazel-cache.sh: sdk/.bazel-cache -> $main/sdk/.bazel-cache" >&2
