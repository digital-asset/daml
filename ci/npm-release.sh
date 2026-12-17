#!/usr/bin/env bash
# Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
# SPDX-License-Identifier: Apache-2.0
#
# Helper for publishing npm packages from Azure Pipelines via the GitHub Actions
# workflow .github/workflows/npm-publish.yml (npm trusted publishing).
#
# THIS FILE IS DUPLICATED BYTE-IDENTICALLY on `main` (used for nightlies) and
# on `release-trigger` (used for releases). Keep both copies in sync.
#
# Jobs copy this script to $(Agent.TempDirectory) before checking out the
# release commit, since older release branches don't have it.
#
# Usage:
#   npm-release.sh pack <release_tag> <out_dir>
#       Run from the sdk/ directory of the release commit. Builds the npm
#       packages with $BAZEL (default: bazel) and $BAZEL_FLAGS, and writes
#       deterministic npm tarballs plus order.txt to <out_dir>.
#   npm-release.sh payload <release_tag> <release_sha> <azure_build_id> <dir>
#       Prints the repository_dispatch JSON for the tarballs in <dir>.
#   npm-release.sh verify-upload <release_tag> <dir>
#       Checks that the public GCS copies of the tarballs in <dir> are identical.
#   npm-release.sh dispatch-and-wait <payload.json>
#       Triggers the GitHub Actions workflow and waits for its run to succeed.
#       Auth: $GITHUB_DISPATCH_TOKEN if set, otherwise the full header line in
#       $GH_AUTH_HEADER (e.g. from get_gh_auth_header in ci/bash-lib.yml).
#   npm-release.sh dry-run <release_tag> <release_sha> <azure_build_id> <dir>
#       Prints what would be uploaded and dispatched. No network writes.
set -euo pipefail

readonly GCS_BUCKET="gs://daml-binaries/npm"
readonly GCS_PUBLIC_URL="https://storage.googleapis.com/daml-binaries/npm"
readonly GITHUB_API="https://api.github.com/repos/digital-asset/daml"
readonly WORKFLOW="npm-publish.yml"
readonly VERSION_RE='^[0-9]+\.[0-9]+\.[0-9]+(-[0-9A-Za-z.-]+)?$'
# Must match the allow-list in .github/scripts/npm-publish-from-gcs.sh.
readonly ALLOWED_PACKAGES=("@daml/types" "@daml/ledger" "@daml/react")
POLL_INTERVAL="${NPM_RELEASE_POLL_INTERVAL:-20}"

log() { echo "$*" >&2; }
die() { echo "##vso[task.logissue type=error]npm-release.sh: $*" >&2; exit 1; }

tarball_name() {
  echo "$(echo "${1#@}" | tr / -)-${2}.tgz"
}

check_version() {
  [[ "$1" =~ $VERSION_RE ]] || die "invalid release tag: '$1'"
}

check_allowed() {
  local a
  for a in "${ALLOWED_PACKAGES[@]}"; do [[ "$1" == "$a" ]] && return 0; done
  die "package not allowed: '$1'"
}

# Prints the package names in <dir>/order.txt after validating them.
read_order() {
  local dir="$1" name n=0
  local -A seen=()
  [[ -f "$dir/order.txt" ]] || die "$dir/order.txt not found"
  while IFS= read -r name; do
    check_allowed "$name"
    [[ -z "${seen[$name]:-}" ]] || die "duplicate package in order.txt: $name"
    seen[$name]=1
    n=$((n + 1))
    echo "$name"
  done <"$dir/order.txt"
  [[ $n -ge 1 && $n -le 3 ]] || die "expected 1 to 3 packages in order.txt, found $n"
}

cmd_pack() {
  [[ $# -eq 2 ]] || die "usage: pack <release_tag> <out_dir>"
  local release_tag="$1" out_dir="$2"
  local bazel="${BAZEL:-bazel}"
  check_version "$release_tag"
  [[ "${DAML_SDK_RELEASE_VERSION:-}" == "$release_tag" ]] \
    || die "DAML_SDK_RELEASE_VERSION ('${DAML_SDK_RELEASE_VERSION:-}') must equal the release tag ('$release_tag')"

  local -a candidates=(
    "language-support/js/daml-types:@daml/types"
    "language-support/ts/daml-types:@daml/types"
    "language-support/ts/daml-ledger:@daml/ledger"
    "language-support/ts/daml-react:@daml/react"
  )
  local -a found=() targets=()
  local c
  for c in "${candidates[@]}"; do
    if $bazel query "//${c%%:*}:npm_package" >/dev/null 2>&1; then
      found+=("$c")
      targets+=("//${c%%:*}:npm_package")
    fi
  done
  case "${found[*]:-}" in
    "language-support/js/daml-types:@daml/types") ;;
    "language-support/ts/daml-types:@daml/types language-support/ts/daml-ledger:@daml/ledger language-support/ts/daml-react:@daml/react") ;;
    *) die "unexpected set of npm_package targets: '${found[*]:-}'" ;;
  esac

  log "Building ${targets[*]}"
  # shellcheck disable=SC2086 # BAZEL_FLAGS is a list of flags.
  $bazel build ${BAZEL_FLAGS:-} "${targets[@]}"

  mkdir -p "$out_dir"
  : >"$out_dir/order.txt"
  local path name dir out
  for c in "${found[@]}"; do
    path="${c%%:*}"
    name="${c#*:}"
    dir="bazel-bin/$path/npm_package"
    [[ "$(jq -r .name "$dir/package.json")" == "$name" ]] \
      || die "$dir/package.json: expected name '$name'"
    [[ "$(jq -r .version "$dir/package.json")" == "$release_tag" ]] \
      || die "$dir/package.json: expected version '$release_tag'"
    out="$out_dir/$(tarball_name "$name" "$release_tag")"
    # npm tarball layout (everything under package/), deterministic so that
    # re-runs produce identical bytes. The mtime is the one `npm pack` uses.
    tar --create --dereference --hard-dereference --sort=name --owner=0 --group=0 --numeric-owner \
        --mtime='1985-10-26 08:15:00 UTC' --mode='a+rX,u+w,go-w' \
        --transform='s,^\.,package,' -C "$dir" . | gzip -n >"$out"
    tar -tzf "$out" | grep -qx 'package/package.json' \
      || die "$out does not contain package/package.json"
    echo "$name" >>"$out_dir/order.txt"
    log "Packed $name -> $out ($(sha256sum "$out" | cut -d' ' -f1))"
  done
}

cmd_payload() {
  [[ $# -eq 4 ]] || die "usage: payload <release_tag> <release_sha> <azure_build_id> <dir>"
  local release_tag="$1" release_sha="$2" azure_build_id="$3" dir="$4"
  check_version "$release_tag"
  [[ "$release_sha" =~ ^[0-9a-f]{40}$ ]] || die "invalid release sha: '$release_sha'"
  [[ "$azure_build_id" =~ ^[0-9A-Za-z._-]+$ ]] || die "invalid azure build id: '$azure_build_id'"
  local names name file sha packages='[]'
  names="$(read_order "$dir")"
  while IFS= read -r name; do
    file="$dir/$(tarball_name "$name" "$release_tag")"
    [[ -f "$file" ]] || die "$file not found"
    sha="$(sha256sum "$file" | cut -d' ' -f1)"
    packages="$(jq -c --arg n "$name" --arg s "$sha" '. + [{name: $n, sha256: $s}]' <<<"$packages")"
  done <<<"$names"
  jq -n --arg v "$release_tag" --arg sha "$release_sha" --arg b "$azure_build_id" --argjson p "$packages" \
    '{event_type: "npm-publish", client_payload: {version: $v, release_sha: $sha, azure_build_id: $b, packages: $p}}'
}

cmd_verify_upload() {
  [[ $# -eq 2 ]] || die "usage: verify-upload <release_tag> <dir>"
  local release_tag="$1" dir="$2" names name file url remote
  check_version "$release_tag"
  names="$(read_order "$dir")"
  while IFS= read -r name; do
    file="$(tarball_name "$name" "$release_tag")"
    url="$GCS_PUBLIC_URL/$release_tag/$file"
    remote="$(curl -fsSL --retry 5 -H 'Cache-Control: no-cache' "$url" | sha256sum | cut -d' ' -f1)"
    [[ "$remote" == "$(sha256sum "$dir/$file" | cut -d' ' -f1)" ]] \
      || die "$url does not match $dir/$file"
    log "Verified $url"
  done <<<"$names"
}

cmd_dispatch_and_wait() {
  [[ $# -eq 1 ]] || die "usage: dispatch-and-wait <payload.json>"
  local payload="$1" auth version build_id title since runs_url
  if [[ -n "${GITHUB_DISPATCH_TOKEN:-}" ]]; then
    auth="Authorization: Bearer $GITHUB_DISPATCH_TOKEN"
  elif [[ -n "${GH_AUTH_HEADER:-}" ]]; then
    auth="$GH_AUTH_HEADER"
  else
    die "neither GITHUB_DISPATCH_TOKEN nor GH_AUTH_HEADER is set"
  fi
  version="$(jq -r .client_payload.version "$payload")"
  build_id="$(jq -r .client_payload.azure_build_id "$payload")"
  title="npm publish $version (azure $build_id)"
  since="$(date -u -d '-2 min' +%Y-%m-%dT%H:%M:%SZ)"

  local code
  code="$(curl -sS -o /dev/stderr -w '%{http_code}' -X POST \
    -H "$auth" -H 'Accept: application/vnd.github+json' \
    --data-binary "@$payload" "$GITHUB_API/dispatches")"
  [[ "$code" == "204" ]] || die "POST /dispatches returned HTTP $code"
  log "Dispatched '$title'"

  runs_url="$GITHUB_API/actions/workflows/$WORKFLOW/runs"
  local start now found_at="" run="" status conclusion url=""
  start="$(date +%s)"
  while true; do
    now="$(date +%s)"
    if run="$(curl -fsS --get -H "$auth" -H 'Accept: application/vnd.github+json' \
        --data-urlencode event=repository_dispatch \
        --data-urlencode "created=>=$since" \
        --data-urlencode per_page=50 "$runs_url" \
      | jq -c --arg t "$title" '[.workflow_runs[] | select(.display_title == $t)] | sort_by(.created_at) | last // empty')"; then
      :
    else
      log "Failed to list workflow runs; retrying"
      run=""
    fi
    if [[ -n "$run" ]]; then
      url="$(jq -r .html_url <<<"$run")"
      [[ -n "$found_at" ]] || { log "GitHub Actions run: $url"; found_at="$now"; }
      status="$(jq -r .status <<<"$run")"
      if [[ "$status" == "completed" ]]; then
        conclusion="$(jq -r .conclusion <<<"$run")"
        [[ "$conclusion" == "success" ]] || die "GitHub Actions run concluded '$conclusion': $url"
        log "GitHub Actions run succeeded: $url"
        return 0
      fi
      ((now - found_at < 30 * 60)) || die "GitHub Actions run did not complete within 30 minutes: $url"
    else
      ((now - start < 5 * 60)) || die "no GitHub Actions run titled '$title' appeared within 5 minutes"
    fi
    sleep "$POLL_INTERVAL"
  done
}

cmd_dry_run() {
  [[ $# -eq 4 ]] || die "usage: dry-run <release_tag> <release_sha> <azure_build_id> <dir>"
  local release_tag="$1" dir="$4" payload name
  check_version "$release_tag"
  payload="$(cmd_payload "$@")"
  while IFS= read -r name; do
    echo "Would copy: $dir/$(tarball_name "$name" "$release_tag") -> $GCS_BUCKET/$release_tag/"
  done < <(read_order "$dir")
  echo "Would POST to $GITHUB_API/dispatches and wait for the '$WORKFLOW' run:"
  echo "$payload"
}

main() {
  [[ $# -ge 1 ]] || die "usage: npm-release.sh <pack|payload|verify-upload|dispatch-and-wait|dry-run> ..."
  local cmd="$1"
  shift
  case "$cmd" in
    pack) cmd_pack "$@" ;;
    payload) cmd_payload "$@" ;;
    verify-upload) cmd_verify_upload "$@" ;;
    dispatch-and-wait) cmd_dispatch_and_wait "$@" ;;
    dry-run) cmd_dry_run "$@" ;;
    *) die "unknown command: $cmd" ;;
  esac
}

main "$@"
