#!/usr/bin/env bash
# Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
# SPDX-License-Identifier: Apache-2.0
#
# Publishes npm tarballs, built by Azure Pipelines and uploaded to
# gs://daml-binaries/npm/<version>/, to npmjs.com using trusted publishing (OIDC).
# Called by .github/workflows/npm-publish.yml.
#
# Inputs (environment):
#   VERSION          version to publish, e.g. 3.9.0 or 3.9.0-snapshot.20261215.0.v1234abcd
#   PACKAGES         JSON array: [{"name":"@daml/types","sha256":"<64 hex>"}, ...]
#   DRY_RUN          "true" to pass --dry-run to npm publish (default: false)
#   RELEASE_SHA      (optional) release commit; only logged
#   AZURE_BUILD_ID   (optional) Azure build id; only logged
#   SEMVER           (optional) semver CLI to use (default: semver)
#   NPM_GCS_BASE_URL (optional) for local testing only; never set in the workflow
set -euo pipefail

readonly ALLOWED_PACKAGES=("@daml/types" "@daml/ledger" "@daml/react")
readonly VERSION_RE='^[0-9]+\.[0-9]+\.[0-9]+(-[0-9A-Za-z.-]+)?$'

log() { echo "$*" >&2; }
die() { echo "::error::$*" >&2; exit 1; }

# Prints the dist-tag to publish VERSION with, given the package's current
# dist-tags as a JSON object ({} if the package has no versions).
# "no-downgrade" policy: latest/next never move to a lower version; older
# lines get <base>-<major>.<minor> instead.
choose_dist_tag() {
  local ver="$1" dist_tags="$2" base current major minor
  if [[ "$ver" == *-* ]]; then base=next; else base=latest; fi
  current="$(jq -r --arg b "$base" '.[$b] // empty' <<<"$dist_tags")"
  if [[ -n "$current" ]] && "${SEMVER:-semver}" -p -r "<$current" "$ver" >/dev/null; then
    major="${ver%%.*}"
    minor="${ver#*.}"
    minor="${minor%%.*}"
    echo "$base-$major.$minor"
  else
    echo "$base"
  fi
}

tarball_name() {
  local name="$1" ver="$2"
  echo "$(echo "${name#@}" | tr / -)-${ver}.tgz"
}

npm_integrity() {
  node -e '
    const fs = require("fs"), crypto = require("crypto");
    const h = crypto.createHash("sha512").update(fs.readFileSync(process.argv[1])).digest("base64");
    console.log("sha512-" + h);' "$1"
}

# Runs `npm view ... --json`. Prints the JSON result, or nothing if npm reports
# E404. Fails on any other error.
npm_view_json() {
  local out rc=0
  out="$(npm view "$@" --json 2>/dev/null)" || rc=$?
  if [[ $rc -eq 0 ]]; then
    echo "$out"
  elif [[ "$(jq -r '.error.code? // empty' <<<"$out" 2>/dev/null)" == "E404" ]]; then
    :
  else
    log "$out"
    die "npm view $* failed (exit code $rc)"
  fi
}

validate_inputs() {
  [[ "$VERSION" =~ $VERSION_RE ]] || die "Invalid VERSION: '$VERSION'"
  if [[ -n "${RELEASE_SHA:-}" && ! "$RELEASE_SHA" =~ ^[0-9a-f]{40}$ ]]; then
    die "Invalid RELEASE_SHA: '$RELEASE_SHA'"
  fi
  [[ "$DRY_RUN" == "true" || "$DRY_RUN" == "false" ]] || die "Invalid DRY_RUN: '$DRY_RUN'"
  jq -e '
    type == "array" and length >= 1 and length <= 3
    and all(.[]; type == "object" and (.name | type) == "string" and (.sha256 | type) == "string")
    and (map(.name) | unique | length) == length
  ' <<<"$PACKAGES" >/dev/null 2>&1 \
    || die "PACKAGES must be a JSON array of 1-3 {name, sha256} objects with unique names"
  local name sha a allowed
  while IFS=$'\t' read -r name sha; do
    allowed=false
    for a in "${ALLOWED_PACKAGES[@]}"; do [[ "$name" == "$a" ]] && allowed=true; done
    $allowed || die "Package not allowed: '$name'"
    [[ "$sha" =~ ^[0-9a-f]{64}$ ]] || die "Invalid sha256 for $name: '$sha'"
  done < <(jq -r '.[] | [.name, .sha256] | @tsv' <<<"$PACKAGES")
}

main() {
  : "${VERSION:?VERSION is required}"
  : "${PACKAGES:?PACKAGES is required}"
  DRY_RUN="${DRY_RUN:-false}"
  AZURE_BUILD_ID="${AZURE_BUILD_ID:-manual}"
  local base_url="${NPM_GCS_BASE_URL:-https://storage.googleapis.com/daml-binaries/npm}"
  local summary="${GITHUB_STEP_SUMMARY:-/dev/null}"

  validate_inputs
  log "version=$VERSION release_sha=${RELEASE_SHA:-<unset>} azure_build_id=$AZURE_BUILD_ID dry_run=$DRY_RUN"

  local work_dir
  work_dir="$(mktemp -d)"
  cd "$work_dir"

  local names=() shas=() files=()
  local i name sha file
  while IFS=$'\t' read -r name sha; do
    names+=("$name"); shas+=("$sha")
  done < <(jq -r '.[] | [.name, .sha256] | @tsv' <<<"$PACKAGES")

  # Download and verify all packages before publishing any.
  for i in "${!names[@]}"; do
    name="${names[$i]}"; sha="${shas[$i]}"
    file="$(tarball_name "$name" "$VERSION")"
    files+=("$file")
    log "Downloading $base_url/$VERSION/$file"
    curl -fsSL --retry 5 -o "$file" "$base_url/$VERSION/$file"
    echo "$sha  $file" | sha256sum -c --quiet - || die "sha256 mismatch for $file"
    tar -xOzf "$file" package/package.json \
      | jq -e --arg n "$name" --arg v "$VERSION" '.name == $n and .version == $v' >/dev/null \
      || die "$file: package/package.json does not have name '$name' and version '$VERSION'"
  done

  {
    echo "## npm publish $VERSION"
    echo
    echo "- release_sha: \`${RELEASE_SHA:-unknown}\`"
    echo "- azure_build_id: \`$AZURE_BUILD_ID\`"
    echo "- dry_run: \`$DRY_RUN\`"
    echo
    echo "| package | version | tag | result |"
    echo "|---|---|---|---|"
  } >>"$summary"

  local integrity published dist_tags base current tag result flags
  for i in "${!names[@]}"; do
    name="${names[$i]}"; file="${files[$i]}"
    integrity="$(npm_integrity "$file")"
    published="$(npm_view_json "$name@$VERSION" dist.integrity | jq -r '. // empty')"
    if [[ -n "$published" ]]; then
      if [[ "$published" == "$integrity" ]]; then
        log "$name@$VERSION is already published with identical content; skipping."
        echo "| $name | $VERSION | - | skipped (already published) |" >>"$summary"
        continue
      fi
      die "$name@$VERSION is already published with different content ($published != $integrity)"
    fi

    dist_tags="$(npm_view_json "$name" dist-tags)"
    [[ -n "$dist_tags" ]] || dist_tags='{}'
    if [[ "$VERSION" == *-* ]]; then base=next; else base=latest; fi
    current="$(jq -r --arg b "$base" '.[$b] // "<none>"' <<<"$dist_tags")"
    tag="$(choose_dist_tag "$VERSION" "$dist_tags")"
    log "$name@$VERSION: base=$base current=$current tag=$tag"

    flags=(--access public --tag "$tag")
    if [[ "$DRY_RUN" == "true" ]]; then
      flags+=(--dry-run)
      result="dry-run"
    else
      result="published"
    fi
    npm publish "./$file" "${flags[@]}"
    echo "| $name | $VERSION | $tag (base $base, current $current) | $result |" >>"$summary"
  done
}

if [[ "${BASH_SOURCE[0]}" == "$0" ]]; then
  main "$@"
fi
