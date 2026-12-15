# Plan: move npm publishing from Azure Pipelines (token) to GitHub Actions (trusted publishing)

**How to read this document**

- **Part I (sections 1–6)** is for humans. It covers why this is needed, how
  the new setup works, the risks, the PRs to write, and the **manual steps
  with their timing**.
- **Part II (sections 7–10)** is the detailed specification for whoever
  implements the PRs (human or AI agent): verified repo facts, constraints,
  design decisions, and step-by-step work items.

If you hand this to an AI agent, give it the whole document.

**Deadline:** npm turns off token-based publishing in **January 2027** (exact
day not announced). The `@daml/types` cut-over (manual steps up to H6) should
be done **before 2027-01-01**.

---

## Part I — Overview (for humans)

### 1. Context and motivation

SDK snapshots and releases are built on Azure Pipelines. npm packages are
published to npmjs.com with a long-lived granular access token (`NPM_TOKEN`).

npm removes the ability to publish new versions directly with a granular access
token in **January 2027** (<https://docs.npmjs.com/about-access-tokens>, section
"Direct publishing is being deprecated"). After that, a token can only *stage*
a version, and a maintainer must approve it interactively with 2FA. That is not
workable for nightly snapshots.

The only fully automated alternative is **trusted publishing** (OIDC,
<https://docs.npmjs.com/trusted-publishers>). It supports only:

- GitHub Actions on GitHub-hosted runners,
- GitLab.com,
- CircleCI cloud.

Azure Pipelines is not supported, and migrating the whole CI to GitHub Actions
(GHA) is out of scope.

**Chosen design:** Azure keeps building everything. It uploads the built npm
tarball(s) to a new GCS subdirectory and triggers a small GHA workflow on `main`
via `repository_dispatch`. That workflow verifies the tarballs and publishes
them with trusted publishing. Azure waits for the GHA run and fails if it
fails, so the existing Slack alerting keeps working.

```
Azure job (has release code checked out at release_sha)       GitHub Actions (.github/workflows/npm-publish.yml on main)
-------------------------------------------------------       ----------------------------------------------------------
pack:     bazel build <pkg>:npm_package -> <pkg>-<v>.tgz
upload:   gsutil cp -> gs://daml-binaries/npm/<v>/
dispatch: POST /repos/digital-asset/daml/dispatches  ------>  on: repository_dispatch (type npm-publish)
          {version, packages[{name, sha256}],                   curl https://storage.googleapis.com/daml-binaries/npm/<v>/<file>
           release_sha, azure_build_id}                         verify sha256 + package.json name/version
wait:     poll the GHA run by run-name  <---------------------  skip if already on npm with identical integrity
          fail the Azure job if the run fails                   pick dist-tag (no-downgrade policy)
          (tell-slack-failed.yml alerts)                        npm publish <tgz> --tag <tag>   (OIDC, no token)
```

### 2. Scope

| Release line | Packages | Bazel targets (at `release_sha`) | Azure path that publishes |
|---|---|---|---|
| `main` nightlies (3.9.x snapshots) | `@daml/types` | `//language-support/js/daml-types:npm_package` (aspect_rules_js `npm_package`) | **Path A:** `main` → `ci/daily-snapshot.yml` → `ci/build-jobs.yml` (job `linux`) + `ci/split-release-job.yml` (job `split_release`) |
| `main` adhoc/snapshot releases via `release-trigger` | `@daml/types` | same as above | **Path B:** `release-trigger` → `ci/split-release-job.yml` (job `split_release`) |
| `release/3.8.x` patch releases | `@daml/types` | `//language-support/js/daml-types:npm_package` | **Path B** |
| `release/2.10.x` releases/snapshots | `@daml/types`, `@daml/ledger`, `@daml/react` (in that order) | `//language-support/ts/{daml-types,daml-ledger,daml-react}:npm_package` (rules_nodejs `pkg_npm`) | **Path B** |

Explicitly **out of scope**:

- Migrating Maven/GCS/OCI publishing, or the builds themselves, to GHA.
- A GHA cron job that catches up on missed publishes.
- `release/3.4.x` will never be released again.
- `main-2.x` is not used.
- `release/3.5.x` … `3.7.x` are not targeted. They are path B with the same
  targets as 3.8.x, so they would work anyway.

### 3. How it works, in brief

- **Azure still builds everything, as today.** Only the last step changes:
  the npm upload with `NPM_TOKEN`.
- **Where the changes go**, by branch:
  - **`main`:**
    - `.github/workflows/npm-publish.yml` (new): the GHA workflow that
      publishes to npm.
    - `ci/build-jobs.yml`: builds and packs the nightly's npm tarball.
    - `ci/split-release-job.yml`: uploads the tarball and triggers the GHA
      workflow, once all platforms have built.
    - These two files only affect `main` nightlies, called "path A" in
      Part II.
  - **`release-trigger`:**
    - `ci/split-release-job.yml` (the branch's own copy): packs, uploads and
      triggers the GHA workflow.
    - This applies to every release made through `release-trigger`: `main`
      adhoc releases and snapshots, `release/3.8.x` patches, and
      `release/2.10.x`. Part II calls this "path B".
  - **`release/3.8.x` and `release/2.10.x`: no changes.** When releasing
    them, `release-trigger`'s YAML:
    - builds their code and packs their npm packages,
    - hands the tarballs to the GHA workflow,
    - passes `--no-ts` to the branches' own release tool (`Main.hs`), so
      that tool only uploads to Maven and skips its old token-based npm
      upload.
- **How Azure passes the packages to GitHub Actions:**
  - Azure uploads the tarballs to a new, publicly readable GCS subdirectory,
    `gs://daml-binaries/npm/<version>/`.
  - Azure then triggers the new GHA workflow `npm-publish.yml` on `main`,
    sending the version and the sha256 of each tarball.
  - GHA downloads the tarballs, checks the hashes and `package.json`, and
    publishes with npm trusted publishing. No token is involved.
- **Failure reporting:** Azure waits for the GHA run and fails if it fails,
  so the existing Slack failure alerts keep working.
- **Re-publishing is safe.** Re-publishing a version that is already on npm
  is a no-op if the content is identical, and an error if it differs.
- **Dist-tags:** as today, `next` for snapshots and `latest` for releases,
  **except that `latest`/`next` never move backwards.**
  - An older release line gets a line tag instead, e.g. `latest-2.10`,
    `next-2.10`, `latest-3.8`.
  - Example: a 2.10.7 release no longer takes `@daml/types@latest` away from
    3.8.x.
- **Provenance is on:** npm attaches a provenance statement. It points to the
  GHA publishing workflow, not to the Azure build. The release commit and the
  Azure build id are recorded in the GHA run summary.
- **Already verified:** Azure's existing GitHub credential can trigger the
  workflow (draft PR #23752). No new token or secret is needed.

### 4. Risks, failure handling and rollback

- **Deadline.** Target completing H1–H6 (section 6) before 2027-01-01.
  - `@daml/ledger` and `@daml/react` are only published by 2.10.x releases.
  - Until H7 is done, a 2.10.x release after the npm cut-off would fail at its
    npm step. It is recoverable as described below.
- **A failed npm publish is recovered from GitHub, not by re-running
  Azure.**
  - When the last Azure npm step (`publish_npm`, which triggers and waits
    for GHA) fails, the tarballs are already in GCS and everything else
    (Maven, OCI, git tag) is already published.
  - Re-running the Azure job would redo those and fail; this is already the
    case today.
  - Instead, either:
    - re-run the failed GHA run from the GitHub UI, or
    - start the `npm publish` workflow manually (`workflow_dispatch`,
      `dry_run: false`), using the version/packages payload that Azure prints
      in its log.
- **Bugs in the new packing code fail early.** On `release-trigger`, packing
  runs before anything irreversible, so a bug there only means fixing it and
  retrying the release.
- **Nothing tests path B before a real release.** This is already true
  today. The new code is therefore validated with **adhoc releases** (H6,
  H7), which only publish prerelease versions.
- **Two copies of one script.** `ci/npm-release.sh` exists on both `main` and
  `release-trigger` and must be kept identical.
- **New npm tags.** Tags like `latest-2.10` will appear on npm. That's
  intended. It is worth telling users, e.g. "install
  `@daml/types@latest-2.10` for the 2.10 line".
- **Rollback.** Until the January 2027 cut-off, revert PR #2 / PR #3 to go
  back to token publishing. This needs `NPM_TOKEN` to still exist, which is
  why the hardening step (H8) comes last.

### 5. The work: PRs and order

| PR | Target branch | What it does | Merge when |
|---|---|---|---|
| **#1** | `main` | Adds the GHA workflow `.github/workflows/npm-publish.yml` and its script. They download the tarballs from GCS, verify them, pick the dist-tag, and publish. | First. H1 must be done before its first run. |
| **#2** | `main` | Path A, the nightlies. Adds `ci/npm-release.sh`. Packs in the `linux` job; uploads, triggers GHA and waits in `split_release`. Adds `--no-ts` and removes `NPM_TOKEN`. | After #1, **on the same day as H5** (see section 6). |
| **#3** | `release-trigger` | Path B, the releases. Adds the same `ci/npm-release.sh`. In `split_release`: packs early, triggers GHA last, adds `--no-ts`, removes `NPM_TOKEN`, raises the timeout to 240 min. | After #1 and after H5, so that `@daml/types` is already set up on npm. |
| #4 (optional) | `main` | Removes the now-dead npm upload code from `sdk/release/src/Main.hs`. | Any time after #2. |

PRs #2 and #3 can be written in parallel with #1. They are only merged
later, at the times above.

Once #2 is merged, nightlies **only** publish through GHA, with no token
fallback. Merging #2 before H5 would make nightly npm publishing fail until
H5 is done.

### 6. Manual steps and timeline

These steps need humans with specific access. Ids H1–H8 are used throughout
the document.

**Can be done upfront, right now, in parallel with the implementation:**

| Id | Step | Who / access needed |
|---|---|---|
| H1 | Create the GitHub environment **`npm-publish`** in `digital-asset/daml` (Settings → Environments). Deployment branches: **`main` only**. No required reviewers. | GitHub repo admin (ask help@ if needed) |
| H2 | ~~Check that Azure's GitHub credential can trigger GHA.~~ **Done:** verified by draft PR #23752 (now closed). | — |
| H3 | Line up the people and access needed later. <ul><li>An **npm owner** of `@daml/types`, `@daml/ledger` and `@daml/react`, with 2FA, for H5, H7 and H8.</li><li>Someone who can **write to `gs://daml-binaries`**, for H4.</li><li>Someone who can **edit Azure pipeline variables**, for H8.</li><li>A **release engineer**, for the adhoc releases in H6 and H7.</li></ul> | Team lead |

**After PR #1 is merged:**

| Id | Step | Who |
|---|---|---|
| H4 | **Dry run.** <ol><li>Upload an already-published tarball, e.g. from `npm pack @daml/types@3.8.1`, to `gs://daml-binaries/npm/3.8.1/`.</li><li>Run the "npm publish" workflow manually from the Actions tab with `dry_run: true`.</li></ol>It should report the package as "skipped" (already published). | GCS writer + anyone with repo write access |

**Cut-over day for `@daml/types` (nightlies):**

| Id | Step | Who |
|---|---|---|
| H5 | <ol><li>On npmjs.com → `@daml/types` → Settings → Trusted publishing, add a GitHub Actions publisher: org `digital-asset`, repo `daml`, workflow `npm-publish.yml`, environment `npm-publish`, and **tick "npm publish"** under allowed actions.</li><li>**Merge PR #2 the same day.**</li><li>Watch the next nightly: Azure green, GHA run green, new version on npm, `next` tag moved.</li></ol>**The configuration expires if no publish succeeds within 2 days.** If no nightly runs in that window, trigger the `snapshot` pipeline manually. | npm owner, then anyone |

**After H5 succeeds, merge PR #3, then:**

| Id | Step | Who |
|---|---|---|
| H6 | **Validate path B.** <ol><li>Do an adhoc release of `main` through `release-trigger` (the usual adhoc process).</li><li>Watch it like H5.</li></ol>This also covers 3.8.x patch releases, which use the same package layout. | Release engineer |
| H7 | **2.10.x packages.** <ol><li>Right before the next 2.10.x release, or an adhoc 2.10.x release done on purpose, configure trusted publishing on **`@daml/ledger`** and **`@daml/react`** as in H5. Same 2-day expiry.</li><li>Release, then check:<ul><li>all three packages are published;</li><li>`@daml/types` 2.10.x landed on `latest-2.10`/`next-2.10` without moving `latest`/`next`.</li></ul></li></ol> | npm owner + release engineer |

**After all three packages have been published through GHA:**

| Id | Step | Who |
|---|---|---|
| H8 | **Hardening, done last** (until then, reverting is the rollback). <ol><li>On each package: npm settings → Publishing access → "Require two-factor authentication and disallow tokens".</li><li>Revoke the npm automation token.</li><li>Delete the `NPM_TOKEN` variable from the Azure pipelines (`snapshot`, and the pipeline running `release-trigger`).</li></ol> | npm owner + Azure admin |

---

## Part II — Implementation details (for the implementer)

Everything below is the detailed specification. Manual steps keep the same
ids (H1–H8) as in section 6.

### 7. Facts verified in the repo (2026-12-15)

Implementers must re-check line numbers before editing.

#### 7.1 How releases work

- **The YAML comes from one branch, the code from another.** In both paths, the
  jobs first check out the pipeline's own branch, then
  `git checkout $(release_sha)`. Steps after that run the *released commit's*
  code (`sdk/release/src/Main.hs`, `ci/*.sh`, `dev-env`, Bazel targets).
  Consequences:
  - The new logic must live in the **YAML of the triggering branch**, inline or
    in a script copied aside *before* `git checkout $(release_sha)`.
  - **No commits are needed on `release/3.8.x` or `release/2.10.x`.** The
    publishing logic lives in `release-trigger`'s YAML; the release branches
    only provide the code being built.
- **Path B** (`origin/release-trigger`, a separate tree from `main`, with its
  own `ci/`):
  - `azure-pipelines.yml` → `ci/check-for-release-job.yml`. A one-line change
    to `sdk/LATEST` with a third column of `SPLIT_RELEASE` sets
    `split_release_process=true`. All current lines are `SPLIT_RELEASE`,
    including `2.10.6` and `2.10.7-adhoc…`.
  - `ci/split-release-job.yml`, job `split_release`:
    - `timeoutInMinutes: 180`.
    - `checkout: self` with `persistCredentials: true`, then
      `git checkout $(release_sha)`.
    - `template: bash-lib.yml` (`var_name: bash-lib`), `ci/dev-env-install.sh`,
      `ci/configure-bazel.sh`.
    - Uploads to `gs://daml-binaries/split-releases/<v>/` with
      `gcs "$GCRED" cp -r -n ...`.
    - Pushes git tag `internal-<v>`. This proves the persisted GitHub
      credential has Contents: write.
    - Step `publish_npm_mvn` (`displayName: 'Publish NPM and Maven artifacts'`):
      - `cd sdk; eval "$(./dev-env/bin/dade-assist)"; bazel build //release:release`.
      - Then `./bazel-bin/release/release --release-dir "$(mktemp -d)" --upload $EXTRA_RELEASE_FLAGS`.
      - env includes `DAML_SDK_RELEASE_VERSION: $(release_tag)` and
        **`NPM_TOKEN: $(NPM_TOKEN)`**.
    - Ends with `template: tell-slack-failed.yml`.
  - It uses `bazel` from the dev-env (`dade-assist`), not `bazelisk`.
- **Path A** (`main`):
  - `ci/daily-snapshot.yml` (`publishing_enabled` only on `refs/heads/main`).
  - `ci/build-jobs.yml` job `linux`, step `Release - Maven Central and npm`
    (~L131-146):
    - `./bazel-bin/release/release --release-dir "$(mktemp -d)" --upload`.
    - env includes `NPM_TOKEN: $(NPM_TOKEN)`.
    - Condition `release_name == 'linux-intel'` (x86_64 leg in snapshot mode;
      `linux-x86_64` in PR mode).
  - Print-only twin: `Release - Maven Central and npm (print only)` (~L147-169).
  - `ci/split-release-job.yml` (main's version, parameters `mode`/
    `publishing_enabled`) runs after `linux`/`macos`/`windows`. In
    snapshot+publishing mode it uses `bash-lib`, `ci/dev-env-install.sh`,
    `gcs "$GCRED"`, Slack. Its checkout does **not** set
    `persistCredentials: true`.
  - Uses `bazelisk`.
  - `build-jobs.yml` and `split-release-job.yml` are also included in PR mode
    from `azure-pipelines.yml` and `ci/prs.yml` (`release_tag: '0.0.0'`).

#### 7.2 The release tool and the packages

- **The release tool (`Main.hs`) on every target branch:**
  - It publishes npm only when `--upload` is set and `--no-ts` is **not** set.
  - It runs `bazel[isk] run <rule>:npm_package.publish -- --access public [--tag next]`,
    with `--tag next` iff the version has a SemVer prerelease part.
  - **All target branches have the `--no-ts` flag** (`sdk/release/src/Options.hs`
    on `main`, `release/3.8.x`, `release/2.10.x`). Passing `--no-ts` from the
    YAML therefore turns off token-based npm publishing everywhere, without
    touching release branches.
- **Packages:**
  - `main` / 3.8.x: `sdk/language-support/js/daml-types/BUILD.bazel` defines
    `npm_package(name = "npm_package", package = "@daml/types", ...)`. The
    version comes from `sdk_version`, i.e. env `DAML_SDK_RELEASE_VERSION`.
  - 2.10.x: `sdk/language-support/ts/{daml-types,daml-ledger,daml-react}/BUILD.bazel`
    define `pkg_npm(name = "npm_package", substitutions = {"0.0.0-SDKVERSION": sdk_version})`.
  - In both cases the output is a directory `bazel-bin/<pkg path>/npm_package/`
    containing `package.json`.
  - None of the `package.json` files has a `files` field.
  - All have `repository.url = https://github.com/digital-asset/daml.git`. npm
    requires this to match the GitHub repo for trusted publishing, and it does.
  - `language-support/ts/` does not exist on 3.8.x, and
    `language-support/js/daml-types` does not exist on 2.10.x.
- **Current npm dist-tags** (registry, 2026-12-15):
  - `@daml/types` `{latest: 3.8.1, next: 3.9.0-snapshot.20261215…}`.
  - `@daml/ledger` and `@daml/react` `{latest: 2.10.6, next: 2.10.7-snapshot.20261020…}`.
  - Today a 2.10.x release would move `@daml/types@latest` back to 2.x. The new
    policy (D5) fixes that.

#### 7.3 GCS and GitHub

- `gs://daml-binaries` is **publicly readable**: anonymous
  `https://storage.googleapis.com/storage/v1/b/daml-binaries/o` returns 200.
  - Existing top-level prefixes: `build-inputs/`, `canton-stable/`,
    `da-ghc-lib/`, `daml-on-sql/`, `dev-env/`, `json-api/`,
    `patch_bazel_windows/`, `split-releases/`.
  - **`npm/` does not exist yet.** It becomes the new dedicated subdir.
- `ci/bash-lib.yml` (both branches) provides:
  - `gcs <cred> <gsutil args>`,
  - `get_gh_auth_header` (reads the persisted checkout credential),
  - `tell_slack`.
- The repo already has GHA workflows in `.github/workflows/` on `main`, with no
  copyright headers.
  - `main` PRs must touch `sdk/UNRELEASED.md` or carry `no-release-notes`
    (`.github/workflows/check-release-notes.yml`). This change is CI-only, so
    use the label.

### 8. npm / GitHub constraints

1. Trusted publishing needs:
   - npm CLI >= **11.5.1**,
   - Node >= **22.14.0**,
   - `permissions: id-token: write`,
   - a GitHub-hosted runner.
2. Each package's trusted-publisher config on npmjs.com binds to:
   - org `digital-asset`,
   - repo `daml`,
   - workflow filename `npm-publish.yml`,
   - environment `npm-publish`.

   Configs created after 2026-09-03 default to stage-only, so **"npm publish"
   must be ticked** under "Allowed actions".
3. A new trusted-publisher config **expires unless it completes a successful
   publish within 2 days**. This is per package.
4. `repository_dispatch` details:
   - It runs the workflow file from the **default branch** (`main`).
   - It needs a caller with `repo` scope or Contents: write.
   - `client_payload` allows at most 10 top-level keys and under 64 KB.
   - Runs created by an external credential do trigger workflows; only GHA's
     own `GITHUB_TOKEN` is blocked from doing so.
5. With trusted publishing on a public repo, provenance is on by default.
6. GHA `concurrency`: a new run in the same group cancels any *pending* run in
   that group. Use a per-version group.

### 9. Decisions

- **D1 — Trigger:**
  - Azure uses `repository_dispatch` with `event_type: npm-publish`.
  - The workflow also accepts `workflow_dispatch` for manual (re)publishing and
    dry runs.
- **D2 — Hand-off storage:** `gs://daml-binaries/npm/<version>/<file>.tgz`, a
  new dedicated subdirectory.
  - GHA downloads from the hard-coded base
    `https://storage.googleapis.com/daml-binaries/npm/`. The URL is never taken
    from the payload.
- **D3 — Integrity:**
  - Azure sends the sha256 of each tarball. GHA verifies it and checks
    `package/package.json` `name`/`version`.
  - The package-name allow-list is `@daml/types`, `@daml/ledger`,
    `@daml/react`.
  - Publishing something malicious would require both GitHub write access (to
    dispatch) and GCS write access.
- **D4 — Provenance enabled** (chosen by the owner). This is npm's default
  for trusted publishing from a public repo, so the workflow sets nothing.
  Do **not** set `NPM_CONFIG_PROVENANCE`.
  - Caveat, accepted: the attestation names the publishing workflow
    (`npm-publish.yml` on `main`, GHA run id) as the build source. It does not
    name the Azure build at `release_sha`.
  - The GHA step summary and logs must record `release_sha` and
    `azure_build_id` from the payload, so a published version can be traced
    back to the commit it was built from.
- **D5 — dist-tag: "no-downgrade" policy** (chosen by the owner), computed in
  GHA only:
  - `base` is `next` if the version has a SemVer prerelease part (contains
    `-`), else `latest`. Same as today.
  - Read the package's current dist-tags (`npm view <name> dist-tags --json`;
    E404 means the package has no versions).
  - If `dist-tags[base]` exists and `semver.lt(VERSION, dist-tags[base])`
    (with prerelease included in the comparison), publish with tag
    `<base>-<major>.<minor>`, e.g. `latest-2.10`, `next-2.10`, `latest-3.8`.
    Otherwise publish with tag `base`.
  - Examples:
    - 2.10.7 when `latest=3.8.1` → `latest-2.10`.
    - 3.8.2 when `latest=3.9.0` → `latest-3.8`.
    - 2.10.7 for `@daml/ledger` when `latest=2.10.6` → `latest`.
    - `3.9.0-adhoc.X` when `next=3.9.0-snapshot.Y` → `next-3.9`, since `adhoc`
      sorts below `snapshot`. This is acceptable.
  - Log the decision in the step summary.
- **D6 — Failure reporting:** Azure polls the GHA run (found by `run-name`) and
  fails if it doesn't succeed. The existing `tell-slack-failed.yml` then
  alerts.
- **D7 — Idempotency:** for each package, if `name@version` is already on npm,
  compare `dist.integrity` with the local
  `sha512-<base64(sha512(tgz))>`.
  - Equal → skip, without touching tags.
  - Different → fail.
  - Re-running the **GHA run** is therefore always safe.
  - Re-running the **Azure job** is not. In path B it would also redo the Maven
    upload and the `internal-<v>` tag push, which fail for an existing version;
    that is already the case today. Section 4 has the recovery procedure.
- **D8 — Turn off token publishing via YAML** by adding `--no-ts` to every
  `release ... --upload` call and removing `NPM_TOKEN` from those steps.
- **D9 — One shared Azure helper script**, `ci/npm-release.sh`.
  - It is committed **byte-identical** to `main` and to `release-trigger`.
  - Each job copies it to `$(Agent.TempDirectory)` **before**
    `git checkout $(release_sha)`, because the released commits (3.8.x, 2.10.x)
    don't have it.

Implementation notes:

- **Credential:** the persisted Azure GitHub credential has Contents: write and
  is already present during `split_release` in path B. Path A's
  `split_release` gets it only in snapshot + publishing mode.
- **Concurrency:** the GHA concurrency group is per version, so different
  versions may publish concurrently. The D5 read-then-publish race is
  negligible at this frequency.
- **`ci/npm-release.sh`** must carry a header comment saying it is duplicated
  byte-identically on `main` and `release-trigger`.

### 10. Work items

Phases 0 and 5 are **manual (human admins)**. Agents implement Phases 1–4.

PR order:

1. Phase 1 (`main`).
2. Phase 2 (`main`).
3. Phase 3 (`release-trigger`).
4. Phase 4 (optional cleanup).

Phases 2 and 3 can be developed in parallel. The cut-over (Phase 5) is
coordinated by a human.

#### Phase 0 — Manual prerequisites (human)

- **H1.** GitHub repo settings → Environments → create **`npm-publish`**.
  - Deployment branches: **selected branches → `main` only**.
  - No reviewers.
- **H2.** Confirm the Azure GitHub service connection used by
  `persistCredentials: true` can `POST /repos/digital-asset/daml/dispatches`.
  - It already pushes tags in path B, so it has Contents: write, and this is
    expected to work.
  - **Verified 2026-12-15** by draft PR #23752 (throwaway branch
    `pb/test-npm-dispatch-credential`, Azure build 227965).
    - With `persistCredentials: true` + `get_gh_auth_header`
      (`AUTHORIZATION: basic …`), `POST /dispatches` returned **204**. GitHub
      reported `x-accepted-github-permissions: contents=write`.
    - `GET /actions/workflows/<wf>/runs` returned **200**.
    - This was in the PR pipeline. The snapshot/release pipelines use the same
      service connection, so no fallback token is expected to be needed.
  - Fallback: a GitHub App or fine-grained token with **Contents: write** on
    `digital-asset/daml` only, stored as Azure secret `GITHUB_DISPATCH_TOKEN`
    and made available to both pipelines. `ci/npm-release.sh` must support
    both (see 2a).
- **H3.** Line up the people and access needed later (section 6): an npm owner
  of all three packages, with 2FA; a GCS writer for `gs://daml-binaries`; an
  Azure pipeline-variable admin; and a release engineer.

#### Phase 1 — GHA workflow on `main` (PR #1)

Create **`.github/workflows/npm-publish.yml`**. The filename is bound in the npm
config; never rename it. Create also **`.github/scripts/npm-publish-from-gcs.sh`**
containing all logic, so it can be tested locally.

Workflow requirements:

- **Triggers:**
  - `repository_dispatch: { types: [npm-publish] }`.
  - `workflow_dispatch` with inputs:
    - `version` (string, required),
    - `packages` (string, required; JSON array
      `[{"name":"@daml/types","sha256":"<64 hex>"}, ...]`),
    - `dry_run` (boolean, default `true`),
    - `release_sha` (string, optional; only logged).
- **`run-name`** (Azure matches on it exactly):
  `npm publish ${{ github.event.client_payload.version || inputs.version }} (azure ${{ github.event.client_payload.azure_build_id || 'manual' }})`
- **Workflow settings:**
  - `permissions: { contents: read, id-token: write }`.
  - `concurrency: { group: npm-publish-${{ github.event.client_payload.version || inputs.version }}, cancel-in-progress: false }`.
- **Job:** `runs-on: ubuntu-latest`, `environment: npm-publish`,
  `timeout-minutes: 20`.
- **Inputs reach scripts only through `env:`.** Never interpolate
  `${{ github.event.client_payload.* }}` or `${{ inputs.* }}` inside `run:`.
  - `VERSION: ${{ github.event.client_payload.version || inputs.version }}`
  - `PACKAGES: ${{ github.event_name == 'repository_dispatch' && toJSON(github.event.client_payload.packages) || inputs.packages }}`
  - `DRY_RUN: ${{ github.event_name == 'workflow_dispatch' && inputs.dry_run || false }}`
  - `RELEASE_SHA: ${{ github.event.client_payload.release_sha || inputs.release_sha }}`
    and `AZURE_BUILD_ID: ${{ github.event.client_payload.azure_build_id || 'manual' }}`.
    They are only logged and written to the step summary (D4). If
    `RELEASE_SHA` is set, validate it as `^[0-9a-f]{40}$`.
  - Provenance stays on (npm default, D4). Do not set `NPM_CONFIG_PROVENANCE`.
- **Steps:**
  - Pin actions to full commit SHAs, with the version in a comment.
  - `actions/checkout` (v4+) with:
    - `ref: main`,
    - `persist-credentials: false`,
    - `sparse-checkout: .github/scripts`.

    Checking out `main` explicitly matters: for `workflow_dispatch` the
    environment rule already restricts to `main`.
  - `actions/setup-node` (v6) with:
    - `node-version: '24'`,
    - `registry-url: 'https://registry.npmjs.org'`,
    - `package-manager-cache: false`.
  - Ensure npm >= 11.5.1: if not, `npm install -g npm@11`, then check again
    and fail if still too old.
  - Install a pinned `semver` for D5 into a temp dir, e.g.
    `npm install --prefix "$RUNNER_TEMP/tools" semver@7.x.y`. Use it via
    `node -e` or its CLI (`semver -p -r "<$current" "$VERSION"`).
  - Run `.github/scripts/npm-publish-from-gcs.sh`.
  - Do **not** set `NODE_AUTH_TOKEN`; npm must authenticate via OIDC.

`npm-publish-from-gcs.sh` requirements, in order:

1. **Validate inputs:**
   - `VERSION` matches `^[0-9]+\.[0-9]+\.[0-9]+(-[0-9A-Za-z.-]+)?$`.
   - `PACKAGES` is a JSON array of length 1–3 with unique names.
   - Each name is in the allow-list; each sha256 matches `^[0-9a-f]{64}$`.
   - Process packages in array order. Azure sends types → ledger → react.
2. For each package:
   - `file="$(echo "${name#@}" | tr / -)-${VERSION}.tgz"`.
   - `curl -fsSL --retry 5 -o "$file" "https://storage.googleapis.com/daml-binaries/npm/${VERSION}/${file}"`.
   - `sha256sum -c` against the payload sha.
   - `tar -xOzf "$file" package/package.json | jq -e --arg n "$name" --arg v "$VERSION" '.name == $n and .version == $v'`.
   - Run all of these checks for **all** packages before publishing any
     package.
3. For each package, **idempotency (D7):**
   - Run `npm view "$name@$VERSION" dist.integrity --json`.
   - Not found (E404 or empty) → publish.
   - Equal to the local integrity → `skipped`.
   - Different → fail.
   - Any other npm error → fail.
4. **dist-tag (D5):** compute the tag as specified, and log
   `base`, `current`, and the chosen tag.
5. **Publish:** `npm publish "./$file" --access public --tag "$tag"`, plus
   `--dry-run` if `DRY_RUN == true`. Always pass `--tag`, because recent npm
   versions refuse to publish a prerelease version without one.
6. Append a summary table to `$GITHUB_STEP_SUMMARY`:
   package, version, tag, and published/skipped/dry-run. Also record
   `release_sha` and `azure_build_id` (D4).

Acceptance for Phase 1:

- `actionlint` and `shellcheck` are clean. If not installed, run
  `go run github.com/rhysd/actionlint/cmd/actionlint@latest` and
  `shellcheck` via apt or Docker.
- Test the script locally with a hand-made tarball in a local HTTP server. Make
  the GCS base URL overridable via an env var that **defaults** to the real URL
  and is **not** set in the workflow.
  - Validation cases: bad sha, wrong name/version, disallowed name, malformed
    version.
  - Tag decisions: unit-test the D5 function with the examples in D5.
- **H4 (manual, after merge):** a manual `workflow_dispatch` with
  `dry_run: true` succeeds.
  - Use a version and tarball that already exist on npm.
  - Put the tarball in GCS by hand, e.g. `npm pack @daml/types@3.8.1` then
    `gsutil cp`. This exercises the D7 skip path.

#### Phase 2 — Path A, `main` nightlies (PR #2 against `main`)

**2a. Add `ci/npm-release.sh`** (bash, `set -euo pipefail`). Subcommands:

- **`pack <release_tag> <out_dir>`**
  - Run from the `sdk/` directory of the checked-out release commit.
  - Uses `$BAZEL` (default `bazel`; path A sets `BAZEL=bazelisk`) and optional
    `$BAZEL_FLAGS`.
  - Requires `DAML_SDK_RELEASE_VERSION == release_tag`; fail otherwise.
  - Probe these candidate targets with `$BAZEL query <t> >/dev/null 2>&1`:
    - `//language-support/js/daml-types:npm_package`
    - `//language-support/ts/daml-types:npm_package`
    - `//language-support/ts/daml-ledger:npm_package`
    - `//language-support/ts/daml-react:npm_package`
  - The set of existing targets must be **exactly** one of:
    - `{js/daml-types}`,
    - `{ts/daml-types, ts/daml-ledger, ts/daml-react}`.

    Fail otherwise.
  - Build them in one `$BAZEL build $BAZEL_FLAGS ...` call.
  - For each target, in the order types, ledger, react:
    - `dir=bazel-bin/<path>/npm_package`.
    - Check that `jq -r .name` is the expected `@daml/...` name and
      `.version == release_tag`.
    - Write `<out_dir>/<name without @, / → ->-<release_tag>.tgz` in npm
      tarball layout. All entries go under `package/` and are deterministic, so
      re-runs give identical bytes:

      ```
      tar --create --dereference --sort=name --owner=0 --group=0 --numeric-owner \
          --mtime='1985-10-26 08:15:00 UTC' --mode='a+rX,u+w,go-w' \
          --transform='s,^\.,package,' -C "$dir" . | gzip -n > "$out"
      ```

    - Check with `tar -tzf` that `package/package.json` exists.
  - Write `<out_dir>/order.txt` with the package names in order.
- **`payload <release_tag> <release_sha> <azure_build_id> <dir>`**
  - Prints the dispatch JSON:

    ```
    {"event_type":"npm-publish","client_payload":{"version":…,"release_sha":…,"azure_build_id":…,"packages":[{"name":…,"sha256":…}, …]}}
    ```

  - Packages are in `order.txt` order. Validate with the same rules as the GHA
    script.
- **`upload <release_tag> <dir>`**
  - Runs `gsutil -h "Cache-Control:no-store" cp` for each tgz to `gs://daml-binaries/npm/<release_tag>/`. Objects in this bucket are served with `Cache-Control: public, max-age=3600` by default. Without `no-store`, an overwritten tarball could be served stale and fail the sha check.
    Overwriting is fine, since D7 guards the registry and output is
    deterministic.
  - It must be callable inside the existing `gcs`/`wrap_gcloud` helpers. The
    simplest way is to let the YAML do `gcs "$GCRED" cp ...` and drop this
    subcommand.
  - Then `curl` each public URL and compare its sha256 with the local file.
- **`dispatch-and-wait <payload.json>`**
  - Auth header: `Authorization: Bearer $GITHUB_DISPATCH_TOKEN` if set,
    otherwise `$GH_AUTH_HEADER`. The YAML sets that from
    `get_gh_auth_header` in `bash-lib`.
  - Record the start time (UTC), then POST
    `https://api.github.com/repos/digital-asset/daml/dispatches` with
    `Accept: application/vnd.github+json`. Expect HTTP 204.
  - Poll every 20 s:
    `GET /repos/digital-asset/daml/actions/workflows/npm-publish.yml/runs?event=repository_dispatch&created=>=<start-2min>&per_page=50`.
    Select the run with
    `display_title == "npm publish <version> (azure <azure_build_id>)"`.
    - Fail if none appears within 5 min.
    - Wait for `status == completed` for up to 30 min.
    - Exit 0 iff `conclusion == success`. Otherwise print `html_url` and
      exit 1.
  - Print the run URL as soon as it is known.
- **`dry-run <dir>`**
  - Prints what would be uploaded and dispatched.
  - Validates the payload.
  - Makes no network writes.

**2b. `ci/build-jobs.yml`, job `linux`:**

- Before the existing `Checkout Release Commit` step (snapshot mode), add a
  step that copies `ci/npm-release.sh` to
  `$(Agent.TempDirectory)/npm-release.sh`. Add it in **both** modes, so later
  steps always use the copy.
- After `Release - Create Artifacts`, add `Release - Pack npm packages`:
  - Runs in both modes, x86_64 leg only. Use the same per-mode
    `release_name` conditions as the print-only step.
  - Runs `cd sdk && BAZEL=bazelisk BAZEL_FLAGS="$(bazel_flags) $(build_cpu_flags) $(cache_flags)" bash $(Agent.TempDirectory)/npm-release.sh pack $(release_tag) $(Build.StagingDirectory)/npm`.
  - env `DAML_SDK_RELEASE_VERSION: $(release_tag)`.
  - Followed by `- publish: $(Build.StagingDirectory)/npm`, `artifact: npm-packages`,
    with the same condition.
- Step `Release - Maven Central and npm`:
  - Rename it to `Release - Maven Central`.
  - Change its command to `... --upload --no-ts`.
  - Remove `NPM_TOKEN`.
- Print-only twin: rename it to `Release - Maven Central (print only)` and
  remove the npm lines.

**2c. `ci/split-release-job.yml` (main's), job `split_release`:**

- Snapshot + publishing mode: set `persistCredentials: true` on its checkout.
- Before `Checkout Release Commit`, copy `ci/npm-release.sh` to the temp dir,
  as in 2b.
- Add `download: current`, `artifact: npm-packages` (all modes).
- **Snapshot + publishing**, after the existing GCS/OCI publish steps and
  before `Notify Slack of Split Release`, add step `Publish npm packages (via GitHub Actions)`:

  ```
  source $(bash-lib)
  dir=$(Pipeline.Workspace)/npm-packages
  for f in "$dir"/*.tgz; do gcs "$GCRED" -h "Cache-Control:no-store" cp "$f" "gs://daml-binaries/npm/$(release_tag)/"; done
  # + public-URL sha check (npm-release.sh upload, or inline)
  bash $(Agent.TempDirectory)/npm-release.sh payload $(release_tag) $(release_sha) $(Build.BuildId) "$dir" > payload.json
  cat payload.json   # logged so a human can recover via workflow_dispatch
  GH_AUTH_HEADER="$(get_gh_auth_header)" bash $(Agent.TempDirectory)/npm-release.sh dispatch-and-wait payload.json
  ```

  - env: `GCRED: $(GOOGLE_APPLICATION_CREDENTIALS_CONTENT)`.
  - Include `GITHUB_DISPATCH_TOKEN` only if H2's fallback is used.
- **Otherwise** (PR mode, or publishing disabled), add a print-only step:
  `npm-release.sh dry-run "$dir"`.
- Effect: in path A, npm is now published only after all platforms have built,
  in `split_release`. Before, it was published from the `linux` job. That's
  intended.

**2d. Docs:** update any CI/release docs that mention `NPM_TOKEN` or npm
publishing from Azure. Use the `no-release-notes` label.

Acceptance for Phase 2 (Azure PR build, `mode: pr`, `release_tag=0.0.0`):

- `linux` produces artifact `npm-packages` with `daml-types-0.0.0.tgz`. Its
  `package/package.json` has `version 0.0.0`.
- `split_release` (smoke) prints a valid payload and makes no GCS or GitHub
  writes.
- No step references `NPM_TOKEN`.

#### Phase 3 — Path B, `release-trigger` (PR #3 against `release-trigger`)

This covers 3.8.x patch releases, 2.10.x releases, and main adhoc/snapshot
releases.

- **3a.** Add the **same** `ci/npm-release.sh` (byte-identical copy of `main`'s)
  to `release-trigger`.
- **3b.** `ci/split-release-job.yml` on `release-trigger`, job `split_release`:
  - It already has `persistCredentials: true`.
  - Raise `timeoutInMinutes` from 180 to 240. The Maven upload alone can poll for up to 2 h, and the npm wait adds up to 35 min.
  - Before step `checkout_release` (`git checkout $(release_sha)`), copy
    `ci/npm-release.sh` to `$(Agent.TempDirectory)/npm-release.sh`.
  - Step `publish_npm_mvn`:
    - Rename it to `publish_mvn` / `'Publish Maven artifacts'`.
    - Change the command to `./bazel-bin/release/release --release-dir "$(mktemp -d)" --upload --no-ts $EXTRA_RELEASE_FLAGS`.
    - Remove `NPM_TOKEN: $(NPM_TOKEN)`.
  - **Split the npm work into two steps**, so that the new, least-proven code
    fails before anything irreversible (GCS split-release upload, OCI, git tag,
    Maven) has happened:
    1. **Early:** add step `pack_npm` / `'Pack npm packages'` right after
       `Configure Bazel`, before the artifact downloads. It packs the
       packages and uploads them to GCS:

       ```
       cd sdk
       eval "$(./dev-env/bin/dade-assist)"   # dev-env of the release commit, like the other steps
       source $(bash-lib)
       out=$(Build.StagingDirectory)/npm
       BAZEL=bazel bash $(Agent.TempDirectory)/npm-release.sh pack $(release_tag) "$out"
       for f in "$out"/*.tgz; do gcs "$GCRED" -h "Cache-Control:no-store" cp "$f" "gs://daml-binaries/npm/$(release_tag)/"; done
       # + public-URL sha check
       bash $(Agent.TempDirectory)/npm-release.sh payload $(release_tag) $(release_sha) $(Build.BuildId) "$out" > "$out/payload.json"
       cat "$out/payload.json"   # logged so a human can recover via workflow_dispatch
       ```

       env: `DAML_SDK_RELEASE_VERSION: $(release_tag)`,
       `GCRED: $(GOOGLE_APPLICATION_CREDENTIALS_CONTENT)`.
    2. **Last:** after `publish_mvn`, add step `publish_npm` /
       `'Publish npm packages (via GitHub Actions)'`:

       ```
       source $(bash-lib)
       GH_AUTH_HEADER="$(get_gh_auth_header)" bash $(Agent.TempDirectory)/npm-release.sh dispatch-and-wait "$(Build.StagingDirectory)/npm/payload.json"
       ```

  - The script must only need tools present on the agent or in every targeted
    dev-env (`bash`, `tar`, `gzip`, `sha256sum`, `jq`, `curl`). Check that `jq`
    is available on the 2.10.x and 3.8.x dev-envs; if not, use the agent's
    `jq`.
- **3c. Validation.** Nothing exercises `split_release` before a real release
  line is merged into `sdk/LATEST` on `release-trigger`. This is true today
  too: on release PRs, `release-trigger:ci/build.yml` skips the `Linux` job
  (`is_release == true` and `test_mode != 'pr'`). Today's npm upload is
  likewise first exercised at the real release; only the branches' own PR CI
  (which builds `//...`, including the `npm_package` targets) checks that the
  packages build.
  - Therefore, validate through **adhoc releases** (Phase 5, H6 and H7). They
    are real end-to-end runs that only publish prerelease versions (tag
    `next` or `next-X.Y`).
    - A `main` adhoc release covers the `js/` layout, which is the same as
      3.8.x.
    - A 2.10.x adhoc release covers the `ts/` layout with three packages.
  - Thanks to the step split in 3b, a `pack` bug fails the job before anything
    is published, so the release can simply be retried after a fix.
  - Optional, for extra confidence: run `pack` locally on a checkout of each
    release branch, e.g.
    `cd sdk && DAML_SDK_RELEASE_VERSION=0.0.0 BAZEL=bazel bash /path/to/npm-release.sh pack 0.0.0 /tmp/npm-out`.
    Expect 1 tarball for 3.8.x and 3 for 2.10.x.

#### Phase 4 — Optional cleanup on `main` (PR #4)

- `sdk/release/src/Main.hs`:
  - Remove the npm upload block inside `getPerformUpload`.
  - Remove `.npmrc`/`bracket_`, and `isSnapshot` if unused, plus imports that
    become unused.
  - Keep the TS build check and the `--no-ts` flag (the YAML passes it).
- `sdk/release/src/Options.hs`: update the `--upload` help text.
- Build: `cd sdk && bazelisk build //release:release`.
- Do **not** touch `release/3.8.x` or `release/2.10.x`. `--no-ts` makes their
  npm code inert.

#### Phase 5 — Cut-over (human)

Order matters because of the 2-day expiry of trusted-publisher configs.
Section 6 has the same steps with owners and timing.

1. Merge PR #1, then do the dry run (**H4**).
2. Configure `@daml/types` (H5 below) and **merge PR #2 the same day**. Merge
   PR #3 only after H5 has succeeded.
3. **H5. `@daml/types`:** on npmjs.com → package → Settings → Trusted
   publishing, add a GitHub Actions publisher:
   - `digital-asset` / `daml`,
   - workflow `npm-publish.yml`,
   - environment `npm-publish`,
   - allowed actions: **`npm publish`**.

   The next `main` nightly (path A) must publish within 2 days. Watch it:
   - Azure `split_release` is green.
   - The GHA run is green.
   - `npm view @daml/types@<v>` shows the version.
   - Tag `next` moved.
4. **H6. Path B check:** do an adhoc release from `main` via `release-trigger`
   (existing adhoc process) and watch it the same way.
5. **H7. `@daml/ledger` + `@daml/react` (2.10.x):**
   - Configure trusted publishing on both packages only when a 2.10.x
     release/adhoc/snapshot is about to go through `release-trigger`, because
     of the 2-day window.
   - Verify all three packages publish, and that `@daml/types` lands under
     `latest-2.10`/`next-2.10` without moving `latest`/`next`.
   - If no 2.10.x release is planned soon, do an adhoc 2.10.x release as the
     validation.
6. **H8. Hardening**, after all three packages have published via GHA:
   - For each package, npm settings → Publishing access → "Require two-factor
     authentication and disallow tokens".
   - Revoke the npm automation token.
   - Delete the `NPM_TOKEN` variable from the Azure pipelines (`snapshot`,
     `release-trigger`/`digital-asset.daml`).

**Rollback** (works only until npm's January 2027 cut-off): revert PR #2 / #3.
`NPM_TOKEN` must still exist for this, so do H8 last.
