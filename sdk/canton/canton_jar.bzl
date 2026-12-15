# Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

load("@bazel_skylib//rules:copy_file.bzl", "copy_file")
load("@bazel_skylib//rules:write_file.bzl", "write_file")
load("@bazel_tools//tools/build_defs/repo:local.bzl", "new_local_repository")
load("//bazel/versions:canton.version.bzl", "CANTON_LOCAL_PATH", "CANTON_SHA256", "CANTON_VERSION")

def _empty_repo_impl(repository_ctx):
    repository_ctx.file("BUILD.bazel", "")

_empty_repo = repository_rule(implementation = _empty_repo_impl)

# Registers @canton_local, pointing at CANTON_LOCAL_PATH when set.
def local_canton_repo():
    if CANTON_LOCAL_PATH != None:
        new_local_repository(
            name = "canton_local",
            path = CANTON_LOCAL_PATH,
            build_file_content = """
filegroup(
  name = "bundle.jar",
  srcs = glob([
    "community/app/target/release/canton-open-source-{v}/lib/canton-open-source-{v}.jar"
  ]),
  visibility = ["//visibility:public"],
)
            """.format(v = CANTON_VERSION),
        )
    else:
        # use_repo() in MODULE.bazel is static, so @canton_local must always exist.
        _empty_repo(name = "canton_local")

def _canton_bucket(tag):
    # Stable release tags look like "3.5.1" or "3.5.1-rc2"; everything else
    # (e.g. snapshots) lives in the "public-unstable" bucket.
    parts = tag.split("-", 1)
    version = parts[0]
    suffix = parts[1] if len(parts) > 1 else ""
    version_parts = version.split(".")
    if len(version_parts) != 3:
        return "public-unstable"
    for p in version_parts:
        if not p.isdigit():
            return "public-unstable"
    if suffix and not (suffix.startswith("rc") and suffix[2:].isdigit()):
        return "public-unstable"
    return "public"

def canton_jar():
    if CANTON_LOCAL_PATH != None:
        copy_file(
            name = "canton_open_source_jar",
            src = "@canton_local//:bundle.jar",
            out = "canton_jar.jar",
            visibility = ["//visibility:private"],
        )
    else:
        native.genrule(
            name = "canton_open_source_jar",
            srcs = [],
            outs = ["canton_jar.jar"],
            cmd = """
        TMPDIR=$$(mktemp -d)
        # oras requires some home directory, we provide a random one
        FAKE_HOME=$$(mktemp -d)
        export HOME=$$FAKE_HOME
        export USERPROFILE=$$FAKE_HOME
        REF=europe-docker.pkg.dev/da-images/{bucket}/components/canton-open-source:{tag}@sha256:{sha256}
        $(execpath @dpm_binary//:oras) pull $$REF --output $$TMPDIR
        cp $$TMPDIR/lib/canton-open-source-{tag}.jar $@
        """.format(
                sha256 = CANTON_SHA256,
                tag = CANTON_VERSION,
                bucket = _canton_bucket(CANTON_VERSION),
            ),
            tools = ["@dpm_binary//:oras"],
            visibility = ["//visibility:private"],
        )
