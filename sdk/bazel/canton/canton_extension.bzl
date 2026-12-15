# Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

load("//bazel/versions:canton.version.bzl", "CANTON_VERSION")
load("//canton:canton_jar.bzl", "local_canton_repo")

def _toml_key(coordinates):
    return "".join([c if c.isalnum() or c in "-_" else "_" for c in coordinates.elems()])

def _canton_maven_impl(repository_ctx):
    libraries = [
        '{} = "{}:{}"'.format(_toml_key(artifact), artifact, repository_ctx.attr.version)
        for artifact in repository_ctx.attr.artifacts
    ]
    repository_ctx.file("libs.versions.toml", "\n".join(["[libraries]"] + libraries) + "\n")
    repository_ctx.file("BUILD.bazel", 'exports_files(["libs.versions.toml"])\n')

_canton_maven = repository_rule(
    implementation = _canton_maven_impl,
    attrs = {
        "artifacts": attr.string_list(mandatory = True),
        "version": attr.string(mandatory = True),
    },
)

def _impl(module_ctx):
    artifacts = []
    for mod in module_ctx.modules:
        for maven in mod.tags.maven:
            artifacts.extend(maven.artifacts)
    _canton_maven(
        name = "canton_maven",
        artifacts = artifacts,
        version = CANTON_VERSION,
    )
    local_canton_repo()

canton_extension = module_extension(
    implementation = _impl,
    tag_classes = {
        "maven": tag_class(attrs = {"artifacts": attr.string_list(mandatory = True)}),
    },
)
