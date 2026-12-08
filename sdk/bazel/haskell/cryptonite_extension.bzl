# Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

load("@bazel_tools//tools/build_defs/repo:http.bzl", "http_archive")
load(
    "//bazel/versions:cryptonite.version.bzl",
    "CRYPTONITE_SHA256",
    "CRYPTONITE_VERSION",
)

def _impl(module_ctx):
    http_archive(
        name = "cryptonite",
        build_file = ":files/cryptonite.BUILD.bzl",
        patch_args = ["-p1"],
        patches = ["//bazel/patches:haskell/cryptonite-gfmul-generic-alignment.patch"],
        sha256 = CRYPTONITE_SHA256,
        strip_prefix = "cryptonite-{}".format(CRYPTONITE_VERSION),
        urls = [
            "https://hackage.haskell.org/package/cryptonite-{version}/cryptonite-{version}.tar.gz".format(version = CRYPTONITE_VERSION),
            "https://s3.amazonaws.com/hackage.fpcomplete.com/package/cryptonite-{version}.tar.gz".format(version = CRYPTONITE_VERSION),
        ],
    )

cryptonite = module_extension(implementation = _impl)
