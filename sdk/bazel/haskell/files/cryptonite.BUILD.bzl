# Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

load("@rules_haskell//haskell:cabal.bzl", "haskell_cabal_library")
load("@stackage//:packages.bzl", "packages")

haskell_cabal_library(
    name = "cryptonite",
    version = packages["cryptonite"].version,
    srcs = glob(["**"]),
    haddock = False,
    deps = packages["cryptonite"].deps + ["@gmp//:gmp_cc_lib"],
    flags = packages["cryptonite"].flags,
    cabalopts = [
        "--ghc-option=-w",
        "--ghc-option=-optF=-w",
    ],
    unique_name = True,
    verbose = False,
    visibility = ["//visibility:public"],
)
