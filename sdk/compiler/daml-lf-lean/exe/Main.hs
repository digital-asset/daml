-- Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
-- SPDX-License-Identifier: Apache-2.0

-- | @daml-lf-lean-bin DAR OUT@: write the Lean translation of the DAR's main package to OUT.
module Main (main) where

import DA.Daml.LF.Lean (generateFromDar, writeUtf8)
import System.Environment (getArgs)
import System.Exit (die)

main :: IO ()
main = do
    args <- getArgs
    case args of
        [dar, out] -> generateFromDar dar >>= either (die . ("daml-lf-lean: " <>)) (writeUtf8 out)
        _ -> die "usage: daml-lf-lean-bin DAR OUT"
