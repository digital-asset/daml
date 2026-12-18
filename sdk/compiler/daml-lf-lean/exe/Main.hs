-- Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
-- SPDX-License-Identifier: Apache-2.0

-- | @daml-lf-lean-bin DAR MODULE OUT [DAR MODULE OUT ...]@: translate the DARs' main packages
-- together, each to the Lean module MODULE (for imports between them), written to OUT.
module Main (main) where

import Control.Monad (zipWithM_)
import qualified Data.Text as T
import DA.Daml.LF.Lean (generateFromDars, writeUtf8)
import System.Environment (getArgs)
import System.Exit (die)

triples :: [String] -> Maybe [(String, String, String)]
triples (d : m : o : rest) = ((d, m, o) :) <$> triples rest
triples [] = Just []
triples _ = Nothing

main :: IO ()
main = do
    args <- getArgs
    case triples args of
        Just ts@(_ : _) -> do
            r <- generateFromDars [ (d, T.pack m) | (d, m, _) <- ts ]
            either (die . ("daml-lf-lean: " <>)) (zipWithM_ writeUtf8 [ o | (_, _, o) <- ts ]) r
        _ -> die "usage: daml-lf-lean-bin DAR MODULE OUT [DAR MODULE OUT ...]"
