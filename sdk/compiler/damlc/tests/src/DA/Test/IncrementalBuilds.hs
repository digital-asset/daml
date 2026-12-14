-- Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
-- SPDX-License-Identifier: Apache-2.0

module DA.Test.IncrementalBuilds (main) where

{- HLINT ignore "Avoid restricted flags" -}
{-# OPTIONS_GHC -Wno-unused-top-binds #-}
{-# OPTIONS_GHC -Wno-unused-matches #-}

{- HLINT ignore "locateRunfiles/package_app" -}

import DA.Bazel.Runfiles
import qualified DA.Daml.LF.Ast.Version as LF
import Data.Foldable
import System.Directory.Extra
import System.FilePath
import System.IO.Extra
import DA.Test.Process
import DA.Test.Util (withJavaInPath, assertInfixOf)
import Test.Tasty
import Test.Tasty.HUnit
import ComponentVersion (ComponentVersioned, componentVersionString, withComponentVersions)

main :: IO ()
main = withJavaInPath $ withComponentVersions $ do
    damlc <- locateRunfiles (mainWorkspace </> "compiler" </> "damlc" </> exe "damlc")
    let lfVersion = LF.defaultLfVersion
    let v2TestArgs = TestArgs{..}
    let testTrees = [tests v2TestArgs]
    defaultMain (testGroup "Incremental builds" testTrees)
    return ()

data TestArgs = TestArgs
  { damlc :: FilePath
  , lfVersion :: LF.Version
  }

tests :: ComponentVersioned => TestArgs -> TestTree
tests TestArgs{..} = testGroup ("LF " <> LF.renderVersion lfVersion) $ pure $
  testCase "Transitive dependencies, no modification" $ withTempDir $ \dir -> do
    writeFileUTF8 (dir </> "daml.yaml") $ unlines
      [ "sdk-version: " <> componentVersionString
      , "name: test-package"
      , "source: daml"
      , "version: 0.0.1"
      , "dependencies: [daml-prim, daml-stdlib]"
      ]

    -- This test checks that we setup dependent modules in the right order. Note that just having imports is not sufficient
    -- to trigger this. The modules actually need to use identifiers from the other modules.
    let initial =
          [ ("daml/A.daml", unlines
             [ "module A where"
             , "import Daml.Script"
             , "import B"
             , "test : Script ()"
             , "test = script $ do"
             , "  p <- allocateParty \"Alice\""
             , "  cid <- submit p $ createCmd X with p = p"
             , "  submit p $ createCmd Y with p = p; cid = cid"
             , "  pure ()"
             ]
            )
          , ("daml/B.daml", unlines
             [ "module B (module C, Y(..)) where"
             , "import C"
             , "template Y"
             , "  with p : Party; cid : ContractId X"
             , "  where signatory p"
             ]
            )
          , ("daml/C.daml", unlines
             [ "module C where"
             , "template X"
             , "  with p : Party"
             , "  where signatory p"
             ]
            )
          ]
    for_ initial $ \(file, content) -> do
        createDirectoryIfMissing True (takeDirectory $ dir </> file)
        writeFileUTF8 (dir </> file) content

    let dar = dir </> "out.dar"
    stderr <- callProcessForStderr damlc
      [ "build"
      , "--package-root"
      , dir
      , "-o"
      , dar
      , "--target=" <> LF.renderVersion lfVersion
      , "--incremental=yes"
      ]
    assertInfixOf "Cannot set --incremental flag" stderr
