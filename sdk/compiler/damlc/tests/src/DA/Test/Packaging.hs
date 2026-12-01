-- Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
-- SPDX-License-Identifier: Apache-2.0
module DA.Test.Packaging (main) where

{- HLINT ignore "locateRunfiles/package_app" -}

import qualified "zip-archive" Codec.Archive.Zip as Zip
import Control.Monad.Extra
import Control.Exception.Safe
import DA.Bazel.Runfiles
import DA.Cli.Damlc.Packaging (BuildLfPackageGraphArgs' (..), BuildLfPackageGraphMetaArgs (..), buildLfPackageGraph')
import qualified DA.Daml.LF.Ast as LF
import DA.Daml.LF.Reader (readDalfManifest, readDalfs, packageName, Dalfs(..), DalfManifest(DalfManifest), mainDalfPath, dalfPaths)
import qualified DA.Daml.LF.Proto3.Archive as LFArchive
import DA.Test.Process
import DA.Test.Util
import Data.Conduit.Tar.Extra (dropDirectory1)
import qualified Data.ByteString.Lazy as BSL
import qualified Data.ByteString.Lazy.Char8 as BSL.Char8
import qualified Data.Graph as Graph (path)
import Data.List.Extra
import qualified Data.Map.Strict as Map
import Data.Maybe
import qualified Data.Set as Set
import qualified Data.Text as Text
import qualified Data.Yaml as Yaml
import System.Directory.Extra
import System.Environment.Blank
import System.Exit
import System.FilePath
import System.IO.Extra
import System.Process
import Test.Tasty
import Test.Tasty.HUnit
import Test.Tasty.QuickCheck

import "ghc-lib-parser" Module (stringToUnitId)

import ComponentVersion (ComponentVersioned, componentVersionString, withComponentVersions)

main :: IO ()
main = withComponentVersions $ do
    setEnv "TASTY_NUM_THREADS" "1" True
    damlc <- locateRunfiles (mainWorkspace </> "compiler" </> "damlc" </> exe "damlc")
    defaultMain $ tests Tools{..}

data Tools = Tools -- and places
  { damlc :: FilePath
  }

tests :: ComponentVersioned => Tools -> TestTree
tests Tools{damlc} = testGroup "Packaging" $
    [ testCaseSteps "Five layer-deep expression-only dependency tree" $ \step -> withTempDir $ \tmpDir -> do
        -- This test is for https://github.com/digital-asset/daml/issues/20939
        let package :: Integer -> String
            package i = tmpDir </> ("layer" <> show i)
        let mkAndAssertLayer :: Integer -> [String] -> IO ()
            mkAndAssertLayer i lines = do
              step $ "Generating source for layer" <> show i
              createDirectoryIfMissing True (package i)
              writeFile (package i </> "daml.yaml") $ unlines
                  [ "sdk-version: " <> componentVersionString
                  , "name: layer" <> show i
                  , "version: 1.0.0"
                  , "source: Layer" <> show i <> ".daml"
                  , "dependencies:"
                  , "  - daml-prim"
                  , "  - daml-stdlib"
                  , "data-dependencies:"
                  , if i <= 1
                      then ""
                      else "  - ../layer" <> show (i - 1) <> "/.daml/dist/layer" <> show (i - 1) <> "-1.0.0.dar"
                  ]

              writeFile (package i </> ("Layer" <> show i <> ".daml")) $ unlines $ ("module Layer" <> show i <> " where") : lines

              step $ "Building DAR for layer" <> show i
              buildPackage (package i)

              output <- inspectDar (package i) (".daml/dist/layer" <> show i <> "-1.0.0.dar")
              forM_ [1..i-1] $ \depI -> do
                step $ "Checking that DAR for layer" <> show i <> " depends on DALF for layer" <> show depI
                assertInfixOf ("\nlayer" <> show depI) output

        mkAndAssertLayer 1
            [ "layer1 : Text -> Text"
            , "layer1 t = \"layer1 \" <> t"
            ]

        mkAndAssertLayer 2
            [ "import Layer1"
            , "layer2 : Text -> Text"
            , "layer2 t = \"layer2 \" <> layer1 t"
            ]

        mkAndAssertLayer 3
            [ "import Layer2"
            , "layer3 : Text -> Text"
            , "layer3 t = \"layer3 \" <> layer2 t"
            ]

        mkAndAssertLayer 4
            [ "import Layer3"
            , "layer4 : Text -> Text"
            , "layer4 t = \"layer4 \" <> layer3 t"
            ]

        mkAndAssertLayer 5
            [ "import Layer4"
            , "layer5 : Text -> Text"
            , "layer5 t = \"layer5 \" <> layer4 t"
            ]
    , testCaseSteps "Build package with dependency" $ \step -> withTempDir $ \tmpDir -> do
        let packageA = tmpDir </> "a"
        let packageB = tmpDir </> "b"
        let aDar = packageA </> ".daml" </> "dist" </> "a-1.0.dar"
        let bDar = packageB </> ".daml" </> "dist" </> "b-1.0.dar"
        step "Creating package a..."
        createDirectoryIfMissing True (packageA </> "daml" </> "Foo" </> "Bar")
        writeFileUTF8 (packageA </> "daml" </> "A.daml") $ unlines
            [ "module A (a) where"
            , "a : ()"
            , "a = ()"
            ]
        writeFileUTF8 (packageA </> "daml" </> "Foo" </> "Bar" </> "Baz.daml") $ unlines
            [ "module Foo.Bar.Baz (c) where"
            , "import A (a)"
            , "c : ()"
            , "c = a"
            ]
        writeFileUTF8 (packageA </> "daml.yaml") $ unlines
            [ "sdk-version: " <> componentVersionString
            , "name: a"
            , "version: \"1.0\""
            , "source: daml"
            , "exposed-modules: [A, Foo.Bar.Baz]"
            , "dependencies:"
            , "  - daml-prim"
            , "  - daml-stdlib"
            ]
        buildPackage packageA
        assertFileExists aDar
        step "Creating package b..."
        createDirectoryIfMissing True (packageB </> "daml")
        writeFileUTF8 (packageB </> "daml" </> "B.daml") $ unlines
            [ "module B where"
            , "import C"
            , "import Foo.Bar.Baz"
            , "b : ()"
            , "b = a"
            , "d : ()"
            , "d = c"
            ]
        writeFileUTF8 (packageB </> "daml.yaml") $ unlines
            [ "sdk-version: " <> componentVersionString
            , "version: \"1.0\""
            , "name: b"
            , "source: daml"
            , "exposed-modules: [B]"
            , "dependencies:"
            , "  - daml-prim"
            , "  - daml-stdlib"
            , "  - " <> aDar
            , "build-options: ['--package', 'a-1.0 with (A as C)']"
            ]
            -- the last option checks that module aliases work and modules imported without aliases
            -- are still exposed.
        buildPackage packageB
        assertFileExists bDar
    , testCaseSteps "Dependency on a package with source: A.daml" $ \step -> withTempDir $ \tmpDir -> do
        let packageA = tmpDir </> "a"
        let packageB = tmpDir </> "b"
        let aDar = packageA </> ".daml" </> "dist" </> "a-1.0.dar"
        let bDar = packageB </> ".daml" </> "dist" </> "b-1.0.dar"
        step "Creating package a..."
        createDirectoryIfMissing True packageA
        writeFileUTF8 (packageA </> "A.daml") $ unlines
            [ "module A () where"
            ]
        writeFileUTF8 (packageA </> "daml.yaml") $ unlines
            [ "sdk-version: " <> componentVersionString
            , "name: a"
            , "version: \"1.0\""
            , "source: A.daml"
            , "dependencies:"
            , "  - daml-prim"
            , "  - daml-stdlib"
            ]
        buildPackage packageA
        assertFileExists aDar
        step "Creating package b..."
        createDirectoryIfMissing True packageB
        writeFileUTF8 (packageB </> "B.daml") $ unlines
            [ "module B where"
            , "import A ()"
            ]
        writeFileUTF8 (packageB </> "daml.yaml") $ unlines
            [ "sdk-version: " <> componentVersionString
            , "version: \"1.0\""
            , "name: b"
            , "source: ."
            , "dependencies:"
            , "  - daml-prim"
            , "  - daml-stdlib"
            , "  - " <> aDar
            ]
        buildPackage packageB
        assertFileExists bDar
        darFiles <- Zip.filesInArchive . Zip.toArchive <$> BSL.readFile bDar
        assertBool "b.dar contains source file from package database" $
            not $ any ("A.daml" `isSuffixOf`) darFiles
    , testCase "Top-level source files" $ withTempDir $ \tmpDir -> do
        -- Test that a source file in the package root will be included in the
        -- DAR file. Regression test for #1048.
        let projDir = tmpDir </> "proj"
        createDirectoryIfMissing True projDir
        writeFileUTF8 (projDir </> "A.daml") $ unlines
          [ "module A (a) where"
          , "a : ()"
          , "a = ()"
          ]
        writeFileUTF8 (projDir </> "daml.yaml") $ unlines
          [ "sdk-version: " <> componentVersionString
          , "name: proj"
          , "version: \"1.0\""
          , "source: ."
          , "exposed-modules: [A]"
          , "dependencies:"
          , "  - daml-prim"
          , "  - daml-stdlib"
          ]
        buildPackage projDir
        let dar = projDir </> ".daml" </> "dist" </> "proj-1.0.dar"
        assertFileExists dar
        darFiles <- Zip.filesInArchive . Zip.toArchive <$> BSL.readFile dar
        assertBool "A.daml is missing" (any (\f -> takeFileName f == "A.daml") darFiles)

    , testCase "Check that DAR manifest prefers DAML_SDK_VERSION over daml.yaml sdk-version." $ withTempDir $ \tmpDir -> do
        -- Regression test for bug fixed in #3587.
        let projDir = tmpDir </> "proj"
        createDirectoryIfMissing True projDir
        writeFileUTF8 (projDir </> "A.daml") $ unlines
          [ "module A (a) where"
          , "a : ()"
          , "a = ()"
          ]
        writeFileUTF8 (projDir </> "daml.yaml") $ unlines
          [ "sdk-version: 0.0.0-a-bad-sdk-version"
          , "name: proj"
          , "version: \"1.0\""
          , "source: ."
          , "exposed-modules: [A]"
          , "dependencies:"
          , "  - daml-prim"
          , "  - daml-stdlib"
          ]

        bracket
            (setEnv "DAML_SDK_VERSION" componentVersionString True)
            (\ _ -> unsetEnv "DAML_SDK_VERSION")
            (\ _ -> buildPackage projDir)

        let dar = projDir </> ".daml" </> "dist" </> "proj-1.0.dar"
        assertFileExists dar
        archive <- Zip.toArchive <$> BSL.readFile dar
        Just entry <- pure $ Zip.findEntryByPath "META-INF/MANIFEST.MF" archive
        let lines = BSL.Char8.lines (Zip.fromEntry entry)
            expectedLine = "Sdk-Version: " <> BSL.Char8.pack componentVersionString
        assertBool "META-INF/MANIFEST.MF picked up the wrong sdk version" (expectedLine `elem` lines)

    , testCase "Non-root sources files" $ withTempDir $ \projDir -> do
        -- Test that all daml source files get included in the dar if "source" points to a file
        -- rather than a directory
        writeFileUTF8 (projDir </> "A.daml") $ unlines
          [ "module A where"
          , "import B ()"
          ]
        writeFileUTF8 (projDir </> "B.daml") $ unlines
          [ "module B where"
          ]
        writeFileUTF8 (projDir </> "daml.yaml") $ unlines
          [ "sdk-version: " <> componentVersionString
          , "name: proj"
          , "version: 0.1.0"
          , "source: A.daml"
          , "dependencies: [daml-prim, daml-stdlib]"
          ]
        buildPackage projDir
        let dar = projDir </> ".daml/dist/proj-0.1.0.dar"
        assertFileExists dar
        darFiles <- Zip.filesInArchive . Zip.toArchive <$> BSL.readFile dar
        forM_ ["A.daml", "A.hi", "A.hie", "B.daml", "B.hi", "B.hie"] $ checkDarFile darFiles "."
    , testCase "Root source file in subdir" $ withTempDir $ \projDir -> do
        -- Test that the daml source files get included properly if "source" points to a file
        -- in a subdirectory.
        createDirectoryIfMissing True (projDir </> "A")
        createDirectoryIfMissing True (projDir </> "B")
        writeFileUTF8 (projDir </> "A/B.daml") $ unlines
          [ "module A.B where"
          , "import B.C ()"
          ]
        writeFileUTF8 (projDir </> "B/C.daml") $ unlines
          [ "module B.C where"
          ]
        writeFileUTF8 (projDir </> "daml.yaml") $ unlines
          [ "sdk-version: " <> componentVersionString
          , "name: proj"
          , "version: 0.1.0"
          , "source: A/B.daml"
          , "dependencies: [daml-prim, daml-stdlib]"
          ]
        buildPackage projDir
        let dar = projDir </> ".daml/dist/proj-0.1.0.dar"
        assertFileExists dar
        darFiles <- Zip.filesInArchive . Zip.toArchive <$> BSL.readFile dar
        checkDarFile darFiles "A" "B.daml"
        checkDarFile darFiles "A" "B.hi"
        checkDarFile darFiles "A" "B.hie"
        checkDarFile darFiles "B" "C.daml"
        checkDarFile darFiles "B" "C.hi"
        checkDarFile darFiles "B" "C.hie"

    , testCase "Dalf dependencies get package id suffices" $ withTempDir $ \projDir -> do
        createDirectoryIfMissing True (projDir </> "daml")
        writeFileUTF8 (projDir </> "daml/A.daml") $ unlines
          [ "module A where"
          , "data A = A ()"
          ]
        writeFileUTF8 (projDir </> "daml.yaml") $ unlines
          [ "sdk-version: " <> componentVersionString
          , "name: proj"
          , "version: 0.1.0"
          , "source: daml"
          , "dependencies: [daml-prim, daml-stdlib]"
          ]
        buildPackage projDir
        let dar = projDir </> ".daml/dist/proj-0.1.0.dar"
        assertFileExists dar
        darFiles <- Zip.filesInArchive . Zip.toArchive <$> BSL.readFile dar
        let allDalfFilesHavePkgId = and $ do
              fp <- darFiles
              guard $ "dalf" `isExtensionOf` fp
              let (_s, pId) = fromMaybe ("", "not a package id") $ stripInfixEnd "-" $ takeBaseName fp
              pure $ all (`elem` ['a' .. 'f'] ++ ['0' .. '9']) pId
        assertBool "Dalf files without package ids" allDalfFilesHavePkgId

    , testCase "Imports from different directories" $ withTempDir $ \projDir -> do
        -- Regression test for #2929
        createDirectory (projDir </> "A")
        writeFileUTF8 (projDir </> "A.daml") $ unlines
          [ "module A where"
          , "import A.B ()"
          , "import A.C ()"
          ]
        writeFileUTF8 (projDir </> "A/B.daml") $ unlines
          [ "module A.B where"
          , "import A.C ()"
          ]
        writeFileUTF8 (projDir </> "A/C.daml") $ unlines
          [ "module A.C where"
          ]
        writeFileUTF8 (projDir </> "daml.yaml") $ unlines
          [ "sdk-version: " <> componentVersionString
          , "name: proj"
          , "version: 0.1.0"
          , "source: ."
          , "dependencies: [daml-prim, daml-stdlib]"
          ]
        buildPackage projDir

    , testCase "Package without exposed modules" $ withTempDir $ \projDir -> do
        writeFileUTF8 (projDir </> "A.daml") $ unlines
            [ "module A (a) where"
            , "a : ()"
            , "a = ()"
            ]
        writeFileUTF8 (projDir </> "daml.yaml") $ unlines
            [ "sdk-version: " <> componentVersionString
            , "name: proj"
            , "version: \"1.0\""
            , "source: A.daml"
            , "dependencies: [daml-prim, daml-stdlib]"
            ]
        buildPackage projDir

    , testCase "Empty package" $ withTempDir $ \projDir -> do
        writeFileUTF8 (projDir </> "daml.yaml") $ unlines
            [ "sdk-version: " <> componentVersionString
            , "name: proj"
            , "version: 0.0.1"
            , "source: src"
            , "dependencies: [daml-prim, daml-stdlib]"
            ]
        createDirectoryIfMissing True (projDir </> "src")
        buildPackage projDir

    , testCase "Package-wide name collision" $ withTempDir $ \projDir -> do
        createDirectoryIfMissing True (projDir </> "src")
        createDirectoryIfMissing True (projDir </> "src" </> "A")
        writeFileUTF8 (projDir </> "daml.yaml") $ unlines
            [ "sdk-version: " <> componentVersionString
            , "name: proj"
            , "version: 0.0.1"
            , "source: src"
            , "dependencies: [daml-prim, daml-stdlib]"
            ]
        writeFileUTF8 (projDir </> "src" </> "A.daml") $ unlines
            [ "module A where"
            , "data B = B Int"
            ]
        writeFileUTF8 (projDir </> "src" </> "A" </> "B.daml") $ unlines
            [ "module A.B where"
            , "data C = C Int"
            ]
        buildPackageError projDir "" "name collision"

    , testCase "Virtual module name collision" $ withTempDir $ \projDir -> do
        createDirectoryIfMissing True (projDir </> "src" </> "A" </> "B")
        writeFileUTF8 (projDir </> "daml.yaml") $ unlines
            [ "sdk-version: " <> componentVersionString
            , "name: proj"
            , "version: 0.0.1"
            , "source: src"
            , "dependencies: [daml-prim, daml-stdlib]"
            ]
        writeFileUTF8 (projDir </> "src" </> "A.daml") $ unlines
            [ "module A where"
            , "data B = B Int"
            ]
        writeFileUTF8 (projDir </> "src" </> "A" </> "B" </> "C.daml") $ unlines
            [ "module A.B.C where"
            , "data C = C Int"
            ]
        (exitCode, out, err) <- readProcessWithExitCode damlc ["build", "--package-root", projDir] ""
        out @?= ""
        assertInfixOf "Running single package build of proj as no multi-package.yaml was found.\n" err
        assertInfixOf "collision between module prefix A.B (from A.B.C) and variant A:B" err
        exitCode @?= ExitFailure 1

    , testCase "Manifest name" $ withTempDir $ \projDir -> do
          createDirectoryIfMissing True (projDir </> "src")
          writeFileUTF8 (projDir </> "daml.yaml") $ unlines
            [ "sdk-version: " <> componentVersionString
            , "name: foobar"
            , "version: 0.0.1"
            , "source: src"
            , "dependencies: [daml-prim, daml-stdlib]"
            ]
          withCurrentDirectory projDir $ callProcessSilent damlc ["build", "-o", "baz.dar"]
          Right manifest <- readDalfManifest . Zip.toArchive  <$> BSL.readFile (projDir </> "baz.dar")
          -- Verify that the name in the manifest is independent of the DAR name.
          packageName manifest @?= Just "foobar-0.0.1"

    , testCase "Package metadata - no files" $ withTempDir $ \projDir -> do
          -- The no files case is somewhat special since it relies on the default metadata
          -- set in mergePkgs.
          createDirectoryIfMissing True projDir
          writeFileUTF8 (projDir </> "daml.yaml") $ unlines
              [ "sdk-version: " <> componentVersionString
              , "name: foobar"
              , "version: 1.2.3"
              , "source: ."
              , "dependencies: [daml-prim, daml-stdlib]"
              ]
          withCurrentDirectory projDir $ callProcessSilent damlc ["build", "-o", "foobar.dar", "--target=2.dev"]
          Right Dalfs{..} <- readDalfs . Zip.toArchive <$> BSL.readFile (projDir </> "foobar.dar")
          (_pkgId, pkg) <- either (fail . show) pure (LFArchive.decodeArchive LFArchive.DecodeAsMain (BSL.toStrict mainDalf))
          LF.packageMetadata pkg @?= LF.PackageMetadata (LF.PackageName "foobar") (LF.PackageVersion "1.2.3") Nothing

    , testCase "Package metadata - single file" $ withTempDir $ \projDir -> do
          createDirectoryIfMissing True projDir
          writeFileUTF8 (projDir </> "daml.yaml") $ unlines
              [ "sdk-version: " <> componentVersionString
              , "name: foobar"
              , "version: 1.2.3"
              , "source: ."
              , "dependencies: [daml-prim, daml-stdlib]"
              ]
          writeFileUTF8 (projDir </> "A.daml") $ unlines
              [ "module A where"
              ]
          withCurrentDirectory projDir $ callProcessSilent damlc ["build", "-o", "foobar.dar", "--target=2.dev"]
          Right Dalfs{..} <- readDalfs . Zip.toArchive <$> BSL.readFile (projDir </> "foobar.dar")
          (_pkgId, pkg) <- either (fail . show) pure (LFArchive.decodeArchive LFArchive.DecodeAsMain (BSL.toStrict mainDalf))
          LF.packageMetadata pkg @?= LF.PackageMetadata (LF.PackageName "foobar") (LF.PackageVersion "1.2.3") Nothing

    , testCase "Transitive package deps" $ withTempDir $ \projDir -> do
          -- Check that the depends field in the package config files does not depend on the name of the DAR.
          let projA = projDir </> "a"
          let projB = projDir </> "b"
          let projC = projDir </> "c"

          createDirectoryIfMissing True (projA </> "src")
          writeFileUTF8 (projA </> "daml.yaml") $ unlines
            [ "sdk-version: " <> componentVersionString
            , "name: a"
            , "version: 0.0.1"
            , "source: src"
            , "dependencies: [daml-prim, daml-stdlib]"
            ]
          writeFileUTF8 (projA </> "src" </> "A.daml") $ unlines
            [ "module A where"
            ]
          withCurrentDirectory projA $ callProcessSilent damlc ["build", "-o", "foo.dar"]

          createDirectoryIfMissing True (projB </> "src")
          writeFileUTF8 (projB </> "daml.yaml") $ unlines
            [ "sdk-version: " <> componentVersionString
            , "name: b"
            , "version: 0.0.1"
            , "source: src"
            , "dependencies:"
            , " - daml-prim"
            , " - daml-stdlib"
            , " - " <> projA </> "foo.dar"
            ]
          writeFileUTF8 (projB </> "src" </> "B.daml") $ unlines
            [ "module B where"
            , "import A"
            ]
          withCurrentDirectory projB $ callProcessSilent damlc ["build", "-o", "bar.dar"]

          createDirectoryIfMissing True (projC </> "src")
          writeFileUTF8 (projC </> "daml.yaml") $ unlines
            [ "sdk-version: " <> componentVersionString
            , "name: c"
            , "version: 0.0.1"
            , "source: src"
            , "dependencies:"
            , " - daml-prim"
            , " - daml-stdlib"
            , " - " <> projA </> "foo.dar"
            , " - " <> projB </> "bar.dar"
            ]
          writeFileUTF8 (projC </> "src" </> "C.daml") $ unlines
            [ "module C where"
            , "import A"
            , "import B"
            ]
          withCurrentDirectory projC $ callProcessSilent damlc ["build", "-o", "baz.dar"]
    , testCase "Detects unitId collisions in dependencies" $ withTempDir $ \projDir -> do
          -- Check that two pacages with the same unit id is flagged as an error.
          let projA = projDir </> "a"
          let projB = projDir </> "b"
          let projC = projDir </> "c"

          createDirectoryIfMissing True (projA </> "src")
          createDirectoryIfMissing True (projB </> "src")
          createDirectoryIfMissing True (projC </> "src")

          writeFileUTF8 (projA </> "daml.yaml") $ unlines
            [ "sdk-version: " <> componentVersionString
            , "name: a"
            , "version: 0.0.1"
            , "source: src"
            , "dependencies: [daml-prim, daml-stdlib]"
            ]
          writeFileUTF8 (projA </> "src" </> "A.daml") $ unlines
            [ "module A where"
            , "foo : Int"
            , "foo = 10"
            ]
          withCurrentDirectory projA $ callProcessSilent damlc ["build", "-o", "a.dar"]
          packageIdA1 <- head <$> darPackageIds (projA </> "a.dar")

          writeFileUTF8 (projB </> "daml.yaml") $ unlines
            [ "sdk-version: " <> componentVersionString
            , "name: b"
            , "version: 0.0.1"
            , "source: src"
            , "dependencies:"
            , " - daml-prim"
            , " - daml-stdlib"
            , " - " <> projA </> "a.dar"
            ]
          writeFileUTF8 (projB </> "src" </> "B.daml") $ unlines
            [ "module B where"
            , "import A ()"
            ]
          withCurrentDirectory projB $ callProcessSilent damlc ["build", "-o", "b.dar"]

          writeFileUTF8 (projA </> "src" </> "A.daml") $ unlines
            [ "module A where"
            , "foo : Int"
            , "foo = 20"
            ]
          withCurrentDirectory projA $ callProcessSilent damlc ["build", "-o", "a.dar"]
          packageIdA2 <- head <$> darPackageIds (projA </> "a.dar")
          assertBool "Expected two different package IDs" (packageIdA1 /= packageIdA2)

          writeFileUTF8 (projC </> "daml.yaml") $ unlines
            [ "sdk-version: " <> componentVersionString
            , "name: c"
            , "version: 0.0.1"
            , "source: src"
            , "dependencies:"
            , " - daml-prim"
            , " - daml-stdlib"
            , " - " <> projA </> "a.dar"
            , " - " <> projB </> "b.dar"
            ]
          writeFileUTF8 (projC </> "src" </> "C.daml") $ unlines
            [ "module C where"
            , "import A ()"
            , "import B ()"
            ]
          buildPackageError projC "" "dependencies with same unit id but conflicting package ids: a-0.0.1"

    , testCase "Detects unitId collisions in data-dependencies" $ withTempDir $ \projDir -> do
          -- Check that two pacages with the same unit id is flagged as an error.
          let projA = projDir </> "a"
          let projB = projDir </> "b"
          let projC = projDir </> "c"

          createDirectoryIfMissing True (projA </> "src")
          createDirectoryIfMissing True (projB </> "src")
          createDirectoryIfMissing True (projC </> "src")

          writeFileUTF8 (projA </> "daml.yaml") $ unlines
            [ "sdk-version: " <> componentVersionString
            , "name: a"
            , "version: 0.0.1"
            , "source: src"
            , "dependencies: [daml-prim, daml-stdlib]"
            ]
          writeFileUTF8 (projA </> "src" </> "A.daml") $ unlines
            [ "module A where"
            , "foo : Int"
            , "foo = 10"
            ]
          withCurrentDirectory projA $ callProcessSilent damlc ["build", "-o", "a.dar"]
          packageIdA1 <- head <$> darPackageIds (projA </> "a.dar")

          writeFileUTF8 (projB </> "daml.yaml") $ unlines
            [ "sdk-version: " <> componentVersionString
            , "name: b"
            , "version: 0.0.1"
            , "source: src"
            , "dependencies:"
            , " - daml-prim"
            , " - daml-stdlib"
            , "data-dependencies:"
            , " - " <> projA </> "a.dar"
            ]
          writeFileUTF8 (projB </> "src" </> "B.daml") $ unlines
            [ "module B where"
            , "import A ()"
            ]
          withCurrentDirectory projB $ callProcessSilent damlc ["build", "-o", "b.dar"]

          writeFileUTF8 (projA </> "src" </> "A.daml") $ unlines
            [ "module A where"
            , "foo : Int"
            , "foo = 20"
            ]
          withCurrentDirectory projA $ callProcessSilent damlc ["build", "-o", "a.dar"]
          packageIdA2 <- head <$> darPackageIds (projA </> "a.dar")
          assertBool "Expected two different package IDs" (packageIdA1 /= packageIdA2)

          writeFileUTF8 (projC </> "daml.yaml") $ unlines
            [ "sdk-version: " <> componentVersionString
            , "name: c"
            , "version: 0.0.1"
            , "source: src"
            , "dependencies:"
            , " - daml-prim"
            , " - daml-stdlib"
            , "data-dependencies:"
            , " - " <> projA </> "a.dar"
            , " - " <> projB </> "b.dar"
            ]
          writeFileUTF8 (projC </> "src" </> "C.daml") $ unlines
            [ "module C where"
            , "import A ()"
            , "import B ()"
            ]
          buildPackageError projC "" "dependencies with same unit id but conflicting package ids: a-0.0.1"

    , testCaseSteps "Error on newer LF data-dependency" $ \step -> withTempDir $ \tmpDir -> do
          step "Building 'a"
          createDirectoryIfMissing True (tmpDir </> "a")
          writeFileUTF8 (tmpDir </> "a" </> "daml.yaml") $ unlines
              [ "sdk-version: " <> componentVersionString
              , "version: 0.0.1"
              , "name: a"
              , "source: ."
              , "dependencies: [daml-prim, daml-stdlib]"
              , "build-options: [--target=2.dev]"
              ]
          writeFileUTF8 (tmpDir </> "a" </> "A.daml") $ unlines
              [ "module A where"
              ]
          withCurrentDirectory (tmpDir </> "a") $ callProcessSilent damlc ["build", "-o", tmpDir </> "a" </> "a.dar"]

          step "Building b"
          createDirectoryIfMissing True (tmpDir </> "b")
          writeFileUTF8 (tmpDir </> "b" </> "daml.yaml") $ unlines
              [ "sdk-version: " <> componentVersionString
              , "version: 0.0.1"
              , "name: b"
              , "source: ."
              , "dependencies:"
              , "  - daml-prim"
              , "  - daml-stdlib"
              , "data-dependencies:"
              , "  - " <> show (tmpDir </> "a" </> "a.dar")
              , "build-options: [--target=2.1]"
              ]
          writeFileUTF8 (tmpDir </> "b" </> "B.daml") $ unlines
              [ "module B where"
              , "import A ()"
              ]
          buildPackageError (tmpDir </> "b") "" "Targeted LF version 2.1 but dependencies have incompatible LF versions"

    , testCaseSteps "Error on newer LF dependency" $ \step -> withTempDir $ \tmpDir -> do
          step "Building 'a"
          createDirectoryIfMissing True (tmpDir </> "a")
          writeFileUTF8 (tmpDir </> "a" </> "daml.yaml") $ unlines
              [ "sdk-version: " <> componentVersionString
              , "version: 0.0.1"
              , "name: a"
              , "source: ."
              , "dependencies: [daml-prim, daml-stdlib]"
              , "build-options: [--target=2.dev]"
              ]
          writeFileUTF8 (tmpDir </> "a" </> "A.daml") $ unlines
              [ "module A where"
              ]
          withCurrentDirectory (tmpDir </> "a") $ callProcessSilent damlc ["build", "-o", tmpDir </> "a" </> "a.dar"]

          step "Building b"
          createDirectoryIfMissing True (tmpDir </> "b")
          writeFileUTF8 (tmpDir </> "b" </> "daml.yaml") $ unlines
              [ "sdk-version: " <> componentVersionString
              , "version: 0.0.1"
              , "name: b"
              , "source: ."
              , "dependencies:"
              , "  - daml-prim"
              , "  - daml-stdlib"
              , "  - " <> show (tmpDir </> "a" </> "a.dar")
              , "build-options: [--target=2.1]"
              ]
          writeFileUTF8 (tmpDir </> "b" </> "B.daml") $ unlines
              [ "module B where"
              , "import A ()"
              ]
          buildPackageError (tmpDir </> "b") "" "Targeted LF version 2.1 but dependencies have different LF versions"

    , testCaseSteps "Error on inconsistent LF dependency" $ \step -> withTempDir $ \tmpDir -> do
          step "Building 'a"
          createDirectoryIfMissing True (tmpDir </> "a")
          writeFileUTF8 (tmpDir </> "a" </> "daml.yaml") $ unlines
              [ "sdk-version: " <> componentVersionString
              , "version: 0.0.1"
              , "name: a"
              , "source: ."
              , "dependencies: [daml-prim, daml-stdlib]"
              , "build-options: [--target=2.1]"
              ]
          writeFileUTF8 (tmpDir </> "a" </> "A.daml") $ unlines
              [ "module A where"
              ]
          withCurrentDirectory (tmpDir </> "a") $ callProcessSilent damlc ["build", "-o", tmpDir </> "a" </> "a.dar"]

          step "Building b"
          createDirectoryIfMissing True (tmpDir </> "b")
          writeFileUTF8 (tmpDir </> "b" </> "daml.yaml") $ unlines
              [ "sdk-version: " <> componentVersionString
              , "version: 0.0.1"
              , "name: b"
              , "source: ."
              , "dependencies:"
              , "  - daml-prim"
              , "  - daml-stdlib"
              , "  - " <> show (tmpDir </> "a" </> "a.dar")
              , "build-options: [--target=2.dev]"
              ]
          writeFileUTF8 (tmpDir </> "b" </> "B.daml") $ unlines
              [ "module B where"
              , "import A ()"
              ]
          buildPackageError (tmpDir </> "b") "" "Targeted LF version 2.dev but dependencies have different LF versions"

    , testCase "build-options + package-root" $ withTempDir $ \projDir -> do
          createDirectoryIfMissing True (projDir </> "src")
          writeFileUTF8 (projDir </> "daml.yaml") $ unlines
            [ "sdk-version: " <> componentVersionString
            , "name: a"
            , "version: 0.0.1"
            , "source: src"
            , "dependencies: [daml-prim, daml-stdlib]"
            , "build-options: [\"--ghc-option=-Werror\"]"
            ]
          writeFileUTF8 (projDir </> "src" </> "A.daml") $ unlines
            [ "module A where"
            , "f : Optional a -> a"
            , "f (Some a) = a"
            ]
          (exitCode, _, stderr) <- readProcessWithExitCode damlc ["build", "--package-root", projDir] ""
          exitCode @?= ExitFailure 1
          assertBool ("Expected \"non-exhaustive\" error in stderr but got: " <> show stderr) ("non-exhaustive" `isInfixOf` stderr)

    , testCaseSteps "data-dependencies + exposed-modules" $ \step -> withTempDir $ \projDir -> do
        -- Since the order in which dependencies are processed depends on their PackageIds,
        -- which in turn depends on their contents, we also test buildLfPackageGraph' directly,
        -- in the property-based test below.
          step "Building dependency"
          createDirectoryIfMissing True (projDir </> "dependency")
          writeFileUTF8 (projDir </> "dependency" </> "daml.yaml") $ unlines
            [ "sdk-version: " <> componentVersionString
            , "name: dependency"
            , "version: 0.0.1"
            , "source: ."
            , "dependencies: [daml-prim, daml-stdlib]"
            , "exposed-modules: [B]"
            ]
          writeFileUTF8 (projDir </> "dependency" </> "A.daml") $ unlines
            [ "module A where"
            ]
          writeFileUTF8 (projDir </> "dependency" </> "B.daml") $ unlines
            [ "module B where"
            , "class C a where f : a"
            ]
          withCurrentDirectory (projDir </> "dependency") $ callProcessSilent damlc ["build", "-o", "dependency.dar"]

          step "Building data-dependency"
          createDirectoryIfMissing True (projDir </> "data-dependency")
          writeFileUTF8 (projDir </> "data-dependency" </> "daml.yaml") $ unlines
            [ "sdk-version: " <> componentVersionString
            , "name: data-dependency"
            , "version: 0.0.1"
            , "source: ."
            , "dependencies: [daml-prim, daml-stdlib]"
            ]
          writeFileUTF8 (projDir </> "data-dependency" </> "B.daml") $ unlines
            [ "module B where"
            , "class C a where f : a"
            ]
          writeFileUTF8 (projDir </> "data-dependency" </> "C.daml") $ unlines
            [ "module C where"
            , "import B"
            , "data Foo = Foo"
            , "instance C Foo where f = Foo"
            ]
          withCurrentDirectory (projDir </> "data-dependency") $ callProcessSilent damlc ["build", "-o", "data-dependency.dar"]

          step "Building main"
          createDirectoryIfMissing True (projDir </> "main")
          writeFileUTF8 (projDir </> "main" </> "daml.yaml") $ unlines
            [ "sdk-version: " <> componentVersionString
            , "name: main"
            , "version: 0.0.1"
            , "source: ."
            , "dependencies: [daml-prim, daml-stdlib, " <> show (projDir </> "dependency" </> "dependency.dar") <> "]"
            , "data-dependencies: [" <> show (projDir </> "data-dependency" </> "data-dependency.dar") <>  "]"
            ]
          writeFileUTF8 (projDir </> "main" </> "Main.daml") $ unlines
            [ "module Main where"
            , "import \"dependency\" B"
            , "import C"
            , "foo : Foo"
            , "foo = f"
            ]
          withCurrentDirectory (projDir </> "main") $ callProcessSilent damlc ["build", "-o", "main.dar"]

    , testProperty "a dependency without data-dependencies should be reachable from any data-dependency in the dependency graph" $ \(n1 :: Int) (n2 :: Int) ->
        let
          intPkgId = LF.PackageId . Text.pack . show
          p1 = intPkgId n1
          p2 = intPkgId n2
          (graph, _vertexToNode, keyToVertex) =
            buildLfPackageGraph' @LF.PackageId @LF.PackageId
              BuildLfPackageGraphMetaArgs
                { getDecodedDalfPath = show
                , getDecodedDalfUnitId = stringToUnitId . show
                , getDecodedDalfPkg = id
                , getDalfPkgId = id
                , getDalfPkgRefs = const []
                }
              BuildLfPackageGraphArgs
                { builtinDeps = Set.empty
                , stablePkgs = Set.empty
                , dataDeps = [p1]
                , deps = [p2]
                }
        in
          fromMaybe False $
            Graph.path graph
              <$> keyToVertex p1
              <*> keyToVertex p2

    , testCaseSteps "dependency with data-dependency" $ \step -> withTempDir $ \projDir -> do
          -- This tests that a Daml package ('main') can depend on a package ('dependency') which in turn
          -- has a data-dependency on a third package ('data-dependency'). Note that, as usual, all the
          -- transitive dependencies of a dependency need to be stated in the `daml.yaml` file -
          -- in this case, 'data-dependency' is also a data-dependency of 'main'.
          step "Building data-dependency"
          createDirectoryIfMissing True (projDir </> "data-dependency")
          writeFileUTF8 (projDir </> "data-dependency" </> "daml.yaml") $ unlines
            [ "sdk-version: " <> componentVersionString
            , "name: data-dependency"
            , "version: 0.0.1"
            , "source: ."
            , "dependencies: [daml-prim, daml-stdlib]"
            ]
          writeFileUTF8 (projDir </> "data-dependency" </> "A.daml") $ unlines
            [ "module A where"
            , "class C a where f : a"
            ]
          writeFileUTF8 (projDir </> "data-dependency" </> "B.daml") $ unlines
            [ "module B where"
            , "import A"
            , "data Foo = Foo deriving (Eq)"
            , "instance C Foo where f = Foo"
            ]
          withCurrentDirectory (projDir </> "data-dependency") $ callProcessSilent damlc ["build", "-o", "data-dependency.dar"]

          step "Building dependency"
          createDirectoryIfMissing True (projDir </> "dependency")
          writeFileUTF8 (projDir </> "dependency" </> "daml.yaml") $ unlines
            [ "sdk-version: " <> componentVersionString
            , "name: dependency"
            , "version: 0.0.1"
            , "source: ."
            , "dependencies: [daml-prim, daml-stdlib]"
            , "data-dependencies: [" <> show (projDir </> "data-dependency" </> "data-dependency.dar") <>  "]"
            ]
          writeFileUTF8 (projDir </> "dependency" </> "C.daml") $ unlines
            [ "module C where"
            , "import A"
            , "import B"
            , "bar : (Foo, Foo)"
            , "bar = (Foo, f)"
            ]
          withCurrentDirectory (projDir </> "dependency") $ callProcessSilent damlc ["build", "-o", "dependency.dar"]

          step "Building main"
          createDirectoryIfMissing True (projDir </> "main")
          writeFileUTF8 (projDir </> "main" </> "daml.yaml") $ unlines
            [ "sdk-version: " <> componentVersionString
            , "name: main"
            , "version: 0.0.1"
            , "source: ."
            , "dependencies: [daml-prim, daml-stdlib, " <> show (projDir </> "dependency" </> "dependency.dar") <> "]"
            , "data-dependencies: [" <> show (projDir </> "data-dependency" </> "data-dependency.dar") <>  "]"
            ]
          writeFileUTF8 (projDir </> "main" </> "Main.daml") $ unlines
            [ "module Main where"
            , "import B"
            , "import C"
            , "eq : Bool"
            , "eq = x == y && x == Foo"
            , "  where (x, y) = bar"
            ]
          withCurrentDirectory (projDir </> "main") $ callProcessSilent damlc ["build", "-o", "main.dar"]
    , testCaseSteps "dependency with data-dependency 2" $ \step -> withTempDir $ \projDir -> do
          -- This is identical to the test case above except for the fact that
          -- 'data-dependency' is a _dependency_ (NOT a data-dependency) of 'main',
          -- which should still work.
          step "Building data-dependency"
          createDirectoryIfMissing True (projDir </> "data-dependency")
          writeFileUTF8 (projDir </> "data-dependency" </> "daml.yaml") $ unlines
            [ "sdk-version: " <> componentVersionString
            , "name: data-dependency"
            , "version: 0.0.1"
            , "source: ."
            , "dependencies: [daml-prim, daml-stdlib]"
            ]
          writeFileUTF8 (projDir </> "data-dependency" </> "A.daml") $ unlines
            [ "module A where"
            , "class C a where f : a"
            ]
          writeFileUTF8 (projDir </> "data-dependency" </> "B.daml") $ unlines
            [ "module B where"
            , "import A"
            , "data Foo = Foo deriving (Eq)"
            , "instance C Foo where f = Foo"
            ]
          withCurrentDirectory (projDir </> "data-dependency") $ callProcessSilent damlc ["build", "-o", "data-dependency.dar"]

          step "Building dependency"
          createDirectoryIfMissing True (projDir </> "dependency")
          writeFileUTF8 (projDir </> "dependency" </> "daml.yaml") $ unlines
            [ "sdk-version: " <> componentVersionString
            , "name: dependency"
            , "version: 0.0.1"
            , "source: ."
            , "dependencies: [daml-prim, daml-stdlib]"
            , "data-dependencies: [" <> show (projDir </> "data-dependency" </> "data-dependency.dar") <>  "]"
            ]
          writeFileUTF8 (projDir </> "dependency" </> "C.daml") $ unlines
            [ "module C where"
            , "import A"
            , "import B"
            , "bar : (Foo, Foo)"
            , "bar = (Foo, f)"
            ]
          withCurrentDirectory (projDir </> "dependency") $ callProcessSilent damlc ["build", "-o", "dependency.dar"]

          step "Building main"
          createDirectoryIfMissing True (projDir </> "main")
          writeFileUTF8 (projDir </> "main" </> "daml.yaml") $ unlines
            [ "sdk-version: " <> componentVersionString
            , "name: main"
            , "version: 0.0.1"
            , "source: ."
            , "dependencies: [daml-prim, daml-stdlib, " <> show (projDir </> "dependency" </> "dependency.dar") <> ","
                <> show (projDir </> "data-dependency" </> "data-dependency.dar") <>  "]"
            ]
          writeFileUTF8 (projDir </> "main" </> "Main.daml") $ unlines
            [ "module Main where"
            , "import B"
            , "import C"
            , "eq : Bool"
            , "eq = x == y && x == Foo"
            , "  where (x, y) = bar"
            ]
          withCurrentDirectory (projDir </> "main") $ callProcessSilent damlc ["build", "-o", "main.dar"]

    , testCaseSteps "dependency with data-dependency fail" $ \step -> withTempDir $ \projDir -> do
          -- This is identical to the two test cases above except for the fact that
          -- 'data-dependency' is not a dependency nor a data-dependency of 'main',
          -- so building 'main' fails.
          step "Building data-dependency"
          createDirectoryIfMissing True (projDir </> "data-dependency")
          writeFileUTF8 (projDir </> "data-dependency" </> "daml.yaml") $ unlines
            [ "sdk-version: " <> componentVersionString
            , "name: data-dependency"
            , "version: 0.0.1"
            , "source: ."
            , "dependencies: [daml-prim, daml-stdlib]"
            ]
          writeFileUTF8 (projDir </> "data-dependency" </> "A.daml") $ unlines
            [ "module A where"
            , "class C a where f : a"
            ]
          writeFileUTF8 (projDir </> "data-dependency" </> "B.daml") $ unlines
            [ "module B where"
            , "import A"
            , "data Foo = Foo deriving (Eq)"
            , "instance C Foo where f = Foo"
            ]
          withCurrentDirectory (projDir </> "data-dependency") $ callProcessSilent damlc ["build", "-o", "data-dependency.dar"]

          step "Building dependency"
          createDirectoryIfMissing True (projDir </> "dependency")
          writeFileUTF8 (projDir </> "dependency" </> "daml.yaml") $ unlines
            [ "sdk-version: " <> componentVersionString
            , "name: dependency"
            , "version: 0.0.1"
            , "source: ."
            , "dependencies: [daml-prim, daml-stdlib]"
            , "data-dependencies: [" <> show (projDir </> "data-dependency" </> "data-dependency.dar") <>  "]"
            ]
          writeFileUTF8 (projDir </> "dependency" </> "C.daml") $ unlines
            [ "module C where"
            , "import A"
            , "import B"
            , "bar : (Foo, Foo)"
            , "bar = (Foo, f)"
            ]
          withCurrentDirectory (projDir </> "dependency") $ callProcessSilent damlc ["build", "-o", "dependency.dar"]

          step "Building main"
          createDirectoryIfMissing True (projDir </> "main")
          writeFileUTF8 (projDir </> "main" </> "daml.yaml") $ unlines
            [ "sdk-version: " <> componentVersionString
            , "name: main"
            , "version: 0.0.1"
            , "source: ."
            , "dependencies: [daml-prim, daml-stdlib, " <> show (projDir </> "dependency" </> "dependency.dar") <> "]"
            ]
          writeFileUTF8 (projDir </> "main" </> "Main.daml") $ unlines
            [ "module Main where"
            , "import B"
            , "import C"
            , "eq : Bool"
            , "eq = x == y && x == Foo"
            , "  where (x, y) = bar"
            ]
          buildPackageError (projDir </> "main") "" "cannot satisfy --package dependency-0.0.1"

    , testCaseSteps "module-prefixes" $ \step -> withTempDir $ \dir -> do
          step "Create dep1"
          createDirectoryIfMissing True (dir </> "dep1")
          writeFileUTF8 (dir </> "dep1" </> "daml.yaml") $ unlines
            [ "sdk-version: " <> componentVersionString
            , "name: dep"
            , "version: 1.0.0"
            , "source: ."
            , "dependencies: [daml-prim, daml-stdlib]"
            ]
          writeFileUTF8 (dir </> "dep1" </> "A.daml") $ unlines
            [ "module A where"
            , "dep1 = 0"
            ]
          callProcessSilent
            damlc
            ["build", "--package-root", dir </> "dep1", "-o", dir </> "dep1" </> "dep1.dar"]
          createDirectoryIfMissing True (dir </> "dep2")
          writeFileUTF8 (dir </> "dep2" </> "daml.yaml") $ unlines
            [ "sdk-version: " <> componentVersionString
            , "name: dep"
            , "version: 2.0.0"
            , "source: ."
            , "dependencies: [daml-prim, daml-stdlib]"
            ]
          writeFileUTF8 (dir </> "dep2" </> "A.daml") $ unlines
            [ "module A where"
            , "dep2 = 0"
            ]
          callProcessSilent
            damlc
            ["build", "--package-root", dir </> "dep2", "-o", dir </> "dep2" </> "dep2.dar"]
          step "Building main"
          createDirectoryIfMissing True (dir </> "main")
          writeFileUTF8 (dir </> "main" </> "daml.yaml") $ unlines
            [ "sdk-version: " <> componentVersionString
            , "name: main"
            , "version: 0.0.1"
            , "source: ."
            , "dependencies: [daml-prim, daml-stdlib]"
            , "data-dependencies:"
            , "  - " <> show (dir </> "dep1" </> "dep1.dar")
            , "  - " <> show (dir </> "dep2" </> "dep2.dar")
            , "module-prefixes:"
            , "  dep-1.0.0: Dep1"
            , "  dep-2.0.0: Dep2"
            ]
          writeFileUTF8 (dir </> "main" </> "A.daml") $ unlines
            [ "module A where"
            , "import Dep1.A"
            , "import Dep2.A"
            , "main = dep1 + dep2"
            ]
          callProcessSilent damlc ["build", "--package-root", dir </> "main", "-o", "main.dar"]
          step "Changing module prefixes"
          writeFileUTF8 (dir </> "main" </> "daml.yaml") $ unlines
            [ "sdk-version: " <> componentVersionString
            , "name: main"
            , "version: 0.0.1"
            , "source: ."
            , "dependencies: [daml-prim, daml-stdlib]"
            , "data-dependencies:"
            , "  - " <> show (dir </> "dep1" </> "dep1.dar")
            , "  - " <> show (dir </> "dep2" </> "dep2.dar")
            , "module-prefixes:"
            , "  dep-1.0.0: Dep3"
            , "  dep-2.0.0: Dep4"
            ]
          buildPackageError (dir </> "main") "" "Could not find module"
    , testCaseSteps "the DAR carries a daml.yaml describing the build" $ \step -> withTempDir $ \projDir -> do
          step "Building a package"
          writeFileUTF8 (projDir </> "daml.yaml") $ unlines
            [ "sdk-version: " <> componentVersionString
            , "name: embedded"
            , "version: 1.0.0"
            , "source: daml"
            , "dependencies: [daml-prim, daml-stdlib]"
            , "build-options:"
            , "  - --target=2.1"
            ]
          createDirectoryIfMissing True (projDir </> "daml")
          writeFileUTF8 (projDir </> "daml" </> "Main.daml") $ unlines
            [ "module Main where"
            , "value : Int"
            , "value = 1"
            ]
          withCurrentDirectory projDir $ callProcessSilent damlc ["build", "-o", "embedded.dar"]

          step "Checking the embedded daml.yaml"
          let dar = projDir </> "embedded.dar"
          assertFileExists dar
          embedded <- embeddedDamlYamlOf dar
          assertInfixOf ("damlc:" <> componentVersionString) embedded
          assertInfixOf "name: embedded" embedded
          assertInfixOf "version: 1.0.0" embedded
          assertInfixOf "source: daml" embedded
          assertInfixOf "--target=2.1" embedded
          assertInfixOf "environment-variable-interpolation: false" embedded

    , testGroup "rebuilding a DAR from the daml.yaml it carries"
      [ testCase "a package with no dependencies" $ withTempDir $ \dir -> do
            let proj = dir </> "plain"
            createDirectoryIfMissing True (proj </> "daml")
            writeFileUTF8 (proj </> "daml.yaml") $ unlines
                [ "sdk-version: " <> componentVersionString
                , "name: plain"
                , "version: 1.0.0"
                , "source: daml"
                , "dependencies: [daml-prim, daml-stdlib]"
                ]
            writeFileUTF8 (proj </> "daml" </> "Main.daml") $ unlines
                [ "module Main where"
                , "template Holder"
                , "  with"
                , "    owner : Party"
                , "  where"
                , "    signatory owner"
                ]
            expectSameId =<< roundTripThroughDar damlc proj (dir </> "rebuild")

      , testCase "a dependency the package pointed at" $ withTempDir $ \dir -> do
            dep <- buildDependencyDar damlc dir "dep"
            let proj = dir </> "pointed"
            createDirectoryIfMissing True (proj </> "daml")
            writeFileUTF8 (proj </> "daml.yaml") $ unlines
                [ "sdk-version: " <> componentVersionString
                , "name: pointed"
                , "version: 1.0.0"
                , "source: daml"
                , "dependencies: [daml-prim, daml-stdlib]"
                , "data-dependencies: [" <> show dep <> "]"
                ]
            writeFileUTF8 (proj </> "daml" </> "Main.daml") $ unlines
                [ "module Main where"
                , "import Dep"
                , "template Holder"
                , "  with"
                , "    owner : Party"
                , "  where"
                , "    signatory owner"
                , "    nonconsuming choice Make : ContractId Asset"
                , "      controller owner"
                , "      do create Asset with owner = owner"
                ]
            expectSameId =<< roundTripThroughDar damlc proj (dir </> "rebuild")

      , testCase "a dependency the package named" $ withTempDir $ \dir -> do
            dep <- buildDependencyDar damlc dir "dep"
            let proj = dir </> "named"
            createDirectoryIfMissing True (proj </> "daml")
            writeFileUTF8 (proj </> "daml.yaml") $ unlines
                [ "sdk-version: " <> componentVersionString
                , "name: named"
                , "version: 1.0.0"
                , "source: daml"
                , "dependencies: [daml-prim, daml-stdlib, " <> show dep <> "]"
                ]
            writeFileUTF8 (proj </> "daml" </> "Main.daml") $ unlines
                [ "module Main where"
                , "import Dep"
                , "template Holder"
                , "  with"
                , "    owner : Party"
                , "  where"
                , "    signatory owner"
                , "    nonconsuming choice Make : ContractId Asset"
                , "      controller owner"
                , "      do create Asset with owner = owner"
                ]
            expectSameId =<< roundTripThroughDar damlc proj (dir </> "rebuild")

      , testCase "a package whose modules sit in subdirectories" $ withTempDir $ \dir -> do
            let proj = dir </> "nested"
            createDirectoryIfMissing True (proj </> "src" </> "A" </> "B")
            writeFileUTF8 (proj </> "daml.yaml") $ unlines
                [ "sdk-version: " <> componentVersionString
                , "name: nested"
                , "version: 1.0.0"
                , "source: src"
                , "dependencies: [daml-prim, daml-stdlib]"
                ]
            writeFileUTF8 (proj </> "src" </> "A" </> "B" </> "C.daml") $ unlines
                [ "module A.B.C where"
                , "value : Int"
                , "value = 1"
                ]
            writeFileUTF8 (proj </> "src" </> "Main.daml") $ unlines
                [ "module Main where"
                , "import A.B.C"
                , "other : Int"
                , "other = value"
                ]
            expectSameId =<< roundTripThroughDar damlc proj (dir </> "rebuild")

      , testCase "a package whose source names a file rather than a directory" $ withTempDir $ \dir -> do
            let proj = dir </> "file-source"
            createDirectoryIfMissing True (proj </> "daml")
            writeFileUTF8 (proj </> "daml.yaml") $ unlines
                [ "sdk-version: " <> componentVersionString
                , "name: file-source"
                , "version: 1.0.0"
                , "source: daml/Main.daml"
                , "dependencies: [daml-prim, daml-stdlib]"
                ]
            writeFileUTF8 (proj </> "daml" </> "Sibling.daml") $ unlines
                [ "module Sibling where"
                , "template Asset"
                , "  with"
                , "    owner : Party"
                , "  where"
                , "    signatory owner"
                ]
            writeFileUTF8 (proj </> "daml" </> "Main.daml") $ unlines
                [ "module Main where"
                , "import Sibling"
                , "template Holder"
                , "  with"
                , "    owner : Party"
                , "  where"
                , "    signatory owner"
                , "    nonconsuming choice Make : ContractId Asset"
                , "      controller owner"
                , "      do create Asset with owner = owner"
                ]
            expectSameId =<< roundTripThroughDar damlc proj (dir </> "rebuild")

      , testCase "a package with module prefixes" $ withTempDir $ \dir -> do
            dep <- buildDependencyDar damlc dir "dep"
            let proj = dir </> "prefixed"
            createDirectoryIfMissing True (proj </> "daml")
            writeFileUTF8 (proj </> "daml.yaml") $ unlines
                [ "sdk-version: " <> componentVersionString
                , "name: prefixed"
                , "version: 1.0.0"
                , "source: daml"
                , "dependencies: [daml-prim, daml-stdlib]"
                , "data-dependencies: [" <> show dep <> "]"
                , "module-prefixes:"
                , "  dep-1.0.0: V1"
                ]
            writeFileUTF8 (proj </> "daml" </> "Main.daml") $ unlines
                [ "module Main where"
                , "import V1.Dep"
                , "template Holder"
                , "  with"
                , "    owner : Party"
                , "  where"
                , "    signatory owner"
                , "    nonconsuming choice Make : ContractId Asset"
                , "      controller owner"
                , "      do create Asset with owner = owner"
                ]
            expectSameId =<< roundTripThroughDar damlc proj (dir </> "rebuild")

      , testCase "a target given on the command line does not reach the embedded daml.yaml" $ withTempDir $ \dir -> do
            let proj = dir </> "targeted"
            createDirectoryIfMissing True (proj </> "daml")
            writeFileUTF8 (proj </> "daml.yaml") $ unlines
                [ "sdk-version: " <> componentVersionString
                , "name: targeted"
                , "version: 1.0.0"
                , "source: daml"
                , "dependencies: [daml-prim, daml-stdlib]"
                ]
            writeFileUTF8 (proj </> "daml" </> "Main.daml") $ unlines
                [ "module Main where"
                , "template Holder"
                , "  with"
                , "    owner : Party"
                , "  where"
                , "    signatory owner"
                ]
            withCurrentDirectory proj $
                callProcessSilent damlc ["build", "--target=2.1", "-o", "built.dar"]
            embedded <- embeddedDamlYamlOf (proj </> "built.dar")
            assertNotInfixOf "--target" embedded
            built <- mainPackageIdOf (proj </> "built.dar")
            rebuilt <- rebuildFromDar damlc (proj </> "built.dar") (dir </> "rebuild")
            expectDifferentId (built, rebuilt)

      , testCase "a package whose daml.yaml used an environment variable" $ withTempDir $ \dir -> do
            let proj = dir </> "interpolated"
            createDirectoryIfMissing True (proj </> "daml")
            writeFileUTF8 (proj </> "daml.yaml") $ unlines
                [ "sdk-version: " <> componentVersionString
                , "name: interpolated"
                , "version: 1.0.0"
                , "source: ${PACKAGING_TEST_SOURCE}"
                , "dependencies: [daml-prim, daml-stdlib]"
                ]
            writeFileUTF8 (proj </> "daml" </> "Main.daml") $ unlines
                [ "module Main where"
                , "template Holder"
                , "  with"
                , "    owner : Party"
                , "  where"
                , "    signatory owner"
                ]
            withCurrentDirectory proj $
                callProcessSilentWithEnv [("PACKAGING_TEST_SOURCE", "daml")] damlc
                    ["build", "-o", "built.dar"]
            built <- mainPackageIdOf (proj </> "built.dar")
            -- Rebuilt with the variable gone from the environment.
            rebuilt <- rebuildFromDar damlc (proj </> "built.dar") (dir </> "rebuild")
            expectSameId (built, rebuilt)

      , testCase "a package that set its own output path" $ withTempDir $ \dir -> do
            let proj = dir </> "output"
            createDirectoryIfMissing True (proj </> "daml")
            writeFileUTF8 (proj </> "daml.yaml") $ unlines
                [ "sdk-version: " <> componentVersionString
                , "name: output"
                , "version: 1.0.0"
                , "source: daml"
                , "dependencies: [daml-prim, daml-stdlib]"
                , "build-options:"
                , "  - --output=" <> (dir </> "elsewhere" </> "custom.dar")
                ]
            writeFileUTF8 (proj </> "daml" </> "Main.daml") $ unlines
                [ "module Main where"
                , "template Holder"
                , "  with"
                , "    owner : Party"
                , "  where"
                , "    signatory owner"
                ]
            expectSameId =<< roundTripThroughDar damlc proj (dir </> "rebuild")

      , testCase "a package that upgrades another" $ withTempDir $ \dir -> do
            let v1 = dir </> "v1"
            createDirectoryIfMissing True (v1 </> "daml")
            writeFileUTF8 (v1 </> "daml.yaml") $ unlines
                [ "sdk-version: " <> componentVersionString
                , "name: upgraded"
                , "version: 1.0.0"
                , "source: daml"
                , "dependencies: [daml-prim, daml-stdlib]"
                ]
            writeFileUTF8 (v1 </> "daml" </> "Main.daml") $ unlines
                [ "module Main where"
                , "template Holder"
                , "  with"
                , "    owner : Party"
                , "  where"
                , "    signatory owner"
                ]
            withCurrentDirectory v1 $ callProcessSilent damlc ["build", "-o", "v1.dar"]
            predecessor <- mainPackageIdOf (v1 </> "v1.dar")

            let v2 = dir </> "v2"
            createDirectoryIfMissing True (v2 </> "daml")
            writeFileUTF8 (v2 </> "daml.yaml") $ unlines
                [ "sdk-version: " <> componentVersionString
                , "name: upgraded"
                , "version: 2.0.0"
                , "source: daml"
                , "dependencies: [daml-prim, daml-stdlib]"
                , "upgrades: " <> (v1 </> "v1.dar")
                ]
            writeFileUTF8 (v2 </> "daml" </> "Main.daml") $ unlines
                [ "module Main where"
                , "template Holder"
                , "  with"
                , "    owner : Party"
                , "  where"
                , "    signatory owner"
                ]
            withCurrentDirectory v2 $ callProcessSilent damlc ["build", "-o", "v2.dar"]
            embedded <- embeddedDamlYamlOf (v2 </> "v2.dar")
            assertInfixOf ("upgrades: " <> Text.unpack (LF.unPackageId predecessor)) embedded
            assertInfixOf "--typecheck-upgrades=no" embedded
            rebuilt <- rebuildFromDar damlc (v2 </> "v2.dar") (dir </> "rebuild")
            built <- mainPackageIdOf (v2 </> "v2.dar")
            expectSameId (built, rebuilt)
      ]

    , testGroup "unpack-dar and verify"
      [ testCase "a plain package unpacks into a directory that builds" $ withTempDir $ \dir -> do
            dar <- buildPlainDar damlc dir "plain"
            let unpacked = dir </> "unpacked"
            out <- unpackDarOrFail damlc dar unpacked
            assertInfixOf unpacked out
            built <- mainPackageIdOf dar
            assertInfixOf (Text.unpack (LF.unPackageId built)) out
            -- The embedded source: is relative to the package root, so the modules belong under it, not under the package directory.
            assertFileExists (unpacked </> "daml.yaml")
            assertFileExists (unpacked </> "daml" </> "Main.daml")
            rebuildOrFail damlc unpacked

      , testCase "verify reproduces a plain package" $ withTempDir $ \dir -> do
            dar <- buildPlainDar damlc dir "plain"
            built <- mainPackageIdOf dar
            out <- expectVerify damlc dar ExitSuccess
            assertInfixOf "verified" out
            assertInfixOf dar out
            assertInfixOf (Text.unpack (LF.unPackageId built)) out

      , testCase "verify reproduces a package that points at a dependency" $ withTempDir $ \dir -> do
            dep <- buildDependencyDar damlc dir "dep"
            let proj = dir </> "pointed"
            createDirectoryIfMissing True (proj </> "daml")
            writeFileUTF8 (proj </> "daml.yaml") $ unlines
                [ "sdk-version: " <> componentVersionString
                , "name: pointed"
                , "version: 1.0.0"
                , "source: daml"
                , "dependencies: [daml-prim, daml-stdlib]"
                , "data-dependencies: [" <> show dep <> "]"
                ]
            writeFileUTF8 (proj </> "daml" </> "Main.daml") $ unlines
                [ "module Main where"
                , "import Dep"
                , "template Holder"
                , "  with"
                , "    owner : Party"
                , "  where"
                , "    signatory owner"
                , "    nonconsuming choice Make : ContractId Asset"
                , "      controller owner"
                , "      do create Asset with owner = owner"
                ]
            withCurrentDirectory proj $ callProcessSilent damlc ["build", "-o", "built.dar"]
            void $ expectVerify damlc (proj </> "built.dar") ExitSuccess

      , testCase "verify reproduces a package with module prefixes" $ withTempDir $ \dir -> do
            dep <- buildDependencyDar damlc dir "dep"
            let proj = dir </> "prefixed"
            createDirectoryIfMissing True (proj </> "daml")
            writeFileUTF8 (proj </> "daml.yaml") $ unlines
                [ "sdk-version: " <> componentVersionString
                , "name: prefixed"
                , "version: 1.0.0"
                , "source: daml"
                , "dependencies: [daml-prim, daml-stdlib]"
                , "data-dependencies: [" <> show dep <> "]"
                , "module-prefixes:"
                , "  dep-1.0.0: V1"
                ]
            writeFileUTF8 (proj </> "daml" </> "Main.daml") $ unlines
                [ "module Main where"
                , "import V1.Dep"
                , "template Holder"
                , "  with"
                , "    owner : Party"
                , "  where"
                , "    signatory owner"
                , "    nonconsuming choice Make : ContractId Asset"
                , "      controller owner"
                , "      do create Asset with owner = owner"
                ]
            withCurrentDirectory proj $ callProcessSilent damlc ["build", "-o", "built.dar"]
            void $ expectVerify damlc (proj </> "built.dar") ExitSuccess

      , testCase "verify reproduces a package whose source names a file" $ withTempDir $ \dir -> do
            let proj = dir </> "filesource"
            createDirectoryIfMissing True (proj </> "daml")
            writeFileUTF8 (proj </> "daml.yaml") $ unlines
                [ "sdk-version: " <> componentVersionString
                , "name: filesource"
                , "version: 1.0.0"
                , "source: daml/Main.daml"
                , "dependencies: [daml-prim, daml-stdlib]"
                ]
            writeFileUTF8 (proj </> "daml" </> "Main.daml") $ unlines
                [ "module Main where"
                , "import Helper"
                , "value : Int"
                , "value = helper"
                ]
            writeFileUTF8 (proj </> "daml" </> "Helper.daml") $ unlines
                [ "module Helper where"
                , "helper : Int"
                , "helper = 1"
                ]
            withCurrentDirectory proj $ callProcessSilent damlc ["build", "-o", "built.dar"]
            let unpacked = dir </> "unpacked"
            void $ unpackDarOrFail damlc (proj </> "built.dar") unpacked
            assertFileExists (unpacked </> "daml" </> "Main.daml")
            assertFileExists (unpacked </> "daml" </> "Helper.daml")
            void $ expectVerify damlc (proj </> "built.dar") ExitSuccess

      , testCase "verify reproduces a package whose source names a nested file" $ withTempDir $ \dir -> do
            let proj = dir </> "nestedsource"
            createDirectoryIfMissing True (proj </> "daml" </> "A" </> "B")
            writeFileUTF8 (proj </> "daml.yaml") $ unlines
                [ "sdk-version: " <> componentVersionString
                , "name: nestedsource"
                , "version: 1.0.0"
                , "source: daml/A/B/C.daml"
                , "dependencies: [daml-prim, daml-stdlib]"
                ]
            writeFileUTF8 (proj </> "daml" </> "A" </> "B" </> "C.daml") $ unlines
                [ "module A.B.C where"
                , "value : Int"
                , "value = 1"
                ]
            withCurrentDirectory proj $ callProcessSilent damlc ["build", "-o", "built.dar"]
            let unpacked = dir </> "unpacked"
            void $ unpackDarOrFail damlc (proj </> "built.dar") unpacked
            -- takeDirectory of source: would be daml/A/B here, which would
            -- nest the module a second time.
            assertFileExists (unpacked </> "daml" </> "A" </> "B" </> "C.daml")
            void $ expectVerify damlc (proj </> "built.dar") ExitSuccess

      , testCase "verify reproduces a package with source . and nested modules" $ withTempDir $ \dir -> do
            let proj = dir </> "dotsource"
            createDirectoryIfMissing True (proj </> "A" </> "B")
            writeFileUTF8 (proj </> "daml.yaml") $ unlines
                [ "sdk-version: " <> componentVersionString
                , "name: dotsource"
                , "version: 1.0.0"
                , "source: ."
                , "dependencies: [daml-prim, daml-stdlib]"
                ]
            writeFileUTF8 (proj </> "Main.daml") $ unlines
                [ "module Main where"
                , "import A.B.C"
                , "other : Int"
                , "other = value"
                ]
            writeFileUTF8 (proj </> "A" </> "B" </> "C.daml") $ unlines
                [ "module A.B.C where"
                , "value : Int"
                , "value = 1"
                ]
            withCurrentDirectory proj $ callProcessSilent damlc ["build", "-o", "built.dar"]
            let unpacked = dir </> "unpacked"
            void $ unpackDarOrFail damlc (proj </> "built.dar") unpacked
            -- The sources are moved, not copied: a copy would leave each
            -- module both at the root and under the package directory, and the
            -- rebuild would then see it twice.
            shipped <- filter ((".daml" ==) . takeExtension) <$> listFilesRecursive unpacked
            assertEqual "a module was left in place as well as moved" 2 (length shipped)
            void $ expectVerify damlc (proj </> "built.dar") ExitSuccess

      , testCase "verify reproduces a package that set its own output path" $ withTempDir $ \dir -> do
            let proj = dir </> "ownoutput"
            createDirectoryIfMissing True (proj </> "daml")
            writeFileUTF8 (proj </> "daml.yaml") $ unlines
                [ "sdk-version: " <> componentVersionString
                , "name: ownoutput"
                , "version: 1.0.0"
                , "source: daml"
                , "dependencies: [daml-prim, daml-stdlib]"
                , "build-options:"
                , "  - --output=" <> (dir </> "elsewhere" </> "custom.dar")
                ]
            writeFileUTF8 (proj </> "daml" </> "Main.daml") $ unlines
                [ "module Main where"
                , "template Holder"
                , "  with"
                , "    owner : Party"
                , "  where"
                , "    signatory owner"
                ]
            withCurrentDirectory proj $ callProcessSilent damlc ["build"]
            void $ expectVerify damlc (dir </> "elsewhere" </> "custom.dar") ExitSuccess

      , testCase "a DAR with no embedded daml.yaml is not verifiable" $ withTempDir $ \dir -> do
            let proj = dir </> "escaping"
            createDirectoryIfMissing True (proj </> "daml")
            createDirectoryIfMissing True (dir </> "outside")
            writeFileUTF8 (proj </> "daml.yaml") $ unlines
                [ "sdk-version: " <> componentVersionString
                , "name: escaping"
                , "version: 1.0.0"
                , "source: ../outside"
                , "dependencies: [daml-prim, daml-stdlib]"
                ]
            writeFileUTF8 (dir </> "outside" </> "Main.daml") $ unlines
                [ "module Main where"
                , "value : Int"
                , "value = 1"
                ]
            withCurrentDirectory proj $ callProcessSilent damlc ["build", "-o", "built.dar"]
            -- Not a corrupt archive: damlc writes no embedded file when
            -- source: resolves outside the package root.
            out <- expectVerify damlc (proj </> "built.dar") (ExitFailure 3)
            assertInfixOf "no daml.yaml" out
            (exit, unpackOut, unpackErr) <- readProcessWithExitCode damlc
                ["unpack-dar", proj </> "built.dar", dir </> "unpacked"] ""
            assertEqual "unpack-dar did not refuse the DAR" (ExitFailure 1) exit
            assertInfixOf "no daml.yaml" (unpackOut <> unpackErr)

      , testCase "a DAR with a module whose source was removed is not verifiable" $ withTempDir $ \dir -> do
            let proj = dir </> "incomplete"
            createDirectoryIfMissing True (proj </> "daml")
            writeFileUTF8 (proj </> "daml.yaml") $ unlines
                [ "sdk-version: " <> componentVersionString
                , "name: incomplete"
                , "version: 1.0.0"
                , "source: daml"
                , "dependencies: [daml-prim, daml-stdlib]"
                ]
            writeFileUTF8 (proj </> "daml" </> "Main.daml") $ unlines
                [ "module Main where"
                , "import Helper"
                , "value : Int"
                , "value = helper"
                ]
            writeFileUTF8 (proj </> "daml" </> "Helper.daml") $ unlines
                [ "module Helper where"
                , "helper : Int"
                , "helper = 1"
                ]
            withCurrentDirectory proj $ callProcessSilent damlc ["build", "-o", "built.dar"]
            helper <- darEntryEnding (proj </> "built.dar") "Helper.daml"
            let stripped = dir </> "stripped.dar"
            removeDarEntry (proj </> "built.dar") stripped helper
            out <- expectVerify damlc stripped (ExitFailure 3)
            assertInfixOf "no source for Helper" out
            -- unpack-dar still leaves the tree and names the module, because
            -- naming it before the build fails is the whole value.
            unpackOut <- unpackDarOrFail damlc stripped (dir </> "unpacked")
            assertInfixOf "no source for Helper" unpackOut

      , testCase "a DAR whose entry escapes the output directory is refused" $ withTempDir $ \dir -> do
            dar <- buildPlainDar damlc dir "plain"
            let slipping = dir </> "slipping.dar"
            replaceDarEntry dar slipping (".." </> "escaped") "owned"
            (exit, out, err) <- readProcessWithExitCode damlc
                ["unpack-dar", slipping, dir </> "unpacked"] ""
            assertEqual "unpack-dar did not refuse the escaping entry" (ExitFailure 1) exit
            assertInfixOf "escaped" (out <> err)
            escapedExists <- doesFileExist (dir </> "escaped")
            assertBool "the escaping entry was written" (not escapedExists)

      , testCase "an embedded name the main DALF does not hold is not verifiable" $
          withTempDir $ \dir -> do
            dar <- buildPlainDar damlc dir "plain"
            let renamed = dir </> "renamed.dar"
            withEmbeddedDamlYaml dar renamed $
                embeddedDamlYamlFor "other" [damlcComponentEntry] []
            expectNotVerifiable damlc renamed dir (ExitFailure 3)
                "the main DALF names the package \"plain-1.0.0\""

      , testCase "a DAR whose main DALF does not decode is refused with no tree" $
          withTempDir $ \dir -> do
            dar <- buildPlainDar damlc dir "plain"
            mainDalf <- darEntryBeginning dar "plain-1.0.0-"
            let corrupt = dir </> "corrupt.dar"
            replaceDarEntry dar corrupt mainDalf "not a dalf"
            let unpacked = dir </> "unpacked"
            (exit, out, err) <- readProcessWithExitCode damlc
                ["unpack-dar", corrupt, unpacked] ""
            assertEqual "unpack-dar did not refuse the corrupt main DALF" (ExitFailure 1) exit
            assertInfixOf corrupt (out <> err)
            written <- doesDirectoryExist unpacked
            assertBool "unpack-dar left a tree for the DAR it refused" (not written)

      , testCase "a DAR with a second daml.yaml entry is refused" $ withTempDir $ \dir -> do
            dar <- buildPlainDar damlc dir "plain"
            let doubled = dir </> "doubled.dar"
            -- The checks read one entry and a build reads the other, so the
            -- second file would carry whatever the first one hid.
            duplicateDarEntry dar doubled "daml.yaml" $ BSL.Char8.pack $ unlines $
                embeddedDamlYamlFor "plain" [damlcComponentEntry]
                    ["build-options: ['--cpp=./pp.sh']"]
            expectRefusedBeforeUnpacking damlc doubled dir
                "more than one entry that is written to"

      , testCase "a second daml.yaml entry spelled with a leading dot is refused" $
          withTempDir $ \dir -> do
            dar <- buildPlainDar damlc dir "plain"
            let doubled = dir </> "dotted.dar"
            duplicateDarEntry dar doubled "./daml.yaml" $ BSL.Char8.pack $ unlines $
                embeddedDamlYamlFor "plain" [damlcComponentEntry]
                    ["build-options: ['--cpp=./pp.sh']"]
            expectRefusedBeforeUnpacking damlc doubled dir
                "more than one entry that is written to"

      , testCase "a DAR with a directory entry verifies" $ withTempDir $ \dir -> do
            dar <- buildPlainDar damlc dir "plain"
            let withDirectory = dir </> "with-directory.dar"
            replaceDarEntry dar withDirectory "daml/" ""
            let work = dir </> "work"
            out <- expectVerifyWith damlc ["--work-directory", work] withDirectory ExitSuccess
            assertInfixOf "verified" out
            assertFileExists (work </> "unpacked" </> "daml" </> "Main.daml")

      , testCase "a directory entry that escapes the output directory is refused" $
          withTempDir $ \dir -> do
            dar <- buildPlainDar damlc dir "plain"
            let slipping = dir </> "slipping-directory.dar"
            replaceDarEntry dar slipping "../escaped/" ""
            expectRefusedBeforeUnpacking damlc slipping dir "resolves outside the output directory"

      , testCase "a DAR whose source changed reports a mismatch" $ withTempDir $ \dir -> do
            dar <- buildPlainDar damlc dir "plain"
            main <- darEntryEnding dar "Main.daml"
            let tampered = dir </> "tampered.dar"
            replaceDarEntry dar tampered main $ BSL.Char8.pack $ unlines
                [ "module Main where"
                , "template Holder"
                , "  with"
                , "    owner : Party"
                , "  where"
                , "    signatory owner"
                , "    nonconsuming choice Touch : ()"
                , "      controller owner"
                , "      do pure ()"
                ]
            -- A changed source has to land on mismatch, not on not verifiable:
            -- otherwise a report of tampering and a DAR that cannot be checked
            -- are the same answer.
            out <- expectVerify damlc tampered (ExitFailure 1)
            assertInfixOf "mismatch" out

      , testCase "a DAR whose source does not compile reports a build failure" $ withTempDir $ \dir -> do
            dar <- buildPlainDar damlc dir "plain"
            main <- darEntryEnding dar "Main.daml"
            let broken = dir </> "broken.dar"
            replaceDarEntry dar broken main $ BSL.Char8.pack $ unlines
                [ "module Main where"
                , "value : Int"
                , "value = \"not an Int\""
                ]
            out <- expectVerify damlc broken (ExitFailure 2)
            assertInfixOf "build failed" out

      , testCase "a DAR built by another damlc reports the wrong compiler" $ withTempDir $ \dir -> do
            dar <- buildPlainDar damlc dir "plain"
            embedded <- BSL.Char8.unpack <$> darEntryContents dar "daml.yaml"
            let otherCompiler = componentVersionString <> "-not-this-compiler"
                rewritten = unlines
                    [ if "- damlc:" `isPrefixOf` line
                        then "- damlc:" <> otherCompiler
                        else line
                    | line <- lines embedded
                    ]
                relabelled = dir </> "relabelled.dar"
            assertInfixOf otherCompiler rewritten
            replaceDarEntry dar relabelled "daml.yaml" (BSL.Char8.pack rewritten)
            -- damlc does not restrict unknown daml.yaml fields, so a rebuild
            -- would silently run on this compiler and produce a different id
            -- for a reason that has nothing to do with the contents.
            out <- expectVerify damlc relabelled (ExitFailure 4)
            assertInfixOf "wrong compiler" out
            assertInfixOf otherCompiler out

      , testCase "unpack-dar refuses an output directory that is not empty" $ withTempDir $ \dir -> do
            dar <- buildPlainDar damlc dir "plain"
            let occupied = dir </> "occupied"
            createDirectoryIfMissing True occupied
            writeFileUTF8 (occupied </> "Main.daml") "module Main where"
            (exit, out, err) <- readProcessWithExitCode damlc
                ["unpack-dar", dar, occupied] ""
            -- A rebuild in a directory holding anything else can use source the DAR never carried.
            assertEqual "unpack-dar used the occupied directory" (ExitFailure 1) exit
            assertInfixOf "empty" (out <> err)

      , testCase "a components entry naming a directory is refused" $ withTempDir $ \dir -> do
            dar <- buildPlainDar damlc dir "plain"
            let pathed = dir </> "pathed.dar"
            withEmbeddedDamlYaml dar pathed $
                embeddedDamlYamlFor "plain" ["- name: damlc", "  path: ./tool"] []
            -- dpm reads the component.yaml of that directory to decide which
            -- program performs a build, so the entry does not say that damlc
            -- built this DAR.
            expectRefusedBeforeUnpacking damlc pathed dir
                "runs the program that this component declares instead of the compiler"

      , testCase "a components entry naming an oci reference is refused" $ withTempDir $ \dir -> do
            dar <- buildPlainDar damlc dir "plain"
            let referenced = dir </> "referenced.dar"
            withEmbeddedDamlYaml dar referenced $
                embeddedDamlYamlFor "plain" ["- oci://example.invalid/damlc:1.0.0"] []
            expectRefusedBeforeUnpacking damlc referenced dir
                "runs the program that this component declares instead of the compiler"

      , testCase "a components entry that is not damlc is refused" $ withTempDir $ \dir -> do
            dar <- buildPlainDar damlc dir "plain"
            let renamed = dir </> "renamed.dar"
            withEmbeddedDamlYaml dar renamed $
                embeddedDamlYamlFor "plain" ["- notdamlc:1.0.0"] []
            expectRefusedBeforeUnpacking damlc renamed dir
                "damlc writes damlc and no other component"

      , testCase "a component.yaml in the archive is refused" $ withTempDir $ \dir -> do
            dar <- buildPlainDar damlc dir "plain"
            let carrying = dir </> "carrying.dar"
            replaceDarEntry dar carrying "component.yaml" $ BSL.Char8.pack $ unlines
                [ "name: damlc"
                , "commands:"
                , "  build: ./pp.sh"
                ]
            -- The components entry still names damlc, and dpm reads this file
            -- all the same.
            expectRefusedBeforeUnpacking damlc carrying dir
                "a DAR that damlc builds has no component.yaml"

      , testCase "a data-dependency with an absolute path is not verifiable" $ withTempDir $ \dir -> do
            dar <- buildPlainDar damlc dir "plain"
            let pointing = dir </> "pointing.dar"
            withEmbeddedDamlYaml dar pointing $ embeddedDamlYamlFor "plain"
                [damlcComponentEntry]
                ["data-dependencies: [" <> show (dir </> "dep.dar") <> "]"]
            expectNotVerifiable damlc pointing dir (ExitFailure 3)
                "a rebuild would read a file that the DAR does not carry"

      , testCase "a data-dependency above the package is not verifiable" $ withTempDir $ \dir -> do
            dar <- buildPlainDar damlc dir "plain"
            let climbing = dir </> "climbing.dar"
            withEmbeddedDamlYaml dar climbing $ embeddedDamlYamlFor "plain"
                [damlcComponentEntry]
                ["data-dependencies: ['../dep.dar']"]
            expectNotVerifiable damlc climbing dir (ExitFailure 3)
                "a rebuild would read a file that the DAR does not carry"

      , testCase "a build option naming the preprocessor is not verifiable" $ withTempDir $ \dir -> do
            dar <- buildPlainDar damlc dir "plain"
            let preprocessed = dir </> "preprocessed.dar"
            withEmbeddedDamlYaml dar preprocessed $ embeddedDamlYamlFor "plain"
                [damlcComponentEntry]
                ["build-options:", "- --cpp", "- ./pp.sh"]
            expectNotVerifiable damlc preprocessed dir (ExitFailure 3)
                "names a program that the build runs instead of the compiler"

      , testCase "a ghc-option naming the preprocessor is not verifiable" $ withTempDir $ \dir -> do
            dar <- buildPlainDar damlc dir "plain"
            let preprocessed = dir </> "preprocessed.dar"
            withEmbeddedDamlYaml dar preprocessed $ embeddedDamlYamlFor "plain"
                [damlcComponentEntry]
                ["build-options:", "- --ghc-option", "- -pgmP./pp.sh"]
            expectNotVerifiable damlc preprocessed dir (ExitFailure 3)
                "names a program that the build runs instead of the compiler"

      , testCase "a ghc-option naming the preprocessor in one element is not verifiable" $
          withTempDir $ \dir -> do
            dar <- buildPlainDar damlc dir "plain"
            let preprocessed = dir </> "preprocessed.dar"
            withEmbeddedDamlYaml dar preprocessed $ embeddedDamlYamlFor "plain"
                [damlcComponentEntry]
                ["build-options: ['--ghc-option=-pgmP./pp.sh']"]
            expectNotVerifiable damlc preprocessed dir (ExitFailure 3)
                "names a program that the build runs instead of the compiler"

      , testCase "a ghc-option reading outside the package is not verifiable" $
          withTempDir $ \dir -> do
            dar <- buildPlainDar damlc dir "plain"
            let climbing = dir </> "climbing.dar"
            withEmbeddedDamlYaml dar climbing $ embeddedDamlYamlFor "plain"
                [damlcComponentEntry]
                ["build-options: ['--ghc-option=-i../shared']"]
            expectNotVerifiable damlc climbing dir (ExitFailure 3)
                "makes the build read a file outside of the package"

      , testCase "an option whose effect this damlc does not know is not verifiable" $
          withTempDir $ \dir -> do
            dar <- buildPlainDar damlc dir "plain"
            let unknown = dir </> "unknown-option.dar"
            withEmbeddedDamlYaml dar unknown $ embeddedDamlYamlFor "plain"
                [damlcComponentEntry]
                ["build-options: ['--no-such-option=1']"]
            -- A later damlc may replay this option, so the refusal is this
            -- damlc's own limit rather than the DAR's problem.
            expectNotVerifiable damlc unknown dir (ExitFailure 6)
                "its effect on the package id is not known"

      , testCase "verify keeps a Daml package that the work directory holds" $
          withTempDir $ \dir -> do
            dar <- buildPlainDar damlc dir "plain"
            let work = dir </> "work"
                mine = work </> "unpacked"
            createDirectoryIfMissing True (mine </> "daml")
            writeFileUTF8 (mine </> "daml.yaml") "name: mine\nversion: 1.0.0\nsource: daml\n"
            writeFileUTF8 (mine </> "daml" </> "Mine.daml") "module Mine where"
            out <- expectVerifyWith damlc ["--work-directory", work] dar (ExitFailure 5)
            assertInfixOf "is neither empty nor absent" out
            assertFileExists (mine </> "daml.yaml")
            assertFileExists (mine </> "daml" </> "Mine.daml")

      , testCase "verify replaces what an earlier run of its own wrote" $
          withTempDir $ \dir -> do
            dar <- buildPlainDar damlc dir "plain"
            let work = dir </> "work"
            out <- expectVerifyWith damlc ["--work-directory", work] dar ExitSuccess
            assertInfixOf "verified" out
            assertFileExists (work </> ".damlc-verify")
            let stale = work </> "unpacked" </> "stale.txt"
            writeFileUTF8 stale "from the first run"
            again <- expectVerifyWith damlc ["--work-directory", work] dar ExitSuccess
            assertInfixOf "verified" again
            staleLeft <- doesFileExist stale
            assertBool "verify kept a file of its own earlier run" (not staleLeft)

      , testCase "the refusal of the DAR decides over the one of this damlc" $
          withTempDir $ \dir -> do
            dar <- buildPlainDar damlc dir "plain"
            let both = dir </> "both-refusals.dar"
            withEmbeddedDamlYaml dar both $ embeddedDamlYamlFor "plain"
                [damlcComponentEntry]
                ["build-options: ['--include=daml', '--jobs=4']"]
            -- --include comes first and is only unknown to this damlc, so
            -- without the sort the exit code would be 6 and would depend on
            -- the order of the list.
            expectNotVerifiable damlc both dir (ExitFailure 3)
                "records a build at more than one job"

      , testCase "a recorded build at more than one job is not verifiable" $
          withTempDir $ \dir -> do
            dar <- buildPlainDar damlc dir "plain"
            let parallel = dir </> "parallel.dar"
            withEmbeddedDamlYaml dar parallel $ embeddedDamlYamlFor "plain"
                [damlcComponentEntry]
                ["build-options: ['--jobs=4']"]
            -- No later damlc reproduces the package id of a parallel build,
            -- so this is the DAR's own problem rather than this damlc's.
            expectNotVerifiable damlc parallel dir (ExitFailure 3)
                "records a build at more than one job"

      , testCase "verify keeps the work directory it is given" $ withTempDir $ \dir -> do
            dar <- buildPlainDar damlc dir "plain"
            built <- mainPackageIdOf dar
            let work = dir </> "work"
            out <- expectVerifyWith damlc ["--work-directory", work] dar ExitSuccess
            assertInfixOf "verified" out
            assertFileExists (work </> "unpacked" </> "daml.yaml")
            assertFileExists (work </> "unpacked" </> "daml" </> "Main.daml")
            rebuilt <- mainPackageIdOf (work </> "rebuilt.dar")
            assertEqual "the kept DAR is not the one verify compared" built rebuilt

      , testCase "a second verify of one work directory is not refused" $
          withTempDir $ \dir -> do
            dar <- buildPlainDar damlc dir "plain"
            let work = dir </> "work"
            void $ expectVerifyWith damlc ["--work-directory", work] dar ExitSuccess
            out <- expectVerifyWith damlc ["--work-directory", work] dar ExitSuccess
            assertInfixOf "verified" out
            assertFileExists (work </> "rebuilt.dar")

      , testCase "a work directory verify did not write is not emptied" $
          withTempDir $ \dir -> do
            dar <- buildPlainDar damlc dir "plain"
            let work = dir </> "work"
            createDirectoryIfMissing True (work </> "unpacked")
            writeFileUTF8 (work </> "unpacked" </> "mine.txt") "mine"
            out <- expectVerifyWith damlc ["--work-directory", work] dar (ExitFailure 5)
            assertInfixOf "neither empty nor absent" out
            assertFileExists (work </> "unpacked" </> "mine.txt")

      , testCase "a relative work directory is the one the caller named" $
          withTempDir $ \dir -> do
            dar <- buildPlainDar damlc dir "plain"
            out <- withCurrentDirectory dir $
                expectVerifyWith damlc ["--work-directory", "work"] dar ExitSuccess
            assertInfixOf "verified" out
            assertFileExists (dir </> "work" </> "unpacked" </> "daml.yaml")
            assertFileExists (dir </> "work" </> "rebuilt.dar")

      , testCase "a file that is not an archive is an error, not a mismatch" $
          withTempDir $ \dir -> do
            let notADar = dir </> "not-an-archive.dar"
            writeFileUTF8 notADar "this is not a zip archive"
            out <- expectVerify damlc notADar (ExitFailure 5)
            assertInfixOf notADar out
      ]

    , -- TODO(https://github.com/digital-asset/daml/issues/23685): carry the
      -- sources an --include reaches, so that such a DAR rebuilds.
      testCase "a module included from outside source warns" $ withTempDir $ \projDir -> do
          createDirectoryIfMissing True (projDir </> "daml")
          createDirectoryIfMissing True (projDir </> "extra")
          writeFileUTF8 (projDir </> "daml.yaml") $ unlines
            [ "sdk-version: " <> componentVersionString
            , "name: included"
            , "version: 1.0.0"
            , "source: daml"
            , "dependencies: [daml-prim, daml-stdlib]"
            , "build-options: [--include=extra]"
            ]
          writeFileUTF8 (projDir </> "extra" </> "Extra.daml") $ unlines
            [ "module Extra where"
            , "extra : Int"
            , "extra = 1"
            ]
          writeFileUTF8 (projDir </> "daml" </> "Main.daml") $ unlines
            [ "module Main where"
            , "import Extra"
            , "value : Int"
            , "value = extra"
            ]
          (exitCode, _, err) <- readProcessWithExitCode damlc ["build", "--package-root", projDir] ""
          exitCode @?= ExitSuccess
          assertInfixOf "This DAR will not carry sources" err
          assertInfixOf "Extra.daml" err

    , testCaseSteps "relative output filepath" $ \step -> withTempDir $ \dir -> do
          step "Create package"
          writeFileUTF8 (dir </> "daml.yaml") $ unlines
            [ "sdk-version: " <> componentVersionString
            , "name: dep"
            , "version: 1.0.0"
            , "source: ."
            , "dependencies: [daml-prim, daml-stdlib]"
            ]
          writeFileUTF8 (dir </> "A.daml") $ unlines
            [ "module A where"
            , "dep1 = 0"
            ]
          let outDir = dir </> "out"
          createDirectoryIfMissing True outDir
          withCurrentDirectory outDir $
            callProcessSilent damlc ["build", "--package-root", dir, "-o", "A.dar"]
          assertFileExists $ outDir </> "A.dar"
    ] <>
    [ lfVersionTests damlc
    ]
  where
      buildPackage' :: FilePath -> FilePath -> IO ()
      buildPackage' damlc dir = withCurrentDirectory dir $ callProcessSilent damlc ["build"]
      buildPackage = buildPackage' damlc

      inspectDar dir file = withCurrentDirectory dir $ callProcessForStdout damlc ["inspect-dar", file]

      buildPackageError :: FilePath -> String -> String -> IO ()
      buildPackageError dir expectedOut expectedErr = withCurrentDirectory dir $ do
          (exitCode, out, err) <- readProcessWithExitCode damlc ["build"] ""
          if exitCode /= ExitSuccess then do
              unless (expectedOut `isInfixOf` out && expectedErr `isInfixOf` err) $ do
                  hPutStrLn stderr $ unlines
                      [ "TEST FAILED:"
                      , "    Command \"damlc build\" failed as expected, but did not produce expected output."
                      , "    stdout = " <> show out
                      , "    stderr = " <> show err
                      ]
                  exitFailure
          else do
              hPutStrLn stderr $ unlines
                  [ "TEST FAILED:"
                  , "    Command \"damlc build\" was expected to fail, but it succeeded."
                  , "    stdout = " <> show out
                  , "    stderr = " <> show err
                  ]
              exitFailure

-- | Test that a package build with --target=targetVersion never has a dependency on a package with version > targetVersion
lfVersionTests :: ComponentVersioned => FilePath -> TestTree
lfVersionTests damlc = testGroup "LF version dependencies"
    [ testCase ("Package in " <> LF.renderVersion version) $ withTempDir $ \projDir -> do
          writeFileUTF8 (projDir </> "daml.yaml") $ unlines
              [ "sdk-version: " <> componentVersionString
              , "name: proj"
              , "version: 0.1.0"
              , "source: ."
              , "dependencies: [daml-prim, daml-stdlib]"
              ]
          writeFileUTF8 (projDir </> "A.daml") $ unlines
              [ "module A where"]
          withCurrentDirectory projDir $ callProcessSilent damlc ["build", "-o", projDir </> "proj.dar", "--target", LF.renderVersion version]
          archive <- Zip.toArchive <$> BSL.readFile (projDir </> "proj.dar")
          DalfManifest {mainDalfPath, dalfPaths} <- either fail pure $ readDalfManifest archive
          Dalfs main other <- either fail pure $ readDalfs archive
          forM_ (zip (mainDalfPath : dalfPaths) (main : other)) $ \(path, bytes) -> do
              Right (_, pkg) <- pure $ LFArchive.decodeArchive LFArchive.DecodeAsMain $ BSL.toStrict bytes
              assertBool ("Expected LF version <=" <> show version <> " but got " <> show (LF.packageLfVersion pkg) <> " in " <> path) $
                  version `LF.canDependOn` LF.packageLfVersion pkg
    | version <- LF.compilerOutputLfVersions
    ]

-- | Build a package, then rebuild it from the daml.yaml its own DAR carries,
-- and hand back the main package id of each. Tests supply where to
-- write the output.
roundTripThroughDar :: FilePath -> FilePath -> FilePath -> IO (LF.PackageId, LF.PackageId)
roundTripThroughDar damlc projDir rebuildDir = do
    withCurrentDirectory projDir $ callProcessSilent damlc ["build", "-o", "built.dar"]
    built <- mainPackageIdOf (projDir </> "built.dar")
    rebuilt <- rebuildFromDar damlc (projDir </> "built.dar") rebuildDir
    pure (built, rebuilt)

-- | Extract a DAR under @unpackDir@ and move the modules it ships to where its
-- daml.yaml says the source sits, which is what a build reads. The result is
-- the package directory, which holds the daml.yaml and the DALFs it points at,
-- so that is the directory to build in.
unpackForRebuild :: FilePath -> FilePath -> IO FilePath
unpackForRebuild dar unpackDir = do
    createDirectoryIfMissing True unpackDir
    archive <- Zip.toArchive <$> BSL.readFile dar
    Zip.extractFilesFromArchive [Zip.OptDestination unpackDir] archive
    packageDir <- packageDirectoryOf archive
    let rebuildDir = unpackDir </> packageDir
    source <- sourceDirectoryOf (rebuildDir </> "daml.yaml")
    shipped <- shippedDamlFiles rebuildDir
    forM_ shipped $ \relative -> do
        let origin = rebuildDir </> relative
            destination = rebuildDir </> source </> relative
        unless (normalise destination == normalise origin) $ do
            createDirectoryIfMissing True (takeDirectory destination)
            renamePath origin destination
    pure rebuildDir

-- | Rebuild the unpacked tree
rebuildOrFail :: FilePath -> FilePath -> IO ()
rebuildOrFail damlc rebuildDir = do
    (exit, out, err) <- readCreateProcessWithExitCode
        (proc damlc ["build", "-o", "rebuilt.dar"]) { cwd = Just rebuildDir } ""
    unless (exit == ExitSuccess) $
        assertFailure $ "the unpacked DAR did not rebuild:\n"
            <> unlines (takeEnd 12 (lines (out <> err)))

-- | A one-module package with no dependencies, built and handed back as a DAR path.
buildPlainDar :: ComponentVersioned => FilePath -> FilePath -> String -> IO FilePath
buildPlainDar damlc dir name = do
    let proj = dir </> name
    createDirectoryIfMissing True (proj </> "daml")
    writeFileUTF8 (proj </> "daml.yaml") $ unlines
        [ "sdk-version: " <> componentVersionString
        , "name: " <> name
        , "version: 1.0.0"
        , "source: daml"
        , "dependencies: [daml-prim, daml-stdlib]"
        ]
    writeFileUTF8 (proj </> "daml" </> "Main.daml") $ unlines
        [ "module Main where"
        , "template Holder"
        , "  with"
        , "    owner : Party"
        , "  where"
        , "    signatory owner"
        ]
    withCurrentDirectory proj $ callProcessSilent damlc ["build", "-o", name <> ".dar"]
    pure (proj </> (name <> ".dar"))

-- | Run @damlc unpack-dar@, and hand back what it said.
unpackDarOrFail :: FilePath -> FilePath -> FilePath -> IO String
unpackDarOrFail damlc dar outputDir = do
    (exit, out, err) <- readProcessWithExitCode damlc ["unpack-dar", dar, outputDir] ""
    unless (exit == ExitSuccess) $
        assertFailure $ "damlc unpack-dar failed:\n" <> out <> err
    pure (out <> err)

-- | Run @damlc verify@, claim its exit code, and hand back what it said.
expectVerify :: FilePath -> FilePath -> ExitCode -> IO String
expectVerify damlc = expectVerifyWith damlc []

expectVerifyWith :: FilePath -> [String] -> FilePath -> ExitCode -> IO String
expectVerifyWith damlc extraArgs dar expected = do
    (exit, out, err) <- readProcessWithExitCode damlc (["verify", dar] <> extraArgs) ""
    assertEqual ("damlc verify " <> dar <> " said:\n" <> out <> err) expected exit
    pure (out <> err)

-- | The components entry damlc writes into every DAR it builds.
damlcComponentEntry :: ComponentVersioned => String
damlcComponentEntry = "- damlc:" <> componentVersionString

-- | The daml.yaml damlc writes into the DAR of 'buildPlainDar', with the
-- components list and the trailing fields a case needs. damlc derives
-- components and data-dependencies from the archive rather than copying them
-- from the package, so a case that claims something about either field writes
-- the whole file.
embeddedDamlYamlFor :: String -> [String] -> [String] -> [String]
embeddedDamlYamlFor name components trailingFields =
    ["components:"] <> components
        <> [ "name: " <> name
           , "version: 1.0.0"
           , "source: daml"
           , "dependencies: []"
           , "environment-variable-interpolation: false"
           ]
        <> trailingFields

-- | Copy a DAR with the daml.yaml it carries written over.
withEmbeddedDamlYaml :: FilePath -> FilePath -> [String] -> IO ()
withEmbeddedDamlYaml dar copy damlYamlLines =
    replaceDarEntry dar copy "daml.yaml" (BSL.Char8.pack (unlines damlYamlLines))

-- | The claim every case makes whose DAR is refused while it is read: verify
-- reports it rather than building, unpack-dar writes no tree, and both give
-- the same reason.
expectRefusedBeforeUnpacking :: FilePath -> FilePath -> FilePath -> String -> IO ()
expectRefusedBeforeUnpacking damlc dar dir reason = do
    let work = dir </> "work"
    out <- expectVerifyWith damlc ["--work-directory", work] dar (ExitFailure 3)
    assertInfixOf "not verifiable" out
    assertInfixOf dar out
    assertInfixOf reason out
    unpackedByVerify <- doesDirectoryExist (work </> "unpacked")
    assertBool "verify unpacked the DAR it refused" (not unpackedByVerify)
    let unpacked = dir </> "unpacked"
    (exit, unpackOut, unpackErr) <- readProcessWithExitCode damlc
        ["unpack-dar", dar, unpacked] ""
    assertEqual "unpack-dar did not refuse the DAR" (ExitFailure 1) exit
    assertInfixOf dar (unpackOut <> unpackErr)
    assertInfixOf reason (unpackOut <> unpackErr)
    written <- doesDirectoryExist unpacked
    assertBool "unpack-dar wrote a tree for the DAR it refused" (not written)

-- | The claim every case makes whose DAR a rebuild does not reproduce while
-- the tree is still worth writing: verify reports the reason without
-- building, and unpack-dar reports it and writes the tree all the same.
expectNotVerifiable :: FilePath -> FilePath -> FilePath -> ExitCode -> String -> IO ()
expectNotVerifiable damlc dar dir expected reason = do
    let work = dir </> "work"
    out <- expectVerifyWith damlc ["--work-directory", work] dar expected
    assertInfixOf "not verifiable" out
    assertInfixOf reason out
    rebuilt <- doesFileExist (work </> "rebuilt.dar")
    assertBool "verify built the package it refused" (not rebuilt)
    let unpacked = dir </> "unpacked"
    unpackOut <- unpackDarOrFail damlc dar unpacked
    assertInfixOf reason unpackOut
    assertFileExists (unpacked </> "daml.yaml")
    assertFileExists (unpacked </> "daml" </> "Main.daml")

-- | The one entry of a DAR whose path ends in the given suffix.
darEntryEnding :: FilePath -> FilePath -> IO FilePath
darEntryEnding dar suffix = do
    paths <- Zip.filesInArchive <$> readArchive dar
    case filter (suffix `isSuffixOf`) paths of
        [path] -> pure path
        found -> assertFailure $
            "expected one entry ending in " <> suffix <> " in " <> dar
                <> ", found " <> show found

-- | The one entry of a DAR whose file name begins with the given prefix.
darEntryBeginning :: FilePath -> FilePath -> IO FilePath
darEntryBeginning dar prefix = do
    paths <- Zip.filesInArchive <$> readArchive dar
    case filter ((prefix `isPrefixOf`) . takeFileName) paths of
        [path] -> pure path
        found -> assertFailure $
            "expected one entry whose name begins with " <> prefix <> " in " <> dar
                <> ", found " <> show found

darEntryContents :: FilePath -> FilePath -> IO BSL.ByteString
darEntryContents dar path = do
    archive <- readArchive dar
    case Zip.findEntryByPath path archive of
        Nothing -> assertFailure $ dar <> " holds no entry " <> path
        Just entry -> pure (Zip.fromEntry entry)

-- | Copy a DAR with one entry written over or added.
replaceDarEntry :: FilePath -> FilePath -> FilePath -> BSL.ByteString -> IO ()
replaceDarEntry dar copy path contents = do
    archive <- readArchive dar
    BSL.writeFile copy $ Zip.fromArchive $
        Zip.addEntryToArchive (Zip.toEntry path 0 contents) archive

-- | Copy a DAR with a second entry of a path appended, which replaceDarEntry
-- cannot write because addEntryToArchive replaces an entry of that name.
duplicateDarEntry :: FilePath -> FilePath -> FilePath -> BSL.ByteString -> IO ()
duplicateDarEntry dar copy path contents = do
    archive <- readArchive dar
    let duplicate = Zip.toEntry path 0 contents
    BSL.writeFile copy $ Zip.fromArchive $
        archive {Zip.zEntries = Zip.zEntries archive <> [duplicate]}

-- | Copy a DAR with one entry taken out.
removeDarEntry :: FilePath -> FilePath -> FilePath -> IO ()
removeDarEntry dar copy path = do
    archive <- readArchive dar
    BSL.writeFile copy $ Zip.fromArchive $ Zip.deleteEntryFromArchive path archive

-- | Read a DAR eagerly, so that the caller may write over it.
readArchive :: FilePath -> IO Zip.Archive
readArchive dar = do
    bytes <- BSL.readFile dar
    BSL.length bytes `seq` pure (Zip.toArchive bytes)

-- | A one-module package to depend on, built and handed back as a DAR path.
buildDependencyDar :: ComponentVersioned => FilePath -> FilePath -> String -> IO FilePath
buildDependencyDar damlc dir name = do
    let proj = dir </> name
    createDirectoryIfMissing True (proj </> "daml")
    writeFileUTF8 (proj </> "daml.yaml") $ unlines
        [ "sdk-version: " <> componentVersionString
        , "name: " <> name
        , "version: 1.0.0"
        , "source: daml"
        , "dependencies: [daml-prim, daml-stdlib]"
        ]
    writeFileUTF8 (proj </> "daml" </> "Dep.daml") $ unlines
        [ "module Dep where"
        , "template Asset"
        , "  with"
        , "    owner : Party"
        , "  where"
        , "    signatory owner"
        ]
    withCurrentDirectory proj $ callProcessSilent damlc ["build", "-o", name <> ".dar"]
    pure (proj </> (name <> ".dar"))

-- | Unpack a DAR, build the tree it unpacks to, and hand back the main
-- package id of the result.
rebuildFromDar :: FilePath -> FilePath -> FilePath -> IO LF.PackageId
rebuildFromDar damlc dar unpackDir = do
    rebuildDir <- unpackForRebuild dar unpackDir
    rebuildOrFail damlc rebuildDir
    mainPackageIdOf (rebuildDir </> "rebuilt.dar")

mainPackageIdOf :: FilePath -> IO LF.PackageId
mainPackageIdOf dar = do
    Right Dalfs{..} <- readDalfs . Zip.toArchive <$> BSL.readFile dar
    (pkgId, _pkg) <- either (fail . show) pure $
        LFArchive.decodeArchive LFArchive.DecodeAsMain (BSL.toStrict mainDalf)
    pure pkgId

embeddedDamlYamlOf :: FilePath -> IO String
embeddedDamlYamlOf dar = do
    archive <- Zip.toArchive <$> BSL.readFile dar
    packageDir <- packageDirectoryOf archive
    let entryPath = packageDir </> "daml.yaml"
    case Zip.findEntryByPath entryPath archive of
        Nothing -> fail (dar <> " carries no " <> entryPath)
        Just entry -> pure (BSL.Char8.unpack (Zip.fromEntry entry))

packageDirectoryOf :: Zip.Archive -> IO FilePath
packageDirectoryOf archive = do
    manifest <- either fail pure (readDalfManifest archive)
    pure (takeDirectory (mainDalfPath manifest))

sourceDirectoryOf :: FilePath -> IO FilePath
sourceDirectoryOf damlYaml = do
    fields <- Yaml.decodeFileThrow damlYaml :: IO (Map.Map Text.Text Yaml.Value)
    case Map.lookup "source" fields of
        Just (Yaml.String source)
            | takeExtension (Text.unpack source) == ".daml" ->
                pure (takeDirectory (Text.unpack source))
            | otherwise -> pure (Text.unpack source)
        _ -> fail $ damlYaml <> " names no source directory"

-- | The .daml files a DAR ships under its package directory, each relative to
-- that directory.
shippedDamlFiles :: FilePath -> IO [FilePath]
shippedDamlFiles packageDir = do
    files <- listFilesRecursive packageDir
    pure [makeRelative packageDir file | file <- files, takeExtension file == ".daml"]

-- | The claim every case in the round-trip group makes.
expectSameId :: (LF.PackageId, LF.PackageId) -> IO ()
expectSameId (built, rebuilt) =
    assertEqual "the DAR did not rebuild to the same package" built rebuilt

expectDifferentId :: (LF.PackageId, LF.PackageId) -> IO ()
expectDifferentId (built, rebuilt) =
    assertBool "the DAR rebuilt to the same package" (built /= rebuilt)

darPackageIds :: FilePath -> IO [LF.PackageId]
darPackageIds fp = do
    archive <- Zip.toArchive <$> BSL.readFile fp
    Dalfs mainDalf dalfDeps <- either fail pure $ readDalfs archive
    Right dalfPkgIds  <- pure $ mapM (LFArchive.decodeArchivePackageId . BSL.toStrict) $ mainDalf : dalfDeps
    pure dalfPkgIds

-- | Check that the given file exists in the dar in the given directory.
--
-- This function automatically strips away the root directory e.g.
-- foobar-0.0.1-b2d63d90f3cb73434ae005ee1c9762166bb84563ac9d108a606c8384803f09f2
-- so to check that foobar-0.0.1-b2d63d90f3cb73434ae005ee1c9762166bb84563ac9d108a606c8384803f09f2/A/B.daml
-- exists use checkDarFile darFiles "A" "B.daml"
checkDarFile :: [FilePath] -> FilePath -> FilePath -> IO ()
checkDarFile darFiles dir file =
    assertBool (dir </> file <> " not in " <> show darFiles) $
    any (\f -> normalise (dropDirectory1 f) == normalise (dir </> file)) darFiles
