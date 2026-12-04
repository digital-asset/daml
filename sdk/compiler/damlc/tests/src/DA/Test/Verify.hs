-- Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
-- SPDX-License-Identifier: Apache-2.0

-- | The tests of damlc unpack-dar and damlc verify, which run the rebuild
-- through dpm and so need a dpm and an SDK installation of their own.
module DA.Test.Verify (main) where

{- HLINT ignore "locateRunfiles/package_app" -}


import qualified "zip-archive" Codec.Archive.Zip as Zip
import Control.Monad.Extra
import DA.Bazel.Runfiles
import qualified DA.Daml.LF.Ast as LF
import DA.Test.DarFixtures
import DA.Test.Process
import DA.Test.Util
import DA.Daml.SdkIntegrationTests.Utils (withDpmSdkResource)
import qualified Data.ByteString.Lazy as BSL
import qualified Data.ByteString.Lazy.Char8 as BSL.Char8
import Data.List.Extra
import qualified Data.Text as Text
import System.Directory.Extra
import System.Environment.Blank
import System.Exit
import System.FilePath
import System.IO.Extra
import System.Process
import Test.Tasty
import Test.Tasty.HUnit

import ComponentVersion (ComponentVersioned, componentVersionString, withComponentVersions)

main :: IO ()
main = withComponentVersions $ do
    setEnv "TASTY_NUM_THREADS" "1" True
    damlc <- locateRunfiles (mainWorkspace </> "compiler" </> "damlc" </> exe "damlc")
    -- The rebuild runs dpm, which reaches damlc through DPM_BIN_PATH, the
    -- variable dpm sets when it launches damlc itself.
    defaultMain $ withDpmSdkResource $ \getInstallation ->
        withResource (pointAtDpm =<< getInstallation) (const (unsetEnv "DPM_BIN_PATH")) $
            const (tests damlc)
  where
    pointAtDpm installation =
        setEnv "DPM_BIN_PATH" (installation </> "bin" </> exe "dpm") True

tests :: ComponentVersioned => FilePath -> TestTree
tests damlc =
    testGroup "unpack-dar and verify"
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
            dar <- buildPlainDar damlc dir "plain"
            packageDir <- packageDirectoryOf =<< readArchive dar
            let stripped = dir </> "stripped.dar"
            removeDarEntry dar stripped (packageDir </> "daml.yaml")
            out <- expectVerify damlc stripped (ExitFailure 3)
            assertInfixOf "no daml.yaml" out
            (exit, unpackOut, unpackErr) <- readProcessWithExitCode damlc
                ["unpack-dar", stripped, dir </> "unpacked"] ""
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

      , testCase "a DAR that records a damlc dpm cannot resolve fails the rebuild" $ withTempDir $ \dir -> do
            dar <- buildPlainDar damlc dir "plain"
            embedded <- embeddedDamlYamlOf dar
            let otherCompiler = componentVersionString <> "-not-this-compiler"
                rewritten =
                    [ if "- damlc:" `isPrefixOf` line
                        then "- damlc:" <> otherCompiler
                        else line
                    | line <- lines embedded
                    ]
                relabelled = dir </> "relabelled.dar"
            assertInfixOf otherCompiler (unlines rewritten)
            withEmbeddedDamlYaml dar relabelled rewritten
            -- The rebuild asks dpm for the damlc the daml.yaml names, and no
            -- component carries this version, so the build does not start.
            -- What it says comes from dpm, so only the code is claimed here.
            void $ expectVerify damlc relabelled (ExitFailure 2)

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
                "damlc writes a single damlc entry"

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
withEmbeddedDamlYaml dar copy damlYamlLines = do
    packageDir <- packageDirectoryOf =<< readArchive dar
    replaceDarEntry dar copy (packageDir </> "daml.yaml")
        (BSL.Char8.pack (unlines damlYamlLines))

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
