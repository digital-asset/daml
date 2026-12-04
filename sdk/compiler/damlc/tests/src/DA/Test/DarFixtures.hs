-- Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
-- SPDX-License-Identifier: Apache-2.0

-- | The DARs both the packaging and the verify tests build, and the
-- reading of a built DAR.
module DA.Test.DarFixtures
    ( rebuildOrFail
    , buildDependencyDar
    , mainPackageIdOf
    , embeddedDamlYamlOf
    , packageDirectoryOf
    ) where


import qualified "zip-archive" Codec.Archive.Zip as Zip
import Control.Monad.Extra
import qualified DA.Daml.LF.Ast as LF
import DA.Daml.LF.Reader (readDalfManifest, readDalfs, Dalfs (..), mainDalfPath)
import qualified DA.Daml.LF.Proto3.Archive as LFArchive
import DA.Test.Process
import qualified Data.ByteString.Lazy as BSL
import qualified Data.ByteString.Lazy.Char8 as BSL.Char8
import Data.List.Extra
import System.Directory.Extra
import System.Exit
import System.FilePath
import System.IO.Extra
import System.Process
import Test.Tasty.HUnit

import ComponentVersion (ComponentVersioned, componentVersionString)


-- | Rebuild the unpacked tree
rebuildOrFail :: FilePath -> FilePath -> IO ()
rebuildOrFail damlc rebuildDir = do
    (exit, out, err) <- readCreateProcessWithExitCode
        (proc damlc ["build", "-o", "rebuilt.dar"]) { cwd = Just rebuildDir } ""
    unless (exit == ExitSuccess) $
        assertFailure $ "the unpacked DAR did not rebuild:\n"
            <> unlines (takeEnd 12 (lines (out <> err)))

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
