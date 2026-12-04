-- Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
-- SPDX-License-Identifier: Apache-2.0

-- | Unpack a DAR, rebuild it from the @daml.yaml@ it carries, and compare the
-- main package id.
module DA.Daml.Compiler.VerifyDar
    ( VerifyResult (..)
    , Unpack
    , Rebuild
    , verifyDar
    , unpackedSubdirectory
    , rebuiltDarName
    , verifyExitCode
    , errorExitCode
    , verifyDetail
    ) where
import Control.Monad.IO.Class (liftIO)
import Control.Monad.Trans.Except (ExceptT, except, runExceptT)
import qualified DA.Daml.LF.Ast as LF
import qualified DA.Daml.LF.Proto3.Archive as Archive
import DA.Daml.LF.Reader (Dalfs (..), readDalfs)
import DA.Pretty (Pretty (..), string)
import qualified "zip-archive" Codec.Archive.Zip as Zip
import qualified Data.ByteString.Lazy as BSL
import qualified Data.Text as T
import System.Directory (createDirectoryIfMissing, doesFileExist, listDirectory, makeAbsolute, removePathForcibly)
import System.Exit (ExitCode (..))
import System.FilePath ((</>))
import System.IO.Extra (withTempDir)

data VerifyResult
    = Verified LF.PackageId
      -- ^ The rebuild reproduced the main package id.
    | Mismatch LF.PackageId LF.PackageId
      -- ^ The id the DAR claims, then the id the rebuild produced.
    | BuildFailed String
      -- ^ The rebuild wrote no DAR, with the tail of its output.
    | NotVerifiable String
      -- ^ What the unpack said when it refused the DAR, which the damlc the
      -- DAR records decides. Nothing the operator can do.
    | WorkDirectoryNotEmpty FilePath
      -- ^ The directory the operator named holds files verify did not write.

verifyExitCode :: VerifyResult -> ExitCode
verifyExitCode = \case
    Verified {} -> ExitSuccess
    Mismatch {} -> ExitFailure 1
    BuildFailed {} -> ExitFailure 2
    NotVerifiable {} -> ExitFailure 3
    WorkDirectoryNotEmpty {} -> errorExitCode

-- | The exit code of a @verify@ that compared nothing, because the DAR, the
-- work directory or the rebuilt DAR could not be read or written, or because
-- the damlc the DAR records could not be installed. Exit 1 says that a DAR
-- does not reproduce its package id, so a failure of this machine does not
-- share it.
errorExitCode :: ExitCode
errorExitCode = ExitFailure 4

-- | The verdict, one line.
instance Pretty VerifyResult where
    pPrint = string . \case
        Verified packageId ->
            "verified: the rebuild reproduced package id " <> T.unpack (LF.unPackageId packageId)
        Mismatch claimed rebuilt ->
            "mismatch: the DAR holds package id " <> T.unpack (LF.unPackageId claimed)
                <> ", the rebuild produced " <> T.unpack (LF.unPackageId rebuilt)
        BuildFailed _ -> "build failed: the rebuild of the unpacked tree wrote no DAR"
        NotVerifiable message -> "not verifiable: " <> message
        WorkDirectoryNotEmpty path ->
            "the work directory " <> show path <> " holds files verify did not write"

-- | What to print after the verdict, for the outcomes that carry more.
verifyDetail :: VerifyResult -> Maybe String
verifyDetail = \case
    BuildFailed output -> Just output
    _ -> Nothing

-- | How 'verifyDar' rebuilds: the directory to build in, where to write the
-- DAR, and the build output when it does not compile.
--
-- The caller supplies it, because the rebuild has to run at one job in an
-- environment with no ambient @DAML_@ variables, and only the CLI layer can
-- drive a build.
type Rebuild = FilePath -> FilePath -> IO (Either String ())

-- | How 'verifyDar' unpacks: the DAR and the directory to write the tree
-- into, and what the unpack said when it refused the DAR.
--
-- The caller supplies it, because the unpack runs in the damlc the DAR
-- records, and only the CLI layer can run dpm.
type Unpack = FilePath -> FilePath -> IO (Either String ())

-- | The entries of the work directory of 'verifyDar': the tree the DAR is
-- unpacked into, and the DAR the rebuild writes. A caller that names a work
-- directory reads both at these paths once 'verifyDar' returns, and a later
-- run replaces them.
unpackedSubdirectory, rebuiltDarName :: FilePath
unpackedSubdirectory = "unpacked"
rebuiltDarName = "rebuilt.dar"

-- | The file that denotes @verify@ wrote this work directory.
workDirectoryMarker :: FilePath
workDirectoryMarker = ".damlc-verify"

-- | Unpack @darPath@, rebuild it and compare the main package id.
--
-- @workDirectory@ names a directory that is created if it is absent and that
-- is kept, which is what an operator who wants to read the unpacked tree or
-- the rebuilt DAR passes. Without one the work happens in a temporary
-- directory that is removed before this returns.
verifyDar :: Unpack -> Rebuild -> Maybe FilePath -> FilePath -> IO VerifyResult
verifyDar unpack rebuild workDirectory darPath = withWorkDirectory $ \workDir ->
    -- Every verdict but the last is a refusal, so each check throws the
    -- verdict it reaches and the rest of the run is the happy path.
    outcome $ do
        let unpackedDir = workDir </> unpackedSubdirectory
            rebuiltDar = workDir </> rebuiltDarName
        claimed <- withRefusal NotVerifiable =<< liftIO (mainPackageIdOf darPath)
        withRefusal NotVerifiable =<< liftIO (unpack darPath unpackedDir)
        withRefusal BuildFailed =<< liftIO (rebuild unpackedDir rebuiltDar)
        rebuiltId <- withRefusal NotVerifiable =<< liftIO (mainPackageIdOf rebuiltDar)
        pure $
            if rebuiltId == claimed
                then Verified rebuiltId
                else Mismatch claimed rebuiltId
  where
    outcome = fmap (either id id) . runExceptT

    -- A step that refuses carries the verdict its Left becomes.
    withRefusal :: Monad m => (e -> VerifyResult) -> Either e a -> ExceptT VerifyResult m a
    withRefusal verdict = except . either (Left . verdict) Right

    withWorkDirectory act = case workDirectory of
        Nothing -> withTempDir act
        Just workDir -> do
            -- The rebuild changes directory into the unpacked tree, so a
            -- relative path would resolve against that tree instead.
            absolute <- makeAbsolute workDir
            createDirectoryIfMissing True absolute
            ours <- doesFileExist (absolute </> workDirectoryMarker)
            entries <- listDirectory absolute
            if not ours && not (null entries)
                then pure (WorkDirectoryNotEmpty absolute)
                else do
                    writeFile (absolute </> workDirectoryMarker) markerContent
                    removePathForcibly (absolute </> unpackedSubdirectory)
                    removePathForcibly (absolute </> rebuiltDarName)
                    act absolute

    markerContent = unlines
        [ "This directory holds the unpacked tree and the rebuilt DAR of damlc verify."
        , "Each run replaces both. Remove the directory to reclaim the space."
        ]

mainPackageIdOf :: FilePath -> IO (Either String LF.PackageId)
mainPackageIdOf darPath = do
    archive <- Zip.toArchive <$> BSL.readFile darPath
    pure $ do
        Dalfs {mainDalf} <- readDalfs archive
        either (Left . show) Right $
            Archive.decodeArchivePackageId (BSL.toStrict mainDalf)
