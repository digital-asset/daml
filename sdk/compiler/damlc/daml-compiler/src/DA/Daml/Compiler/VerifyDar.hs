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
    , notVerifiableReason
    ) where
import Control.Monad (forM_)
import Control.Monad.IO.Class (liftIO)
import Control.Monad.Trans.Except (ExceptT, except, runExceptT, throwE)
import qualified DA.Daml.LF.Ast as LF
import qualified DA.Daml.LF.Proto3.Archive as Archive
import DA.Daml.LF.Reader (Dalfs (..), readDalfs)
import DA.Daml.Compiler.DarFormat (OptionReason (..), refusedReason)
import DA.Daml.Compiler.UnpackDar
import DA.Daml.Project.Types (versionToString)
import DA.Pretty (Pretty (..), renderPretty, string)
import qualified "zip-archive" Codec.Archive.Zip as Zip
import ComponentVersion.Class (ComponentVersioned, getComponentVersion)
import qualified Data.ByteString.Lazy as BSL
import Data.List (sortOn)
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
      -- ^ The rebuild did not compile, with the tail of its output.
    | NotVerifiable UnpackError
      -- ^ Nothing the operator can do: the DAR does not describe its own build.
    | WrongCompiler T.Text T.Text
      -- ^ The version the DAR records, then the version of this damlc.

verifyExitCode :: VerifyResult -> ExitCode
verifyExitCode = \case
    Verified {} -> ExitSuccess
    Mismatch {} -> ExitFailure 1
    BuildFailed {} -> ExitFailure 2
    NotVerifiable reason -> refusalExitCode reason
    WrongCompiler {} -> ExitFailure 4

-- | The exit code of a @verify@ that compared nothing, because the DAR, the
-- work directory or the rebuilt DAR could not be read or written. Exit 1 says
-- that a DAR does not reproduce its package id, so a failure of this machine
-- does not share it.
errorExitCode :: ExitCode
errorExitCode = ExitFailure 5

-- | The exit code of a DAR that this damlc refuses to rebuild, which says
-- whose problem it is: the DAR itself, this damlc's own limits, or the
-- machine. A refusal that names none of these is one of the DAR's, since
-- every rule of the format is about what the archive holds.
refusalExitCode :: UnpackError -> ExitCode
refusalExitCode = \case
    -- The effect of the option on the package id is not known to this damlc,
    -- so a later one may well verify the DAR. Every other refused option is
    -- one that no damlc replays, and falls through to exit 3.
    BuildOptionNotReplayed refused
        | refusedReason refused == OptionNotReplayed -> ExitFailure 6
    -- The work directory holds a tree that verify did not write, which the
    -- operator chose and can undo.
    OutputDirectoryNotEmpty {} -> errorExitCode
    _ -> ExitFailure 3

-- | The verdict, one line.
instance Pretty VerifyResult where
    pPrint = string . \case
        Verified packageId ->
            "verified: the rebuild reproduced package id " <> T.unpack (LF.unPackageId packageId)
        Mismatch claimed rebuilt ->
            "mismatch: the DAR holds package id " <> T.unpack (LF.unPackageId claimed)
                <> ", the rebuild produced " <> T.unpack (LF.unPackageId rebuilt)
        BuildFailed _ -> "build failed: the unpacked DAR did not compile"
        NotVerifiable reason -> "not verifiable: " <> renderPretty reason
        WrongCompiler recorded ours ->
            "wrong compiler: the DAR was built with damlc " <> T.unpack recorded
                <> ", this is damlc " <> T.unpack ours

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

-- | How 'verifyDar' unpacks: the DAR and the directory to write the tree into.
--
-- The caller supplies it, because the unpack runs in the damlc the DAR
-- records, and only the CLI layer can run dpm.
type Unpack = FilePath -> FilePath -> IO (Either UnpackError UnpackedDar)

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
verifyDar
    :: ComponentVersioned
    => Unpack -> Rebuild -> Maybe FilePath -> FilePath -> IO VerifyResult
verifyDar unpack rebuild workDirectory darPath = withWorkDirectory $ \workDir ->
    -- Every verdict but the last is a refusal, so each check throws the
    -- verdict it reaches and the rest of the run is the happy path.
    outcome $ do
        let unpackedDir = workDir </> unpackedSubdirectory
            rebuiltDar = workDir </> rebuiltDarName
        unpacked <-
            withRefusal NotVerifiable =<< liftIO (unpack darPath unpackedDir)
        -- The wrong compiler comes first of the refusals, because it is the
        -- only one the operator can act on.
        forM_ (compilerCheck unpacked) throwE
        forM_ (notVerifiableReason unpacked) (throwE . NotVerifiable)
        withRefusal BuildFailed =<< liftIO (rebuild unpackedDir rebuiltDar)
        rebuiltId <-
            withRefusal (NotVerifiable . ArchiveUnreadable)
                =<< liftIO (mainPackageIdOf rebuiltDar)
        let claimed = unpackedMainPackageId unpacked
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
                then pure (NotVerifiable (OutputDirectoryNotEmpty absolute))
                else do
                    writeFile (absolute </> workDirectoryMarker) markerContent
                    removePathForcibly (absolute </> unpackedSubdirectory)
                    removePathForcibly (absolute </> rebuiltDarName)
                    act absolute

    markerContent = unlines
        [ "This directory holds the unpacked tree and the rebuilt DAR of damlc verify."
        , "Each run replaces both. Remove the directory to reclaim the space."
        ]

-- | damlc does not restrict unknown @daml.yaml@ fields, so it ignores the
-- embedded @components:@ list and rebuilds on whichever damlc the operator
-- invoked. The package id changes with the compiler, so a rebuild by another
-- damlc says nothing about the contents of the DAR.
compilerCheck :: ComponentVersioned => UnpackedDar -> Maybe VerifyResult
compilerCheck unpacked
    | recorded == compilerVersion = Nothing
    | otherwise = Just (WrongCompiler recorded compilerVersion)
  where
    recorded = unpackedDamlcVersion unpacked

-- | What a rebuild cannot repair, and nor can the operator.
notVerifiableReason :: UnpackedDar -> Maybe UnpackError
notVerifiableReason unpacked
    -- What the DAR says about itself comes first, because a rebuild of a tree
    -- that holds another package says nothing about this DAR.
    | finding : _ <- unpackedNotReproducible unpacked = Just finding
    | missing@(_ : _) <- unpackedMissingModules unpacked =
        Just (ModulesWithoutSource missing)
    -- A rebuild leaves out an option that it does not replay, so it is a
    -- different build from the one the DAR records and its package id says
    -- nothing about the archive. The option is reported instead of built on.
    | refused : _ <- sortOn unknownToThisDamlc (unpackedRefusedOptions unpacked) =
        Just (BuildOptionNotReplayed refused)
    | otherwise = Nothing
  where
    unknownToThisDamlc refused = refusedReason refused == OptionNotReplayed

-- | The version an embedded @components: damlc:@ entry names for this binary
-- to be the compiler that built the DAR. It is the version of this component,
-- which no environment variable reaches, and the writer records the same one.
compilerVersion :: ComponentVersioned => T.Text
compilerVersion = T.pack (versionToString getComponentVersion)

mainPackageIdOf :: FilePath -> IO (Either String LF.PackageId)
mainPackageIdOf darPath = do
    archive <- Zip.toArchive <$> BSL.readFile darPath
    pure $ do
        Dalfs {mainDalf} <- readDalfs archive
        either (Left . show) Right $
            Archive.decodeArchivePackageId (BSL.toStrict mainDalf)
