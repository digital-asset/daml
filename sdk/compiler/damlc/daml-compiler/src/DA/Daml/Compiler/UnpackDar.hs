-- Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
-- SPDX-License-Identifier: Apache-2.0

-- | Unpack a DAR into a directory.
module DA.Daml.Compiler.UnpackDar
    ( UnpackedDar(..)
    , UnpackError(..)
    , unpackDar
    , embeddedDamlYamlBytes
    , relocationRoot
    , entryDestination
    ) where

import qualified "zip-archive" Codec.Archive.Zip as Zip
import Control.Exception.Safe (displayException, onException)
import Control.Monad (filterM, forM_, unless, when)
import Control.Monad.Extra (whenJust)
import Control.Monad.IO.Class (liftIO)
import Control.Monad.Trans.Except (ExceptT (..), runExceptT, throwE)
import qualified DA.Daml.LF.Ast as LF
import qualified DA.Daml.LF.Proto3.Archive as Archive
import DA.Daml.LF.Reader (DalfManifest (..), readDalfManifest)
import DA.Daml.Compiler.DarFormat
    ( AllowSnapshotDamlc
    , BuildOption
    , ComponentsRefused
    , DependencyRefused
    , damlcVersionOf
    , dependenciesInsidePackage
    , interpolationDisabled
    , outputsOutsidePackage
    )
import DA.Daml.Compiler.EmbeddedDamlYaml (embeddedDamlYamlEntryPath)
import DA.Daml.Options.Types (pkgNameVersion)
import DA.Daml.Package.Config (PackageConfigFields (..), parsePackageConfig, upgradedPackagePath)
import DA.Daml.Project.Config (PackageConfig, readPackageConfigPure)
import DA.Daml.Project.Types (ConfigError)
import DA.Pretty (Pretty (..), renderPretty, string)
import qualified Data.ByteString.Lazy as BSL
import Data.Char (toLower)
import Data.List (isPrefixOf, isSuffixOf, sortOn, stripPrefix)
import Data.List.Extra (groupOn, intercalate, splitOn)
import Data.List.Split (splitWhen)
import Data.Maybe (catMaybes, fromMaybe, listToMaybe)
import qualified Data.Text as T
import Data.Text.Encoding (decodeUtf8')
import qualified Module as Ghc
import System.Directory.Extra
    ( createDirectoryIfMissing
    , doesDirectoryExist
    , doesFileExist
    , listDirectory
    , listFilesRecursive
    , removePathForcibly
    , renamePath
    )
import System.FilePath
    ( isAbsolute
    , isExtensionOf
    , joinPath
    , makeRelative
    , normalise
    , splitDirectories
    , takeDirectory
    , takeFileName
    , (<.>)
    , (</>)
    )

-- | A DAR unpacked into @unpackedRoot@.
data UnpackedDar = UnpackedDar
    { unpackedRoot :: FilePath
      -- ^ The directory the DAR was unpacked into.
    , unpackedSourceRoot :: FilePath
      -- ^ The directory the .daml sources were moved to, relative to 'unpackedRoot'. See 'relocationRoot'.
    , unpackedDamlcVersion :: T.Text
      -- ^ The @damlc@ version from the embedded @components:@ list.
    , unpackedNotReproducible :: [UnpackError]
      -- ^ What stops a rebuild in the tree from reproducing the DAR, while
      -- leaving the tree worth writing.
    , unpackedOutputsOutsidePackage :: [BuildOption]
      -- ^ The @build-options:@ that write a DAR outside the package.
    , unpackedMainPackageId :: LF.PackageId
      -- ^ The id of the package the DAR claims to hold.
    , unpackedMissingModules :: [Ghc.ModuleName]
      -- ^ Modules of the main DALF the DAR ships no source for.
    }

-- | What a reader of a DAR refuses. 'unpackDar' returns one of these when it
-- writes no tree. 'unpackedNotReproducible' captures the options that
-- will make the build non-reproducible.
data UnpackError
    = NoEmbeddedDamlYaml
    | EmbeddedDamlYamlUnparseable ConfigError
    | SourceEscapesPackageRoot FilePath
    | ComponentsNotFromDamlc ComponentsRefused
      -- ^ The @components:@ are not the ones damlc writes, so damlc did not assemble this archive.
    | ComponentFileInArchive FilePath
      -- ^ The path of a @component.yaml@ in the archive, which dpm reads to decide which program performs a build.
    | DependencyOutsideArchive DependencyRefused
    | InterpolationEnabled
      -- ^ The embedded file leaves interpolation on, so a rebuild substitutes values of this machine into its fields.
    | ModulesWithoutSource [Ghc.ModuleName]
    | UpgradesNamesPath FilePath
      -- ^ An @upgrades:@ that names a DAR, while damlc records the predecessor's package id, which needs no file.
    | ArchiveEntryEscapes FilePath
    | ArchiveEntriesCollide FilePath
      -- ^ The path two entries are written to, where the file a build reads is not the file that was checked.
    | OutputDirectoryNotEmpty FilePath
    | MainDalfDisagreesWithEmbedded T.Text T.Text
      -- ^ The main DALF's name and version against the embedded @name@ and @version@, which a rebuild writes into the package it hashes.
    | ManifestDisagreesWithEmbedded T.Text T.Text
      -- ^ The manifest's @Name@ against the embedded @name@ and @version@.
    | ArchiveUnreadable String

instance Pretty UnpackError where
    pPrint = string . \case
        NoEmbeddedDamlYaml ->
            "the DAR carries no " <> embeddedDamlYamlEntryPath
                <> ", so it cannot be rebuilt from its own contents"
        EmbeddedDamlYamlUnparseable err ->
            "the " <> embeddedDamlYamlEntryPath <> " the DAR carries does not parse: "
                <> displayException err
        SourceEscapesPackageRoot source ->
            "source " <> show source <> " in the " <> embeddedDamlYamlEntryPath
                <> " the DAR carries resolves outside the package root"
        ComponentsNotFromDamlc reason -> renderPretty reason
        -- `components:` cannot name a directory, so an archive carrying
        -- a component.yaml was not assembled by damlc.
        ComponentFileInArchive path ->
            "the DAR has the archive entry " <> show path
                <> ", and a DAR that damlc builds has no component.yaml"
        DependencyOutsideArchive reason -> renderPretty reason
        InterpolationEnabled ->
            "the " <> embeddedDamlYamlEntryPath
                <> " the DAR carries does not set environment-variable-interpolation to false"
        ModulesWithoutSource modules ->
            "the DAR carries no source for "
                <> intercalate ", " (map Ghc.moduleNameString modules)
        UpgradesNamesPath path ->
            "upgrades: names the predecessor DAR " <> show path
                <> ", but damlc records the predecessor package id"
        ArchiveEntryEscapes path ->
            "the DAR holds the entry " <> show path
                <> ", which resolves outside the output directory"
        ArchiveEntriesCollide path ->
            "the DAR holds more than one entry that is written to " <> show path
                <> ", so the file a build reads is not the file that was checked"
        OutputDirectoryNotEmpty path ->
            "the output directory " <> show path <> " is neither empty nor absent"
        MainDalfDisagreesWithEmbedded fromPackage fromEmbedded ->
            "the main DALF names the package " <> show (T.unpack fromPackage)
                <> " and the " <> embeddedDamlYamlEntryPath <> " names "
                <> show (T.unpack fromEmbedded)
        ManifestDisagreesWithEmbedded fromManifest fromEmbedded ->
            "the manifest names the package " <> show (T.unpack fromManifest)
                <> " and the " <> embeddedDamlYamlEntryPath <> " names "
                <> show (T.unpack fromEmbedded)
        ArchiveUnreadable message -> message

-- | Unpack @darPath@ into @outputDir@, which must be empty or absent, or a rebuild there could use source the DAR never carried.
unpackDar
    :: AllowSnapshotDamlc -> FilePath -> FilePath -> IO (Either UnpackError UnpackedDar)
unpackDar allowSnapshot darPath outputDir = runExceptT $ do
    -- An empty or absent directory, or a rebuild could use source the DAR never carried.
    usable <- liftIO $ outputDirectoryUsable outputDir
    unless usable $ throwE (OutputDirectoryNotEmpty outputDir)
    existed <- liftIO $ doesDirectoryExist outputDir
    -- The caller's own directory is kept when it was there already, and only
    -- what this write put in it is cleared.
    let discardWritten =
            if existed
                then listDirectory outputDir
                        >>= mapM_ (removePathForcibly . (outputDir </>))
                else removePathForcibly outputDir

    archive <- liftIO $ Zip.toArchive <$> BSL.readFile darPath
    DalfManifest {mainDalfPath, packageName} <-
        liftEither ArchiveUnreadable (readDalfManifest archive)

    -- One entry per written file, so that every check below reads the bytes the tree gets.
    let packageDir = takeDirectory mainDalfPath
    written <- liftEither id (resolveEntryUnpackPaths outputDir packageDir archive)
    embeddedBytes <- case bytesWrittenTo written outputDir embeddedDamlYamlEntryPath of
        Nothing -> throwE NoEmbeddedDamlYaml
        Just bytes -> pure bytes
    config <- embeddedConfig embeddedBytes
    fields <- liftEither EmbeddedDamlYamlUnparseable (parsePackageConfig config)
    damlcVersion <-
        liftEither ComponentsNotFromDamlc
            =<< liftEither EmbeddedDamlYamlUnparseable (damlcVersionOf allowSnapshot config)
    whenJust (componentFilePath (map Zip.eRelativePath (Zip.zEntries archive))) $
        throwE . ComponentFileInArchive
    disabled <- liftEither EmbeddedDamlYamlUnparseable (interpolationDisabled config)

    -- relativeSource refuses to write a source: that escapes, and this reads the field back as untrusted text.
    let source = normalise (pSrc fields)
    when (escapes source) $ throwE (SourceEscapesPackageRoot (pSrc fields))

    mainDalf <- case bytesWrittenTo written outputDir (insidePackage packageDir mainDalfPath) of
        Nothing -> throwE (ArchiveUnreadable ("the DAR holds no entry " <> show mainDalfPath))
        Just bytes -> pure bytes
    (mainPackageId, mainPackage) <-
        liftEither (ArchiveUnreadable . show) $
            Archive.decodeArchive Archive.DecodeAsMain (BSL.toStrict mainDalf)
    let modules = map (Ghc.mkModuleName . T.unpack) (LF.packageModuleNames mainPackage)

    let metadata = LF.packageMetadata mainPackage
        embeddedVersion = fromMaybe (LF.PackageVersion "0.0.0") (pVersion fields)
        embeddedUnitId = identityOf (pName fields) (pVersion fields)

    let notReproducible =
            [DependencyOutsideArchive reason | Left reason <- [dependenciesInsidePackage fields]]
                <> [UpgradesNamesPath path | Just path <- [upgradedPackagePath =<< pUpgradeDar fields]]
                <> [InterpolationEnabled | not disabled]
                <> [ MainDalfDisagreesWithEmbedded
                        (identityOf (LF.packageName metadata) (Just (LF.packageVersion metadata)))
                        (identityOf (pName fields) (Just embeddedVersion))
                   | LF.packageName metadata /= pName fields
                        || LF.packageVersion metadata /= embeddedVersion
                   ]
                <> [ ManifestDisagreesWithEmbedded (T.pack fromManifest) embeddedUnitId
                   | Just fromManifest <- [packageName]
                   , T.pack fromManifest /= embeddedUnitId
                   ]

    -- The tree, and then the sources moved to where source: expects them.
    sourceRoot <- liftIO $ flip onException discardWritten $ do
        forM_ written $ \(destination, entry) -> do
            createDirectoryIfMissing True (takeDirectory destination)
            BSL.writeFile destination (Zip.fromEntry entry)

        damlSources <- damlSourceFiles outputDir
        let sourceRoot = relocationRoot source modules
        forM_ damlSources $ \relative -> do
            let destination = outputDir </> sourceRoot </> relative
            createDirectoryIfMissing True (takeDirectory destination)
            renamePath (outputDir </> relative) destination
        pure sourceRoot

    -- A module of the main DALF with no source file fails a rebuild with Could not find module.
    missing <- liftIO $ flip filterM modules $ \moduleName ->
        not <$> doesFileExist (outputDir </> sourceRoot </> modulePath moduleName)

    pure UnpackedDar
        { unpackedRoot = outputDir
        , unpackedSourceRoot = sourceRoot
        , unpackedDamlcVersion = damlcVersion
        , unpackedNotReproducible = notReproducible
        , unpackedOutputsOutsidePackage = outputsOutsidePackage (map T.pack (pBuildOptions fields))
        , unpackedMainPackageId = mainPackageId
        , unpackedMissingModules = missing
        }

-- | The embedded @daml.yaml@ of a DAR, parsed from the bytes of its entry.
embeddedConfig :: Monad m => BSL.ByteString -> ExceptT UnpackError m PackageConfig
embeddedConfig bytes = do
    text <- case decodeUtf8' (BSL.toStrict bytes) of
        Left err ->
            throwE $ ArchiveUnreadable $
                "the " <> embeddedDamlYamlEntryPath
                    <> " the DAR carries is not valid UTF-8: " <> show err
        Right text -> pure text
    liftEither EmbeddedDamlYamlUnparseable (readPackageConfigPure text)

-- | The bytes of the @daml.yaml@ a DAR carries, read without unpacking the
-- DAR. A caller writes them into a directory to make it a project of the damlc
-- the DAR records, which is how dpm resolves that compiler.
embeddedDamlYamlBytes :: FilePath -> IO (Either UnpackError BSL.ByteString)
embeddedDamlYamlBytes darPath = runExceptT $ do
    archive <- liftIO (Zip.toArchive <$> BSL.readFile darPath)
    DalfManifest {mainDalfPath} <- liftEither ArchiveUnreadable (readDalfManifest archive)
    let entryPath = takeDirectory mainDalfPath </> embeddedDamlYamlEntryPath
    case Zip.findEntryByPath entryPath archive of
        Nothing -> throwE NoEmbeddedDamlYaml
        Just entry -> pure (Zip.fromEntry entry)

identityOf :: LF.PackageName -> Maybe LF.PackageVersion -> T.Text
identityOf name version = T.pack (Ghc.unitIdString (pkgNameVersion name version))

componentFilePath :: [FilePath] -> Maybe FilePath
componentFilePath paths =
    listToMaybe [path | path <- paths, takeFileName path == "component.yaml"]

-- | The prefix to prepend to each .daml source path, so that the modules
-- end up where @source@ of the daml.yaml expects them.
relocationRoot :: FilePath -> [Ghc.ModuleName] -> FilePath
relocationRoot source modules
    | not (".daml" `isExtensionOf` source) = source
    | segments : _ <- matchingModulePaths = withoutLast (length segments)
    | otherwise = source
  where
    sourceSegments = splitDirectories (normalise source)
    matchingModulePaths =
        sortOn (negate . length)
            [ segments
            | moduleName <- modules
            , let segments = splitDirectories (modulePath moduleName)
            , segments `isSuffixOf` sourceSegments
            ]

    withoutLast dropped = case take (length sourceSegments - dropped) sourceSegments of
        [] -> "."
        kept -> joinPath kept

-- | Where each archive entry is written, paired with the entry, or why the
-- archive cannot be written. The path comes from the entry name alone,
-- whatever the entry holds, and 'relocationRoot' moves the modules afterwards.
--
-- Entries are written under @outputDir@. An entry under @packageDir@, the
-- directory of the main DALF, loses that prefix, because the embedded
-- daml.yaml records its paths relative to the package. The manifest sits
-- outside it and keeps its name.
resolveEntryUnpackPaths :: FilePath -> FilePath -> Zip.Archive -> Either UnpackError [(FilePath, Zip.Entry)]
resolveEntryUnpackPaths outputDir packageDir archive = do
    resolved <- traverse resolve (Zip.zEntries archive)
    let written = catMaybes resolved
    case collision (map fst written) of
        Just destination -> Left (ArchiveEntriesCollide destination)
        Nothing -> Right written
  where
    resolve entry =
        let name = Zip.eRelativePath entry
        in case entryDestination outputDir (insidePackage packageDir (dropTrailingPathSeparator name)) of
               Nothing -> Left (ArchiveEntryEscapes name)
               Just destination
                   -- The write of each file under a directory creates it, and a directory entry has no content.
                   | hasTrailingPathSeparator name -> Right Nothing
                   | otherwise -> Right (Just (destination, entry))
    -- On a case-insensitive file system, daml.yaml and Daml.yaml are one file, so a DAR with both is refused even where they are two.
    collision destinations =
        listToMaybe
            [ destination
            | destination : _ : _ <- groupOn (map toLower) (sortOn (map toLower) destinations)
            ]

-- | The bytes of the entry that is written to @path@ of the output directory.
bytesWrittenTo :: [(FilePath, Zip.Entry)] -> FilePath -> FilePath -> Maybe BSL.ByteString
bytesWrittenTo written outputDir path =
    Zip.fromEntry <$> lookup (normalise (outputDir </> path)) written

insidePackage :: FilePath -> FilePath -> FilePath
insidePackage packageDir name = case stripPrefix (separated packageDir) (separated name) of
    Just rest@(_ : _) -> joinPath rest
    _ -> name

-- | The segments of an archive entry name. Archive entries name their parts
-- with \"/\", and a \"\\\" is a separator on Windows, so both are split on.
separated :: FilePath -> [String]
separated = splitWhen (\character -> character == '/' || character == '\\')

-- | Whether an archive entry name ends with a separator, which is how the zip
-- format marks a directory entry. An archive may write the Windows separator
-- or the Linux one.
hasTrailingPathSeparator :: FilePath -> Bool
hasTrailingPathSeparator name = any (`isSuffixOf` name) ["/", "\\"]

-- | An archive entry name without its trailing separator, the Windows one or
-- the Linux one.
dropTrailingPathSeparator :: FilePath -> FilePath
dropTrailingPathSeparator name
    | hasTrailingPathSeparator name = take (length name - 1) name
    | otherwise = name

-- | Where an archive entry is written, or 'Nothing' when its name or resolved path leaves the output directory.
entryDestination :: FilePath -> FilePath -> Maybe FilePath
entryDestination outputDir name
    | isAbsolute name = Nothing
    | any (`elem` ["", ".."]) segments = Nothing
    | not (rootSegments `isPrefixOf` splitDirectories destination) = Nothing
    | otherwise = Just destination
  where
    segments = separated name
    destination = normalise (outputDir </> name)
    rootSegments = splitDirectories (normalise outputDir)

-- | The @.daml@ files under the DAR's package directory, each relative to it.
damlSourceFiles :: FilePath -> IO [FilePath]
damlSourceFiles packageDir = do
    exists <- doesDirectoryExist packageDir
    if not exists
        then pure []
        else do
            files <- listFilesRecursive packageDir
            pure [makeRelative packageDir file | file <- files, ".daml" `isExtensionOf` file]

-- | The source file a module name resolves to, relative to the import path.
modulePath :: Ghc.ModuleName -> FilePath
modulePath moduleName =
    joinPath (splitOn "." (Ghc.moduleNameString moduleName)) <.> "daml"

escapes :: FilePath -> Bool
escapes path = isAbsolute path || ".." `elem` splitDirectories path

outputDirectoryUsable :: FilePath -> IO Bool
outputDirectoryUsable path = do
    isDirectory <- doesDirectoryExist path
    if isDirectory
        then null <$> listDirectory path
        else not <$> doesFileExist path

liftEither :: Monad m => (e -> e') -> Either e a -> ExceptT e' m a
liftEither wrap = ExceptT . pure . either (Left . wrap) Right
