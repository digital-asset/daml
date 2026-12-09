-- Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
-- SPDX-License-Identifier: Apache-2.0

-- | The rules that a @daml.yaml@ reader checks
module DA.Daml.Compiler.DarFormat
    ( AllowSnapshotDamlc (..)
    , allowSnapshotDamlcFlag
    , ComponentsRefused (..)
    , damlcVersionOf
    , DependencyRefused (..)
    , dependenciesInsidePackage
    , interpolationDisabled
    ) where

import qualified Control.Lens as L
import qualified Data.Aeson as A
import qualified Data.Aeson.Key as Key
import qualified Data.Aeson.KeyMap as KeyMap
import Data.Maybe (fromMaybe)
import qualified Data.SemVer as V
import qualified Data.Text as T
import DA.Daml.Package.Config
    ( DependencySpec (..)
    , PackageConfigFields (..)
    , getSimplePathOrName
    , isUnresolvedDpmDependency
    , renderDependencySpec
    )
import DA.Pretty (Pretty (..), braces, fcommasep, shown, string)
import DA.Daml.Project.Config (PackageConfig, queryPackageConfig)
import DA.Daml.Project.Types (ConfigError, parseComponentVersion, unwrapComponentVersion)
import System.FilePath (isAbsolute, splitDirectories)

-- | Whether a reader of a DAR accepts a damlc version that is not a release
-- version. A DAR that a snapshot of damlc builds records that snapshot
-- version, and a verification of the snapshot before its release reads such
-- a DAR.
newtype AllowSnapshotDamlc = AllowSnapshotDamlc Bool

-- | The command line flag that sets 'AllowSnapshotDamlc'. The refusal names
-- it, so the parser and the message read it from here.
allowSnapshotDamlcFlag :: String
allowSnapshotDamlcFlag = "allow-snapshot-damlc"

data ComponentsRefused
    = InvalidComponentsShape [A.Value]
      -- ^ The components list, which is not the one damlc writes: a single
      -- entry that names damlc and its version.
    | NamesNonDAComponent A.Value
      -- ^ The entry: an @oci:\/\/@ reference or a mapping with a @path@.
    | ComponentVersionMalformed T.Text
      -- ^ The version of the damlc entry, which is not a version number.
    | ComponentVersionNotRelease T.Text
      -- ^ The version of the damlc entry, which carries a prerelease or a
      -- metadata part and so is not a release version.
    deriving (Eq, Show)

instance Pretty ComponentsRefused where
    pPrint = \case
        InvalidComponentsShape entries ->
            "the components of the embedded daml.yaml are " <> prettyEntries entries
                <> ", and damlc writes a single damlc entry"
        NamesNonDAComponent entry ->
            "the components of the embedded daml.yaml have the entry " <> prettyEntry entry
                <> ", so a build runs the program that this component declares instead of the compiler"
        ComponentVersionMalformed version ->
            "the components of the daml.yaml of the DAR name the damlc version "
                -- shown, so that a version from the archive cannot write
                -- control characters into the message.
                <> shown (T.unpack version)
                <> ", which is not a version number"
        ComponentVersionNotRelease version ->
            "the components of the daml.yaml of the DAR name the damlc version "
                <> shown (T.unpack version)
                <> ", which is not a release version, and --"
                <> string allowSnapshotDamlcFlag
                <> " accepts one"
      where
        prettyEntries [] = "empty"
        prettyEntries entries = fcommasep (map prettyEntry entries)

        prettyEntry value = case value of
            A.String entry -> pPrint entry
            A.Object fields ->
                braces $ fcommasep
                    [ pPrint (Key.toText key) <> ": " <> prettyEntry field
                    | (key, field) <- KeyMap.toList fields
                    ]
            other -> shown other

-- | The damlc version recorded by @components:@ of a @daml.yaml@

damlcVersionOf
    :: AllowSnapshotDamlc -> PackageConfig -> Either ConfigError (Either ComponentsRefused T.Text)
damlcVersionOf allowSnapshot config = do
    components <- queryPackageConfig ["components"] config
    pure (damlcVersionOfEntries allowSnapshot (fromMaybe [] components))

damlcVersionOfEntries :: AllowSnapshotDamlc -> [A.Value] -> Either ComponentsRefused T.Text
damlcVersionOfEntries (AllowSnapshotDamlc allowSnapshot) entries
    | [A.String entry] <- entries
    , Just version <- T.stripPrefix (damlcComponentName <> ":") entry =
        case parseComponentVersion version of
            Left _ -> Left (ComponentVersionMalformed version)
            Right parsed
                | allowSnapshot || isReleaseVersion (unwrapComponentVersion parsed) ->
                    Right version
                | otherwise -> Left (ComponentVersionNotRelease version)
    | entry : _ <- filter namesNonDAComponent entries =
        Left (NamesNonDAComponent entry)
    | otherwise = Left (InvalidComponentsShape entries)

-- | Whether a version holds the major, minor and patch numbers alone.
-- A snapshot version carries release identifiers, as in
-- @3.6.0-snapshot.20260707.14742.0.v139b01b2@, and names a damlc that was
-- never released.
isReleaseVersion :: V.Version -> Bool
isReleaseVersion version = version == L.set V.release [] (L.set V.metadata [] version)

-- | The only component the embedded daml.yaml can have.
damlcComponentName :: T.Text
damlcComponentName = "damlc"

-- | Whether an entry names a component that is not one of DA's.
namesNonDAComponent :: A.Value -> Bool
namesNonDAComponent entry = case A.fromJSON withoutVersion of
    A.Success spec -> isUnresolvedDpmDependency spec
    A.Error _ -> True
  where
    withoutVersion = case entry of
        A.String text -> A.String (withoutComponentVersion text)
        other -> other

-- | A components entry without the version of its @name:version@ form.
withoutComponentVersion :: T.Text -> T.Text
withoutComponentVersion entry
    | not (T.null name)
    , Right _ <- parseComponentVersion version = T.dropEnd 1 name
    | otherwise = entry
  where
    (name, version) = T.breakOnEnd ":" entry

-- | A dependency of a @daml.yaml@ in a DAR that a rebuild cannot read from
-- the archive.
data DependencyRefused
    = DependencyOutsidePackage FilePath
    | DependencyUnresolved DependencySpec
    deriving (Eq, Show)

instance Pretty DependencyRefused where
    pPrint = \case
        DependencyOutsidePackage path ->
            "the dependency " <> shown path
                <> " of the daml.yaml of the DAR is outside of the package, so a rebuild would read a file that the DAR does not carry"
        DependencyUnresolved dependency ->
            "the dependency " <> string (renderDependencySpec dependency)
                <> " of the daml.yaml of the DAR is a reference that dpm resolves, and a rebuild reads only the DALFs that the archive carries"

-- | Whether every dependency of a @daml.yaml@ in a DAR is inside the package.
dependenciesInsidePackage :: PackageConfigFields -> Either DependencyRefused ()
dependenciesInsidePackage fields =
    mapM_ check (pDependencies fields <> pDataDependencies fields)
  where
    check dependency = case getSimplePathOrName dependency of
        Nothing -> Left (DependencyUnresolved dependency)
        Just path
            | escapes path -> Left (DependencyOutsidePackage path)
            | otherwise -> Right ()

    escapes path = isAbsolute path || ".." `elem` splitDirectories path

-- | Whether the @daml.yaml@ in a DAR disables the interpolation of
-- environment variables.
interpolationDisabled :: PackageConfig -> Either ConfigError Bool
interpolationDisabled config = do
    disabled <- queryPackageConfig ["environment-variable-interpolation"] config
    pure (disabled == Just False)
