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
    , BuildOption (..)
    , buildOptionsOf
    , outputsOutsidePackage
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
    | ComponentNamesProgram A.Value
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
        ComponentNamesProgram entry ->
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
    | entry : _ <- filter namesNonDaComponent entries =
        Left (ComponentNamesProgram entry)
    | [A.String entry] <- entries
    , Just version <- T.stripPrefix (damlcComponentName <> ":") entry =
        case parseComponentVersion version of
            Left _ -> Left (ComponentVersionMalformed version)
            Right parsed
                | allowSnapshot || isReleaseVersion (unwrapComponentVersion parsed) ->
                    Right version
                | otherwise -> Left (ComponentVersionNotRelease version)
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

-- | Whether an entry names a component that is not one of DA's
namesNonDaComponent :: A.Value -> Bool
namesNonDaComponent value = case value of
    A.String entry -> any (`T.isPrefixOf` entry) ["oci://", "http://", "https://", "@"]
    _ -> True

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

data BuildOption = BuildOption
    { optionName :: T.Text
    , optionValue :: Maybe T.Text
    }
    deriving (Eq, Show)

-- | The options in a @build-options:@ list.
buildOptionsOf :: [T.Text] -> [BuildOption]
buildOptionsOf elements = case elements of
    [] -> []
    element : rest
        | "--" `T.isPrefixOf` element ->
            case T.breakOn "=" element of
                (flag, afterFlag)
                    | Just value <- T.stripPrefix "=" afterFlag -> withValue flag (Just value) rest
                    | otherwise -> withSeparateValue flag rest
        | Just afterDash <- T.stripPrefix "-" element
        , T.length afterDash > 1 ->
            withValue (T.take 2 element) (Just (T.drop 2 element)) rest
        | "-" `T.isPrefixOf` element -> withSeparateValue element rest
        | otherwise -> withValue element Nothing rest
  where
    withValue name value rest =
        BuildOption {optionName = name, optionValue = value} : buildOptionsOf rest

    withSeparateValue name rest = case rest of
        value : afterValue
            | "--" `T.isPrefixOf` name || not ("-" `T.isPrefixOf` value) ->
                withValue name (Just value) afterValue
        _ -> withValue name Nothing rest

-- | The options of a @build-options:@ list that write a file outside the
-- package.
outputsOutsidePackage :: [T.Text] -> [BuildOption]
outputsOutsidePackage = filter writesOutside . buildOptionsOf
  where
    writesOutside option =
        optionName option `elem` ["--output", "-o"]
            && maybe False outsideThePackage (optionValue option)

    outsideThePackage value =
        isAbsolute (T.unpack value) || ".." `elem` splitDirectories (T.unpack value)

-- | Whether the @daml.yaml@ in a DAR disables the interpolation of
-- environment variables.
interpolationDisabled :: PackageConfig -> Either ConfigError Bool
interpolationDisabled config = do
    disabled <- queryPackageConfig ["environment-variable-interpolation"] config
    pure (disabled == Just False)
