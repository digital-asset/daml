-- Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
-- SPDX-License-Identifier: Apache-2.0

-- | The rules that a @daml.yaml@ reader checks
module DA.Daml.Compiler.DarFormat
    ( ComponentsRefused (..)
    , renderComponentsRefused
    , damlcVersionOf
    , DependencyRefused (..)
    , renderDependencyRefused
    , dependenciesInsidePackage
    , BuildOption (..)
    , buildOptionsOf
    , OptionRefused (..)
    , OptionReason (..)
    , renderOptionRefused
    , refusedOptions
    , outputsOutsidePackage
    , interpolationDisabled
    ) where

import qualified Data.Aeson as A
import qualified Data.Aeson.Key as Key
import qualified Data.Aeson.KeyMap as KeyMap
import Data.Char (isAsciiLower, isAsciiUpper, isDigit)
import Data.Maybe (fromMaybe, mapMaybe)
import qualified Data.Text as T
import DA.Daml.Package.Config (DependencySpec (..), PackageConfigFields (..), getSimplePathOrName)
import DA.Daml.Project.Config (PackageConfig, queryPackageConfig)
import DA.Daml.Project.Types (ConfigError)
import System.FilePath (isAbsolute, splitDirectories)

data ComponentsRefused
    = ComponentsAbsent
    | ComponentNamesProgram T.Text
      -- ^ The entry: an @oci:\/\/@ reference or a mapping with a @path@.
    | ComponentNotDamlc T.Text
      -- ^ An entry that damlc does not write.
    | ComponentsRepeatName T.Text
    | ComponentVersionMalformed T.Text
      -- ^ The version of the damlc entry, which is not a version number.
    deriving (Eq, Show)

renderComponentsRefused :: ComponentsRefused -> String
renderComponentsRefused reason = case reason of
    ComponentsAbsent ->
        "the embedded daml.yaml has no damlc entry in components"
    ComponentNamesProgram entry ->
        "the components of the embedded daml.yaml have the entry " <> T.unpack entry
            <> ", so a build runs the program that this component declares instead of the compiler"
    ComponentNotDamlc entry ->
        "the components of the embedded daml.yaml have the entry " <> T.unpack entry
            <> ", and damlc writes damlc and no other component"
    ComponentsRepeatName name ->
        "the components of the embedded daml.yaml name " <> T.unpack name <> " more than once"
    ComponentVersionMalformed version ->
        "the components of the daml.yaml of the DAR name the damlc version "
            <> show (T.unpack version)
            <> ", which is not a version number"

-- | The damlc version recorded by @components:@ of a @daml.yaml@

damlcVersionOf :: PackageConfig -> Either ConfigError (Either ComponentsRefused T.Text)
damlcVersionOf config = do
    components <- queryPackageConfig ["components"] config
    pure (damlcVersionOfEntries (fromMaybe [] components))

damlcVersionOfEntries :: [A.Value] -> Either ComponentsRefused T.Text
damlcVersionOfEntries entries = case filter namesProgram entries of
    entry : _ -> Left (ComponentNamesProgram (renderEntry entry))
    [] -> do
        references <- traverse reference entries
        let names = map fst references
        case [name | name <- names, name /= damlcComponentName] of
            name : _ -> Left (ComponentNotDamlc name)
            [] -> case [name | name <- names, length (filter (name ==) names) > 1] of
                name : _ -> Left (ComponentsRepeatName name)
                [] -> case lookup damlcComponentName references of
                    Nothing -> Left ComponentsAbsent
                    Just version
                        | versionShape version -> Right version
                        | otherwise -> Left (ComponentVersionMalformed version)
  where
    reference entry = case entry of
        A.String text
            | (name, afterName) <- T.breakOn ":" text
            , Just version <- T.stripPrefix ":" afterName ->
                Right (name, version)
        _ -> Left (ComponentNotDamlc (renderEntry entry))

-- | The only component the embedded daml.yaml can have.
damlcComponentName :: T.Text
damlcComponentName = "damlc"

-- | Whether an entry names a component that the publisher chose
namesProgram :: A.Value -> Bool
namesProgram value = case value of
    A.String entry -> "oci://" `T.isPrefixOf` entry
    A.Object fields -> KeyMap.member "path" fields
    _ -> False

-- | Whether the version of a components entry is really a version number
versionShape :: T.Text -> Bool
versionShape version =
    groups isDigit (T.takeWhile (/= '-') version)
        && snapshotSuffix (T.dropWhile (/= '-') version)
  where
    snapshotSuffix text = case T.stripPrefix "-" text of
        Nothing -> T.null text
        Just afterDash -> groups asciiLetterDigitOrDash afterDash

    groups character =
        all (\group -> not (T.null group) && T.all character group) . T.splitOn "."

    -- A dash inside a group is what a prerelease version has, as in
    -- @3.7.0-rc-1@, and it names no directory of its own.
    asciiLetterDigitOrDash character =
        isDigit character || isAsciiLower character || isAsciiUpper character
            || character == '-'

renderEntry :: A.Value -> T.Text
renderEntry value = case value of
    A.String entry -> entry
    A.Object fields ->
        "{"
            <> T.intercalate ", " [Key.toText key <> ": " <> renderEntry field | (key, field) <- KeyMap.toList fields]
            <> "}"
    _ -> T.pack (show value)

-- | A dependency of a @daml.yaml@ in a DAR that a rebuild cannot read from
-- the archive.
data DependencyRefused
    = DependencyOutsidePackage FilePath
    | DependencyUnresolved T.Text
    deriving (Eq, Show)

renderDependencyRefused :: DependencyRefused -> String
renderDependencyRefused reason = case reason of
    DependencyOutsidePackage path ->
        "the dependency " <> show path
            <> " of the daml.yaml of the DAR is outside of the package, so a rebuild would read a file that the DAR does not carry"
    DependencyUnresolved rendered ->
        "the dependency " <> T.unpack rendered
            <> " of the daml.yaml of the DAR is a reference that dpm resolves, and a rebuild reads only the DALFs that the archive carries"

-- | Whether every dependency of a @daml.yaml@ in a DAR is inside the package.
dependenciesInsidePackage :: PackageConfigFields -> Either DependencyRefused ()
dependenciesInsidePackage fields =
    mapM_ check (pDependencies fields <> pDataDependencies fields)
  where
    check dependency = case getSimplePathOrName dependency of
        Nothing -> Left (DependencyUnresolved (T.pack (renderUnresolved dependency)))
        Just path
            | escapes path -> Left (DependencyOutsidePackage path)
            | otherwise -> Right ()

    renderUnresolved dependency = case dependency of
        UnresolvedDpmDependency value -> show value
        SimplePathOrName path -> path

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

-- | An option of a @build-options:@ list that a reader of a DAR does not
-- replay.
data OptionRefused = OptionRefused
    { refusedOption :: T.Text
    , refusedValue :: Maybe T.Text
    , refusedReason :: OptionReason
    }
    deriving (Eq, Show)

data OptionReason
    = OptionNamesProgram
    | OptionOutsidePackage
    | OptionMoreThanOneJob
    | OptionValueMissing
    | OptionNotReplayed
    deriving (Eq, Show)

renderOptionRefused :: OptionRefused -> String
renderOptionRefused refused =
    "the build options of the DAR have " <> T.unpack rendered <> ", which " <> reason
  where
    rendered = refusedOption refused <> maybe "" (" " <>) (refusedValue refused)
    reason = case refusedReason refused of
        OptionNamesProgram -> "names a program that the build runs instead of the compiler"
        OptionOutsidePackage -> "makes the build read a file outside of the package"
        OptionMoreThanOneJob ->
            "records a build at more than one job, whose package id a rebuild at one job does not reproduce"
        OptionValueMissing ->
            "damlc needs a value for, so a rebuild stops in its option parsing before it compiles"
        OptionNotReplayed -> "a build from a DAR does not replay, because its effect on the package id is not known"

-- | The options in @build-options:@ that a reader of a DAR does not
-- replay. For example, if they run arbitrary programs or read outside
-- the root.
refusedOptions :: [T.Text] -> [OptionRefused]
refusedOptions = mapMaybe check . buildOptionsOf
  where
    check option
        | namesAProgram option = Just (refuse option OptionNamesProgram)
        | readsOutsideThePackage option = Just (refuse option OptionOutsidePackage)
        | moreThanOneJob option = Just (refuse option OptionMoreThanOneJob)
        | valueMissing option = Just (refuse option OptionValueMissing)
        | optionName option `elem` (replayedOptions <> ignoredOptions) = Nothing
        | otherwise = Just (refuse option OptionNotReplayed)

    refuse option reason =
        OptionRefused
            { refusedOption = optionName option
            , refusedValue = optionValue option
            , refusedReason = reason
            }

    namesAProgram option =
        optionName option == "--cpp"
            || any (\ghcOption -> any (`T.isPrefixOf` ghcOption) ghcProgramFlags) (ghcOptionsOf option)

    readsOutsideThePackage option =
        or [outside path | ghcOption <- ghcOptionsOf option, path <- pathsOf ghcOption]

    -- A replayed option that damlc parses with a value is not replayable
    valueMissing option =
        optionName option `elem` replayedOptions && optionValue option == Nothing

    -- damlc reads -j as every processor and takes no value for it, so --jobs 1 is the one spelling a rebuild at one job reproduces.
    moreThanOneJob option =
        optionName option == "-j"
            || (optionName option == "--jobs" && optionValue option /= Just "1")

    pathsOf ghcOption = mapMaybe (`T.stripPrefix` ghcOption) ghcPathFlags

    outside path = isAbsolute (T.unpack path) || ".." `elem` splitDirectories (T.unpack path)

    ghcOptionsOf option =
        concatMap T.words $
            [fromMaybe "" (optionValue option) | optionName option == "--ghc-option"]
                <> [optionName option <> fromMaybe "" (optionValue option)]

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

-- | The flags of GHC that name a file or a directory.
ghcPathFlags :: [T.Text]
ghcPathFlags =
    ["-i", "-I", "-L", "-hidir", "-odir", "-outputdir", "-stubdir", "-tmpdir"]

-- | The flags of GHC that name a program or pass a value to one. A @-opt@
-- flag carries flags of its own, so a path behind it is out of reach of
-- 'ghcPathFlags'.
ghcProgramFlags :: [T.Text]
ghcProgramFlags = ["-pgm", "-opt"]

-- | The options that a DAR rebuild replays.
replayedOptions :: [T.Text]
replayedOptions =
    [ "--target"
    , "--package"
    , "--explicit-serializable"
    , "--force-utility-package"
    , "--package-name"
    , "--enable-interfaces"
    , "--typecheck-upgrades"
    , "--ghc-option"
    , "-W"
    ]

-- | The options that a DAR rebuild ignores. @--jobs@ is here for the value 1,
-- which is what a rebuild runs at; 'refusedOptions' refuses every other job count.
ignoredOptions :: [T.Text]
ignoredOptions =
    [ "--jobs"
    , "--incremental"
-- @damlc verify@ and @damlc unpack-dar@ work on one DAR at a time.
-- To check a multi-package project, run verify on each of its DARs.
    , "--enable-multi-package"
    , "--output"
    , "-o"
    ]
