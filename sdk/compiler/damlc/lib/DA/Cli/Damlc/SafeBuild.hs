-- Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
-- SPDX-License-Identifier: Apache-2.0

-- | The @--safe@ flag of @damlc build@ and the check it runs.
--
-- @damlc verify@ rebuilds a DAR from the @daml.yaml@ the DAR carries and
-- compares the main package id. A @build-options:@ entry of that @daml.yaml@
-- can name a program for the build to run, read a file that the DAR does not
-- carry, or make the package id depend on how the build ran, and then the
-- comparison says nothing about the DAR. @--safe@ refuses such an option
-- before the build starts. The check reads 'CliOptions', the result of the
-- build option parser, so it covers every flag that damlc interprets this way
-- and does not depend on the spelling of the option text.
module DA.Cli.Damlc.SafeBuild
  ( SafeBuild (..)
  , safeBuildOpt
  , VerificationWarning (..)
  , verificationWarningOpt
  , warnUnsafeBuildOptions
  , UnsafeOption (..)
  , UnsafeReason (..)
  , unsafeOptions
  , renderUnsafeOption
  , checkSafeBuildOptions
  , unsafeOptionsHeading
  ) where

import DA.Cli.Options (CliOptions (..))
import DA.Daml.Options.Types (getIncrementalBuild)
import Data.List (isPrefixOf, stripPrefix)
import Data.Maybe (mapMaybe, maybeToList)
import Options.Applicative (Parser, help, long, switch)
import Options.Applicative.Extended (OverwritableFlagResult (..), getFlagResult)
import System.Exit (exitFailure)
import System.FilePath (isAbsolute, splitDirectories)
import System.IO (hPutStrLn, stderr)

newtype SafeBuild = SafeBuild { getSafeBuild :: Bool }

safeBuildOpt :: Parser SafeBuild
safeBuildOpt = SafeBuild <$> switch
    (  long "safe"
    <> help "Reject the build-options of the daml.yaml that a DAR verification does not permit, and build nothing"
    )

-- | Whether a build reports the build-options of its daml.yaml that a DAR
-- verification does not permit.
newtype VerificationWarning = VerificationWarning { getVerificationWarning :: Bool }

verificationWarningOpt :: Parser VerificationWarning
verificationWarningOpt = VerificationWarning . not <$> switch
    (  long "no-verification-warning"
    <> help ("Do not report the build-options of the daml.yaml that a DAR"
               <> " verification does not permit. A build that reports them still runs")
    )

-- | A build option of the @daml.yaml@ that @--safe@ refuses.
data UnsafeOption = UnsafeOption
  { unsafeOptionName :: String
  , unsafeOptionValue :: Maybe String
  , unsafeOptionReason :: UnsafeReason
  }
  deriving (Eq, Show)

data UnsafeReason
  = OptionNamesProgram
  | OptionOutsidePackage
  | OptionJobs
  | OptionIncremental
  deriving (Eq, Show)

-- | The options of a @daml.yaml@ that @--safe@ refuses. 'CliOptions' is the
-- result of the build option parser, so the check reads the values that damlc
-- interprets and not the text of the options.
unsafeOptions :: CliOptions -> [UnsafeOption]
unsafeOptions options = concat
    [ [ UnsafeOption "--cpp" (Just path) OptionNamesProgram
      | path <- maybeToList (getFlagResult (cliOptCppPath options))
      ]
    , [ UnsafeOption "--ghc-option" (Just ghcOption) reason
      | ghcOption <- cliOptGhcCustomOpts options
      , reason <- maybeToList (ghcOptionReason ghcOption)
      ]
    , [ UnsafeOption "--jobs" (Just (show threads)) OptionJobs
      | Provided threads <- [cliOptThreads options]
      ]
    , [ UnsafeOption "--incremental" (Just "yes") OptionIncremental
      | getIncrementalBuild (getFlagResult (cliOptIncrementalBuild options))
      ]
    , [ UnsafeOption flagName (Just path) OptionOutsidePackage
      | (flagName, paths) <- pathOptions
      , path <- paths
      , outsideThePackage path
      ]
    ]
  where
    pathOptions =
      [ ("--include", cliOptImportPath options)
      , ("--package-db", cliOptPackageDbs options)
      , ("--shake-profiling", maybeToList (getFlagResult (cliOptShakeProfiling options)))
      , ("--access-token-file", maybeToList (getFlagResult (cliOptAccessTokenPath options)))
      ]

    ghcOptionReason ghcOption
      | any (`isPrefixOf` ghcOption) ghcProgramFlags = Just OptionNamesProgram
      | any outsideThePackage (pathsOf ghcOption) = Just OptionOutsidePackage
      | otherwise = Nothing

    pathsOf ghcOption = mapMaybe (`stripPrefix` ghcOption) ghcPathFlags

outsideThePackage :: FilePath -> Bool
outsideThePackage path = isAbsolute path || ".." `elem` splitDirectories path

renderUnsafeOption :: UnsafeOption -> String
renderUnsafeOption unsafe = rendered <> ", which " <> reason
  where
    rendered = unsafeOptionName unsafe <> maybe "" (" " <>) (unsafeOptionValue unsafe)
    reason = case unsafeOptionReason unsafe of
        OptionNamesProgram -> "names a program that the build runs instead of the compiler"
        OptionOutsidePackage -> "makes the build read a file outside of the package"
        OptionJobs ->
            "sets the number of jobs, and the package id of a build at more than one job is not reproducible"
        OptionIncremental ->
            "reuses the artifacts of an earlier build, and the package id of such a build is not reproducible"

-- | Report every option of the @daml.yaml@ that @--safe@ refuses and exit
-- before the build starts.
checkSafeBuildOptions :: CliOptions -> IO ()
checkSafeBuildOptions options = case unsafeOptions options of
    [] -> pure ()
    unsafe -> do
        reportUnsafeOptions unsafe
        exitFailure

-- | Report every option of the @daml.yaml@ that @--safe@ would refuse, and
-- build all the same. An author who does not run verify learns from this that
-- the DARs of the package cannot be verified.
warnUnsafeBuildOptions :: CliOptions -> IO ()
warnUnsafeBuildOptions options = case unsafeOptions options of
    [] -> pure ()
    unsafe -> reportUnsafeOptions unsafe

reportUnsafeOptions :: [UnsafeOption] -> IO ()
reportUnsafeOptions unsafe = do
    hPutStrLn stderr unsafeOptionsHeading
    mapM_ (hPutStrLn stderr . ("  " <>) . renderUnsafeOption) unsafe

unsafeOptionsHeading :: String
unsafeOptionsHeading = "This package uses flags that are not permitted for dar verification:"

-- | The flags of GHC that name a file or a directory.
ghcPathFlags :: [String]
ghcPathFlags =
    ["-i", "-I", "-L", "-hidir", "-odir", "-outputdir", "-stubdir", "-tmpdir"]

-- | The flags of GHC that name a program or pass a value to one. A @-opt@
-- flag carries flags of its own, so a path behind it is out of reach of
-- 'ghcPathFlags'.
ghcProgramFlags :: [String]
ghcProgramFlags = ["-pgm", "-opt"]
