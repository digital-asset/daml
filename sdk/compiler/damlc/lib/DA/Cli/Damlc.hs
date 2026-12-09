-- Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
-- SPDX-License-Identifier: Apache-2.0

{-# LANGUAGE TemplateHaskell     #-}
{-# LANGUAGE ApplicativeDo       #-}
{-# LANGUAGE CPP #-}
{-# LANGUAGE MultiWayIf #-}
{-# LANGUAGE TypeFamilies #-}
{-# LANGUAGE RankNTypes #-}
{-# LANGUAGE DeriveAnyClass #-}

-- | Main entry-point of the Daml compiler
module DA.Cli.Damlc (main, Command (..), MultiPackageManifestEntry (..), fullParseArgs) where

import qualified "zip-archive" Codec.Archive.Zip as ZipArchive
import Control.Exception (bracket, catch, displayException, throwIO, handle)
import Control.Exception.Safe (tryAny)
import Control.Monad (forM, forM_, msum, unless, void, when)
import Control.Monad.IO.Class (liftIO)
import Control.Monad.Extra (allM, mapMaybeM, whenM, whenJust)
import Control.Monad.Trans.Cont (ContT (..), evalContT)
import qualified Crypto.Hash as Hash
import DA.Bazel.Runfiles (setRunfilesEnv)
import DA.Cli.Options (CliOptions(..),
                       Debug(..),
                       EnableMultiPackage(..),
                       GenerateMultiPackageManifestOutput (..),
                       MultiPackageBuildAll(..),
                       MultiPackageCleanAll(..),
                       MultiPackageLocation(..),
                       MultiPackageNoCache(..),
                       OrParserFailure,
                       PackageLocationOpts(..),
                       Style(..),
                       Telemetry(..),
                       cliOptionsParser,
                       cliOptionsToOptions,
                       debugOpt,
                       detailLevelOpt,
                       disabledDlintUsageParser,
                       enabledDlintUsageParser,
                       enableMultiPackageOpt,
                       enableScriptServiceOpt,
                       generateMultiPackageManifestOutputOpt,
                       handleBuildOptionsParserFailure,
                       inputDarOpt,
                       inputFileOpt,
                       inputFileOptWithExt,
                       logLevelOpt,
                       multiPackageBuildAllOpt,
                       multiPackageCleanAllOpt,
                       multiPackageLocationOpt,
                       multiPackageNoCacheOpt,
                       optionalDlintUsageParser,
                       optionalOutputFileOpt,
                       optionsParser,
                       orParserFailure,
                       outputFileOpt,
                       packageCheckFlagName,
                       packageLocationOpts,
                       packageNameOpt,
                       packageRootFlagName,
                       projectCheckFlagName,
                       projectRootFlagName,
                       render,
                       studioAutorunAllScriptsOpt,
                       studioReplaceOpt,
                       telemetryOpt)
import DA.Cli.Damlc.BuildInfo (buildInfo)
import DA.Cli.Damlc.Command.MultiIde (runMultiIde)
import DA.Cli.Damlc.Dpm (installPackage, projectEnvironmentVariables, runDpm)
import DA.Cli.Damlc.Command.UpgradeCheck (runUpgradeCheck)
import qualified DA.Daml.Dar.Reader as InspectDar
import qualified DA.Cli.Damlc.Command.Damldoc as Damldoc
import DA.Cli.Damlc.Packaging (setupPackageDb, setupPackageDbFromPackageConfig, mbErr)
import DA.Cli.Damlc.SafeBuild (SafeBuild (..),
                              VerificationWarning (..),
                              checkSafeBuildOptions,
                              safeBuildOpt,
                              verificationWarningOpt,
                              warnUnsafeBuildOptions)
import DA.Cli.Damlc.Test (CoveragePaths(..),
                          LoadCoverageOnly(..),
                          RunAllOption(..),
                          ShowCoverage(..),
                          TableOutputPath(..),
                          TransactionsOutputPath(..),
                          UseColor(..),
                          execTest,
                          getRunAllTests,
                          loadAggregatePrintResults,
                          CoverageFilter(..))
import DA.Daml.Compiler.Dar (FromDalf(..),
                             buildDar,
                             createDarFile,
                             damlFilesInDir,
                             getDamlRootFiles,
                             writeIfacesAndHie)
import DA.Daml.Compiler.Output (diagnosticsLogger, writeOutput, writeOutputBSL)
import DA.Daml.Project.Types
    ( AssemblyVersion,
      ConfigError(..),
      PackagePath(..),
      PackageConfig,
      versionToString)
import DA.Daml.Compiler.DocTest (docTest)
import DA.Daml.Desugar (desugar)
import DA.Cli.Studio (runDamlStudio)
import DA.Daml.LF.ScriptServiceClient (readScriptServiceConfig, withScriptService')
import DA.Daml.Compiler.Validate (validateDar)
import DA.Daml.Compiler.DarFormat (AllowSnapshotDamlc (..), allowSnapshotDamlcFlag)
import DA.Daml.Compiler.UnpackDar
    ( UnpackedDar (..)
    , embeddedDamlYamlBytes
    , recordedDamlcVersion
    , unpackDar
    )
import DA.Daml.Compiler.VerifyDar
    ( errorExitCode
    , rebuiltDarName
    , unpackedSubdirectory
    , verifyDar
    , verifyDetail
    , verifyExitCode
    )
import qualified DA.Daml.LF.Ast as LF
import qualified DA.Daml.LF.Proto3.Archive as Archive
import DA.Daml.LF.Reader (mainDalf,
                          mainDalfPath,
                          readDalfManifest,
                          readDalfs)
import qualified DA.Daml.LF.Reader as Reader
import DA.Daml.LanguageServer (runLanguageServer)
import DA.Daml.Options (toCompileOpts)
import DA.Daml.Options.Types (EnableScriptService(..),
                              Haddock(..),
                              InitPkgDb(..),
                              Options(Options),
                              SkipScriptValidation(..),
                              StudioAutorunAllScripts,
                              UpgradeInfo(..),
                              damlArtifactDir,
                              distDir,
                              getLogger,
                              ifaceDir,
                              optDamlLfVersion,
                              optEnableOfInterestRule,
                              optHaddock,
                              optHideUnitId,
                              optIfaceDir,
                              optImportPath,
                              optInitPkgDb,
                              optMbPackageConfigPath,
                              optMbPackageName,
                              optMbPackageVersion,
                              optPackageDbs,
                              optPackageImports,
                              optResolutionData,
                              optScriptService,
                              optSkipScriptValidation,
                              optThreads,
                              optUpgradeInfo,
                              optTypecheckerWarningFlags,
                              pkgNameVersion,
                              packageDatabasePath)
import DA.Daml.Package.Config (MultiPackageConfigFields(..),
                               PackageConfigFields(..),
                               DependencySpec(..),
                               UpgradedPackage(..),
                               canonicalizeUpgradePackage,
                               checkPkgConfig,
                               findMultiPackageConfig,
                               getSimplePathOrName,
                               upgradedPackagePath,
                               withPackageConfig,
                               withMultiPackageConfig)
import DA.Daml.Resolution.Config (ValidPackageResolution (..), ResolutionError (..), DPMUnsupportedError (..), findPackageResolutionData, getResolutionData)
import DA.Daml.Project.Config (queryPackageConfig, queryPackageConfigRequired, readPackageConfig)
import DA.Daml.Project.Consts (PackageLocationCheck(..),
                               damlCacheEnvVar,
                               getPackagePath,
                               getVersionInfo,
                               multiPackageConfigName,
                               packageConfigName,
                               sdkVersionDpmEnvVar,
                               withExpectPackageRoot,
                               withPackageRoot)
import qualified DA.Pretty
import qualified DA.Service.Logger as Logger
import qualified DA.Service.Logger.Impl.GCP as Logger.GCP
import qualified DA.Service.Logger.Impl.IO as Logger.IO
import DA.Signals (installSignalHandlers)
import qualified Com.Digitalasset.Daml.Lf.Archive.DamlLf as PLF
import Data.Aeson (FromJSON, ToJSON)
import qualified Data.Aeson.Encode.Pretty as Aeson.Pretty
import qualified Data.Aeson.Text as Aeson
import Data.Bifunctor (bimap, second)
import qualified Data.ByteString as B
import qualified Data.ByteString.Lazy as BSL
import qualified Data.ByteString.Lazy.Char8 as BSLC
import qualified Data.ByteString.UTF8 as BSUTF8
import Data.Either (partitionEithers)
import Data.FileEmbed (embedFile)
import qualified Data.HashSet as HashSet
import Data.List (isPrefixOf, isInfixOf)
import Data.List.Extra (elemIndices, intercalate, nubOrd, nubSort)
import qualified Data.Map.Strict as Map
import Data.Maybe (catMaybes, fromMaybe, isJust, isNothing, listToMaybe, mapMaybe, maybeToList)
import qualified Data.Text.Extended as T
import Data.Text.Encoding (encodeUtf8)
import qualified Data.Text.Lazy.IO as TL
import qualified Data.Text.IO as T
import Data.Traversable (for)
import Data.Typeable (Typeable)
import qualified Data.Yaml as Y
import Development.IDE.Core.API (getDalf, makeVFSHandle, runActionSync, setFilesOfInterest)
import Development.IDE.Core.Debouncer (newAsyncDebouncer, noopDebouncer)
import Development.IDE.Core.IdeState.Daml (getDamlIdeState,
                                           enabledPlugins,
                                           withDamlIdeState,
                                           toIdeLogger,
                                           scriptServiceJarFromOptions)
import Development.IDE.Core.Rules (transitiveModuleDeps)
import Development.IDE.Core.Rules.Daml (getDlintIdeas, getSpanInfo)
import Development.IDE.Core.Shake (Config(..),
                                   IdeResult,
                                   NotificationHandler(..),
                                   ShakeLspEnv(..),
                                   actionLogger,
                                   defineEarlyCutoffWithDefaultRunChanged,
                                   getDiagnostics,
                                   use,
                                   use_,
                                   uses,
                                   uses_)
import Development.IDE.GHC.Util (hscEnv, moduleImportPath)
import Development.IDE.Types.Location (NormalizedFilePath, fromNormalizedFilePath, toNormalizedFilePath')
import "ghc-lib-parser" DynFlags (DumpFlag(..),
                                  ModRenaming(..),
                                  PackageArg(..),
                                  PackageFlag(..))
import GHC.Conc (getNumProcessors)
import "ghc-lib-parser" Module (unitIdString, stringToUnitId)
import qualified Network.Socket as NS
import Options.Applicative.Extended (OverwritableFlagResult (..), flagYesNoAuto, strOptionOnce, getFlagResult)
import Options.Applicative ((<|>),
                            CommandFields,
                            Mod,
                            Parser,
                            ParserInfo(..),
                            ParserResult(..),
                            command,
                            defaultPrefs,
                            execParserPure,
                            flag,
                            flag',
                            forwardOptions,
                            footer,
                            fullDesc,
                            getParseResult,
                            handleParseResult,
                            headerDoc,
                            help,
                            helper,
                            info,
                            internal,
                            long,
                            many,
                            metavar,
                            optional,
                            progDesc,
                            renderFailure,
                            strArgument,
                            subparser,
                            switch,
                            value)
import qualified Options.Applicative (option, strOption)
import qualified Options.Applicative.Types as Options.Applicative (readerAsk)
import qualified Proto3.Suite as PS
import qualified Proto3.Suite.JSONPB as Proto.JSONPB
import System.Directory.Extra
import System.Environment
import System.Exit
import System.FilePath
import System.IO.Extra
import System.Process (CreateProcess(..),
                      proc,
                      withCreateProcess,
                      waitForProcess,
                      )
import qualified Text.PrettyPrint.ANSI.Leijen as PP
import Development.IDE.Core.RuleTypes
import "ghc-lib-parser" ErrUtils
-- For dumps
import "ghc-lib" GHC
import "ghc-lib-parser" HsDumpAst
import "ghc-lib" HscStats
import "ghc-lib-parser" HscTypes
import qualified "ghc-lib-parser" Outputable as GHC
import qualified ComponentVersion.Class
import Text.Regex.TDFA

import qualified Development.IDE.Core.Service as IDE
import Control.DeepSeq
import Data.Binary
import Data.Hashable
import GHC.Generics (Generic)
import Development.Shake (Rules, RuleResult)
import Development.Shake.Rule (RunChanged (ChangedRecomputeDiff, ChangedRecomputeSame))
import qualified Development.IDE.Types.Logger as IDELogger

--------------------------------------------------------------------------------
-- Commands
--------------------------------------------------------------------------------

data CommandName =
    Build
  | Clean
  | Compile
  | DamlDoc
  | DebugIdeSpanInfo
  | Desugar
  | DocTest
  | Ide
  | Init
  | Inspect
  | InspectDar
  | ValidateDar
  | UnpackDar
  | Verify
  | License
  | Lint
  | Test
  | GenerateMultiPackageManifest
  | MultiIde
  | UpgradeCheck
  | Studio
  deriving (Ord, Show, Eq)
data Command = Command CommandName (Maybe PackageLocationOpts) (IO ())

cmdMultiIde :: ComponentVersion.Class.ComponentVersioned => Int -> Mod CommandFields Command
cmdMultiIde _numProcessors =
    command "multi-ide" $ info (helper <*> cmd) $
       progDesc
        "Start the Daml Multi-IDE language server on standard input/output."
    <> fullDesc
    <> forwardOptions
  where
    cmd = fmap (Command MultiIde Nothing) $ runMultiIde
        <$> (getFlagResult <$> logLevelOpt)
        <*> optional (strOptionOnce $ long "ide-identifier" <> help "Identifier string for this IDE")
        <*> many (strArgument mempty)

cmdUpgradeCheck :: ComponentVersion.Class.ComponentVersioned => Int -> Mod CommandFields Command
cmdUpgradeCheck _numProcessors =
    command "upgrade-check" $ info (helper <*> cmd) $
       progDesc
        "Check upgrades for multiple DARs"
    <> fullDesc
    <> forwardOptions
  where
    cmd = fmap (Command UpgradeCheck Nothing) $ runUpgradeCheck
        <$> many (strArgument $ help "Path to DAR")

cmdIde :: ComponentVersion.Class.ComponentVersioned => Int -> OrParserFailure CliOptions -> Mod CommandFields Command
cmdIde numProcessors cliOptions =
    command "ide" $ info (helper <*> cmd) $
       progDesc
        "Start the Daml language server on standard input/output."
    <> fullDesc
  where
    cmd = execIde
        <$> telemetryOpt
        <*> debugOpt
        <*> enableScriptServiceOpt
        <*> studioAutorunAllScriptsOpt
        <*> optionsParser
              cliOptions
              numProcessors
              (EnableScriptService True)
              (pure Nothing)
              (optionalDlintUsageParser True)

cmdLicense :: Mod CommandFields Command
cmdLicense =
    command "license" $ info (helper <*> pure execLicense) $
       progDesc
        "License information for open-source projects included in Daml."
    <> fullDesc

cmdCompile :: ComponentVersion.Class.ComponentVersioned => Int -> OrParserFailure CliOptions -> Mod CommandFields Command
cmdCompile numProcessors cliOptions =
    command "compile" $ info (helper <*> cmd) $
        progDesc "Compile the Daml program into a Core/Daml-LF archive."
    <> fullDesc
  where
    cmd = execCompile
        <$> inputFileOpt
        <*> outputFileOpt
        <*> optionsParser
              cliOptions
              numProcessors
              (EnableScriptService False)
              packageNameOpt
              disabledDlintUsageParser
        <*> optWriteIface
        <*> optional (strOptionOnce $ long "iface-dir" <> metavar "IFACE_DIR" <> help "Directory for interface files")

    optWriteIface =
        fmap WriteInterface $
        switch $
        help "Produce interface files. This is used for building the package db for daml-prim and daml-stdib" <>
        long "write-iface"

cmdDesugar :: ComponentVersion.Class.ComponentVersioned => Int -> OrParserFailure CliOptions -> Mod CommandFields Command
cmdDesugar numProcessors cliOptions =
  command "desugar" $ info (helper <*> cmd) $
      progDesc "Show the desugared Daml program"
    <> fullDesc
  where
    cmd = execDesugar
      <$> inputFileOpt
      <*> outputFileOpt
      <*> optionsParser
            cliOptions
            numProcessors
            (EnableScriptService False)
            packageNameOpt
            disabledDlintUsageParser

cmdDebugIdeSpanInfo :: ComponentVersion.Class.ComponentVersioned => Int -> OrParserFailure CliOptions -> Mod CommandFields Command
cmdDebugIdeSpanInfo numProcessors cliOptions =
  command "debug-ide-span-info" $ info (helper <*> cmd) $
      progDesc "Show the IDE span infos for the Daml program"
    <> fullDesc
  where
    cmd = execDebugIdeSpanInfo
      <$> inputFileOpt
      <*> outputFileOpt
      <*> optionsParser
            cliOptions
            numProcessors
            (EnableScriptService False)
            packageNameOpt
            disabledDlintUsageParser

cmdLint :: ComponentVersion.Class.ComponentVersioned => Int -> OrParserFailure CliOptions -> Mod CommandFields Command
cmdLint numProcessors cliOptions =
    command "lint" $ info (helper <*> cmd) $
        progDesc "Lint the Daml program."
    <> fullDesc
  where
    cmd = execLint
        <$> many inputFileOpt
        <*> optionsParser
              cliOptions
              numProcessors
              (EnableScriptService False)
              packageNameOpt
              enabledDlintUsageParser

cmdTest :: ComponentVersion.Class.ComponentVersioned => Int -> OrParserFailure CliOptions -> Mod CommandFields Command
cmdTest numProcessors cliOptions =
    command "test" $ info (helper <*> cmd) $
       progDesc progDoc
    <> fullDesc
  where
    progDoc = unlines
      [ "Test the current Daml package or the given files by running all test declarations."
      , "Must be in Daml package if --files is not set."
      ]
    cmd = runTestsInPackageOrFiles
      <$> packageLocationOpts "daml test"
      <*> filesOpt
      <*> fmap RunAllOption runAllOption
      <*> fmap LoadCoverageOnly loadCoverageOnly
      <*> fmap ShowCoverage showCoverageOpt
      <*> fmap UseColor colorOutput
      <*> junitOutput
      <*> optionsParser
            cliOptions
            numProcessors
            (EnableScriptService True)
            packageNameOpt
            disabledDlintUsageParser
      <*> fmap TableOutputPath tableOutputPathOpt
      <*> fmap TransactionsOutputPath transactionsOutputPathOpt
      <*> coveragePathsOpt
      <*> many coverageFilterSkipOpt
    filesOpt = optional (flag' () (long "files" <> help filesDoc) *> many inputFileOpt)
    filesDoc = "Only run test declarations in the specified files."
    junitOutput = optional $ strOptionOnce $ long "junit" <> metavar "FILENAME" <> help "Filename of JUnit output file"
    colorOutput = switch $ long "color" <> help "Colored test results"
    showCoverageOpt = switch $ long "show-coverage" <> help "Show detailed test coverage"
    runAllOption = switch $ long "all" <> help "Run tests in current package as well as dependencies"
    tableOutputPathOpt = optional $ strOptionOnce $ long "table-output" <> help "Filename to which table should be output"
    transactionsOutputPathOpt = optional $ strOptionOnce $ long "transactions-output" <> help "Filename to which the transaction list should be output"
    coveragePathsOpt =
      let loadCoveragePaths = many $ Options.Applicative.strOption $ long "load-coverage" <> help "File to read prior coverage results from. Can be specified more than once."
          saveCoveragePath = optional $ strOptionOnce $ long "save-coverage" <> help "File to write final aggregated coverage results to."
      in
      CoveragePaths <$> loadCoveragePaths <*> saveCoveragePath
    loadCoverageOnly = switch $ long "load-coverage-only" <> help "Don't run any tests - only load coverage results from files and write the aggregate to a single file."
    coverageFilterSkipOpt =
      Options.Applicative.option (Options.Applicative.readerAsk >>= fmap CoverageFilter . makeRegexM) $
        long "coverage-ignore-choice" <> help "Remove choices matching a regex from the coverage report. The full name of a local choice takes the format '<module>:<template name>:<choice name>', preceded by '<package id>:' for nonlocal packages."

runTestsInPackageOrFiles ::
       ComponentVersion.Class.ComponentVersioned
    => PackageLocationOpts
    -> Maybe [FilePath]
    -> RunAllOption
    -> LoadCoverageOnly
    -> ShowCoverage
    -> UseColor
    -> Maybe FilePath
    -> OrParserFailure Options
    -> TableOutputPath
    -> TransactionsOutputPath
    -> CoveragePaths
    -> [CoverageFilter]
    -> Command
runTestsInPackageOrFiles packageLocationOpts mbInFiles allTests (LoadCoverageOnly True) coverage _ _ _ _ _ coveragePaths coverageFilters = Command Test (Just packageLocationOpts) effect
  where effect = do
          when (getRunAllTests allTests) $ do
            hPutStrLn stderr "Cannot specify --all and --load-coverage-only at the same time."
            exitFailure
          case mbInFiles of
            Just _ -> do
              hPutStrLn stderr "Cannot specify --all and --load-coverage-only at the same time."
              exitFailure
            Nothing -> do
              loadAggregatePrintResults coveragePaths coverageFilters coverage Nothing
runTestsInPackageOrFiles packageLocationOpts Nothing allTests _ coverage color mbJUnitOutput parsedOpts tableOutputPath transactionsOutputPath coveragePaths coverageFilters = Command Test (Just packageLocationOpts) effect
  where effect = withExpectPackageRoot (packageRoot packageLocationOpts) "daml test" $ \pPath relativize -> do
          opts <- handleBuildOptionsParserFailure parsedOpts
          opts <- addResolutionData opts
          opts <- pure $ opts { optMbPackageConfigPath = Just $ PackagePath pPath }
          installDepsAndInitPackageDb opts
          mbJUnitOutput <- traverse relativize mbJUnitOutput
          withPackageConfig (PackagePath pPath) $ \pkgConfig@PackageConfigFields{..} -> do
            -- TODO: We set up one script service context per file that
            -- we pass to execTest and script contexts are quite expensive.
            -- Therefore we keep the behavior of only passing the root file
            -- if source points to a specific file.
            files <- getDamlRootFiles pSrc
            execTest files allTests coverage color mbJUnitOutput (Just pkgConfig) opts tableOutputPath transactionsOutputPath coveragePaths coverageFilters (Just pPath)
runTestsInPackageOrFiles packageLocationOpts (Just inFiles) allTests _ coverage color mbJUnitOutput parsedOpts tableOutputPath transactionsOutputPath coveragePaths coverageFilters = Command Test (Just packageLocationOpts) effect
  where effect = withPackageRoot (packageRoot packageLocationOpts) (packageLocationCheck packageLocationOpts) $ \mPackageRoot relativize -> do
          opts <- handleBuildOptionsParserFailure parsedOpts
          opts <- addResolutionData opts
          opts <- pure $ opts { optMbPackageConfigPath = PackagePath <$> mPackageRoot }
          -- Cannot run without package context as resolution provides no default/project level resolution, so we wouldn't be able to find script-service
          when (isJust (optResolutionData opts) && isNothing mPackageRoot) $
            throwIO $ DPMUnsupportedError "running tests outside of a package"
          installDepsAndInitPackageDb opts
          mbJUnitOutput <- traverse relativize mbJUnitOutput
          mPkgConfig <- case mPackageRoot of
            Just packagePath -> withMaybeConfig (withPackageConfig (PackagePath packagePath)) pure
            Nothing -> pure Nothing
          inFiles' <- mapM (fmap toNormalizedFilePath' . relativize) inFiles
          execTest inFiles' allTests coverage color mbJUnitOutput mPkgConfig opts tableOutputPath transactionsOutputPath coveragePaths coverageFilters mPackageRoot

cmdInspect :: Mod CommandFields Command
cmdInspect =
    command "inspect" $ info (helper <*> cmd)
      $ progDesc "Pretty print a DALF file or the main DALF of a DAR file"
    <> fullDesc
  where
    jsonOpt = switch $ long "json" <> help "Output the raw Protocol Buffer structures as JSON"
    cmd = execInspect 
      <$> inputFileOptWithExt ".dalf or .dar"
      <*> outputFileOpt
      <*> jsonOpt
      <*> (getFlagResult <$> detailLevelOpt)

cmdBuild :: ComponentVersion.Class.ComponentVersioned => Int -> OrParserFailure CmdBuildArguments -> Mod CommandFields Command
cmdBuild numProcessors buildOptions =
    command "build" $
    info (helper <*> cmd) $
    progDesc "Initialize, build and package the Daml package" <> fullDesc
  where
    -- safeBuildOpt sits here and not in parseCmdBuildArguments, because
    -- parseCmdBuildArguments also parses the build-options of a daml.yaml and
    -- --safe is a flag of the command line only.
    cmd = do
      buildArgs <- parseCmdBuildArguments "daml build" numProcessors
      safeBuild <- safeBuildOpt
      warning <- verificationWarningOpt
      pure $ execBuild safeBuild warning buildOptions buildArgs

cmdClean :: Mod CommandFields Command
cmdClean =
    command "clean" $
    info (helper <*> cmd) $
    progDesc "Remove Daml package build artifacts" <> fullDesc
  where
    cmd = execClean
            <$> packageLocationOpts "daml clean"
            <*> (getFlagResult <$> enableMultiPackageOpt)
            <*> (getFlagResult <$> multiPackageLocationOpt)
            <*> multiPackageCleanAllOpt

cmdInit :: ComponentVersion.Class.ComponentVersioned => Int -> OrParserFailure CliOptions -> Mod CommandFields Command
cmdInit numProcessors cliOptions =
    command "init" $
    info (helper <*> cmd) $ progDesc "Initialize a Daml package" <> fullDesc
  where
    cmd = execInit
            <$> optionsParser
                  cliOptions
                  numProcessors
                  (EnableScriptService False)
                  (pure Nothing)
                  disabledDlintUsageParser
            <*> packageLocationOpts "daml damlc init"

cmdInspectDar :: Mod CommandFields Command
cmdInspectDar =
    command "inspect-dar" $
    info (helper <*> cmd) $ progDesc "Inspect a DAR archive" <> fullDesc
  where
    jsonOpt =
        flag InspectDar.PlainText InspectDar.Json $
        long "json" <> help "Output the information in JSON"
    cmd = execInspectDar
        <$> inputDarOpt
        <*> jsonOpt

cmdValidateDar :: Mod CommandFields Command
cmdValidateDar =
    command "validate-dar" $
    info (helper <*> cmd) $ progDesc "Validate a DAR archive" <> fullDesc
  where
    cmd = execValidateDar <$> inputDarOpt

cmdUnpackDar :: Mod CommandFields Command
cmdUnpackDar =
    command "unpack-dar" $
    info (helper <*> cmd) $
       progDesc "Unpack a DAR into a directory that damlc build rebuilds it from"
    <> fullDesc
  where
    cmd = execUnpackDar <$> inputDarOpt <*> outputDirArgument <*> allowSnapshotDamlcOpt
    outputDirArgument = strArgument $
           metavar "OUTPUT-DIR"
        <> help "Directory to unpack into. It must be empty or not exist"

cmdVerify :: ComponentVersion.Class.ComponentVersioned => Mod CommandFields Command
cmdVerify =
    command "verify" $
    info (helper <*> cmd) $
       progDesc "Rebuild a DAR from the daml.yaml it carries and compare the package id"
    <> footer (unwords
         [ "Exit codes: 0 the DAR was verified,"
         , "1 the source of the DAR did not rebuild to the same package id,"
         , "2 the source of the DAR failed to build,"
         , "3 the DAR is missing information that a verification needs,"
         , "4 verify could not run."
         ])
    <> fullDesc
  where
    cmd = execVerify
        <$> inputDarOpt
        <*> workDirectoryOpt
        <*> installRecordedDamlcOpt
        <*> allowSnapshotDamlcOpt
    installRecordedDamlcOpt =
        fmap InstallRecordedDamlc $
        switch $
           long "install-recorded-damlc"
        <> help ("Install the damlc the DAR records, with dpm, when the operator does not"
                   <> " have it. Without this the rebuild runs in the damlc that is already"
                   <> " installed, and fails when that is not the one the DAR records")
    workDirectoryOpt = optional $ strOptionOnce $
           long "work-directory"
        <> metavar "DIR"
        <> help ("Directory to unpack and rebuild in, which is kept, with the unpacked tree in "
                   <> unpackedSubdirectory <> " and the rebuilt DAR at " <> rebuiltDarName
                   <> ", both of which a run replaces."
                   <> " Without it a temporary directory is used and removed")

-- | The flag of @unpack-dar@ and @verify@ that accepts a DAR whose recorded
-- damlc version is not a release version. A DAR that a snapshot of damlc
-- builds records that snapshot version, and this verifies such a DAR before
-- the release.
allowSnapshotDamlcOpt :: Parser AllowSnapshotDamlc
allowSnapshotDamlcOpt =
    fmap AllowSnapshotDamlc $
    switch $
       long allowSnapshotDamlcFlag
    <> help ("Accept a DAR whose components: record a damlc version that is not a"
               <> " release version, such as a snapshot. Without this such a DAR is"
               <> " refused, because the version does not name a released damlc")

cmdDocTest :: ComponentVersion.Class.ComponentVersioned => Int -> OrParserFailure CliOptions -> Mod CommandFields Command
cmdDocTest numProcessors cliOptions =
    command "doctest" $
    info (helper <*> cmd) $
    progDesc "Early Access (Labs). doc tests" <> fullDesc
  where
    cmd = execDocTest
        <$> optionsParser
              cliOptions
              numProcessors
              (EnableScriptService True)
              packageNameOpt
              disabledDlintUsageParser
        <*> strOptionOnce (long "script-lib" <> value "daml-script" <> internal)
            -- This is useful for tests and `bazel run`.
        <*> (ImportSource <$> flagYesNoAuto "import-source" True "Should source code directory be directly imported" internal)
            -- We need this when generating docs for stdlib, as we do not want to directly provide the source here,
            -- instead we use the already provided stdlib in the env. The reason for this is that Daml.Script relies on stdlib,
            -- and recompiling it alongside Daml.Script causes issues with missing interface files
        <*> many inputFileOpt

cmdGenerateMultiPackageManifest :: ComponentVersion.Class.ComponentVersioned => Mod CommandFields Command
cmdGenerateMultiPackageManifest =
    command "generate-multi-package-manifest" $
    info (helper <*> cmd) $
    progDesc "Generates the multi-package manifest file used by external build systems" <> fullDesc
  where
    cmd = execGenerateMultiPackageManifest
        <$> (getFlagResult <$> multiPackageLocationOpt)
        <*> generateMultiPackageManifestOutputOpt

cmdStudio :: Mod CommandFields Command
cmdStudio =
    command "studio" $
    info (helper <*> cmd) $
    progDesc "Launch Daml Studio" <> fullDesc
  where
    cmd = execDamlStudio
        <$> studioReplaceOpt
        <*> many (strArgument $ metavar "ARG")
    execDamlStudio opts args = Command Studio Nothing $ runDamlStudio opts args

--------------------------------------------------------------------------------
-- Execution
--------------------------------------------------------------------------------

execLicense :: Command
execLicense =
  Command License Nothing effect
  where
    effect = B.putStr licenseData
    licenseData :: B.ByteString
    licenseData = $(embedFile "NOTICES")

execIde :: ComponentVersion.Class.ComponentVersioned
        => Telemetry
        -> Debug
        -> EnableScriptService
        -> StudioAutorunAllScripts
        -> OrParserFailure Options
        -> Command
execIde telemetry (Debug debug) enableScriptService autorunAllScripts parsedOpts =
    Command Ide Nothing effect
  where effect = NS.withSocketsDo $ do
          opts <- handleBuildOptionsParserFailure parsedOpts
          let threshold =
                  if debug
                  then Logger.Debug
                  else Logger.Info
          loggerH <- Logger.IO.newIOLogger
            stderr
            (Just 5000)
            -- NOTE(JM): ^ Limit the message length to 5000 characters as VSCode
            -- performance will be significatly impacted by large log output.
            threshold
            "LanguageServer"
          damlCacheM <- lookupEnv damlCacheEnvVar
          let gcpConfig = Logger.GCP.GCPConfig
                  { gcpConfigTag = "ide"
                  , gcpConfigCachePath = damlCacheM
                  }
              withLogger f = case telemetry of
                  TelemetryOptedIn ->
                    let logOfInterest prio = prio `elem` [Logger.Telemetry, Logger.Warning, Logger.Error] in
                    Logger.GCP.withGcpLogger gcpConfig logOfInterest loggerH $ \gcpStateM loggerH' -> do
                      whenJust gcpStateM $ \gcpState -> do
                        Logger.GCP.setOptIn gcpState
                        Logger.GCP.logMetaData gcpState
                      f loggerH'
                  TelemetryOptedOut -> Logger.GCP.withGcpLogger gcpConfig (const False) loggerH $ \gcpStateM loggerH -> do
                      whenJust gcpStateM $ \gcpState -> Logger.GCP.logOptOut gcpState
                      f loggerH
                  TelemetryIgnored -> Logger.GCP.withGcpLogger gcpConfig (const False) loggerH $ \gcpStateM loggerH -> do
                      whenJust gcpStateM $ \gcpState -> Logger.GCP.logIgnored gcpState
                      f loggerH
                  TelemetryDisabled -> f loggerH
          pkgPath <- getCanonDefaultPackagePath
          mPkgConfig <- withMaybeConfig (withPackageConfig pkgPath) pure
          let pkgConfUpgradeDar = pUpgradeDar =<< mPkgConfig
          opts <- updateUpgradePath "ide" pkgPath opts pkgConfUpgradeDar
          opts <- addResolutionData opts
          opts <- pure opts
              { optScriptService = enableScriptService
              , optEnableOfInterestRule = True
              , optSkipScriptValidation = SkipScriptValidation True
              -- TODO(MH): The `optionsParser` does not provide a way to skip
              -- individual options. As a stopgap we ignore the argument to
              -- --jobs.
              , optThreads = 0
              , optMbPackageName = pName <$> mPkgConfig
              , optMbPackageVersion = mPkgConfig >>= pVersion
              , optMbPackageConfigPath = Just pkgPath
              -- IDE was built around not passing the package name and version, assuming the unit-id is "main" everywhere
              -- For upgrade metadata checking, the IDE now needs the package name and version
              -- This flag allows us to still hide the unit-id from ghc, so our assumption that the unit-id is "main" holds.
              , optHideUnitId = True
              }
          installDepsAndInitPackageDb opts
          scriptServiceConfig <- readScriptServiceConfig
          withLogger $ \loggerH ->
              withScriptService' enableScriptService (optDamlLfVersion opts) loggerH scriptServiceConfig (scriptServiceJarFromOptions opts) $ \mbScriptService -> do
                  Logger.logInfo loggerH (T.pack $ "Component version: " <> ComponentVersion.Class.componentVersionString)
                  debouncer <- newAsyncDebouncer
                  runLanguageServer loggerH enabledPlugins Config $ \lspEnv vfs _ ->
                      getDamlIdeState opts autorunAllScripts mbScriptService loggerH debouncer (RealLspEnv lspEnv) vfs


-- | Whether we should write interface files during `damlc compile`.
newtype WriteInterface = WriteInterface Bool

execCompile :: ComponentVersion.Class.ComponentVersioned => FilePath -> FilePath -> OrParserFailure Options -> WriteInterface -> Maybe FilePath -> Command
execCompile inputFile outputFile parsedOpts (WriteInterface writeInterface) mbIfaceDir =
  Command Compile (Just packageLocationOpts) effect
  where
    packageLocationOpts = PackageLocationOpts Nothing (PackageLocationCheck "" False)
    effect = withPackageRoot' packageLocationOpts $ \relativize -> do
      opts <- handleBuildOptionsParserFailure parsedOpts
      loggerH <- getLogger opts "compile"
      inputFile <- toNormalizedFilePath' <$> relativize inputFile
      opts <- pure opts { optIfaceDir = mbIfaceDir }
      withDamlIdeState opts loggerH diagnosticsLogger $ \ide -> do
          setFilesOfInterest ide (HashSet.singleton inputFile)
          runActionSync ide $ do
            -- Support for '-ddump-parsed', '-ddump-parsed-ast', '-dsource-stats'.
            dflags <- hsc_dflags . hscEnv <$> use_ GhcSession inputFile
            parsed <- pm_parsed_source <$> use_ GetParsedModule inputFile
            liftIO $ do
              ErrUtils.dumpIfSet_dyn dflags Opt_D_dump_parsed "Parser" $ GHC.ppr parsed
              ErrUtils.dumpIfSet_dyn dflags Opt_D_dump_parsed_ast "Parser AST" $ showAstData NoBlankSrcSpan parsed
              ErrUtils.dumpIfSet_dyn dflags Opt_D_source_stats "Source Statistics" $ ppSourceStats False parsed

            when writeInterface $ do
                files <- nubSort . concatMap transitiveModuleDeps <$> use GetDependencies inputFile
                mbIfaces <- writeIfacesAndHie (toNormalizedFilePath' $ fromMaybe ifaceDir $ optIfaceDir opts) files
                void $ liftIO $ mbErr "ERROR: Compilation failed." mbIfaces

            mbDalf <- getDalf inputFile
            dalf <- liftIO $ mbErr "ERROR: Compilation failed." mbDalf
            liftIO $ write dalf
    write bs
      | outputFile == "-" = putStrLn $ render Colored $ DA.Pretty.pretty bs
      | otherwise = do
        createDirectoryIfMissing True $ takeDirectory outputFile
        B.writeFile outputFile $ Archive.encodeArchive bs

execDesugar :: ComponentVersion.Class.ComponentVersioned => FilePath -> FilePath -> OrParserFailure Options -> Command
execDesugar inputFile outputFile parsedOpts = Command Desugar (Just packageLocationOpts) effect
  where
    packageLocationOpts = PackageLocationOpts Nothing (PackageLocationCheck "" False)
    effect = withPackageRoot' packageLocationOpts $ \relativize -> do
      opts <- handleBuildOptionsParserFailure parsedOpts
      liftIO . write =<< desugar opts =<< relativize inputFile
    write s
      | outputFile == "-" = T.putStrLn s
      | otherwise = do
        createDirectoryIfMissing True $ takeDirectory outputFile
        T.writeFile outputFile s

execDebugIdeSpanInfo :: ComponentVersion.Class.ComponentVersioned => FilePath -> FilePath -> OrParserFailure Options -> Command
execDebugIdeSpanInfo inputFile outputFile parsedOpts =
  Command DebugIdeSpanInfo (Just packageLocationOpts) effect
  where
    packageLocationOpts = PackageLocationOpts Nothing (PackageLocationCheck "" False)
    effect =
      withPackageRoot' packageLocationOpts $ \relativize -> do
        opts <- handleBuildOptionsParserFailure parsedOpts
        loggerH <- getLogger opts "debug-ide-span-info"
        inputFile <- toNormalizedFilePath' <$> relativize inputFile
        spanInfo <- withDamlIdeState opts loggerH diagnosticsLogger $ \ide -> do
          setFilesOfInterest ide (HashSet.singleton inputFile)
          runActionSync ide $ do
            dflags <- hsc_dflags . hscEnv <$> use_ GhcSession inputFile
            getSpanInfo dflags inputFile
        write $ Aeson.encodeToLazyText spanInfo
    write s
      | outputFile == "-" = TL.putStrLn s
      | otherwise = do
        createDirectoryIfMissing True $ takeDirectory outputFile
        TL.writeFile outputFile s

execLint :: ComponentVersion.Class.ComponentVersioned => [FilePath] -> OrParserFailure Options -> Command
execLint inputFiles parsedOpts =
  Command Lint (Just packageLocationOpts) effect
  where
     packageLocationOpts = PackageLocationOpts Nothing (PackageLocationCheck "" False)
     effect =
       withPackageRoot' packageLocationOpts $ \relativize ->
       do
         opts <- handleBuildOptionsParserFailure parsedOpts
         loggerH <- getLogger opts "lint"
         withDamlIdeState opts loggerH diagnosticsLogger $ \ide -> do
             inputFiles <- getInputFiles relativize inputFiles
             setFilesOfInterest ide (HashSet.fromList inputFiles)
             diags <- forM inputFiles $ \inputFile -> do
               void $ runActionSync ide $ getDlintIdeas inputFile
               getDiagnostics ide
             if all null diags then
               hPutStrLn stderr "No hints"
             else
               exitFailure
     getInputFiles relativize = \case
       [] -> do
           withPackageConfig defaultPackagePath $ \PackageConfigFields {pSrc} -> do
           getDamlRootFiles pSrc
       fs -> forM fs $ fmap toNormalizedFilePath' . relativize

defaultPackagePath :: PackagePath
defaultPackagePath = PackagePath "."

getCanonDefaultPackagePath :: IO PackagePath
getCanonDefaultPackagePath = fmap PackagePath $ canonicalizePath $ unwrapPackagePath defaultPackagePath

-- | If we're in a daml package, read the daml.yaml field, install the dependencies and create the
-- package local package database. Otherwise do nothing.
execInit :: ComponentVersion.Class.ComponentVersioned => OrParserFailure Options -> PackageLocationOpts -> Command
execInit parsedOpts packageLocationOpts =
  Command Init (Just packageLocationOpts) effect
  where effect = withPackageRoot' packageLocationOpts $ \_relativize -> do
          opts <- handleBuildOptionsParserFailure parsedOpts
          installDepsAndInitPackageDb opts

installDepsAndInitPackageDb :: ComponentVersion.Class.ComponentVersioned => Options -> IO ()
installDepsAndInitPackageDb opts =
    when (getInitPkgDb $ optInitPkgDb opts) $ do
        isPackage <- withPackageConfig defaultPackagePath (const $ pure True) `catch` (\(_ :: ConfigError) -> pure False)
        when isPackage $ do
            packageRoot <- getCurrentDirectory
            opts <- addResolutionData opts
            withPackageConfig defaultPackagePath $
              setupPackageDbFromPackageConfig (toNormalizedFilePath' packageRoot) opts

getMultiPackagePath :: MultiPackageLocation -> Maybe FilePath -> IO (Maybe PackagePath)
getMultiPackagePath multiPackageLocation searchPath =
  case multiPackageLocation of
    MPLSearch -> findMultiPackageConfig $ maybe defaultPackagePath PackagePath searchPath
    MPLPath path -> do
      hasMultiPackage <- doesFileExist $ path </> multiPackageConfigName
      unless hasMultiPackage $ do
        hPutStrLn stderr $ (path </> multiPackageConfigName) <> " does not exist."
        exitFailure
      pure $ Just $ PackagePath path

execBuild
  :: ComponentVersion.Class.ComponentVersioned
  => SafeBuild
  -> VerificationWarning
  -> OrParserFailure CmdBuildArguments
  -> CmdBuildArguments
  -> Command
execBuild safeBuild warning parsedBuildOptions buildArgs =
  Command Build (Just packageOpts) $ do
    buildOptions <- handleBuildOptionsParserFailure parsedBuildOptions
    -- buildOptions are the build-options of the daml.yaml, so the check runs
    -- before the merge with buildArgs. damlc verify passes --jobs, --output
    -- and --enable-multi-package of its own on the command line, and those
    -- stay allowed.
    if getSafeBuild safeBuild
      then checkSafeBuildOptions (cbCliOptions buildOptions)
      -- A build that is not a verification reports the same options and runs,
      -- so that an author of the package learns before anyone verifies a DAR
      -- of it. --no-verification-warning is for a build system that cannot
      -- take the new output.
      else when (getVerificationWarning warning) $
        warnUnsafeBuildOptions (cbCliOptions buildOptions)
    let CmdBuildArguments {..} = buildOptions <> buildArgs
    execBuildIO
      packageOpts
      (cliOptionsToOptions (EnableScriptService False) cbCliOptions)
      (getFlagResult cbOutput)
      (getFlagResult cbEnableMultiPackage)
      (getFlagResult cbMultiPackageBuildAll)
      (getFlagResult cbMultiPackageNoCache)
      (getFlagResult cbMultiPackageLocation)
  where
    -- Take opts from build args only, since specifying is daml.yaml is useless
    -- and we need to know where the project is before running the effect
    packageOpts = getFlagResult $ cbPkgLocationOpts buildArgs


execBuildIO
  :: ComponentVersion.Class.ComponentVersioned
  => PackageLocationOpts
  -> Options
  -> Maybe FilePath
  -> EnableMultiPackage
  -> MultiPackageBuildAll
  -> MultiPackageNoCache
  -> MultiPackageLocation
  -> IO ()
execBuildIO packageLocationOpts opts mbOutFile enableMultiPackage buildAll noCache multiPackageLocation =
  evalContT $ do
    -- Need exec path for `daml build --all`, where we don't want to be relativized to a package
    execPath <- liftIO getCurrentDirectory

    relativize <- ContT $ withPackageRoot' (packageLocationOpts {packageLocationCheck = PackageLocationCheck "" False})

    opts <- liftIO $ addResolutionData opts

    let buildSingle :: PackagePath -> PackageConfigFields -> IO ()
        buildSingle pkgPath pkgConfig = void $ buildEffect relativize pkgPath pkgConfig opts mbOutFile
        buildMulti :: PackagePath -> Maybe PackageConfigFields -> PackagePath -> IO ()
        buildMulti pkgPath mPkgConfig multiPackageConfigPath = do
          hPutStrLn stderr $ "Running multi-package build of "
            <> maybe ("all packages in " <> unwrapPackagePath multiPackageConfigPath) (T.unpack . LF.unPackageName . pName) mPkgConfig <> "."
          withMultiPackageConfig multiPackageConfigPath $ \multiPackageConfig ->
            multiPackageBuildEffect relativize pkgPath mPkgConfig multiPackageConfig opts mbOutFile noCache

    pkgPath <- liftIO getCanonDefaultPackagePath
    mPkgConfig <- ContT $ withMaybeConfig $ withPackageConfig pkgPath
    liftIO $ if getEnableMultiPackage enableMultiPackage then do
      -- If running build --all, search from invocation location, as package location is irrelevant
      mMultiPackagePath <- getMultiPackagePath multiPackageLocation $ if getMultiPackageBuildAll buildAll then Just execPath else Nothing
      -- At this point, if mMultiPackagePath is Just, we know it points to a multi-package.yaml

      case (getMultiPackageBuildAll buildAll, mPkgConfig, mMultiPackagePath) of
        -- We're attempting to multi-package build --all, so we require that we have a multi-package.yaml, but do not care if we have a daml.yaml
        (True, _, Just multiPackagePath) ->
          -- TODO[SW]: Ideally we would error here if any of the flags that change `opts` has been set, as it won't be propagated
          -- Its unclear how to implement this.
          buildMulti pkgPath Nothing multiPackagePath

        -- We're attempting to multi-package build --all but we don't have a multi-package.yaml
        (True, _, Nothing) -> do
          hPutStrLn stderr
            "Attempted to build all packages, but could not find a multi-package.yaml at current or parent directory. Use --multi-package-path to specify its location."
          exitFailure

        -- We know the package we want and we have a multi-package.yaml
        (False, Just pkgConfig, Just multiPackagePath) -> buildMulti pkgPath (Just pkgConfig) multiPackagePath

        -- We know the package we want but we do not have a multi-package. The user has provided no reason they would want a multi-package build.
        (False, Just pkgConfig, Nothing) -> do
          hPutStrLn stderr $ "Running single package build of " <> T.unpack (LF.unPackageName $ pName pkgConfig) <> " as no multi-package.yaml was found."
          buildSingle pkgPath pkgConfig

        -- We have no package context, but we have found a multi-package.yaml.
        -- Treat this as `--all`, since the user has no other valid build target.
        (False, Nothing, Just multiPackagePath) -> do
          hPutStrLn stderr $ "Interpreting as `dpm build --all`, since a multi-package.yaml was found at "
            <> unwrapPackagePath multiPackagePath <> " but no daml.yaml was found."
          buildMulti pkgPath Nothing multiPackagePath

        -- We have nothing, we're lost
        (False, Nothing, Nothing) -> do
          hPutStrLn stderr "No valid daml.yaml or multi-package.yaml could be found."
          exitFailure
    else
      case mPkgConfig of
        Nothing -> do
          hPutStrLn stderr "daml build: Not in package."
          exitFailure
        Just pkgConfig -> do
          let usedMultiPackageOption =
                getMultiPackageBuildAll buildAll
                  || getMultiPackageNoCache noCache
                  || multiPackageLocation /= MPLSearch
          if usedMultiPackageOption
            then do
              hPutStrLn stderr "Multi-package build option used with multi-package disabled - re-enable it by setting the --enable-multi-package=yes flag."
              exitFailure
            else buildSingle pkgPath pkgConfig

-- Takes the withPackageConfig style functions and changes the continuation
-- to give a Maybe, where Nothing signifies a missing file. Parse errors are still thrown
withMaybeConfig
  :: forall config x
  .  (forall y. (config -> IO y) -> IO y)
  -> (Maybe config -> IO x)
  -> IO x
withMaybeConfig withConfig handler = do
  mConfig <-
    handle (\case
      ConfigFileInvalid _ (Y.InvalidYaml (Just (Y.YamlException exc))) | "Yaml file not found: " `isPrefixOf` exc ->
        pure Nothing
      ConfigFileInvalid _ (Y.InvalidYaml (Just (Y.YamlException exc))) | "packageless daml.yaml" `isInfixOf` exc -> do
        hPutStrLn stderr "Found daml.yaml with only sdk-version, ignoring this file."
        pure Nothing
      e -> throwIO e
    ) (withConfig $ pure . Just)
  handler mConfig

buildEffect
  :: ComponentVersion.Class.ComponentVersioned
  => (FilePath -> IO FilePath)
  -> PackagePath
  -> PackageConfigFields
  -> Options
  -> Maybe FilePath
  -> IO (Maybe LF.PackageId)
buildEffect relativize pkgPath pkgConfig opts mbOutFile = do
  (pkgConfig, opts) <- syncUpgradesField pkgPath pkgConfig opts
  let PackageConfigFields{..} = pkgConfig
  installDepsAndInitPackageDb opts
  loggerH <- getLogger opts "build"
  Logger.logInfo loggerH $ "Compiling " <> LF.unPackageName pName <> " to a DAR."
  let errors = checkPkgConfig pkgConfig
  unless (null errors) $ do
      mapM_ (Logger.logError loggerH) errors
      exitFailure
  withDamlIdeState
      opts
        { optMbPackageName = Just pName
        , optMbPackageVersion = pVersion
        , optMbPackageConfigPath = Just pkgPath
        }
      loggerH
      diagnosticsLogger $ \compilerH -> do
      fp <- targetFilePath relativize $ unitIdString (pkgNameVersion pName pVersion)
      mbDar <-
          buildDar
              compilerH
              pkgConfig
              (toNormalizedFilePath' $ fromMaybe ifaceDir $ optIfaceDir opts)
              (FromDalf False)
              (optUpgradeInfo opts)
              (optTypecheckerWarningFlags opts)
              (Just pkgPath)
      (dar, mPkgId) <- mbErr "ERROR: Creation of DAR file failed." mbDar
      createDarFile loggerH fp dar
      pure mPkgId
    where
        targetFilePath rel name =
          case mbOutFile of
            Nothing -> pure $ distDir </> name <.> "dar"
            Just out -> rel out

        syncUpgradesField :: PackagePath -> PackageConfigFields -> Options -> IO (PackageConfigFields, Options)
        syncUpgradesField pkgPath pkgConf opts = do
          opts <- updateUpgradePath "build" pkgPath opts (pUpgradeDar pkgConf)
          pure (pkgConf { pUpgradeDar = uiUpgradedPackage (optUpgradeInfo opts) }, opts)

updateUpgradePath :: T.Text -> PackagePath -> Options -> Maybe UpgradedPackage -> IO Options
updateUpgradePath context packagePath opts@Options{optUpgradeInfo} newUpgradePkg = do
  let packageFilePath = unwrapPackagePath packagePath
      renderUpgradePackage :: UpgradedPackage -> T.Text
      renderUpgradePackage (UpgradedPackagePath path) = "'" <> T.pack (makeRelative packageFilePath path) <> "'"
      renderUpgradePackage (UpgradedPackageId pkgId) = "package id '" <> LF.unPackageId pkgId <> "'"
  optCanonUpgradePkg <- traverse canonicalizeUpgradePackage $ uiUpgradedPackage optUpgradeInfo
  pkgCanonUpgradePkg <- withCurrentDirectory packageFilePath $ traverse canonicalizeUpgradePackage newUpgradePkg
  -- optUpgradeInfo is normalised to current directory
  -- newUpgradePkg is normalised to daml.yaml location (or currentDirectory)
  uiUpgradedPackage <- case (pkgCanonUpgradePkg, optCanonUpgradePkg) of
    (Just damlYamlOption, Just buildFlagsOption) | damlYamlOption /= buildFlagsOption -> do
      loggerH <- getLogger opts context
      Logger.logError loggerH $ T.unlines
        [ "ERROR: Specified two different packages to run upgrade checks against:"
        , "  Package specified in daml.yaml `upgrades:` field is " <> renderUpgradePackage damlYamlOption
        , "  Package specified in `--upgrades` build option is " <> renderUpgradePackage buildFlagsOption
        ]
      exitFailure
    (a, b) ->
      pure (a <|> b)
  case uiUpgradedPackage of
    Just (UpgradedPackageId pkgId) | uiTypecheckUpgrades optUpgradeInfo -> do
      loggerH <- getLogger opts context
      Logger.logError loggerH $ T.unlines
        [ "ERROR: Cannot typecheck upgrades against package id '" <> LF.unPackageId pkgId <> "', as its DAR is not available."
        , "  Specify the path to a DAR to typecheck against, or disable upgrade typechecking with `--typecheck-upgrades=no`."
        ]
      exitFailure
    _ -> pure ()
  pure $ opts { optUpgradeInfo = optUpgradeInfo { uiUpgradedPackage } }


{- | Multi Build! (the multi-package.yaml approach)
  This is currently separate to build, but won't be in future.
  Multi build is a light wrapper over the top of the existing build, and does not interact with the internals of the build process at all
  It spins up its own empty shake environment purely for the caching behaviour, and defers as soon as possible to the usual build process
  We strictly defer via the CLI interface, to support different versions of the SDK in future.

  The general idea is taken somewhat from cabal, in which we define some kind of project file (currently multi-package.yaml)
  which lists directories to packages (folders containing a daml.yaml) that are in our project, and we'd like to rebuild together.
  Then, any data-dependency on one of these packages will first ensure the dar artefact is up to date with the source, and rebuild if not.
  As such, any set of packages with these relations will continue to be buildable without the multi-package.yaml.
  Given we may want to build specific packages within our dependency multi-tree (be that a sub tree, or an alternate root),
  the multi-package.yaml is not required to be in the same directory as any given package. We only require it is at or above
  (in the directory tree) the package you are building. multi-build will first look for this file before attempting to build.

  The process is as follows:
  - Search for the multi-package.yaml file by traversing up the directory tree to root until we are at a directory containing the file.
  - Set up own shake environment, defer to it immediately with the package path
  - Within the shake rule:
  - Partially read the daml.yaml file, looking for data dependencies, and some other details needed for caching
  - Intercept the packages data dependencies with the packages we have listed in multi-package.yaml.
  - Call to shake to build all the above subset of data-dependencies, each will return data about the DAR that exists (or was built)
  - If we already have a DAR, check its staleness. Staleness is defined by any source files being different
      or any of the package ids of souce dependencies being different between what is currently built, and what is embedded in our dar.
  - If either are different, call to the SDK via CLI to build our own DAR.
  - Get the package ID of the DAR we have created, and return it to shake, which can use it as a caching key.

  Due to shakes caching behaviour, this will automatically discover the build order for free, by doing a depth first search over the tree then
    caching any "nodes" we've already seen entirely within Shake - our rule will not be called twice for any package within the tree for any given multi-build.

  We currently rely on shake to find cycles, how its errors includes too much information about internals, so we'll need to implement our own cycle detection.
-}
multiPackageBuildEffect
  :: ComponentVersion.Class.ComponentVersioned
  => (FilePath -> IO FilePath)
  -> PackagePath
  -> Maybe PackageConfigFields -- Nothing signifies build all
  -> MultiPackageConfigFields
  -> Options
  -> Maybe FilePath
  -> MultiPackageNoCache
  -> IO ()
multiPackageBuildEffect relativize pkgPath mPkgConfig multiPackageConfig opts mbOutFile noCache = do
  vfs <- makeVFSHandle
  loggerH <- getLogger opts "multi-package build"  

  buildableDataDepsMapping <- fmap Map.fromList $ for (mpPackagePaths multiPackageConfig) $ \path -> do
    darPath <- darPathFromDamlYaml path
    pure (darPath, path)

  getDamlcPathAndVer <-
    case optResolutionData opts of
      Just resolutionData -> pure $ \location ->
        case findPackageResolutionData location resolutionData of
          Right validPkgResolution ->
            case Map.lookup "damlc-binary" $ imports validPkgResolution of
              Just [damlcLocation] -> pure (damlcLocation, mAssemblyVersion validPkgResolution)
              _ -> throwIO $ ResolutionError $ "Damlc could not be found in DPM resolution for " <> location <> ". You SDK install for this package is invalid."
          Left err -> throwIO err
      Nothing ->
          error "Couldn't find DPM. Please run damlc via DPM."

  -- Must drop DAML_PACKAGE + DAML_PROJECT from env var so it can be repopulated based on `cwd`
  damlcEnv <- filter (flip notElem projectEnvironmentVariables . fst) <$> getEnvironment

  let damlcRunner = DamlcRunner $ \location args -> do
        (damlcPath, mAssemblyVersion) <- getDamlcPathAndVer location
        -- Must add back sdkVersionDpmEnvVar for sub-package build, so the sub-damlc call knows what version to put in the built dar
        -- Consider refactoring daml building discover its version from the resolution file, rather than from env var.
        let addAssemblyVersion = maybe id (\assemblyVersion env -> (sdkVersionDpmEnvVar, versionToString assemblyVersion) : env) mAssemblyVersion
        withCreateProcess ((proc damlcPath args) {cwd = Just location, env = Just $ addAssemblyVersion damlcEnv}) $ \_ _ _ p -> do
          exitCode <- waitForProcess p
          when (exitCode /= ExitSuccess) $ error $ "Failed to build package at " <> location <> "."

      buildableDataDeps = BuildableDataDeps $ flip Map.lookup buildableDataDepsMapping
      mRootPkgBuilder = flip fmap mPkgConfig $ \pkgConfig -> do
        mPkgId <- buildEffect relativize pkgPath pkgConfig opts mbOutFile
        pure $ fromMaybe
          (error "Internal error: root package was built from dalf, giving no package-id. This is incompatible with multi-package")
          mPkgId
      mRootPkgData = (toNormalizedFilePath' $ unwrapPackagePath pkgPath,) <$> mRootPkgBuilder
      rule = buildMultiRule damlcRunner buildableDataDeps noCache mRootPkgData

  -- Set up a near empty shake environment, with just the buildMulti rule
  bracket
    (IDE.initialise rule (DummyLspEnv diagnosticsLogger) (toIdeLogger loggerH) noopDebouncer (toCompileOpts opts) vfs)
    IDE.shutdown
    $ \ideState -> runActionSync ideState
      $ case mRootPkgData of
          -- `uses_` tries to run in "parallel", but ends up just running backwards for multi-build.
          -- We use `reverse` here to keep the build order consistent with the multi-package.yaml
          Nothing -> void $ uses_ BuildMulti $ reverse $ toNormalizedFilePath' <$> mpPackagePaths multiPackageConfig
          Just (rootPkgPath, _) -> void $ use_ BuildMulti rootPkgPath

-- This runs damlc for a given package path.
-- With legacy daml assistant, it simply calls out to the assistant CLI and allows it to resolve the damlc
-- With DPM, it looks through the resolution file for the given package and calls the correct damlc-binary directly
data DamlcRunner = DamlcRunner { runDamlc :: FilePath -> [String] -> IO ()}

-- Stores a mapping from dar path to package path
data BuildableDataDeps = BuildableDataDeps { getDataDepSource :: FilePath -> Maybe FilePath }

data BuildMulti = BuildMulti
    deriving (Eq, Show, Typeable, Generic)
instance Binary BuildMulti
instance Hashable BuildMulti
instance NFData BuildMulti

-- We return all the information needed to derive the dalf name
type instance RuleResult BuildMulti = (LF.PackageName, LF.PackageVersion, LF.PackageId)

-- Subset of PackageConfig needed for multi-package build deferring.
data BuildMultiPackageConfig = BuildMultiPackageConfig
  { bmAssemblyVersion :: Maybe AssemblyVersion
  -- ^ DPM allows sdk-version to be omitted when sufficient overrides are provided
  , bmName :: LF.PackageName
  , bmVersion :: LF.PackageVersion
  , bmDarDeps :: [FilePath]
      -- ^ not canonicalized, all dars that the package requires to build, including "upgrades"
  , bmSourceDaml :: FilePath
      -- ^ not canonicalized
  , bmOutput :: Maybe FilePath
      -- ^ not canonicalized
  }

-- Version of getDamlFiles from Dar.hs that assumes source is a folder, and runs in IO rather than action
-- Warns and gives an empty map when source is a file
getDamlFilesBuildMulti :: (String -> IO ()) -> FilePath -> FilePath -> IO (Map.Map FilePath BSL.ByteString)
getDamlFilesBuildMulti log packagePath srcDir = do
  let path = normalise $ packagePath </> srcDir
  exists <- doesDirectoryExist path
  if exists then do
    files <- fmap fromNormalizedFilePath <$> damlFilesInDir path
    Map.fromList <$> traverse (\file -> (makeRelative path file,) <$> BSL.readFile file) files
  else do
    log $ "WARNING: Multi-package caching does not support setting the daml.yaml source value to a daml file. This package will always rebuild.\n"
      <> "Change the source value in "
      <> (packagePath </> packageConfigName)
      <> " to a directory to allow correct caching.\n"
    pure Map.empty

-- Extract the name/version string and package ID of a given dalf in a dar.
entryToDalfData :: ZipArchive.Entry -> Maybe (String, LF.PackageId)
entryToDalfData entry = do
  let fileName = takeBaseName $ ZipArchive.eRelativePath entry
  lastDash <- listToMaybe $ reverse $ elemIndices '-' fileName
  pure $ second (LF.PackageId . T.pack . tail) $ splitAt lastDash fileName

dalfDataKey :: LF.PackageName -> LF.PackageVersion -> String
dalfDataKey name version = T.unpack (LF.unPackageName name <> "-" <> LF.unPackageVersion version)

-- Given an archive, returns the packagename-packageversion string with package ID for all dalfs, and the file path and file contents for all daml files.
readDarStalenessData :: ZipArchive.Archive -> (Map.Map String LF.PackageId, Map.Map FilePath BSL.ByteString)
readDarStalenessData archive =
  bimap Map.fromList Map.fromList . partitionEithers $
    flip mapMaybe (ZipArchive.zEntries archive) $ \entry ->
      case takeExtension $ ZipArchive.eRelativePath entry of
        ".dalf" -> Left <$> entryToDalfData entry
        ".daml" ->
          -- Drop the first directory in the path, as thats the folder containing the entire package contents.
          -- Previously structured this way to support multiple packages in one dar.
          let relPackagePath = joinPath $ tail $ splitPath $ ZipArchive.eRelativePath entry
           in Just $ Right (relPackagePath, ZipArchive.fromEntry entry)
        _ -> Nothing

getDarSdkVersion :: ZipArchive.Archive -> Either String String
getDarSdkVersion dar = Reader.sdkVersion <$> readDalfManifest dar

-- | Gets the package id of a Dar in the given package ONLY if it is not stale.
getPackageIdIfFresh :: ComponentVersion.Class.ComponentVersioned => IDELogger.Logger -> FilePath -> BuildMultiPackageConfig -> [(LF.PackageName, LF.PackageVersion, LF.PackageId)] -> IO (Maybe LF.PackageId)
getPackageIdIfFresh logger path BuildMultiPackageConfig {..} sourceDepPids = do
  let logDebug str = IDELogger.logDebug logger $ T.pack $ path <> ": " <> str
      logInfo str = IDELogger.logInfo logger $ T.pack str
  darPath <- deriveDarPath path bmName bmVersion bmOutput
  exists <- doesFileExist darPath
  if not exists
    then do
      logDebug "No DAR found, build is stale."
      pure Nothing
    else do
      logDebug "DAR found, checking staleness."
      -- Get the real source files we expect to be included in the dar
      sourceFiles <- getDamlFilesBuildMulti logInfo path bmSourceDaml

      dar <- ZipArchive.toArchive <$> BSL.readFile darPath

      -- Pull all information we need from the dar.
      let (archiveDalfPids, archiveSourceFiles) = readDarStalenessData dar
          archiveSdkVersion = getDarSdkVersion dar

          getArchiveDalfPid :: LF.PackageName -> LF.PackageVersion -> Maybe LF.PackageId
          getArchiveDalfPid name version = dalfDataKey name version `Map.lookup` archiveDalfPids
          -- We check source files by comparing the maps, any extra, missing or changed files will be covered by this, regardless of order
          sourceFilesCorrect = sourceFiles == archiveSourceFiles
          sdkVersionCorrect = archiveSdkVersion == Right (maybe ComponentVersion.Class.componentVersionString versionToString bmAssemblyVersion)

      -- Expanded `all` check that allows us to log specific dependencies being stale. Useful for debugging, maybe we can remove it.
      sourceDepsCorrect <-
        allM (\(name, version, pid) -> do
          let archiveDalfPid = getArchiveDalfPid name version
              valid = archiveDalfPid == Just pid

          when (not valid) $ logDebug $
            "Source dependency \"" <> dalfDataKey name version <> "\" is stale. Expected PackageId "
              <> T.unpack (LF.unPackageId pid) <> " but got " <> (show $ LF.unPackageId <$> archiveDalfPid) <> "."

          pure valid
        ) sourceDepPids

      logDebug $ "Source dependencies are " <> (if sourceDepsCorrect then "not " else "") <> "stale."
      logDebug $ "Source files are " <> (if sourceFilesCorrect then "not " else "") <> "stale."
      logDebug $ "Sdk version is " <> (if sdkVersionCorrect then "not " else "") <> "stale. (" <> show archiveSdkVersion <> " vs " <> show (maybe ComponentVersion.Class.componentVersionString versionToString bmAssemblyVersion) <> ")"
      pure $ if sourceDepsCorrect && sourceFilesCorrect && sdkVersionCorrect then getArchiveDalfPid bmName bmVersion else Nothing

buildMultiRule
  :: ComponentVersion.Class.ComponentVersioned
  => DamlcRunner
  -> BuildableDataDeps
  -> MultiPackageNoCache
  -> Maybe (NormalizedFilePath, IO LF.PackageId)
  -> Rules ()
buildMultiRule damlcRunner buildableDataDeps (MultiPackageNoCache noCache) mRootPackage =
  defineEarlyCutoffWithDefaultRunChanged $ \BuildMulti path -> do
    logger <- actionLogger

    liftIO $ IDELogger.logDebug logger $ T.pack $ "Considering building: " <> fromNormalizedFilePath path

    let filePath = fromNormalizedFilePath path
    bmPkgConfig@BuildMultiPackageConfig {..} <- liftIO $ buildMultiPackageConfigFromDamlYaml filePath

    -- Wrap up a PackageId and changed flag into the expected Shake return structure
    let makeReturn :: LF.PackageId -> Bool -> (Maybe B.ByteString, RunChanged, IdeResult (LF.PackageName, LF.PackageVersion, LF.PackageId))
        makeReturn pid changed =
          ( Just $ encodeUtf8 $ LF.unPackageId pid
          , if changed then ChangedRecomputeDiff else ChangedRecomputeSame
          , ([], Just (bmName, bmVersion, pid))
          )

    toBuild <- liftIO $ withCurrentDirectory filePath $ flip mapMaybeM bmDarDeps $ \darPath -> do
      canonDarPath <- canonicalizePath darPath
      pure $ getDataDepSource buildableDataDeps canonDarPath

    -- Build all our deps!
    sourceDepsData <- uses_ BuildMulti $ toNormalizedFilePath' <$> toBuild

    liftIO $ case mRootPackage of
      -- We're building the root package, we'll envoke the normal builder directly with the Options already applied
      Just (pkgRootPath, builder) | path == pkgRootPath -> do
        IDELogger.logInfo logger $ T.pack $ "Building " <> filePath
        pkgId <- builder
        pure $ makeReturn pkgId True
      _ -> do
        -- Check our own staleness, if we're not stale, give the package ID to return to shake.
        -- If caching disabled, we fail this check pre-emtively
        ownValidPid <-
          if noCache
            then pure Nothing
            else getPackageIdIfFresh logger filePath bmPkgConfig sourceDepsData

        case ownValidPid of
          Just pid -> do
            IDELogger.logInfo logger $ T.pack $ filePath <> " is unchanged."
            pure $ makeReturn pid False
          Nothing -> do
            IDELogger.logInfo logger $ T.pack $ "Building " <> filePath

            -- Call build passing filePath, which determines damlc version
            runDamlc damlcRunner filePath ["build", "--enable-multi-package=no"]

            darPath <- deriveDarPath filePath bmName bmVersion bmOutput
            -- Extract the new package ID from the dar we just built, by reading the DAR and looking for the dalf that matches our package name/version
            archive <- ZipArchive.toArchive <$> BSL.readFile darPath
            let archiveDalfPids = Map.fromList $ mapMaybe entryToDalfData $ ZipArchive.zEntries archive
                mOwnPid = dalfDataKey bmName bmVersion `Map.lookup` archiveDalfPids
                ownPid = fromMaybe (error "Failed to get PID of own package - implies a DAR was built without its own dalf, something broke!") mOwnPid

            pure $ makeReturn ownPid True

-- | Remove any build artifacts if they exist.
execClean :: PackageLocationOpts -> EnableMultiPackage -> MultiPackageLocation -> MultiPackageCleanAll -> Command
execClean packageLocationOpts enableMultiPackage multiPackageLocation cleanAll =
  Command Clean (Just packageLocationOpts) effect
  where
    effect
      | getEnableMultiPackage enableMultiPackage
      = do
        execPath <- liftIO getCurrentDirectory
        mMultiPackagePath <- getMultiPackagePath multiPackageLocation $ if getMultiPackageCleanAll cleanAll then Just execPath else Nothing
        isPackage <- withPackageRoot' (packageLocationOpts {packageLocationCheck = PackageLocationCheck "" False}) $ const $ doesFileExist packageConfigName
        case (mMultiPackagePath, isPackage, getMultiPackageCleanAll cleanAll) of
          -- daml clean --all with no multi-package.yaml
          (Nothing, _, True) -> do
            hPutStrLn stderr "Couldn't find a multi-package.yaml at current or parent directory. Use --multi-package-path to specify its location."
            exitFailure
          -- daml clean --all with a multi-package.yaml
          (Just path, _, True) ->
            withMultiPackageConfig path $ \multiPackageConfig -> do
              hPutStrLn stderr $ "Running multi-package clean of all packages in " <> unwrapPackagePath path
              forM_ (mpPackagePaths multiPackageConfig) $ \p ->
                singleCleanEffect $ packageLocationOpts {packageRoot = Just $ PackagePath p}
              hPutStrLn stderr "Removed build artifacts."
          -- daml clean in a package
          (_, True, False) -> do
            singleCleanEffect packageLocationOpts
            hPutStrLn stderr "Removed build artifacts."
          -- daml clean outside a package and no multi-package.yaml
          (Nothing, False, False) -> do
            hPutStrLn stderr "No valid daml.yaml or multi-package.yaml could be found."
            exitFailure
          -- daml clean outside a package with a multi-package.yaml
          (Just _, False, False) -> do
            hPutStrLn stderr $ "No valid daml.yaml found, but a multi-package.yaml was found instead.\n"
              <> "If you intended to clean everything within this multi-package.yaml, use the --all flag"
            exitFailure
      | getMultiPackageCleanAll cleanAll
      = do
        hPutStrLn stderr "Multi-package clean option used with multi-package disabled - re-enable it by setting the --enable-multi-package=yes flag."
        exitFailure
      | otherwise = do
        singleCleanEffect packageLocationOpts
        hPutStrLn stderr "Removed build artifacts."

singleCleanEffect :: PackageLocationOpts -> IO ()
singleCleanEffect packageLocationOpts =
  withPackageRoot' packageLocationOpts $ \_relativize -> do
    isPackage <- doesFileExist packageConfigName
    when isPackage $ do
      canonDir <- getCurrentDirectory
      hPutStrLn stderr $ "Cleaning " <> canonDir
      whenM (doesPathExist damlArtifactDir) $
        removePathForcibly damlArtifactDir

-- | Given a path to a .dalf or a .dar return the bytes of either the .dalf file
-- or the main dalf from the .dar
-- In addition to the bytes, we also return the basename of the dalf file.
getDalfBytes :: FilePath -> IO (B.ByteString, FilePath)
getDalfBytes fp
  | "dar" `isExtensionOf` fp = do
        dar <- B.readFile fp
        let archive = ZipArchive.toArchive $ BSL.fromStrict dar
        manifest <- either fail pure $ readDalfManifest archive
        dalfs <- either fail pure $ readDalfs archive
        pure (BSL.toStrict $ mainDalf dalfs, takeBaseName $ mainDalfPath manifest)
  | otherwise = (, takeBaseName fp) <$> B.readFile fp

execInspect :: FilePath -> FilePath -> Bool -> DA.Pretty.PrettyLevel -> Command
execInspect inFile outFile jsonOutput lvl =
  Command Inspect Nothing effect
  where
    effect = do
      (bytes, _) <- getDalfBytes inFile
      if jsonOutput
      then do
        payloadBytes <- PLF.archivePayload <$> errorOnLeft "Cannot decode archive" (PS.fromByteString bytes)
        archive :: PLF.ArchivePayload <- errorOnLeft "Cannot decode archive payload" $ PS.fromByteString payloadBytes
        writeOutputBSL outFile
         $ Aeson.Pretty.encodePretty
         $ Proto.JSONPB.toAesonValue archive
      else do
        (pkgId, lfPkg) <- errorOnLeft "Cannot decode package" $
                   Archive.decodeArchive Archive.DecodeAsMain bytes
        writeOutput outFile $ render Plain $
          DA.Pretty.vcat
            [ DA.Pretty.keyword_ "package" DA.Pretty.<-> DA.Pretty.text (LF.unPackageId pkgId)
            , DA.Pretty.pPrintPrec lvl 0 lfPkg
            ]

errorOnLeft :: Show a => String -> Either a b -> IO b
errorOnLeft desc = \case
  Left err -> ioError $ userError $ unlines [ desc, show err ]
  Right x  -> return x

execInspectDar :: FilePath -> InspectDar.Format -> Command
execInspectDar inFile jsonOutput =
  Command InspectDar Nothing (InspectDar.inspectDar inFile jsonOutput)

execValidateDar :: FilePath -> Command
execValidateDar inFile =
  Command ValidateDar Nothing effect
  where
    effect = do
      n <- validateDar inFile -- errors if validation fails
      putStrLn $ "DAR is valid; contains " <> show n <> " packages."

execUnpackDar :: FilePath -> FilePath -> AllowSnapshotDamlc -> Command
execUnpackDar inFile outputDir allowSnapshot =
  Command UnpackDar Nothing effect
  where
    effect = unpackDar allowSnapshot inFile outputDir >>= \case
      Left reason -> do
        hPutStrLn stderr $ "damlc unpack-dar: " <> inFile <> ": " <> DA.Pretty.renderPretty reason
        exitWith (ExitFailure 1)
      Right UnpackedDar {..} -> do
        putStrLn $ "Unpacked " <> inFile <> " into " <> unpackedRoot <> "."
        putStrLn $ "The DAR holds package id " <> T.unpack (LF.unPackageId unpackedMainPackageId) <> "."

        -- source: can name a file, and the modules then sit above it, so the directory they were moved to is not one the reader can derive.
        putStrLn $ "Its modules are under " <> (unpackedRoot </> unpackedSourceRoot) <> "."
        hFlush stdout
        -- unpack-dar writes the tree the DAR describes and says what a build
        -- in it does. verify is the command that decides whether the DAR
        -- reproduces its package id.
        unless (null unpackedNotReproducible) $
          hPutStrLn stderr $ intercalate "\n" $
            [ "damlc build in that directory does not reproduce the package id the DAR holds:" ]
            <> [ "  " <> DA.Pretty.renderPretty finding <> "."
               | finding <- unpackedNotReproducible
               ]
        -- Both reports predict a build failure rather than impose a policy.
        unless (null unpackedMissingModules) $
          hPutStrLn stderr $ intercalate "\n"
            [ "The DAR carries no source for "
                <> intercalate ", " (map moduleNameString unpackedMissingModules) <> "."
            , "The build fails with Could not find module until you add it."
            ]

execVerify
  :: ComponentVersion.Class.ComponentVersioned
  => FilePath -> Maybe FilePath -> InstallRecordedDamlc -> AllowSnapshotDamlc -> Command
execVerify inFile workDirectory install allowSnapshot =
  Command Verify Nothing effect
  where
    unpack = unpackThroughDpm install allowSnapshot
    effect = tryAny (verifyDar unpack rebuildUnpackedDar workDirectory inFile) >>= \case
      -- Reading the DAR, writing the work directory and reading the rebuilt
      -- DAR all throw, and an exception that reaches main exits 1, which is
      -- the code of a DAR that does not reproduce its package id.
      Left err -> do
        hPutStrLn stderr $ "damlc verify: " <> inFile <> ": " <> displayException err
        exitWith errorExitCode
      Right result -> do
        putStrLn $ inFile <> ": " <> DA.Pretty.renderPretty result
        hFlush stdout
        forM_ (verifyDetail result) $ hPutStr stderr
        exitWith (verifyExitCode result)

-- | Unpack a DAR through dpm, so that the damlc the embedded daml.yaml names
-- is the compiler that reads the archive. dpm resolves that damlc from the
-- project of the directory it runs in, and no tree exists yet, so the
-- daml.yaml the DAR carries is written into a directory of its own and dpm
-- runs there.
unpackThroughDpm
  :: InstallRecordedDamlc -> AllowSnapshotDamlc -> FilePath -> FilePath -> IO (Either String ())
unpackThroughDpm
  (InstallRecordedDamlc install)
  snapshotFlag@(AllowSnapshotDamlc allowSnapshot)
  darPath
  outputDir = do
    -- dpm runs in the project of the compiler the DAR records, so a relative
    -- path would name a file of that directory rather than the caller's.
    darFile <- makeAbsolute darPath
    embedded <- embeddedDamlYamlBytes darFile
    case embedded of
      Left reason -> pure (Left (DA.Pretty.renderPretty reason))
      -- The components: entry is checked before the daml.yaml is written,
      -- because dpm resolves whatever that entry names as soon as it runs in
      -- the directory. An entry that breaks the format rule is refused here
      -- with the rule it breaks, instead of reaching dpm as a component to
      -- resolve.
      Right bytes -> case recordedDamlcVersion snapshotFlag bytes of
        Left reason -> pure (Left (DA.Pretty.renderPretty reason))
        Right damlcVersion -> do
          let compilerDir = takeDirectory outputDir </> "compiler"
          createDirectoryIfMissing True compilerDir
          BSL.writeFile (compilerDir </> "daml.yaml") bytes
          installRecordedDamlc install compilerDir
          checkRecordedDamlcRuns damlcVersion compilerDir
          -- The child damlc reads the DAR, so the flag that relaxes what it
          -- accepts has to reach it.
          unpacked <- runDpm compilerDir $
            ["unpack-dar", darFile, outputDir]
              <> ["--" <> allowSnapshotDamlcFlag | allowSnapshot]
          case unpacked of
            Left err -> pure (Left err)
            -- unpack-dar reports what a build in the tree does, which it does
            -- not refuse the DAR for. verify decides nothing from it, and the
            -- operator reads it beside whatever the rebuild says next.
            Right report -> do
              unless (null report) $ hPutStr stderr report
              pure (Right ())

-- | Install the damlc that the project in @compilerDir@ names, when the
-- operator asked for it.
--
-- An install that fails leaves this machine without the compiler the DAR
-- records, which says nothing about the DAR, so it throws and @verify@ exits
-- as a run that compared nothing.
installRecordedDamlc :: Bool -> FilePath -> IO ()
installRecordedDamlc install compilerDir =
  when install $
    installPackage compilerDir >>= \case
      Left err ->
        throwIO (userError ("dpm could not install the damlc the DAR records: " <> err))
      Right () -> pure ()

-- | Check that dpm can run the damlc that the project in @compilerDir@ names.
--
-- dpm resolves that component before it runs the command, so @damlc --help@
-- reports whether this machine holds the damlc the DAR records without
-- reading the DAR or writing anything. Its absence is a failure of the
-- machine, and an unpack that runs without this check reports it as a DAR
-- that is not verifiable.
checkRecordedDamlcRuns :: T.Text -> FilePath -> IO ()
checkRecordedDamlcRuns damlcVersion compilerDir =
  runDpm compilerDir ["damlc", "--help"] >>= \case
    Left err ->
      throwIO $ userError $
        "dpm cannot run the damlc " <> T.unpack damlcVersion
          <> " the DAR records: " <> err
    Right _ -> pure ()

-- | Build the tree `damlc verify` unpacked, through dpm, so that the damlc the
-- embedded daml.yaml names is the compiler that rebuilds the DAR.
-- The build runs at one job, because a parallel build permutes unique
-- allocation and gives a fresh package id per run on a package whose module
-- structure parallelises.
rebuildUnpackedDar :: FilePath -> FilePath -> IO (Either String ())
rebuildUnpackedDar unpackedDir outputDar =
  -- The unpack installed the damlc this tree names, so the build resolves it.
  fmap void (runDpm unpackedDir buildArgs)
  where
    -- Multi-package support is on by default and searches upward from the
    -- package for a multi-package.yaml, so one above the work directory would
    -- add packages that the DAR does not carry to the rebuild.
    --
    -- --safe refuses a build option of the embedded daml.yaml that names a
    -- program for the build to run, reads a file the DAR does not carry, or
    -- makes the package id depend on how the build ran. Without it such a
    -- build runs and the package ids it compares say nothing about the DAR.
    buildArgs =
      [ "build"
      , "--safe"
      , "--jobs"
      , "1"
      , "--enable-multi-package"
      , "no"
      , "--output"
      , outputDar
      ]

-- | Whether `damlc verify` installs the damlc the DAR records.
newtype InstallRecordedDamlc = InstallRecordedDamlc Bool

-- | Should source files for doc test be imported into the test package (default yes)
newtype ImportSource = ImportSource Bool

execDocTest :: ComponentVersion.Class.ComponentVersioned => OrParserFailure Options -> FilePath -> ImportSource -> [FilePath] -> Command
execDocTest parsedOpts scriptDar (ImportSource importSource) files =
  Command DocTest Nothing effect
  where
    effect = do
      opts <- handleBuildOptionsParserFailure parsedOpts
      let files' = map toNormalizedFilePath' files
          packageFlag =
            ExposePackage
              ("--package daml-script-" <> ComponentVersion.Class.componentVersionDamlPackage)
              (UnitIdArg $ stringToUnitId $ "daml-script-" <> ComponentVersion.Class.componentVersionDamlPackage)
              (ModRenaming True [])

      logger <- getLogger opts "doctest"

      versionInfo <- getVersionInfo
      opts <- addResolutionData opts

      -- Can't yet support doc test as we have no default resolution, and doctest does not assume package context
      when (isJust (optResolutionData opts)) $
        throwIO $ DPMUnsupportedError "doctest"

      -- Install daml-script into their package-db
      -- Note this installs directly to the users dependency database, giving this command side effects.
      -- An approach of copying out the deps into a temporary location to build/run the tests has been considered
      -- but the effort to build this, combined with the low number of users of this feature, as well as most packages
      -- already using daml-script has led us to leave this as is. We'll fix this if someone is affected and notifies us.
      setupPackageDb "." opts versionInfo [] [SimplePathOrName scriptDar] mempty

      opts <- pure opts
        { optPackageDbs = packageDatabasePath : optPackageDbs opts
        , optPackageImports = packageFlag : optPackageImports opts
        -- Drop version information to avoid package clashes (specifically when generating for internal packages)
        , optMbPackageVersion = Nothing
        }

      -- We don’t add a logger here since we will otherwise emit logging messages twice.
      importPaths <-
        if importSource
          then
            withDamlIdeState opts { optScriptService = EnableScriptService False }
              logger (NotificationHandler $ \_ _ -> pure ()) $
              \ideState -> runActionSync ideState $ do
                pmS <- catMaybes <$> uses GetParsedModule files'
                -- This is horrible but we do not have a way to change the import paths in a running
                -- IdeState at the moment.
                pure $ nubOrd $ mapMaybe (uncurry moduleImportPath) (zip files' pmS)
          else pure []
      opts <- pure opts
        { optImportPath = importPaths <> optImportPath opts
        , optHaddock = Haddock True
        }
      withDamlIdeState opts logger diagnosticsLogger $ \ideState ->
          docTest ideState files'

data MultiPackageManifestEntry = MultiPackageManifestEntry
  { packageName :: String
  , packageVersion :: String
  , packageDir :: FilePath
  , packageSrc :: FilePath
  , packageFileHashes :: Map.Map FilePath String
  , packageHash :: String
  , output :: FilePath
  , packageDeps :: [String]
  , darDeps :: [FilePath]
  }
  deriving (Show, Eq, Generic, ToJSON, FromJSON)

-- Map can't be a bifunctor because of this `Ord` constraint, but its a shame such a function isn't defined in Data.Map
bimapMap :: Ord k' => (k -> k') -> (v -> v') -> Map.Map k v -> Map.Map k' v'
bimapMap keyMap valueMap = fmap valueMap . Map.mapKeys keyMap

execGenerateMultiPackageManifest :: ComponentVersion.Class.ComponentVersioned => MultiPackageLocation -> GenerateMultiPackageManifestOutput -> Command
execGenerateMultiPackageManifest multiPackageLocation outputLocation =
    Command GenerateMultiPackageManifest Nothing effect
  where
    effect = do
      mMultiPackageConfigProjectPath <- getMultiPackagePath multiPackageLocation Nothing
      multiPackageConfigProjectPath <- case mMultiPackageConfigProjectPath of
        Nothing -> do
          hPutStrLn stderr "Couldn't find a multi-package.yaml at current or parent directory. Use --multi-package-path to specify its location."
          exitFailure
        Just path -> pure path
      let multiPackageConfigPath = unwrapPackagePath multiPackageConfigProjectPath
      withMultiPackageConfig multiPackageConfigProjectPath $ \multiPackageConfig -> do
        configs <- forM (mpPackagePaths multiPackageConfig) $ \path -> do
          config@BuildMultiPackageConfig {..} <- buildMultiPackageConfigFromDamlYaml path
          darPath <- deriveDarPath path bmName bmVersion bmOutput
          pure (path, darPath, config)

        -- Map from dar path to config, for classifying data deps
        let configMap = Map.fromList $ (\(_, darPath, config) -> (darPath, config)) <$> configs

        manifestEntries <- forM configs $ \(packagePath, darPath, BuildMultiPackageConfig {..}) -> do
          damlFilesMap <- bimapMap (bmSourceDaml </>) BSL.toStrict <$> getDamlFilesBuildMulti (hPutStrLn stderr) packagePath bmSourceDaml
          damlYamlContent <- B.readFile $ packagePath </> packageConfigName

          let manifestFileHash :: B.ByteString -> String
              manifestFileHash = show . Hash.hash @_ @Hash.SHA256
              makeRelativeToRoot :: FilePath -> FilePath
              makeRelativeToRoot path = makeRelative multiPackageConfigPath $ normalise $ packagePath </> path
              relativeDamlFilesMap = Map.mapKeys makeRelativeToRoot $ Map.insert ("." </> packageConfigName) damlYamlContent damlFilesMap
              relativeDamlFileHashes = manifestFileHash <$> relativeDamlFilesMap
              fullHash = manifestFileHash $ BSUTF8.fromString $ Map.foldMapWithKey (<>) relativeDamlFileHashes

          (packageDeps, darDeps) <- fmap partitionEithers $ withCurrentDirectory packagePath $ forM bmDarDeps $ \depPath -> do
            canonDepPath <- canonicalizePath depPath
            case Map.lookup canonDepPath configMap of
              Just BuildMultiPackageConfig {..} -> pure $ Left $ unitIdString $ pkgNameVersion bmName $ Just bmVersion
              Nothing -> pure $ Right $ makeRelative multiPackageConfigPath canonDepPath

          pure MultiPackageManifestEntry
            { packageName = T.unpack $ LF.unPackageName bmName
            , packageVersion = T.unpack $ LF.unPackageVersion bmVersion
            , packageDir = makeRelative multiPackageConfigPath packagePath
            , packageSrc = makeRelativeToRoot bmSourceDaml
            , packageFileHashes = relativeDamlFileHashes
            , packageHash = fullHash
            , output = makeRelative multiPackageConfigPath darPath
            , packageDeps = packageDeps
            , darDeps = darDeps
            }
        let encodedManifestEntries = Aeson.Pretty.encodePretty manifestEntries
        case getGenerateMultiPackageManifestOutput outputLocation of
          Nothing -> BSLC.putStrLn encodedManifestEntries
          Just path -> do
            BSL.writeFile path encodedManifestEntries
            putStrLn $ "Wrote manifest to " <> path

--------------------------------------------------------------------------------
-- main
--------------------------------------------------------------------------------

options :: ComponentVersion.Class.ComponentVersioned => Int -> OrParserFailure CmdBuildArguments -> Parser Command
options numProcessors buildOptions =
    subparser
      (  cmdIde numProcessors cliOptions
      <> cmdMultiIde numProcessors
      <> cmdUpgradeCheck numProcessors
      <> cmdLicense
      <> cmdBuild numProcessors buildOptions
      <> cmdTest numProcessors cliOptions
      <> Damldoc.cmd numProcessors cliOptions (\cli -> Command DamlDoc Nothing $ Damldoc.exec cli)
      <> cmdInspectDar
      <> cmdValidateDar
      <> cmdUnpackDar
      <> cmdVerify
      <> cmdDocTest numProcessors cliOptions
      <> cmdLint numProcessors cliOptions
      <> cmdStudio
      )
    <|> subparser
      (internal -- internal commands
        <> cmdInspect
        <> cmdInit numProcessors cliOptions
        <> cmdCompile numProcessors cliOptions
        <> cmdDesugar numProcessors cliOptions
        <> cmdDebugIdeSpanInfo numProcessors cliOptions
        <> cmdClean
        <> cmdGenerateMultiPackageManifest
      )
  where cliOptions = cbCliOptions <$> buildOptions

parserInfo :: ComponentVersion.Class.ComponentVersioned => Int -> OrParserFailure CmdBuildArguments -> ParserInfo Command
parserInfo numProcessors buildOptions =
  info (helper <*> options numProcessors buildOptions)
    (  fullDesc
    <> progDesc "Invoke the Daml compiler. Use -h for help."
    <> headerDoc (Just $ PP.vcat
        [ "damlc - Compiler and IDE backend for the Daml programming language"
        , buildInfo
        ])
    )

-- | Attempts to find the --output flag in the given build-options for a package
-- Given the many ways --output can be specified, we invoke the parser directly
-- Sadly, optparse-applicative gives no way to "ignore" flags it doesn't know about
-- so we must provide all the other flags we might expect.
-- Note: if we ever fully remove a flag in future, an "ignore" parser will need to be added here so
-- that old packages with that flag specified don't trigger an error.
scrapeOutputFlag :: FilePath -> [String] -> Maybe FilePath
scrapeOutputFlag packagePath args =
  case runBuildOptionsParser 1 args of
    Success buildOptions -> getFlagResult $ cbOutput buildOptions
    Failure err -> error $ "Error reading output from build-options in package " <> packagePath <> ":\n" <> fst (renderFailure err "daml build")
    CompletionInvoked _ -> error "Impossible internal completion invoked."

-- | Query the optional `--output` flag from the daml.yaml build-options
queryPackageConfigBuildOutput :: FilePath -> PackageConfig -> Either ConfigError (Maybe FilePath)
queryPackageConfigBuildOutput packagePath package = do
  mBuildOptions <- queryPackageConfig ["build-options"] package
  pure $ mBuildOptions >>= scrapeOutputFlag packagePath

-- | Calculates the canonical path to the DAR for a given package, overriding with a given mOutput if needed
deriveDarPath :: FilePath -> LF.PackageName -> LF.PackageVersion -> Maybe FilePath -> IO FilePath
deriveDarPath path name version mOutput = case mOutput of
  Just output -> withCurrentDirectory path $ canonicalizePath output
  Nothing -> pure $ path </> distDir </> unitIdString (pkgNameVersion name (Just version)) <> ".dar"

-- | Derive the dar path from the daml.yaml, using either the --output override, or the default path derived from name and version
darPathFromDamlYaml :: FilePath -> IO FilePath
darPathFromDamlYaml path = do
  (name, version, mOutput) <-
    onDamlYaml 
      (\e -> error $ "Failed to parse daml.yaml at " <> path <> " for multi-package build: " <> displayException e)
      (\package -> do
        name <- queryPackageConfigRequired ["name"] package
        version <- queryPackageConfigRequired ["version"] package
        mOutput <- queryPackageConfigBuildOutput path package
        pure (name, version, mOutput)
      ) mPackageOpts
  deriveDarPath path name version mOutput
  where
    mPackageOpts = Just $ PackageLocationOpts (Just $ PackagePath path) (PackageLocationCheck "" False)

-- | Subset of parsePackageConfig to get only what we need for deferring to the correct build call with multi-package build
buildMultiPackageConfigFromDamlYaml :: FilePath -> IO BuildMultiPackageConfig
buildMultiPackageConfigFromDamlYaml path =
  onDamlYaml
    (\e -> error $ "Failed to parse daml.yaml at " <> path <> " for multi-package build: " <> displayException e)
    (\package -> do
      bmAssemblyVersion <- queryPackageConfig ["sdk-version"] package
      bmName <- queryPackageConfigRequired ["name"] package
      bmVersion <- queryPackageConfigRequired ["version"] package
      bmSourceDaml <- queryPackageConfigRequired ["source"] package
      dataDeps <- fromMaybe [] <$> queryPackageConfig ["data-dependencies"] package
      deps <- fromMaybe [] <$> queryPackageConfig ["dependencies"] package
      mUpgradesDar <- maybe Nothing upgradedPackagePath <$> queryPackageConfig ["upgrades"] package

      let bmDarDeps = filter (\dep -> takeExtension dep == ".dar") (mapMaybe getSimplePathOrName (dataDeps <> deps) <> maybeToList mUpgradesDar)
      
      bmOutput <- queryPackageConfigBuildOutput path package
      pure $ BuildMultiPackageConfig {..}
    )
    mPackageOpts
  where
    mPackageOpts = Just $ PackageLocationOpts (Just $ PackagePath path) (PackageLocationCheck "" False)

-- | Extract some value from a daml.yaml via a projection function. Return a default value if the file doesn't exist
onDamlYaml :: (ConfigError -> t) -> (PackageConfig -> Either ConfigError t) -> Maybe PackageLocationOpts -> IO t
onDamlYaml def f mPackageOpts = do
    -- This is the same logic used in withPackageRoot but we don’t need to change CWD here
    -- and this is simple enough so we inline it here.
    mEnvPackagePath <- fmap PackagePath <$> getPackagePath
    let mbProjectPath = packageRoot =<< mPackageOpts
    let packagePath = fromMaybe (PackagePath ".") (mbProjectPath <|> mEnvPackagePath)
    handle (\(e :: ConfigError) -> pure $ def e) $ do
        package <- readPackageConfig packagePath
        either throwIO pure $ f package

cliArgsFromDamlYaml :: Maybe PackageLocationOpts -> IO [String]
cliArgsFromDamlYaml =
  onDamlYaml (const []) $ \package -> Right $ case queryPackageConfigRequired ["build-options"] package of
    Left _ -> []
    Right xs -> xs

data CmdBuildArguments = CmdBuildArguments
  { cbPkgLocationOpts :: OverwritableFlagResult PackageLocationOpts
  , cbCliOptions :: CliOptions
  , cbOutput :: OverwritableFlagResult (Maybe FilePath)
  , cbEnableMultiPackage :: OverwritableFlagResult EnableMultiPackage
  , cbMultiPackageBuildAll :: OverwritableFlagResult MultiPackageBuildAll
  , cbMultiPackageNoCache :: OverwritableFlagResult MultiPackageNoCache
  , cbMultiPackageLocation :: OverwritableFlagResult MultiPackageLocation
  }

-- Simple "Deriveable" semigroup instance that just concats every field
-- Would derive it generically but thats messy and slows compilation
instance Semigroup CmdBuildArguments where
  CmdBuildArguments f1 f2 f3 f4 f5 f6 f7 <> CmdBuildArguments f1' f2' f3' f4' f5' f6' f7'
    = CmdBuildArguments
        (f1 <> f1') (f2 <> f2') (f3 <> f3') (f4 <> f4') (f5 <> f5') (f6 <> f6') (f7 <> f7')

parseCmdBuildArguments :: String -> Int -> Parser CmdBuildArguments
parseCmdBuildArguments commandName numProcessors = do
  -- Always overwrite packageLocationOpts, build-options should never provide this
  cbPkgLocationOpts <- Provided <$> packageLocationOpts commandName
  cbCliOptions <- cliOptionsParser numProcessors (pure Nothing) disabledDlintUsageParser
  cbOutput <- optionalOutputFileOpt
  cbEnableMultiPackage <- enableMultiPackageOpt
  cbMultiPackageBuildAll <- multiPackageBuildAllOpt
  cbMultiPackageNoCache <- multiPackageNoCacheOpt
  cbMultiPackageLocation <- multiPackageLocationOpt

  pure CmdBuildArguments {..}

runBuildOptionsParser :: Int -> [String] -> ParserResult CmdBuildArguments
runBuildOptionsParser numProcessors args = do
  let buildOptionsParser = parseCmdBuildArguments "build-options" numProcessors
   in execParserPure defaultPrefs (info buildOptionsParser mempty) args

-- We would prefer to use lax parsing here, but it doesn't work for flags that have a space
-- i.e. `--package-root <thing>`, it requires there to be an "="
filterForOnlyPackageLocationOpts :: [String] -> [String]
filterForOnlyPackageLocationOpts args = mapMaybe getFlagPair zippedArgs 
  where
    getFlagPair :: (String, String) -> Maybe String
    getFlagPair pair = msum $ map (flip getFlagWithArg pair) flagsWithArgs ++ map (flip getFlagWithoutArg pair) flagsWithoutArgs

    -- Given a flag name (that takes an argument), filter for that flag and reconstruct using `=` flag syntax
    getFlagWithArg :: String -> (String, String) -> Maybe String
    getFlagWithArg flagName (flag, _) | ("--" <> flagName <> "=") `isPrefixOf` flag = Just flag
    getFlagWithArg flagName (flag, root) | ("--" <> flagName) == flag = Just $ flag <> "=" <> root
    getFlagWithArg _ _ = Nothing

    -- Given a flag name (that doesn't take an argument, i.e. a switch), filter for that flag and return it
    getFlagWithoutArg :: String -> (String, String) -> Maybe String
    getFlagWithoutArg flagName (flag, _) | ("--" <> flagName) == flag = Just flag
    getFlagWithoutArg _ _ = Nothing

    flagsWithArgs = [projectRootFlagName, packageRootFlagName]
    flagsWithoutArgs = [projectCheckFlagName, packageCheckFlagName]

    -- Add empty value at end so first value of sliding window sees all flags
    zippedArgs = zip args (tail args ++ [""])

fullParseArgs :: ComponentVersion.Class.ComponentVersioned => Int -> [String] -> IO Command
fullParseArgs numProcessors cliArgs = do
  let onlyPackageLocationArgs = filterForOnlyPackageLocationOpts cliArgs
      result = execParserPure defaultPrefs (info (packageLocationOpts "build-options") mempty) onlyPackageLocationArgs
      mPackageOpts = getParseResult result
  -- Read damlYaml args from these packageOpts.
  -- If this fails, empty list is returned
  damlYamlArgs <- cliArgsFromDamlYaml mPackageOpts
  -- Parse these args out
  let buildOptionsOrParserFailure = orParserFailure $ runBuildOptionsParser numProcessors damlYamlArgs

  -- Call the full command parser, passing the pre-parsed build-options
  -- Most commands will only use buildOptions.cbCliOptions, but the build command will use
  -- the full type
  let finalParseResult = execParserPure defaultPrefs (parserInfo numProcessors buildOptionsOrParserFailure) cliArgs
  handleParseResult finalParseResult

warnDeprecatedArgs :: [String] -> IO ()
warnDeprecatedArgs cliArgs =
  forM_ cliArgs $ \case
    arg | "--project-root" `isPrefixOf` arg ->
      hPutStrLn stderr "--project-root is deprecated, please use --package-root"
    arg | "--project-check" `isPrefixOf` arg ->
      hPutStrLn stderr "--project-check is deprecated, please use --package-check"
    _ -> pure ()

main :: ComponentVersion.Class.ComponentVersioned => IO ()
main = do
    -- We need this to ensure that logs are flushed on SIGTERM.
    installSignalHandlers
    -- Save the runfiles environment to work around
    -- https://gitlab.haskell.org/ghc/ghc/-/issues/18418.
    setRunfilesEnv

    numProcessors <- getNumProcessors
    cliArgs <- getArgs
    warnDeprecatedArgs cliArgs

    Command _ _ io <- fullParseArgs numProcessors cliArgs

    withProgName "damlc" io

    -- GHC is having some typechecking issues with `io` above, only solution I could find was adding `pure ()`
    pure ()

withPackageRoot' :: PackageLocationOpts -> ((FilePath -> IO FilePath) -> IO a) -> IO a
withPackageRoot' PackageLocationOpts{..} act =
    withPackageRoot packageRoot packageLocationCheck (const act)

addResolutionData :: ComponentVersion.Class.ComponentVersioned => Options -> IO Options
addResolutionData opts@Options{optResolutionData = Nothing} = do
  resolutionData <- getResolutionData
  pure $ opts {optResolutionData = resolutionData}
-- No need to reparse if its already available
addResolutionData opts = pure opts
