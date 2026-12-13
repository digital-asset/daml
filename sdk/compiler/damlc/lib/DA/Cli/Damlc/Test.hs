-- Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
-- SPDX-License-Identifier: Apache-2.0

{-# LANGUAGE DuplicateRecordFields #-}

-- | Main entry-point of the Daml compiler
module DA.Cli.Damlc.Test (
    execTest
    , UseColor(..)
    , ShowCoverage(..)
    , RunAllOption(..)
    , TableOutputPath(..)
    , TransactionsOutputPath(..)
    , CoveragePaths(..)
    , LoadCoverageOnly(..)
    , CoverageFilter(..)
    , loadAggregatePrintResults
    -- , Summarize(..)
    -- Exposed for testing
    , runAllScripts
    ) where

import Control.Exception
import Control.Monad.Except
import Control.Monad.Extra
import DA.Bazel.Runfiles
import DA.Daml.Compiler.Output
import DA.Daml.Package.Config
import qualified DA.Daml.LF.Ast as LF
import qualified DA.Daml.LF.PrettyScript as SS
import qualified DA.Daml.LF.ScriptServiceClient as SSC
import DA.Daml.Options.Types
import DA.Pretty (PrettyLevel)
import qualified DA.Pretty
import qualified DA.Pretty as Pretty
import Data.Foldable (fold)
import qualified Data.HashSet as HashSet
import Data.List.Extra
import Data.Maybe
import qualified Data.Text as T
import qualified Data.Text.IO as TIO
import qualified Data.Text.Lazy as TL
import qualified Data.Text.Lazy.Encoding as TLE
import qualified Data.Aeson.Encode.Pretty as Aeson.Pretty
import qualified Proto3.Suite.JSONPB as Proto.JSONPB
import Data.Tuple.Extra
import Development.IDE.Core.API
import Development.IDE.Core.IdeState.Daml
import Development.IDE.Core.RuleTypes.Daml
import Development.IDE.Core.Rules.Daml
import Development.IDE.Types.Diagnostics
import Development.IDE.Types.Location
import qualified Development.Shake as Shake
import Safe
import qualified ScriptService as SS
import qualified DA.Cli.Damlc.Test.TestResults as TR
import System.Console.ANSI (SGR(..), setSGRCode, Underlining(..), ConsoleIntensity(..), Color(..), ColorIntensity(..), ConsoleLayer(..))
import System.Directory (createDirectoryIfMissing)
import System.Exit (exitFailure)
import System.FilePath
import System.IO (hIsTerminalDevice, hPutStrLn, stderr, stdout)
import System.IO.Error (isPermissionError, isAlreadyExistsError, isDoesNotExistError)
import qualified Text.XML.Light as XML
import qualified Text.Blaze.Html.Renderer.Text as Blaze
import qualified Text.Blaze.Html4.Strict as Blaze
import Text.Regex.TDFA

import ComponentVersion.Class (ComponentVersioned)

newtype UseColor = UseColor {getUseColor :: Bool}
newtype ShowCoverage = ShowCoverage {getShowCoverage :: Bool}

type ScriptTestResult = (TR.LocalOrExternal, ScriptName, Either SSC.Error SSC.ScriptResult)
newtype CoverageFilter = CoverageFilter {getCoverageFilter :: Regex}
newtype RunAllOption = RunAllOption {getRunAllTests :: Bool}
newtype TableOutputPath = TableOutputPath {getTableOutputPath :: Maybe String}
data TransactionsOutputPath = TransactionsOutputPath
    { getTransactionsOutputPath :: Maybe String
    , getTransactionsJsonOutputPath :: Maybe String
      -- ^ One JSON file per script: the script service's @RunScriptResponse@, also for
      -- scripts that fail.
    }
data CoveragePaths = CoveragePaths
    { loadCoveragePaths :: [String]
    , saveCoveragePath :: Maybe String
    }
newtype LoadCoverageOnly = LoadCoverageOnly {getLoadCoverageOnly :: Bool}

-- | Test a Daml file.
execTest
    :: ComponentVersioned
    => [NormalizedFilePath]
    -> RunAllOption
    -> ShowCoverage
    -> UseColor
    -> Maybe FilePath
    -> Maybe PackageConfigFields
    -> Options
    -> TableOutputPath
    -> TransactionsOutputPath
    -> CoveragePaths
    -> [CoverageFilter]
    -> Maybe FilePath
    -> IO ()
execTest inFiles runAllOption coverage color mbJUnitOutput mPkgConfig opts tableOutputPath transactionsOutputPath resultsIO coverageFilters mbProjectPath = do
    loggerH <- getLogger opts "test"
    color <- if getUseColor color then pure color else fmap UseColor (hIsTerminalDevice stdout)
    let optsWithPkg = case mPkgConfig of
            Just PackageConfigFields{..} -> opts { optMbPackageName = Just pName, optMbPackageVersion = pVersion }
            Nothing -> opts
        -- Prefer package name over path for identification in headers
        packageIdentifier = case mPkgConfig of
            Just PackageConfigFields{..} -> Just $ T.unpack $ LF.unPackageName pName
            Nothing -> mbProjectPath
    printTestSuiteBegin color packageIdentifier
    withDamlIdeState optsWithPkg loggerH noopLogger $ \h -> do
        flip finally (getDiagnostics h >>= printDiagnostics stderr) $ do
            summaryResults <- runAndReport h inFiles (optDetailLevel opts) (optDamlLfVersion opts) runAllOption coverage mbJUnitOutput tableOutputPath transactionsOutputPath resultsIO coverageFilters
            diags <- getDiagnostics h
            -- Pass both identifier (for header) and path (for relativizing test file paths)
            printSummary color packageIdentifier mbProjectPath summaryResults
            when (any (\(_, _, diag) -> Just DsError == _severity diag) diags) exitFailure

loadAggregatePrintResults :: CoveragePaths -> [CoverageFilter] -> ShowCoverage -> Maybe TR.TestResults -> IO ()
loadAggregatePrintResults resultsIO coverageFilters coverage mbNewTestResults = do
    loadedTestResults <- forM (loadCoveragePaths resultsIO) $ \trPath -> do
        let np = NamedPath ("Input test result '" ++ trPath ++ "'") trPath
        tryWithPath TR.loadTestResults np
    let aggregatedTestResults = fold mbNewTestResults <> fold (catMaybes (catMaybes loadedTestResults))

    -- print total test coverage
    TR.printTestCoverageWithFilters
        (getShowCoverage coverage)
        (map getCoverageFilter coverageFilters)
        aggregatedTestResults

    case saveCoveragePath resultsIO of
      Just saveCoveragePath -> do
          let np = NamedPath ("Results output path from --save-coverage '" ++ saveCoveragePath ++ "'") saveCoveragePath
          _ <- tryWithPath (flip TR.saveTestResults aggregatedTestResults) np
          pure ()
      _ -> pure ()


runAndReport ::
       IdeState
    -> [NormalizedFilePath]
    -> PrettyLevel
    -> LF.Version
    -> RunAllOption
    -> ShowCoverage
    -> Maybe FilePath
    -> TableOutputPath
    -> TransactionsOutputPath
    -> CoveragePaths
    -> [CoverageFilter]
    -> IO [ScriptTestResult]
runAndReport ideState inFiles lvl lfVersion runAllOption coverage mbJUnitOutput tableOutputPath transactionsOutputPath resultsIO coverageFilters = do
    (localResults, extResults) <- runAllScripts ideState inFiles runAllOption
    let allResults = localResults ++ extResults
    let allPackages = [loe | TR.ScriptResults loe _ _ <- allResults]
    let summaryResults = [(loe, scriptName, res) | TR.ScriptResults loe _ (Just results) <- allResults, (scriptName, res) <- results]

    let newTestResults = TR.scriptResultsToTestResults allPackages allResults
    loadAggregatePrintResults resultsIO coverageFilters coverage (Just newTestResults)

    let doesOutputTablesOrTransactions =
            isJust (getTableOutputPath tableOutputPath) ||
            isJust (getTransactionsOutputPath transactionsOutputPath)
    when doesOutputTablesOrTransactions $ do
      extensionCss <-
        locateResource Resource
          -- //compiler/daml-extension:webview-stylesheet.css
          { resourcesPath = "webview-stylesheet.css"
            -- In a packaged application, this is stored directly underneath the
            -- resources directory because it's the target's only output.
            -- See @bazel_tools/packaging/packaging.bzl@.
          , runfilesPathPrefix = mainWorkspace </> "compiler"
          }
      outputTables lvl extensionCss tableOutputPath localResults
      outputTransactions lvl extensionCss transactionsOutputPath localResults
    outputTransactionsJson transactionsOutputPath localResults

    whenJust mbJUnitOutput $ \junitOutput -> do
        createDirectoryIfMissing True $ takeDirectory junitOutput
        res <- sequence 
            [ case resultM of
                Nothing -> fmap (file, ) $ runActionSync ideState $ failedTestOutput ideState file
                Just scriptResults -> do
                    let render =
                            either
                                (Just . T.pack . DA.Pretty.renderPlainOneLine . prettyErr lvl lfVersion)
                                (const Nothing)
                    pure (file, map (second render) scriptResults)
            | TR.ScriptResults (TR.Local file _) _ resultM <- localResults
            ]
        writeFile junitOutput $ XML.showTopElement $ toJUnit res

    pure summaryResults

runAllScripts :: IdeState -> [NormalizedFilePath] -> RunAllOption -> IO ([TR.ScriptResults], [TR.ScriptResults])
runAllScripts h inFiles (RunAllOption runAllOption) = do
    -- make sure none of the files disappear
    liftIO $ setFilesOfInterest h (HashSet.fromList inFiles)

    -- take the transitive closure of all imports and run on all of them
    -- If some dependencies can't be resolved we'll get a Diagnostic out anyway, so don't worry
    deps <- runActionSync h $ mapM getDependencies inFiles
    let files = nubOrd $ concat $ inFiles : catMaybes deps

    -- get all external dependencies
    extPkgs <- fmap (nubSortOn LF.extPackageId . concat) $ runActionSync h $
      Shake.forP files $ \file -> getExternalPackages file

    localResults <- runActionSync h $ do
        Shake.forP files $ \file -> do
            world <- worldForFile file
            mod <- moduleForScript file
            mbResults <- runScripts file
            return $ TR.ScriptResults (TR.Local file mod) world mbResults

    extResults <-
        if runAllOption
        then case headMay inFiles of
                Nothing -> pure [] -- nothing to test
                Just file ->
                    runActionSync h $
                    forM extPkgs $ \pkg -> do
                        mbResults <- runScriptsPkg file pkg
                        let world = LF.initWorldSelf extPkgs (LF.extPackagePkg pkg)
                        return $ TR.ScriptResults (TR.External pkg) world mbResults
        else pure []
    pure (localResults, extResults)

data NamedPath = NamedPath { np_name :: String, np_path :: FilePath }
    deriving (Show, Eq, Ord)

tryWithPath :: (FilePath -> IO a) -> NamedPath -> IO (Maybe a)
tryWithPath action NamedPath {..} =
    handleJust select printer (Just <$> action np_path)
    where
        printer :: String -> IO (Maybe a)
        printer msg = do
            hPutStrLn stderr msg
            pure Nothing

        select :: IOError -> Maybe String
        select err
          | isPermissionError err =
              Just $ np_name ++ " cannot be created because of unsufficient permissions."
          | isAlreadyExistsError err =
              Just $ np_name ++ " cannot be created because it already exists."
          | isDoesNotExistError err =
              Just $ np_name ++ " cannot be created because its parent directory does not exist."
          | otherwise =
              Nothing

outputUnderDir :: NamedPath -> [(NamedPath, T.Text)] -> IO ()
outputUnderDir dir paths = do
    dirSuccess <- tryWithPath (createDirectoryIfMissing True) dir
    case dirSuccess of
      Nothing -> pure ()
      Just _ ->
          forM_ paths $ \(file, content) -> do
            _ <- tryWithPath (flip TIO.writeFile content) file
            pure ()

outputTables :: PrettyLevel -> String -> TableOutputPath -> [TR.ScriptResults] -> IO ()
outputTables lvl cssSource (TableOutputPath (Just path)) results =
    let outputs :: [(NamedPath, T.Text)]
        outputs = do
            TR.ScriptResults _ world (Just results) <- results
            (ScriptName scriptName, Right result) <- results
            let activeContracts = SS.activeContractsFromScriptResult result
                tableView = SS.renderTableView lvl world activeContracts (SS.scriptResultNodes result)
                tableSource = TL.toStrict $ Blaze.renderHtml $ do
                    Blaze.style $ Blaze.preEscapedToHtml cssSource
                    fold tableView
                outputFile = path </> ("table-" <> T.unpack scriptName <> ".html")
                outputFileName = "Test table output file '" <> outputFile <> "'"
            pure (NamedPath outputFileName outputFile, tableSource)
    in
    outputUnderDir
        (NamedPath ("Test table output directory '" ++ path ++ "'") path)
        outputs
outputTables _ _ _ _ = pure ()

outputTransactions :: PrettyLevel -> String -> TransactionsOutputPath -> [TR.ScriptResults] -> IO ()
outputTransactions lvl cssSource TransactionsOutputPath {getTransactionsOutputPath = Just path} results =
    let outputs :: [(NamedPath, T.Text)]
        outputs = do
            TR.ScriptResults _ world (Just results) <- results
            (ScriptName scriptName, Right result) <- results
            let activeContracts = SS.activeContractsFromScriptResult result
                transView = SS.renderTransactionView lvl world activeContracts result
                transSource = TL.toStrict $ Blaze.renderHtml $ do
                    Blaze.style $ Blaze.preEscapedToHtml cssSource
                    transView
                outputFile = path </> ("transaction-" <> T.unpack scriptName <> ".html")
                outputFileName = "Test transaction output file '" <> outputFile <> "'"
            pure (NamedPath outputFileName outputFile, transSource)
    in
    outputUnderDir
        (NamedPath ("Test transaction output directory '" ++ path ++ "'") path)
        outputs
outputTransactions _ _ _ _ = pure ()

-- | The script service's response for each script, as JSON: the transactions with their
-- requesters and structured values, and for a failing script, its error.
outputTransactionsJson :: TransactionsOutputPath -> [TR.ScriptResults] -> IO ()
outputTransactionsJson TransactionsOutputPath {getTransactionsJsonOutputPath = Just path} results =
    let outputs :: [(NamedPath, T.Text)]
        outputs = do
            TR.ScriptResults _ _ (Just results) <- results
            (ScriptName scriptName, res) <- results
            response <- case res of
                Right result -> [SS.RunScriptResponseResponseResult result]
                Left (SSC.ScriptError err) -> [SS.RunScriptResponseResponseError err]
                Left _ -> []  -- no response from the script service
            let json = Aeson.Pretty.encodePretty $ Proto.JSONPB.toAesonValue $
                    SS.RunScriptResponse (Just response)
                outputFile = path </> ("transaction-" <> T.unpack scriptName <> ".json")
                outputFileName = "Test transaction JSON output file '" <> outputFile <> "'"
            pure (NamedPath outputFileName outputFile, TL.toStrict (TLE.decodeUtf8 json))
    in
    outputUnderDir
        (NamedPath ("Test transaction JSON output directory '" ++ path ++ "'") path)
        outputs
outputTransactionsJson _ _ = pure ()

-- We didn't get script results, so we use the diagnostics as the error message for each script.
failedTestOutput :: IdeState -> NormalizedFilePath -> Action [(ScriptName, Maybe T.Text)]
failedTestOutput h file = do
    scriptNames <- getScripts file
    diagnostics <- liftIO $ getDiagnostics h
    let errMsg = showDiagnostics diagnostics
    pure $ map (, Just errMsg) scriptNames


-- | Semantic styles for test output. Kept abstract rather than as raw SGR
-- codes so that alternative rendering backends (e.g. HTML for IDE output) can
-- be added later without touching the call sites.
data Style
  = Important  -- ^ Emphasis (bold).
  | Heading    -- ^ Section header (bold + underlined).
  | Failure    -- ^ Something went wrong (red).
  | Success    -- ^ Everything passed (green).

-- | ANSI SGR codes for a semantic style.
styleToSGR :: Style -> [SGR]
styleToSGR Important = [SetConsoleIntensity BoldIntensity]
styleToSGR Heading   = [SetUnderlining SingleUnderline, SetConsoleIntensity BoldIntensity]
styleToSGR Failure   = [SetColor Foreground Vivid Red]
styleToSGR Success   = [SetColor Foreground Vivid Green]

-- | Render a string with the given semantic styles, honoring the color
-- setting and taking care of resetting the styling afterwards.
renderColor :: UseColor -> [Style] -> String -> String
renderColor color styles s
  | getUseColor color = setSGRCode (concatMap styleToSGR styles) <> s <> setSGRCode []
  | otherwise = s

printTestSuiteBegin :: UseColor -> Maybe String -> IO ()
printTestSuiteBegin color mbIdentifier =
    whenJust mbIdentifier $ \identifier ->
      putStrLn $ renderColor color [Important] ("Running tests (" <> identifier <> ") ...")

printSummary :: UseColor -> Maybe String -> Maybe FilePath -> [ScriptTestResult] -> IO ()
printSummary color mbIdentifier mbProjectPath res =
  liftIO $ do
    let failedTests = [r | r@(_, _, Left _) <- res]
        nFailed = length failedTests
        nPassed = length res - nFailed
        nTotal = length res
        identifierSuffix = maybe "" (\ident -> " (" <> ident <> ")") mbIdentifier
        summaryHeading suffix = renderColor color [Heading] ("Test Summary" <> identifierSuffix) <> suffix

    -- Handle the "no tests found" case
    if nTotal == 0
      then putStrLn $ summaryHeading ": No tests found"
      else do
        let countLine
              | nFailed > 0 =
                  renderColor color [Failure] (show nFailed <> " failed")
                  <> ", " <> show nPassed <> " passed"
              | otherwise =
                  renderColor color [Success] (show nPassed <> " passed")

        -- Print combined header line
        putStrLn $ summaryHeading (": " <> countLine)

        -- When everything passed, list every test.
        when (nFailed == 0) $
            printScriptResults color mbProjectPath res

        -- When there are failures, list only the failing tests last (most
        -- visible). Passing tests are intentionally omitted to keep the focus
        -- on what needs attention, so label the list to make that clear.
        when (nFailed > 0) $ do
            putStrLn $ renderColor color [Important] "Failed tests (passing tests omitted):"
            printScriptResults color mbProjectPath failedTests

printScriptResults :: UseColor -> Maybe FilePath -> [ScriptTestResult] -> IO ()
printScriptResults color mbProjectPath results = do
    -- Group results by file/package
    let grouped = groupBy (\(loe1, _, _) (loe2, _, _) -> TR.localOrExternalName loe1 == TR.localOrExternalName loe2) results
    liftIO $ forM_ grouped $ \groupResults -> do
      -- Use short relative paths in test summary for readability.
      -- Note: makeRelative returns the absolute path unchanged if paths have different
      -- roots (e.g., different drives on Windows). This is acceptable as the absolute
      -- path is still a valid, clickable path in the output.
      let (loe, _, _) = head groupResults
      loeName <- case loe of
        TR.Local file _ -> do
          let absPath = fromNormalizedFilePath file
          let relativePath = maybe absPath (\projectPath -> makeRelative projectPath absPath) mbProjectPath
          pure $ T.pack relativePath
        TR.External _ -> pure $ TR.localOrExternalName loe
      let failedResults = [(name, err) | (_, ScriptName name, Left err) <- groupResults]
          passedResults = [(name, res) | (_, ScriptName name, Right res) <- groupResults]
          nFailed = length failedResults
          nPassed = length passedResults
      -- Print summary line for this file
      if nFailed > 0
        then do
          let failedNames = map fst failedResults
              testWord = if nFailed == 1 then "test" else "tests"
              failedText = renderColor color [Failure] "failed"
          if nFailed == 1
            then putStrLn $ T.unpack loeName <> ": 1 " <> testWord <> " " <> failedText <> ": " <> T.unpack (head failedNames)
            else do
              putStrLn $ T.unpack loeName <> ": " <> show nFailed <> " " <> testWord <> " " <> failedText
              forM_ failedNames $ \name ->
                putStrLn $ "  - " <> T.unpack name
        else do
          let testWord = if nPassed == 1 then "test" else "tests"
              passedText = renderColor color [Success] "passed"
          putStrLn $ T.unpack loeName <> ": " <> show nPassed <> " " <> testWord <> " " <> passedText


prettyErr :: PrettyLevel -> LF.Version -> SSC.Error -> DA.Pretty.Doc Pretty.SyntaxClass
prettyErr lvl lfVersion err = case err of
    SSC.BackendError berr ->
        DA.Pretty.string (show berr)
    SSC.ScriptError serr ->
        SS.prettyBriefScriptError
          lvl
          (LF.initWorld [] lfVersion)
          serr
    SSC.ExceptionError e -> DA.Pretty.string $ show e


toJUnit :: [(NormalizedFilePath, [(ScriptName, Maybe T.Text)])] -> XML.Element
toJUnit results =
    XML.node
        (XML.unqual "testsuites")
        ([ XML.Attr (XML.unqual "errors") "0"
           -- For now we only have successful tests and falures
         , XML.Attr (XML.unqual "failures") (show failures)
         , XML.Attr (XML.unqual "tests") (show tests)
         ],
         map handleFile results)
    where
        tests = length $ concatMap snd results
        failures = length $ concatMap (mapMaybe snd . snd) results
        handleFile :: (NormalizedFilePath, [(ScriptName, Maybe T.Text)]) -> XML.Element
        handleFile (f, res) =
            XML.node
                (XML.unqual "testsuite")
                ([ XML.Attr (XML.unqual "name") (fromNormalizedFilePath f)
                 , XML.Attr (XML.unqual "tests") (show $ length res)
                 ],
                 map (handleScript f) res)
        handleScript :: NormalizedFilePath -> (ScriptName, Maybe T.Text) -> XML.Element
        handleScript f (ScriptName scriptName, mbErr) =
            XML.node
                (XML.unqual "testcase")
                ([ XML.Attr (XML.unqual "name") (T.unpack scriptName)
                 , XML.Attr (XML.unqual "classname") (fromNormalizedFilePath f)
                 ],
                 maybe [] (\err -> [XML.node (XML.unqual "failure") (T.unpack err)]) mbErr
                )
