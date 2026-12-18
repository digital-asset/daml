-- Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
-- SPDX-License-Identifier: Apache-2.0
module DA.Daml.SdkIntegrationTests.Tests (main) where

{- HLINT ignore "locateRunfiles/package_app" -}

import Control.Lens
import Control.Monad
import qualified Data.Aeson as Aeson
import Data.Aeson.Lens
import Data.List.Extra
import Data.Maybe (maybeToList, isJust, fromJust)
import qualified Data.Text as T
import qualified Data.Text.Encoding as T
import qualified Data.Vector as Vector
import Network.HTTP.Client
import Network.HTTP.Types
import Network.Socket.Extended
import System.Directory.Extra
import System.Environment.Blank
import System.FilePath
import System.IO.Extra
import System.Info.Extra
import System.Process
import Test.Tasty
import Test.Tasty.HUnit

import DA.Bazel.Runfiles
import DA.Daml.SdkIntegrationTests.Utils
import DA.Test.Process (callCommandIn, callCommandFailingIn, callCommandSilent, callCommandSilentIn, subprocessEnv)
import DA.Test.Util
import DA.PortFile
import ComponentVersion (ComponentVersioned, componentVersionString, withComponentVersions)

main :: IO ()
main = withComponentVersions $ do
    pnpm : args <- getArgs
    withTempDir $ \tmpDir -> do
        createDirectory $ tmpDir </> "dpm"
        oldPath <- getSearchPath
        javaRlocFile <- locateRunfiles (mainWorkspace </> "java_rlocation_path.txt")
        javaRlocPath <- head . lines <$> readFile' javaRlocFile
        javaPath <- locateRunfiles javaRlocPath
        pythonRlocFile <- locateRunfiles (mainWorkspace </> "python_rlocation_path.txt")
        pythonRlocPath <- head . lines <$> readFile' pythonRlocFile
        pythonPath <- locateRunfiles pythonRlocPath
        pnpmPath <- takeDirectory <$> locateRunfiles (mainWorkspace </> pnpm)
        mbPtyWrapperDir <- if isWindows
            then pure Nothing
            else Just . takeDirectory <$> locateRunfiles (mainWorkspace </> "bazel/common/pty-wrapper.sh")
        limitJvmMemory defaultJvmMemoryLimits
        withArgs args (withEnv
            [ ("PATH", Just $ intercalate [searchPathSeparator] $ concat
                [ [javaPath, pythonPath, pnpmPath]
                , maybeToList mbPtyWrapperDir
                , oldPath
                ])
            , ("TASTY_NUM_THREADS", Just "2")
            ] $ defaultMain (tests tmpDir))



hardcodedToken :: String -> T.Text
hardcodedToken alice = tokenFor (T.pack alice)

authorizationHeaders :: String -> RequestHeaders
authorizationHeaders alice = [("Authorization", "Bearer " <> T.encodeUtf8 (hardcodedToken alice))]

withDamlServiceIn :: FilePath -> String -> [String] -> (ProcessHandle -> IO a) -> IO a
withDamlServiceIn path command args act = withDevNull $ \devNull -> do
    let proc' = (shell $ unwords $ ["dpm", command] <> args)
          { std_out = UseHandle devNull
          , std_in = CreatePipe
          , cwd = Just path
          , create_group = True
          }
    withCreateProcess proc' $ \_ _ _ ph -> do
        r <- act ph
        -- DPM runs sandbox via the jar directly, which doesn't stop when stdin is closed
        interruptProcessGroupOf ph
        pure r

data DamlStartResource = DamlStartResource
    { projDir :: FilePath
    , tmpDir :: FilePath
    , packageRef :: String
    , alice :: String
    , aliceHeaders :: RequestHeaders
    , stop :: IO ()
    , sandboxPort :: PortNumber
    , jsonApiPort :: PortNumber
    }

writeStartProject :: ComponentVersioned => FilePath -> String -> IO ()
writeStartProject projDir packageName = do
    createDirectoryIfMissing True (projDir </> "daml")
    let scriptOutputFile = "script-output.json"
    writeFileUTF8 (projDir </> "daml.yaml") $
        unlines
            [ "sdk-version: " <> componentVersionString
            , "name: " <> packageName
            , "version: \"1.0\""
            , "source: daml"
            , "dependencies:"
            , "  - daml-prim"
            , "  - daml-stdlib"
            , "  - daml-script"
            -- TODO(#14706): remove build-options once the default major version is 2
            , "init-script: Main:init"
            , "script-options:"
            , "  - --output-file"
            , "  - " <> scriptOutputFile
            , "codegen:"
            , "  js:"
            , "    output-directory: ui/daml.js"
            , "    npm-scope: daml.js"
            , "  java:"
            , "    output-directory: ui/java"
            , "build-options:"
            , "- --target=2.1"
            ]
    writeFileUTF8 (projDir </> "daml/Main.daml") $
        unlines
            [ "module Main where"
            , "import Daml.Script"
            , "template T with p : Party where signatory p"
            , "init : Script Party"
            , "init = do"
            , "  alice <- allocatePartyByHint (PartyIdHint \"Alice\")"
            , "  aliceId <- validateUserId \"alice\""
            , "  aliceUser <- createUser (User aliceId (Some alice)) [CanActAs alice]"
            , "  alice `submit` createCmd (T alice)"
            , "  pure alice"
            , "test : Int -> Script (Int, Int)"
            , "test x = pure (x, x + 1)"
            ]

-- DPM doesn't have dpm start, so instead we'll use `dpm build`, `dpm sandbox --dar`, `dpm codegen` and `dpm script` to replicate the workflow
-- If dpm ever adds `start`, we can replace this logic
dpmStart :: ComponentVersioned => FilePath -> IO DamlStartResource
dpmStart tmpDir = do
    let projDir = tmpDir </> "dpm-integration-tests"
    let packageName = "dpm-integration-tests"
    writeStartProject projDir packageName
    ports <- sandboxPorts
    jsonApiPort <- getFreePort
    env <- subprocessEnv []
    callCommandSilentIn projDir "dpm build"
    callCommandSilentIn projDir "dpm codegen-js"
    callCommandSilentIn projDir "dpm codegen-java"
    let portFile = "port-file.json"
    let sandboxProc =
            (shell $ unwords
                [ "dpm sandbox"
                , "--ledger-api-port", show $ ledger ports
                , "--admin-api-port", show $ admin ports
                , "--sequencer-public-port", show $ sequencerPublic ports
                , "--sequencer-admin-port", show $ sequencerAdmin ports
                , "--mediator-admin-port", show $ mediatorAdmin ports
                , "--json-api-port", show jsonApiPort
                , "--canton-port-file", portFile
                , "--dar", "./.daml/dist/" <> packageName <> "-1.0.dar"
                ]
            ) {std_in = CreatePipe, std_out = CreatePipe, cwd = Just projDir, create_group = True, env = Just env}
    (Just _, Just _, _, sandboxPh) <- createProcess sandboxProc
    _ <- readPortFileWith decodeCantonSandboxPort sandboxPh maxRetries (projDir </> portFile)
    let scriptOutputFile = "script-output.json"
    callCommandSilentIn projDir $ unwords
      ["dpm", "script"
      , "--dar", "./.daml/dist/" <> packageName <> "-1.0.dar"
      , "--script-name", "Main:init"
      , "--output-file", scriptOutputFile
      , "--ledger-host", "localhost"
      , "--ledger-port", show $ ledger ports
      ]
    scriptOutput <- readFile (projDir </> scriptOutputFile)
    let alice = (read scriptOutput :: String)
    pure $
        DamlStartResource
            { projDir = projDir
            , tmpDir = tmpDir
            , packageRef = "#" <> packageName
            , sandboxPort = ledger ports
            , jsonApiPort = jsonApiPort
            , alice = alice
            , aliceHeaders = authorizationHeaders "alice"
            , stop = interruptProcessGroupOf sandboxPh
            }


tests :: ComponentVersioned => FilePath -> TestTree
tests tmpDir =
  sequentialTestGroup
    "Integration tests"
    AllFinish
    [ withDpmSdkResource $ \_ ->
        testGroup
          "DPM"
          [ testCase "dpm version" $
              callCommandSilentIn tmpDir "dpm version"
          , testCase "dpm --help" $
              callCommandSilentIn tmpDir "dpm --help"
          , testCase "dpm new --list" $
              callCommandSilentIn tmpDir "dpm new --list"
          , packagingTests tmpDir
          , withResource (dpmStart (tmpDir </> "sandbox-canton-1")) stop damlStartTests
          , cleanTests $ tmpDir </> "clean"
          , templateTests
          , codegenTests $ tmpDir </> "codegen"
          , cantonTests
          ]
    ]

-- Most of the packaging tests are in the a separate test suite in
-- //compiler/damlc/tests:packaging. This only has a couple of
-- integration tests.
packagingTests :: ComponentVersioned => FilePath -> TestTree
packagingTests tmpDir =
    testGroup
        "packaging"
        [ testCase "Build Daml script example" $ do
              let projDir = tmpDir </> "script-example"
              callCommandSilent $ unwords ["dpm", "new", projDir, "--template=script-example"]
              callCommandSilentIn projDir $ unwords ["dpm", "build"]
              let dar = projDir </> ".daml/dist/script-example-0.0.1.dar"
              assertFileExists dar
        -- TODO: re-enable this test when the script-example template no longer specifies 1.15
        {- , testCase "Build Daml script example with LF version 1.dev" $ do
              let projDir = tmpDir </> "script-example1"
              callCommandSilent $ unwords ["daml", "new", projDir, "--template=script-example"]
              callCommandSilentIn projDir "daml build --target 1.dev"
              let dar = projDir </> ".daml/dist/script-example-0.0.1.dar"
              assertFileExists dar -}
        , testCase "Package depending on daml-script can use data-dependencies" $ do
              callCommandSilent $ unwords ["dpm", "new", "--template=skeleton-single-package", tmpDir </> "data-dependency"]
              callCommandSilentIn (tmpDir </> "data-dependency") $ unwords ["dpm", "build", "-o", "data-dependency.dar"]
              createDirectoryIfMissing True (tmpDir </> "proj")
              writeFileUTF8 (tmpDir </> "proj" </> "daml.yaml") $
                  unlines
                      [ "sdk-version: " <> componentVersionString
                      , "name: proj"
                      , "version: 0.0.1"
                      , "source: ."
                      , "dependencies: [daml-prim, daml-stdlib, daml-script]"
                      , "data-dependencies: [" <>
                        show (tmpDir </> "data-dependency" </> "data-dependency.dar") <>
                        "]"
                      ]
              writeFileUTF8 (tmpDir </> "proj" </> "A.daml") $
                  unlines
                      [ "module A where"
                      , "import Daml.Script"
                      , "import Main"
                      , "f = setup >> allocateParty \"foobar\""
          -- This also checks that we get the same Script type within an SDK version.
                      ]
              callCommandSilentIn (tmpDir </> "proj") $ unwords ["dpm", "build"]
        , testCase "Unused dependency from daml-libs" $ do
              createDirectoryIfMissing True (tmpDir </> "unused-daml-libs")
              writeFileUTF8 (tmpDir </> "unused-daml-libs" </> "daml.yaml") $
                  unlines
                      [ "sdk-version: " <> componentVersionString
                      , "name: unused-daml-lib"
                      , "version: 0.0.1"
                      , "source: ."
                      , "dependencies: [daml-prim, daml-stdlib, daml-script]"
                      ]
              writeFileUTF8 (tmpDir </> "unused-daml-libs" </> "A.daml") "module A where"
              (_out, err) <- callCommandIn (tmpDir </> "unused-daml-libs") $ unwords ["dpm", "build"]
              assertBool ("Warning not found in\n" <> err) $
                "The following dependencies are not used:\n" `isInfixOf` err
                  && "(daml-script, " `isInfixOf` err
        , testCase "Unused data-dependency" $ do
              createDirectoryIfMissing True (tmpDir </> "unused-data-dependency-aux")
              writeFileUTF8 (tmpDir </> "unused-data-dependency-aux" </> "daml.yaml") $
                  unlines
                      [ "sdk-version: " <> componentVersionString
                      , "name: unused-data-dependency-aux"
                      , "version: 0.0.1"
                      , "source: ."
                      , "dependencies: [daml-prim, daml-stdlib]"
                      ]
              writeFileUTF8 (tmpDir </> "unused-data-dependency-aux" </> "A.daml") "module A where"
              createDirectoryIfMissing True (tmpDir </> "unused-data-dependency")
              writeFileUTF8 (tmpDir </> "unused-data-dependency" </> "daml.yaml") $
                  unlines
                      [ "sdk-version: " <> componentVersionString
                      , "name: unused-data-dependency"
                      , "version: 0.0.1"
                      , "source: ."
                      , "dependencies: [daml-prim, daml-stdlib]"
                      , "data-dependencies: [../unused-data-dependency-aux/.daml/dist/unused-data-dependency-aux-0.0.1.dar]"
                      ]
              writeFileUTF8 (tmpDir </> "unused-data-dependency" </> "A.daml") "module A where"
              callCommandSilentIn (tmpDir </> "unused-data-dependency-aux") $ unwords ["dpm", "build"]
              (_out, err) <- callCommandIn (tmpDir </> "unused-data-dependency") $ unwords ["dpm", "build"]
              assertBool ("Warning not found in\n" <> err) $
                "The following dependencies are not used:\n" `isInfixOf` err
                  && "(unused-data-dependency-aux, 0.0.1)" `isInfixOf` err
        , testCase "Depend on upgrading package" $ do
              createDirectoryIfMissing True (tmpDir </> "dep-on-upgrading-v1")
              writeFileUTF8 (tmpDir </> "dep-on-upgrading-v1" </> "daml.yaml") $
                  unlines
                      [ "sdk-version: " <> componentVersionString
                      , "name: dep-on-upgrading"
                      , "version: 0.0.1"
                      , "source: ."
                      , "dependencies: [daml-prim, daml-stdlib]"
                      ]
              writeFileUTF8 (tmpDir </> "dep-on-upgrading-v1" </> "A.daml") "module A where"
              createDirectoryIfMissing True (tmpDir </> "dep-on-upgrading-v2")
              writeFileUTF8 (tmpDir </> "dep-on-upgrading-v2" </> "daml.yaml") $
                  unlines
                      [ "sdk-version: " <> componentVersionString
                      , "name: dep-on-upgrading"
                      , "version: 0.0.2"
                      , "source: ."
                      , "module-prefixes:"
                      , "  dep-on-upgrading-0.0.1: V1"
                      , "upgrades: ../dep-on-upgrading-v1/.daml/dist/dep-on-upgrading-0.0.1.dar"
                      , "dependencies: [daml-prim, daml-stdlib]"
                      , "data-dependencies: [../dep-on-upgrading-v1/.daml/dist/dep-on-upgrading-0.0.1.dar]"
                      ]
              -- Need to import the module for it to be used
              writeFileUTF8 (tmpDir </> "dep-on-upgrading-v2" </> "A.daml") "module A where\nimport V1.A ()"
              callCommandSilentIn (tmpDir </> "dep-on-upgrading-v1") $ unwords ["dpm", "build"]
              (_out, err) <- callCommandFailingIn (tmpDir </> "dep-on-upgrading-v2") $ unwords ["dpm", "build"]
              assertBool ("Error not found in\n" <> err) $
                "Please remove the package " `isInfixOf` err
                  && "(dep-on-upgrading, 0.0.1)" `isInfixOf` err
        , testCase "Depends on daml-script when defining template" $ do
              createDirectoryIfMissing True (tmpDir </> "template-depend-on-script")
              writeFileUTF8 (tmpDir </> "template-depend-on-script" </> "daml.yaml") $
                  unlines
                      [ "sdk-version: " <> componentVersionString
                      , "name: template-depend-on-script"
                      , "version: 0.0.1"
                      , "source: ."
                      , "dependencies: [daml-prim, daml-stdlib, daml-script]"
                      ]
              writeFileUTF8 (tmpDir </> "template-depend-on-script" </> "A.daml") $
                  unlines
                      [ "module A where"
                      , "import Daml.Script"
                      , "template Name with p : Party where signatory p"
                      ]
              (_out, err) <- callCommandIn (tmpDir </> "template-depend-on-script") $ unwords ["dpm", "build"]
              assertBool ("Warning not found in\n" <> err) $
                "This package defines templates or interfaces, and depends on daml-script." `isInfixOf` err
                  && "(daml-script, " `isInfixOf` err
        , disallowedUtilityTest
              "Package with templates cannot be utility"
              "utility-with-templates"
              "template"
              "template Name with p : Party where signatory p"
        , disallowedUtilityTest
              "Package with interfaces cannot be utility"
              "utility-with-interfaces"
              "interface"
              $ unlines
                  [ "data View = View {}"
                  , "interface MyInterface where"
                  , "  viewtype View"
                  ]
        , disallowedUtilityTest
              "Package with exceptions cannot be utility"
              "utility-with-exceptions"
              "exception"
              "exception E with m : Text where message m"
        , testCase "Allowed definitions in forced utility package compile" $ do
              createDirectoryIfMissing True (tmpDir </> "allowed-util-defs")
              writeFileUTF8 (tmpDir </> "allowed-util-defs" </> "daml.yaml") $
                  unlines
                      [ "sdk-version: " <> componentVersionString
                      , "name: allowed-util-defs"
                      , "version: 0.0.1"
                      , "source: ."
                      , "build-options: [--force-utility-package=yes]"
                      , "dependencies: [daml-prim, daml-stdlib, daml-script]"
                      ]
              writeFileUTF8 (tmpDir </> "allowed-util-defs" </> "A.daml") $
                  unlines
                      [ "module A where"
                      , "import Daml.Script"
                      , -- Regular data types are permitted, but automatically made unserializable by the flag
                        "data MyData = MyData with a : Int"
                      , -- top level definitions are permitted, including scripts
                        "myVal : Int"
                      , "myVal = 3"
                      , "myScript : Script ()"
                      , "myScript = pure ()"
                      , -- non-serializable data types are permitted, naturally
                        "data MyFunc = MyFunc with f : Int -> Int"
                      ]
              callCommandSilentIn (tmpDir </> "allowed-util-defs") $ unwords ["dpm", "build"]
        , testCase "explicit-serializable and force-utility-package cannot be combined" $ do
              createDirectoryIfMissing True (tmpDir </> "explicit-serializable-and-force-util")
              writeFileUTF8 (tmpDir </> "explicit-serializable-and-force-util" </> "daml.yaml") $
                  unlines
                      [ "sdk-version: " <> componentVersionString
                      , "name: explicit-serializable-and-force-util"
                      , "version: 0.0.1"
                      , "source: ."
                      , "build-options: [--explicit-serializable=yes, --force-utility-package=yes]"
                      , "dependencies: [daml-prim, daml-stdlib]"
                      ]
              writeFileUTF8 (tmpDir </> "explicit-serializable-and-force-util" </> "A.daml") "module A where\n"
              (_out, err) <- callCommandFailingIn (tmpDir </> "explicit-serializable-and-force-util") "dpm build"
              assertBool ("Error not found in\n" <> err) $
                  "--explicit-serializable=yes cannot be combined with --force-utility-package=yes" `isInfixOf` err
        , testCase "Allows object style dependencies when resolved by DPM" $ do
              let projDir = tmpDir </> "object-style-deps"
              callCommandSilent $ unwords ["dpm", "new", projDir, "--template=multi-package-example"]
              -- Replace the main dependency on interfaces with object style
              let mainDamlYamlPath = projDir </> "main" </>"daml.yaml"
              mainDamlYamlContent <- readFileUTF8' mainDamlYamlPath
              let mainDamlYamlContentUpdated =
                    unlines $ flip map (lines mainDamlYamlContent) $ \case
                        "- ../interfaces/.daml/dist/multi-package-example-interfaces-1.0.0.dar" ->
                          "- value: ../interfaces/.daml/dist/multi-package-example-interfaces-1.0.0.dar"
                        line -> line
              writeFileUTF8 mainDamlYamlPath mainDamlYamlContentUpdated
              callCommandSilentIn projDir $ unwords ["dpm", "build"]
              let dar = projDir </> "main/.daml/dist/object-style-deps-main-1.0.0.dar"
              assertFileExists dar
              
        ]
    where
        disallowedUtilityTest name dirName errName content = do
            testCase name $ do
                createDirectoryIfMissing True (tmpDir </> dirName)
                writeFileUTF8 (tmpDir </> dirName </> "daml.yaml") $
                    unlines
                        [ "sdk-version: " <> componentVersionString
                        , "name: " <> dirName
                        , "version: 0.0.1"
                        , "source: ."
                        , "build-options: [--force-utility-package=yes, --enable-interfaces=yes]"
                        , "dependencies: [daml-prim, daml-stdlib]"
                        ]
                writeFileUTF8 (tmpDir </> dirName </> "A.daml") $
                    "module A where\n" <> content
                (_out, err) <- callCommandFailingIn (tmpDir </> dirName) $ unwords ["dpm", "build"]
                assertBool ("Error not found in\n" <> err) $
                    ("No " <> errName <> " definitions permitted in forced utility packages (Module A)") `isInfixOf` err

-- We are trying to run as many tests with the same `daml start` process as possible to save time.
damlStartTests :: ComponentVersioned => IO DamlStartResource -> TestTree
damlStartTests getDamlStart =
    -- We use testCaseSteps to make sure each of these tests runs in sequence, not in parallel.
    testCaseSteps "dpm start" $ \step -> do
        let subtest :: forall t. String -> IO t -> IO t
            subtest m p = step m >> p
        subtest "sandbox and json-api come up" $ do
            DamlStartResource {jsonApiPort, alice, aliceHeaders, packageRef} <- getDamlStart
            manager <- newManager defaultManagerSettings
            initialRequest <-
                parseRequest $ "http://localhost:" <> show jsonApiPort <> "/v2/commands/submit-and-wait"
            let createRequest =
                    initialRequest
                        { method = "POST"
                        , requestHeaders = aliceHeaders
                        , requestBody =
                            RequestBodyLBS $
                            Aeson.encode $
                            Aeson.object [
                              "userId"    Aeson..= ("alice" :: T.Text),
                              "commandId" Aeson..= ("example-app-create" :: T.Text),
                              "actAs"     Aeson..= [alice],
                              "commands"  Aeson..= [
                                Aeson.object [
                                  "CreateCommand" Aeson..= Aeson.object [
                                    "templateId"      Aeson..= (packageRef ++ ":Main:T"),
                                    "createArguments" Aeson..= Aeson.object [
                                      "p" Aeson..= alice
                                    ]
                                  ]
                                ]
                              ]
                            ]
                        }
            createResponse <- httpLbs createRequest manager
            statusCode (responseStatus createResponse) @?= 200
        subtest "dpm start invokes codegen" $ do
            DamlStartResource {projDir} <- getDamlStart
            didGenerateJsCode <- doesFileExist (projDir </> "ui" </> "daml.js" </> "dpm-integration-tests-1.0" </> "package.json")
            didGenerateJavaCode <- doesFileExist (projDir </> "ui" </> "java" </> "da" </> "internal" </> "template" </> "Archive.java")
            didGenerateJsCode @?= True
            didGenerateJavaCode @?= True
        subtest "Run init-script" $ do
            DamlStartResource {jsonApiPort, aliceHeaders, packageRef} <- getDamlStart
            ledgerEndRequest <- parseRequest $ "http://localhost:" <> show jsonApiPort <> "/v2/state/ledger-end"
            manager <- newManager defaultManagerSettings
            queryResponse <- httpLbs ledgerEndRequest manager
            statusCode (responseStatus queryResponse) @?= 200
            let (offset :: Int) = fromJust $ preview (key "offset" . _Integral) (responseBody queryResponse)

            secondRequest <- parseRequest $ "http://localhost:" <> show jsonApiPort <> "/v2/state/active-contracts"
            let queryRequest = secondRequest
                    { method = "POST"
                    , requestHeaders = aliceHeaders
                    , requestBody =
                        RequestBodyLBS $
                        Aeson.encode $
                        Aeson.object [
                        "verbose"        Aeson..= False,
                        "eventFormat"    Aeson..= Aeson.Null,
                        "activeAtOffset" Aeson..= offset,
                        "eventFormat" Aeson..= Aeson.object [
                          "filtersByParty" Aeson..= Aeson.object [],
                          "filtersForAnyParty" Aeson..= Aeson.object [
                            "cumulative" Aeson..= [
                              Aeson.object [
                                "identifierFilter" Aeson..= Aeson.object [
                                  "TemplateFilter" Aeson..= Aeson.object [
                                    "value" Aeson..= Aeson.object [
                                      "templateId" Aeson..= (packageRef ++ ":Main:T"),
                                      "includeCreatedEventBlob" Aeson..= True
                                    ]
                                  ]
                                ]
                              ]
                            ]
                          ]
                        ]
                      ]
                    }

            queryResponse <- httpLbs queryRequest manager
            assertEqual (show $ responseBody queryResponse) (statusCode $ responseStatus queryResponse) 200
            preview (_Array . to Vector.length) (responseBody queryResponse) @?= Just 2
        subtest "Daml Script --input-file and --output-file" $ do
            DamlStartResource {projDir, sandboxPort} <- getDamlStart
            let dar = projDir </> ".daml" </> "dist" </> "dpm-integration-tests-1.0.dar"
            writeFileUTF8 (projDir </> "input.json") "0"
            callCommandSilentIn projDir $ unwords
                [ "dpm", "script"
                , "--dar " <> dar <> " --script-name Main:test"
                , "--input-file input.json --output-file output.json"
                , "--ledger-host localhost --ledger-port " <> show sandboxPort
                ]
            contents <- readFileUTF8 (projDir </> "output.json")
            lines contents @?= ["{", "  \"_1\": 0,", "  \"_2\": 1", "}"]

-- | Ensure that daml clean removes precisely the files created by daml build.
cleanTests :: FilePath -> TestTree
cleanTests baseDir = testGroup "dpm clean"
    [ cleanTestFor "skeleton-single-package"
    , cleanTestFor "quickstart-java"
    ]
    where
        cleanTestFor :: String -> TestTree
        cleanTestFor templateName =
            testCase ("dpm clean test for " <> templateName <> " template") $ do
                createDirectoryIfMissing True baseDir
                let projectDir = baseDir </> ("proj-" <> templateName)
                callCommandSilentIn baseDir $ unwords ["dpm", "new", projectDir, "--template", templateName]
                filesAtStart <- sort <$> listFilesRecursive projectDir
                callCommandSilentIn projectDir $ unwords ["dpm", "build"]
                callCommandSilentIn projectDir $ unwords ["dpm", "clean"]
                filesAtEnd <- sort <$> listFilesRecursive projectDir
                when (filesAtStart /= filesAtEnd) $ fail $ unlines
                    [ "dpm clean did not remove all files produced by dpm build."
                    , ""
                    , "    files at start:"
                    , unlines (map ("       "++) filesAtStart)
                    , "    files at end:"
                    , unlines (map ("       "++) filesAtEnd)
                    ]

templateTests :: TestTree
templateTests = testGroup "templates" $
    [ testCase name $ do
        withTempDir $ \tmpDir -> do
            let dir = tmpDir </> "foobar"
            callCommandSilentIn tmpDir $ unwords ["dpm", "new", dir, "--template", name]
            callCommandSilentIn dir $ unwords ["dpm", "build"]
    | name <- templateNames
    ] <>
    [ testCase name $ do
        withTempDir $ \tmpDir -> do
            let dir = tmpDir </> "foobar"
            callCommandSilentIn tmpDir $ unwords ["dpm", "new", dir, "--template", name]
            callCommandSilentIn dir $ unwords ["dpm", "build", "--all"]
    | name <- multipackageTemplateNames
    ]
  -- NOTE (MK) We might want to autogenerate this list at some point but for now
  -- this should be good enough.
  where
    templateNames =
      [ "daml-intro-choices"
      , "daml-intro-compose"
      , "daml-intro-constraints"
      , "daml-intro-contracts"
      , "daml-intro-daml-scripts"
      , "daml-intro-data"
      , "daml-intro-functional"
      , "daml-intro-parties"
      , "daml-patterns"
      , "quickstart-java"
      , "script-example"
      , "skeleton-single-package"
      ]
    multipackageTemplateNames =
      [ "daml-intro-test"
      , "multi-package-example"
      , "upgrades-example"
      , "skeleton"
      , "upgrades-example"
      ]

-- | Check we can generate language bindings.
codegenTests :: FilePath -> TestTree
codegenTests codegenDir = testGroup "dpm codegen" (
    [ codegenTestFor "java" Nothing
    ] ++
    -- The '@daml/types' NPM package is not available on Windows which
    -- is required by 'daml2js'.
    [ codegenTestFor "js" Nothing | not isWindows ]
    )
    where
        codegenTestFor :: String -> Maybe String -> TestTree
        codegenTestFor lang namespace =
            testCase lang $ do
                createDirectoryIfMissing True codegenDir
                let projectDir = codegenDir </> ("proj-" ++ lang)
                callCommandSilentIn codegenDir $ unwords ["dpm", "new", projectDir, "--template=skeleton-single-package"]
                callCommandSilentIn projectDir $ unwords ["dpm", "build"]
                let darFile = projectDir </> ".daml/dist/proj-" ++ lang ++ "-0.0.1.dar"
                    outDir  = projectDir </> "generated" </> lang
                when (lang == "js") $ do
                    let workspaces = Workspaces [makeRelative codegenDir outDir]
                    setupPnpmEnv codegenDir workspaces [DamlTypes]
                let codegenCommand = ["dpm", "codegen-" <> lang]
                callCommandSilentIn projectDir $
                    unwords $ codegenCommand <>
                            [ darFile ++ maybe "" ("=" ++) namespace
                            , "-o", outDir]
                contents <- listDirectory (projectDir </> outDir)
                assertBool "bindings were written" (not $ null contents)

cantonTests :: TestTree
cantonTests = testGroup "dpm sandbox"
    [ testCaseSteps "Can start Canton sandbox and run script" $ \step -> withTempDir $ \dir -> do
        step "Creating package"
        callCommandSilentIn dir $ unwords ["dpm", "new", "skeleton", "--template=skeleton-single-package"]
        step "Building package"
        callCommandSilentIn (dir </> "skeleton") $ unwords ["dpm", "build"]
        step "Finding free ports"
        ledgerApiPort <- getFreePort
        adminApiPort <- getFreePort
        sequencerPublicApiPort <- getFreePort
        sequencerAdminApiPort <- getFreePort
        mediatorAdminApiPort <- getFreePort
        jsonApiPort <- getFreePort
        step "Staring Canton sandbox"
        let portFile = dir </> "canton-portfile.json"
            flags =
                [ "--ledger-api-port", show ledgerApiPort
                , "--admin-api-port", show adminApiPort
                , "--sequencer-public-port", show sequencerPublicApiPort
                , "--sequencer-admin-port", show sequencerAdminApiPort
                , "--mediator-admin-port", show mediatorAdminApiPort
                , "--json-api-port", show jsonApiPort
                , "--canton-port-file", portFile
                , "--dar", ".daml/dist/skeleton-0.0.1.dar"
                ]
        withDamlServiceIn (dir </> "skeleton") "sandbox" flags $ \ ph -> do
            -- wait for port file to be written
            _ <- readPortFileWith decodeCantonSandboxPort ph maxRetries portFile
            step "Running script"
            callCommandSilentIn (dir </> "skeleton") $ unwords
                [ "dpm", "script"
                , "--dar", ".daml/dist/skeleton-0.0.1.dar"
                , "--script-name Main:setup"
                , "--ledger-host=localhost", "--ledger-port=" <> show ledgerApiPort
                ]
            step "Start canton-console"
            env <- getEnvironment
            let cmd = unwords
                    [ "dpm", "canton-console"
                    , "--port", show ledgerApiPort
                    , "--admin-api-port", show adminApiPort
                    , "--sequencer-public-port", show sequencerPublicApiPort
                    , "--sequencer-admin-port", show sequencerAdminApiPort
                    ]
                -- PTY wrapper needed on Mac and Linux because of this Ammonite issue:
                --    https://github.com/com-lihaoyi/Ammonite/issues/276
                -- Also, we need to set TERM to something, otherwise tput complains and crashes Ammonite.
                wrappedCmd
                    | isWindows = cmd
                    | otherwise = "pty-wrapper.sh " <> cmd
                input =
                    [ "sandbox.health.is_running"
                    , "local.health.is_running"
                    , "exit" -- This "exit" is necessary on Linux, otherwise the REPL expects more input.
                    ]
                env' | isWindows || isJust (lookup "TERM" env) = Nothing
                    | otherwise = Just (("TERM", "xterm-256color") : env)
                proc' = (shell wrappedCmd) { cwd = Just dir, env = env' }
            output <- readCreateProcess proc' (unlines input)
            let outputLines = lines output
            -- NOTE (Sofia): We use `isInfixOf` extensively because
            --   the REPL output is full of color codes.
            res0 <- case find (isInfixOf "res0") outputLines of
                      Just res0 -> pure res0
                      _ -> fail output
            assertBool "sandbox participant is not running" ("true" `isInfixOf` res0)
            Just res1 <- pure (find (isInfixOf "res1") outputLines)
            assertBool "local domain is not running" ("true" `isInfixOf` res1)

    ]
