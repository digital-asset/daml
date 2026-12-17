-- Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
-- SPDX-License-Identifier: Apache-2.0

-- | Run a dpm command in a directory of our choosing.
module DA.Cli.Damlc.Dpm
    ( packageEnvironmentVariables
    , projectEnvironmentVariables
    , runDpm
    , runDpmWithout
    , installPackage
    ) where

import DA.Daml.Project.Consts (packagePathEnvVar, projectPathEnvVar)
import Control.Monad (void)
import qualified Data.ByteString.Lazy as BSL
import qualified Data.Text as T
import Data.Text.Encoding (decodeUtf8With)
import Data.Text.Encoding.Error (lenientDecode)
import System.Environment (getEnv, getEnvironment)
import System.Exit (ExitCode (..))
import System.Process.Typed (nullStream, proc, readProcess, setEnv, setStdin, setWorkingDir)

-- | The variables that name the caller's package, which a damlc or dpm that
-- works in another directory repopulates from that directory.
packageEnvironmentVariables :: [String]
packageEnvironmentVariables =
    [ projectPathEnvVar
    , packagePathEnvVar
    , "DAML_SDK_VERSION"
    , "DAML_SDK"
    , "DPM_SDK_VERSION"
    ]

projectEnvironmentVariables :: [String]
projectEnvironmentVariables = packageEnvironmentVariables <> ["DPM_RESOLUTION_FILE"]

-- | Run dpm in @directory@, so that it resolves the project there. Fails with
-- what the command wrote.
runDpm :: FilePath -> [String] -> IO (Either String String)
runDpm = runDpmWithout projectEnvironmentVariables

-- | Run dpm in @directory@ without @cleared@ in its environment.
runDpmWithout :: [String] -> FilePath -> [String] -> IO (Either String String)
runDpmWithout cleared directory arguments = do
    dpm <- getEnv "DPM_BIN_PATH"
    inherited <- getEnvironment
    let environment =
            [ binding
            | binding@(name, _) <- inherited
            , name `notElem` cleared
            ]
    (exit, out, err) <-
        readProcess
            . setWorkingDir directory
            . setEnv environment
            . setStdin nullStream
            $ proc dpm arguments
    pure $ case exit of
        ExitSuccess -> Right (text out <> text err)
        _ -> Left (text err)
  where
    text = T.unpack . decodeUtf8With lenientDecode . BSL.toStrict

-- | Install the SDK and the components the project in @directory@ names,
-- without @cleared@ in the environment of dpm.
installPackage :: [String] -> FilePath -> IO (Either String ())
installPackage cleared directory =
    fmap void (runDpmWithout cleared directory ["install", "package"])
