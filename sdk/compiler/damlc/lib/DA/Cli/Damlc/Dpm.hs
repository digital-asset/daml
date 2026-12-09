-- Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
-- SPDX-License-Identifier: Apache-2.0

-- | Run a dpm command in a directory of our choosing.
module DA.Cli.Damlc.Dpm
    ( projectEnvironmentVariables
    , runDpm
    , installPackage
    ) where

import DA.Daml.Project.Consts (packagePathEnvVar, projectPathEnvVar)
import Control.Monad (void)
import System.Environment (getEnv, getEnvironment)
import System.Exit (ExitCode (..))
import System.Process (CreateProcess (..), proc, readCreateProcessWithExitCode)

-- | The variables that a dpm this process runs must not inherit.
projectEnvironmentVariables :: [String]
projectEnvironmentVariables =
    [ projectPathEnvVar
    , packagePathEnvVar
    , "DAML_SDK_VERSION"
    , "DAML_SDK"
    , "DPM_SDK_VERSION"
    , "DPM_RESOLUTION_FILE"
    ]

-- | Run dpm in @directory@, so that it resolves the project there. Fails with
-- what the command wrote.
runDpm :: FilePath -> [String] -> IO (Either String String)
runDpm directory arguments = do
    dpm <- getEnv "DPM_BIN_PATH"
    inherited <- getEnvironment
    let environment =
            [ binding
            | binding@(name, _) <- inherited
            , name `notElem` projectEnvironmentVariables
            ]
    (exit, out, err) <-
        readCreateProcessWithExitCode
            (proc dpm arguments) {cwd = Just directory, env = Just environment}
            ""
    pure $ case exit of
        ExitSuccess -> Right (out <> err)
        _ -> Left err

-- | Install the SDK and the components the project in @directory@ names.
installPackage :: FilePath -> IO (Either String ())
installPackage directory = fmap void (runDpm directory ["install", "package"])
