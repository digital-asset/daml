-- Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
-- SPDX-License-Identifier: Apache-2.0

module DA.Daml.Compiler.DarFormatTest (main) where

import Control.Exception (displayException)
import DA.Daml.Compiler.DarFormat
import DA.Daml.Project.Config (readPackageConfigPure)
import DA.Pretty (renderPretty)
import qualified Data.Aeson as A
import Data.List (isInfixOf)
import qualified Data.Text as T
import Test.Tasty
import Test.Tasty.HUnit

main :: IO ()
main = defaultMain $ testGroup "DarFormat" [damlcVersionTests]

damlcVersionTests :: TestTree
damlcVersionTests = testGroup "damlcVersionOf"
    [ testCase "the damlc entry damlc writes" $
        damlcVersionIn ["components:", "- damlc:3.5.2"] >>= (@?= Right "3.5.2")
    , testCase "a daml.yaml without a components list" $
        damlcVersionIn ["name: my-package"] >>= (@?= Left (InvalidComponentsShape []))
    , testCase "an empty components list" $
        damlcVersionIn ["components: []"] >>= (@?= Left (InvalidComponentsShape []))
    , testCase "an oci:// reference" $
        damlcVersionIn ["components:", "- oci://example.invalid/damlc:3.5.2"]
            >>= (@?= Left (NamesNonDAComponent (A.String "oci://example.invalid/damlc:3.5.2")))
    , testCase "a reference of a registry other than DA's" $
        damlcVersionIn ["components:", "- 'registry.invalid:5000/damlc:3.5.2'"]
            >>= (@?= Left (NamesNonDAComponent (A.String "registry.invalid:5000/damlc:3.5.2")))
    , testCase "a dpm alias" $
        damlcVersionIn ["components:", "- '@damlc-of-mine'"]
            >>= (@?= Left (NamesNonDAComponent (A.String "@damlc-of-mine")))
    , testCase "a mapping that names a directory with a component.yaml" $ do
        refused <- damlcVersionIn ["components:", "- name: damlc", "  path: ./tool"]
        case refused of
            Left reason@(NamesNonDAComponent _) ->
                let message = renderPretty reason :: String
                in assertBool ("the refusal does not name the path: " <> message)
                    ("path" `isInfixOf` message && "./tool" `isInfixOf` message)
            other -> assertFailure ("expected a refused mapping, got " <> show other)
    , testCase "a component that is not damlc" $
        damlcVersionIn ["components:", "- damlc-extras:1.0.0"]
            >>= (@?= Left (InvalidComponentsShape [A.String "damlc-extras:1.0.0"]))
    , testCase "an entry without a version" $
        damlcVersionIn ["components:", "- damlc"]
            >>= (@?= Left (InvalidComponentsShape [A.String "damlc"]))
    , testCase "damlc named twice" $
        damlcVersionIn ["components:", "- damlc:3.5.2", "- damlc:3.5.3"]
            >>= (@?= Left (InvalidComponentsShape [A.String "damlc:3.5.2", A.String "damlc:3.5.3"]))
    , testCase "a snapshot version" $
        damlcVersionIn ["components:", "- damlc:3.6.0-snapshot.20260707.14742.0.v139b01b2"]
            >>= (@?= Left (ComponentVersionNotRelease "3.6.0-snapshot.20260707.14742.0.v139b01b2"))
    , testCase "a snapshot version with snapshots allowed" $
        damlcVersionAllowingSnapshotIn
            ["components:", "- damlc:3.6.0-snapshot.20260707.14742.0.v139b01b2"]
            >>= (@?= Right "3.6.0-snapshot.20260707.14742.0.v139b01b2")
    , testCase "a prerelease version, whose suffix holds a dash" $
        damlcVersionIn ["components:", "- damlc:3.7.0-rc-1"]
            >>= (@?= Left (ComponentVersionNotRelease "3.7.0-rc-1"))
    , testCase "a prerelease version with snapshots allowed" $
        damlcVersionAllowingSnapshotIn ["components:", "- damlc:3.7.0-rc-1"]
            >>= (@?= Right "3.7.0-rc-1")
    , testCase "a version with build metadata" $
        damlcVersionIn ["components:", "- damlc:3.7.3+v139b01b2"]
            >>= (@?= Left (ComponentVersionNotRelease "3.7.3+v139b01b2"))
    , testCase "a version with build metadata with snapshots allowed" $
        damlcVersionAllowingSnapshotIn ["components:", "- damlc:3.7.3+v139b01b2"]
            >>= (@?= Right "3.7.3+v139b01b2")
    , testCase "a version of four numbers, which is an assembly version" $
        damlcVersionIn ["components:", "- damlc:3.7.0.20260909.14806.0"]
            >>= (@?= Left (ComponentVersionMalformed "3.7.0.20260909.14806.0"))
    , testCase "a version that is the parent directory" $
        damlcVersionIn ["components:", "- 'damlc:..'"]
            >>= (@?= Left (ComponentVersionMalformed ".."))
    , testCase "a version with a second colon" $
        damlcVersionIn ["components:", "- 'damlc:3.5.2:extra'"]
            >>= (@?= Left (ComponentVersionMalformed "3.5.2:extra"))
    , testCase "a version with an empty group" $
        damlcVersionIn ["components:", "- 'damlc:1..2'"]
            >>= (@?= Left (ComponentVersionMalformed "1..2"))
    , testCase "a version with a path separator" $
        damlcVersionIn ["components:", "- damlc:../../tool"]
            >>= (@?= Left (ComponentVersionMalformed "../../tool"))
    , testCase "an empty version" $
        damlcVersionIn ["components:", "- 'damlc:'"]
            >>= (@?= Left (ComponentVersionMalformed ""))
    ]

-- | 'damlcVersionOf' over the lines of a @daml.yaml@, which both the config
-- reader and the check have to accept.
damlcVersionIn :: [String] -> IO (Either ComponentsRefused T.Text)
damlcVersionIn = damlcVersionWith (AllowSnapshotDamlc False)

-- | 'damlcVersionIn' with --allow-snapshot-damlc set.
damlcVersionAllowingSnapshotIn :: [String] -> IO (Either ComponentsRefused T.Text)
damlcVersionAllowingSnapshotIn = damlcVersionWith (AllowSnapshotDamlc True)

damlcVersionWith :: AllowSnapshotDamlc -> [String] -> IO (Either ComponentsRefused T.Text)
damlcVersionWith allowSnapshot damlYamlLines = do
    config <- either (assertFailure . displayException) pure $
        readPackageConfigPure (T.pack (unlines damlYamlLines))
    either (assertFailure . displayException) pure (damlcVersionOf allowSnapshot config)
