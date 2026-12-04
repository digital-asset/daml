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
main = defaultMain $ testGroup "DarFormat"
    [ damlcVersionTests
    , refusedOptionTests
    ]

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
            >>= (@?= Left (ComponentNamesProgram (A.String "oci://example.invalid/damlc:3.5.2")))
    , testCase "a mapping that names a directory with a component.yaml" $ do
        refused <- damlcVersionIn ["components:", "- name: damlc", "  path: ./tool"]
        case refused of
            Left reason@(ComponentNamesProgram _) ->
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
            >>= (@?= Right "3.6.0-snapshot.20260707.14742.0.v139b01b2")
    , testCase "a prerelease version, whose suffix holds a dash" $
        damlcVersionIn ["components:", "- damlc:3.7.0-rc-1"] >>= (@?= Right "3.7.0-rc-1")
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
damlcVersionIn damlYamlLines = do
    config <- either (assertFailure . displayException) pure $
        readPackageConfigPure (T.pack (unlines damlYamlLines))
    either (assertFailure . displayException) pure (damlcVersionOf config)

refusedOptionTests :: TestTree
refusedOptionTests = testGroup "refusedOptions"
    [ testCase "the options damlc writes for a package with a dependency" $
        refusedOptions ["--target=2.3", "--package=dep-1.0.0"] @?= []
    , testCase "--explicit-serializable, which decides what a package can serialize" $
        refusedOptions ["--explicit-serializable=yes"] @?= []
    , testCase "--force-utility-package, which daml-script itself is built with" $
        refusedOptions ["--force-utility-package=yes"] @?= []
    , testCase "--force-utility-package with its value in the next element" $
        refusedOptions ["--force-utility-package", "yes"] @?= []
    , testCase "--explicit-serializable without a value, which damlc does not parse" $
        refusedOptions ["--explicit-serializable"]
            @?= [ OptionRefused
                    { refusedOption = "--explicit-serializable"
                    , refusedValue = Nothing
                    , refusedReason = OptionValueMissing
                    }
                ]
    , testCase "--force-utility-package without a value" $
        refusedOptions ["--force-utility-package"]
            @?= [ OptionRefused
                    { refusedOption = "--force-utility-package"
                    , refusedValue = Nothing
                    , refusedReason = OptionValueMissing
                    }
                ]
    , testCase "-W without a value, which damlc does not parse either" $
        refusedOptions ["-W"]
            @?= [ OptionRefused
                    { refusedOption = "-W"
                    , refusedValue = Nothing
                    , refusedReason = OptionValueMissing
                    }
                ]
    , testCase "a warning flag carries its value, as damlc writes it" $
        refusedOptions ["-Wno-upgrade-interfaces"] @?= []
    , testCase "a long option whose value is a flag naming the preprocessor" $
        refusedOptions ["--target", "-pgmP./pp.sh"]
            @?= [ OptionRefused
                    { refusedOption = "--target"
                    , refusedValue = Just "-pgmP./pp.sh"
                    , refusedReason = OptionNamesProgram
                    }
                ]
    , testCase "a long option whose value is a flag reading outside the package" $
        refusedOptions ["--package-name", "-i../shared"]
            @?= [ OptionRefused
                    { refusedOption = "--package-name"
                    , refusedValue = Just "-i../shared"
                    , refusedReason = OptionOutsidePackage
                    }
                ]
    , testCase "a long option with a value of its own is replayed" $
        refusedOptions ["--target", "2.3"] @?= []
    , testCase "-j keeps the option after it, because it takes no value" $
        refusedOptions ["-j", "--target=2.3"]
            @?= [ OptionRefused
                    { refusedOption = "-j"
                    , refusedValue = Nothing
                    , refusedReason = OptionMoreThanOneJob
                    }
                ]
    , testCase "--output with an absolute value, which damlc writes itself" $
        refusedOptions ["--output=/build/my-package-1.0.0.dar"] @?= []
    , testCase "-o with an absolute value" $
        refusedOptions ["-o", "/build/my-package-1.0.0.dar"] @?= []
    , testCase "--cpp names the C preprocessor" $
        refusedOptions ["--cpp", "./pp.sh"]
            @?= [ OptionRefused
                    { refusedOption = "--cpp"
                    , refusedValue = Just "./pp.sh"
                    , refusedReason = OptionNamesProgram
                    }
                ]
    , testCase "--ghc-option that names the C preprocessor" $
        refusedOptions ["--ghc-option=-pgmP./pp.sh"]
            @?= [ OptionRefused
                    { refusedOption = "--ghc-option"
                    , refusedValue = Just "-pgmP./pp.sh"
                    , refusedReason = OptionNamesProgram
                    }
                ]
    , testCase "a -pgm flag in the element after --ghc-option" $
        refusedOptions ["--ghc-option", "-pgmP./pp.sh"]
            @?= [ OptionRefused
                    { refusedOption = "--ghc-option"
                    , refusedValue = Just "-pgmP./pp.sh"
                    , refusedReason = OptionNamesProgram
                    }
                ]
    , testCase "--ghc-option whose second word names the C preprocessor" $
        refusedOptions ["--ghc-option=-Wall -pgmP./pp.sh"]
            @?= [ OptionRefused
                    { refusedOption = "--ghc-option"
                    , refusedValue = Just "-Wall -pgmP./pp.sh"
                    , refusedReason = OptionNamesProgram
                    }
                ]
    , testCase "a value whose second word names the C preprocessor, in two elements" $
        refusedOptions ["--ghc-option", "-Wall -pgmP./pp.sh"]
            @?= [ OptionRefused
                    { refusedOption = "--ghc-option"
                    , refusedValue = Just "-Wall -pgmP./pp.sh"
                    , refusedReason = OptionNamesProgram
                    }
                ]
    , testCase "--ghc-option whose second word reads outside the package" $
        refusedOptions ["--ghc-option=-Wall -i/etc"]
            @?= [ OptionRefused
                    { refusedOption = "--ghc-option"
                    , refusedValue = Just "-Wall -i/etc"
                    , refusedReason = OptionOutsidePackage
                    }
                ]
    , testCase "a -optP that carries a path behind a flag of its own" $
        refusedOptions ["--ghc-option=-optP-I/etc"]
            @?= [ OptionRefused
                    { refusedOption = "--ghc-option"
                    , refusedValue = Just "-optP-I/etc"
                    , refusedReason = OptionNamesProgram
                    }
                ]
    , testCase "a -optc, which passes its value to the C compiler" $
        map refusedReason (refusedOptions ["--ghc-option=-optc-O2"]) @?= [OptionNamesProgram]
    , testCase "--ghc-option with a relative include path" $
        refusedOptions ["--ghc-option=-idaml"] @?= []
    , testCase "--ghc-option with an absolute include path" $
        refusedOptions ["--ghc-option=-i/etc"]
            @?= [ OptionRefused
                    { refusedOption = "--ghc-option"
                    , refusedValue = Just "-i/etc"
                    , refusedReason = OptionOutsidePackage
                    }
                ]
    , testCase "--ghc-option with an include path above the package" $
        refusedOptions ["--ghc-option=-i../shared"]
            @?= [ OptionRefused
                    { refusedOption = "--ghc-option"
                    , refusedValue = Just "-i../shared"
                    , refusedReason = OptionOutsidePackage
                    }
                ]
    , testCase "the options a rebuild overrides, which it reads and does not act on" $
        refusedOptions ["--jobs", "1", "--enable-multi-package", "yes", "--incremental", "yes"]
            @?= []
    , testCase "--jobs above one, whose package id a rebuild at one job does not reproduce" $
        refusedOptions ["--jobs", "4"]
            @?= [ OptionRefused
                    { refusedOption = "--jobs"
                    , refusedValue = Just "4"
                    , refusedReason = OptionMoreThanOneJob
                    }
                ]
    , testCase "-j, which damlc reads as every processor" $
        refusedOptions ["-j"]
            @?= [ OptionRefused
                    { refusedOption = "-j"
                    , refusedValue = Nothing
                    , refusedReason = OptionMoreThanOneJob
                    }
                ]
    , testCase "--jobs with no value" $
        map refusedReason (refusedOptions ["--jobs"]) @?= [OptionMoreThanOneJob]
    , testCase "--jobs=1 written with an equals sign" $
        refusedOptions ["--jobs=1"] @?= []
    , testCase "--ghc-option that names neither a program nor a path" $
        refusedOptions ["--ghc-option=-Wno-orphans"] @?= []
    , testCase "an option that replayedOptions does not name" $
        refusedOptions ["--include=extra"]
            @?= [ OptionRefused
                    { refusedOption = "--include"
                    , refusedValue = Just "extra"
                    , refusedReason = OptionNotReplayed
                    }
                ]
    , testCase "every refused option of a list, in the order the list has them" $
        map refusedOption (refusedOptions ["--include=extra", "--target=2.3", "--cpp=./pp.sh"])
            @?= ["--include", "--cpp"]
    , testCase "the message names the option, its value and the reason" $
        map renderOptionRefused (refusedOptions ["--cpp=./pp.sh"])
            @?= [ "the build options of the DAR have --cpp ./pp.sh, which names a program"
                    <> " that the build runs instead of the compiler"
                ]
    , testCase "the message of an option that is not replayed names the package id" $
        assertBool "the reason does not mention the package id" $
            all (("package id" `isInfixOf`) . renderOptionRefused)
                (refusedOptions ["--include=extra"])
    ]
