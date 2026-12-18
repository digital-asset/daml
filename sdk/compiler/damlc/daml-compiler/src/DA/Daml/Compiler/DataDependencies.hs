-- Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
-- SPDX-License-Identifier: Apache-2.0

{-# LANGUAGE MultiWayIf #-}

module DA.Daml.Compiler.DataDependencies
    ( Config (..)
    , buildDependencyInfo
    , generateSrcPkgFromLf
    , prefixDependencyModule
    ) where

import DA.Pretty hiding (first)
import Control.Applicative
import Control.Lens hiding ((<.>))
import Control.Monad
import Control.Monad.State.Strict
import Data.Bifunctor (first)
import Data.Char (isDigit)
import qualified Data.DList as DL
import Data.Foldable (fold)
import Data.Hashable (Hashable)
import qualified Data.HashMap.Strict as HMS
import Data.List.Extra
import Data.Ord (Down (Down))
import Data.Semigroup.FixedPoint
import Data.Set (Set)
import qualified Data.Set as Set
import qualified Data.Map.Strict as MS
import Data.Maybe
import qualified Data.NameMap as NM
import qualified Data.Text as T
import Data.Tuple.Extra (fst3, snd3, thd3)
import Development.IDE.Types.Location
import GHC.Generics (Generic)
import GHC.Stack
import Safe
import System.FilePath

import "ghc-lib-parser" Bag
import "ghc-lib-parser" BasicTypes
import "ghc-lib-parser" FastString
import "ghc-lib-parser" FieldLabel (FieldLbl (..))
import "ghc-lib" GHC
import qualified "ghc-lib-parser" GHC.Lexeme
import "ghc-lib-parser" Module
import "ghc-lib-parser" Name
import "ghc-lib-parser" Outputable (ppr, showSDocForUser)
import "ghc-lib-parser" RdrName
import "ghc-lib-parser" TcEvidence (HsWrapper (WpHole))
import "ghc-lib-parser" TysPrim
import "ghc-lib-parser" TysWiredIn

import qualified DA.Daml.LF.Ast as LF
import qualified DA.Daml.LF.Ast.Type as LF
import qualified DA.Daml.LF.Ast.Alpha as LF
import DA.Daml.LF.Ast.Util
import qualified DA.Daml.LF.TypeChecker.Check as LF
import qualified DA.Daml.LF.TypeChecker.Env as LF
import qualified DA.Daml.LF.TypeChecker.Error as LF
import qualified DA.Daml.LFConversion.MetadataEncoding as LFC
import DA.Daml.Options
import DA.Daml.Options.Types
import DA.Daml.StablePackages (stablePackageByModuleName)
import DA.Daml.UtilGHC (fsFromText, fsToText)

import ComponentVersion.Class (ComponentVersioned, damlStdlib)

panicOnError :: HasCallStack => Either LF.Error a -> a
panicOnError (Left e) =
    withFrozenCallStack $ error $ "Internal LF type error: " <> renderPretty e
panicOnError (Right a) = a

-- | Newtype wrapper around an LF type where all type synonyms have been expanded.
newtype ExpandedType = ExpandedType { getExpandedType :: LF.Type }

data Config = Config
    { configPackages :: MS.Map LF.PackageId LF.Package
     -- ^ All packages we know about, i.e., dependencies,
     -- data-dependencies and stable packages.
    , configGetUnitId :: LF.SelfOrImportedPackageId -> UnitId
        -- ^ maps a package reference to a unit id
    , configSelfPkgId :: LF.PackageId
        -- ^ package id for this package, we need it to build a closed LF.World
    , configStablePackages :: MS.Map LF.PackageId UnitId
        -- ^ map from a package id of a stable package to the unit id
        -- of the corresponding package, i.e., daml-prim/daml-stdlib.
    , configDependencyInfo :: DependencyInfo
        -- ^ Information about dependencies (not data-dependencies)
    , configSdkPrefix :: [T.Text]
        -- ^ prefix to use for current SDK in data-dependencies
    , configIgnoreExplicitExports :: Bool
        -- ^ Should explicit export information be disregarded, and all definitions in this module be exported
    , configSerializableInference :: SerializableInference
        -- ^ Config for serializable inference.  If set to ExplicitSerializable,
        -- we need to generate Serializable instances for types tagged as
        -- serializable in the LF.
    }

data Env = Env
    { envConfig :: Config
    , envQualifyThisModule :: Bool
        -- ^ True if refences to this module should be qualified
    , envWorld :: LF.World
        -- ^ World built from dependencies, stable packages, and current package.
    , envHiddenRefMap :: HMS.HashMap Ref Bool
        -- ^ Set of references that should be hidden, not exposed.
    , envDependencyInfo :: DependencyInfo
        -- ^ Information about dependencies (as opposed to data-dependencies)
    , envMod :: LF.Module
        -- ^ The module under consideration.
    }

-- | Build an LF world up from the Config data.
buildWorld :: Config -> LF.World
buildWorld Config{..} =
    fromMaybe (error "Failed to build LF World for data-dependencies") $ do
        let packageIds = concat
                [ [configSelfPkgId] -- We need to add this here,
                    -- instead of relying on the self argument below,
                    -- because package references in the current
                    -- package have also been rewritten during decoding.
                , MS.keys configPackages
                ]
            mkExtPackage pkgId = do
                pkg <- MS.lookup pkgId configPackages
                Just (LF.ExternalPackage pkgId pkg)
        extPackages <- mapM mkExtPackage packageIds
        self <- MS.lookup configSelfPkgId configPackages
        Just (LF.initWorldSelf extPackages self)

envLfVersion :: Env -> LF.Version
envLfVersion = LF.getWorldSelfPkgLfVersion . envWorld

data DependencyInfo = DependencyInfo
  { depClassMap :: !DepClassMap
  -- ^ Map of typeclasses from dependencies.
  , depInstances :: !(MS.Map LF.TypeSynName [LF.Qualified ExpandedType])
  -- ^ Map of instances from dependencies.
  -- We only store the name since the real check happens in `isDuplicate`.
  }

-- | Type classes coming from dependencies. This maps a (module, synonym)
-- name pair to a corresponding dependency package id and synonym type (closed over synonym variables).
newtype DepClassMap = DepClassMap
    { unDepClassMap :: MS.Map
        (LF.ModuleName, LF.TypeSynName)
        (LF.PackageId, ExpandedType)
    }

buildDependencyInfo :: [LF.ExternalPackage] -> LF.World -> DependencyInfo
buildDependencyInfo deps world =
    DependencyInfo
      { depClassMap = buildDepClassMap deps world
      , depInstances = buildDepInstances deps world
      }

buildDepClassMap :: [LF.ExternalPackage] -> LF.World -> DepClassMap
buildDepClassMap deps world = DepClassMap $ MS.fromList
    [ ((moduleName, synName), (packageId, synTy))
    | LF.ExternalPackage packageId LF.Package{..} <- deps
    , LF.Module{..} <- NM.toList packageModules
    , dsyn@LF.DefTypeSyn{..} <- NM.toList moduleSynonyms
    , let synTy = panicOnError $ expandSynonyms world $ closedSynType dsyn
    ]

buildDepInstances :: [LF.ExternalPackage] -> LF.World -> MS.Map LF.TypeSynName [LF.Qualified ExpandedType]
buildDepInstances deps world = MS.fromListWith (<>)
    [ (clsName, [LF.Qualified (LF.ImportedPackageId packageId) moduleName ty])
    | LF.ExternalPackage packageId LF.Package{..} <- deps
    , LF.Module{..} <- NM.toList packageModules
    , dval@LF.DefValue{..} <- NM.toList moduleValues
    , Just dfun <- [getDFunSig (LF.versionMajor packageLfVersion) dval]
    , let clsName = LF.qualObject $ dfhName $ dfsHead dfun
    , let ty = panicOnError $ expandSynonyms world (snd dvalBinder)
    ]

envLookupDepClass :: LF.TypeSynName -> Env -> Maybe (LF.PackageId, ExpandedType)
envLookupDepClass synName env =
    let modName = LF.moduleName (envMod env)
        classMap = unDepClassMap (depClassMap $ envDependencyInfo env)
    in MS.lookup (modName, synName) classMap

expandSynonyms :: LF.World -> LF.Type -> Either LF.Error ExpandedType
expandSynonyms world ty =
    fmap (ExpandedType . fst) $ -- Ignore warnings from runGamma
    LF.runGamma world (LF.getWorldSelfPkgLfVersion world) $
    LF.expandTypeSynonyms ty

-- | Determine whether two type synonym definitions are similar enough to
-- reexport one as the other. This is done by computing alpha equivalence
-- after expanding all type synonyms.
safeToReexport :: Env -> LF.DefTypeSyn -> ExpandedType -> Bool
safeToReexport env syn1 syn2 =
    -- this should never fail so we just call `error` if it does
    LF.alphaType (getExpandedType $ panicOnError $ expandSynonyms (envWorld env) (closedSynType syn1)) (getExpandedType syn2)

-- | Turn a type synonym definition into a closed type.
closedSynType :: LF.DefTypeSyn -> LF.Type
closedSynType LF.DefTypeSyn{..} = LF.mkTForalls synParams synType

-- | Check if an instance is a duplicate of another one.
-- This is needed to filter out duplicate instances which would
-- result in a type error.
isDuplicate :: ExpandedType -> ExpandedType -> Bool
isDuplicate ty1 ty2 = LF.alphaType (getExpandedType ty1) (getExpandedType ty2)

data ImportOrigin = FromCurrentSdk UnitId | FromPackage LF.PackageId
    deriving (Eq, Ord)

-- | A module reference coming from Daml-LF.
data ModRef = ModRef
    { modRefModule :: LF.ModuleName
    , modRefOrigin :: ImportOrigin
    , modRefImpSpec :: ModRefImpSpec
    } deriving (Eq, Ord)

data ModRefImpSpec
    = NoImpSpec
        -- ^ For open imports, e.g.
        --
        -- > import SomeModule
    | QualifiedImpSpec
        -- ^ For qualified open imports, e.g.
        --
        -- > import qualified SomeModule
    | EmptyImpSpec
        -- ^ For instances-only imports, e.g.
        --
        -- > import SomeModule ()
    deriving (Eq, Ord)

modRefImport :: Config -> ModRef -> LImportDecl GhcPs
modRefImport Config{..} ModRef{..} = noLoc ImportDecl
    { ideclSourceSrc = NoSourceText
    , ideclName = (noLoc . mkModuleName . T.unpack . LF.moduleNameString) modName
    , ideclPkgQual = Nothing
    , ideclSource = False
    , ideclSafe = False
    , ideclImplicit = False
    , ideclQualified = modRefImpSpec == QualifiedImpSpec
    , ideclAs = Nothing
    , ideclHiding = impSpec
    , ideclExt = noExt
    }
  where
      modName = case modRefOrigin of
          FromCurrentSdk _ -> LF.ModuleName (configSdkPrefix <> LF.unModuleName modRefModule)
          FromPackage importPkgId
             | importPkgId == configSelfPkgId -> modRefModule
             -- The module names from the current package are the only ones that are not modified
             | otherwise -> prefixDependencyModule importPkgId modRefModule
      impSpec = case modRefImpSpec of
          NoImpSpec -> Nothing
          QualifiedImpSpec -> Nothing
          EmptyImpSpec -> Just (False, noLoc []) -- False = not 'hiding'

data GenState = GenState
    { gsModRefs :: !(Set ModRef)
    , gsFreshCounter :: !Int
    , gsExtraDecls :: ![LHsDecl GhcPs]
    }

initialGenState :: GenState
initialGenState = GenState
    { gsModRefs = mempty
    , gsExtraDecls = []
    , gsFreshCounter = 1
    }

-- | Monad for generating a value together with its module references.
newtype Gen t = Gen (State GenState t)
    deriving (Functor, Applicative, Monad)

runGen :: Gen t -> (t, GenState)
runGen (Gen m) = runState m initialGenState

emitModRef :: ModRef -> Gen ()
emitModRef modRef = Gen $ modify' (\gs -> gs { gsModRefs = Set.insert modRef (gsModRefs gs) })

emitHsDecl :: LHsDecl GhcPs -> Gen ()
emitHsDecl decl = Gen $ modify' (\gs -> gs { gsExtraDecls = decl : gsExtraDecls gs })

freshInt :: Gen Int
freshInt = Gen $ state (\gs -> (gsFreshCounter gs, gs { gsFreshCounter = gsFreshCounter gs + 1 }))

freshTypeName :: Env -> Gen (Located RdrName)
freshTypeName env = mkRdrName . (prefix <>) . T.pack . show <$> freshInt
    where
        prefix :: T.Text
        prefix = T.concat
            [ "T__DataDependencies__"
            , LF.unPackageId (configSelfPkgId (envConfig env))
            , "__"
            , T.intercalate "_" (LF.unModuleName (LF.moduleName (envMod env)))
            , "__"
            ]

-- | Extract all data definitions from a daml-lf module and generate
-- a haskell source file from it.
generateSrcFromLf ::
       ComponentVersioned
    => Env
    -> ParsedSource
generateSrcFromLf env = noLoc mod
  where
    config = envConfig env
    lfModName = LF.moduleName $ envMod env
    ghcModName = mkModuleName $ T.unpack $ LF.moduleNameString lfModName
    unitId = configGetUnitId config LF.SelfPackageId
    thisModule = mkModule unitId ghcModName
    mod =
        HsModule
            { hsmodImports = imports
            , hsmodName = Just (noLoc ghcModName)
            , hsmodDecls = decls <> gsExtraDecls genState
            , hsmodDeprecMessage = Nothing
            , hsmodHaddockModHeader = Nothing
            , hsmodExports = Just (noLoc exports)
            }

    decls :: [LHsDecl GhcPs]
    exports :: [LIE GhcPs]
    genState :: GenState
    ((exports, decls), genState) = runGen
        ((,) <$> genExports <*> genDecls <* genOrphanDepImports)

    modRefs :: Set ModRef
    modRefs = gsModRefs genState

    genOrphanDepImports :: Gen ()
    genOrphanDepImports = sequence_ $ do
        Just LF.DefValue{dvalBinder=(_, ty)} <- [NM.lookup LFC.moduleImportsName . LF.moduleValues $ envMod env]
        Just quals <- [LFC.decodeModuleImports ty]
        LF.Qualified { LF.qualModule, LF.qualPackage } <- Set.toList quals
        pure $ emitModRef ModRef
            { modRefModule = qualModule
            , modRefOrigin = importOriginFromPackageRef (envConfig env) qualPackage
            , modRefImpSpec = EmptyImpSpec
            }

    {-
    # Exports/Re-exports #
    Before Daml 3.3, data dependencies only preserved re-export information, that is explicit definitions that the 
    data dependency re-exports from another module. For definitions defined in this module, we exported everything
    (using `module ThisModule` in the export list)

    These re-exports were/still are defined as top level metadata stubs, of the name `$$export<n>` with one definition
    per re-export (with <n> counting up from 0). Note that a single re-export included information about a types fields and constructors

    This information is encoded at the type level using a TStruct, the value of these definitions is error.
    Post 2.10, we have added explicit information about local exports, under definitions of `$$explicitExport<n>`. We did not
    rename the existing re-exports name of `$$export<n>` for backwards compatibility, even though it isn't correct.

    The following packages however will not have these new explicit exports:
      - Stable packages, for these are generated directly, and do not use LFConversion
      - Stdlib + prim, for these packages have special behaviour with replaced definitions that lead to convoluted exports
      - Packages compiled before this feature was implemented, i.e. pre 2.10
    In order to differentiate between these packages, and packages with modules that have no explicit exports (i.e. only typeclasses instances or only re-exports),
      we include a tag `$$explicitExports` of type `()`.
    When this tag is not present, we revert to the usual `module ThisModule` exports.
    
    Note that since fixing this behaviour is a breaking change, there is a second scenario in which we ignore these tags and use `module ThisModule` regardless
    This is when the `--ignore-data-dep-visibility` flag is passed, for backwards compatibility.
    -} 
    genExports :: Gen [LIE GhcPs]
    genExports = (++)
        <$> (sequence $ selfReexport <> classReexports)
        <*> allExports

    genDecls :: Gen [LHsDecl GhcPs]
    genDecls = do
        decls <- sequence . concat $
            [ classDecls
            , synonymDecls
            , dataTypeDecls
            , valueDecls
            , interfaceDecls
            , fixityDecls
            , patsynDecls
            , completePragmaDecls
            ]
        instDecls <- sequence instanceDecls
        pure $ decls <> warningDecls <> catMaybes instDecls

    classMethodNames :: Set T.Text
    classMethodNames = Set.fromList
        [ methodName
        | LF.DefTypeSyn{..} <- NM.toList . LF.moduleSynonyms $ envMod env
        , LF.TStruct fields <- [synType]
        , (fieldName, _) <- fields
        , Just methodName <- [getClassMethodName fieldName]
        ]

    usesExplicitExports :: Bool
    usesExplicitExports = not $ null $ do
        guard $ not $ configIgnoreExplicitExports $ envConfig env
        LF.DefValue {dvalBinder=(name, _)} <- NM.toList . LF.moduleValues $ envMod env
        guard $ name == LFC.explicitExportsTag

    qualNameToSynName :: LFC.QualName -> LF.TypeSynName
    qualNameToSynName (LFC.QualName (LF.Qualified {LF.qualObject})) = LF.TypeSynName $ T.split (=='.') $ T.pack $ occNameString qualObject

    mkWrappedRdrNameQual
        :: (Located RdrName -> IEWrappedName RdrName)
        -> LFC.QualName
        -> Gen (LIEWrappedName RdrName)
    mkWrappedRdrNameQual f = fmap (noLoc . f . noLoc) . mkRdrNameQual

    mkRdrNameQual :: LFC.QualName -> Gen RdrName
    mkRdrNameQual (LFC.QualName q) = do
        ghcMod <- genModule env (LF.qualPackage q) (LF.qualModule q)
        pure $ mkOrig ghcMod (LF.qualObject q)

    -- Allows unqual regardless of name location, can be dangerous.
    mkRdrNameUnqualUnsafe :: LFC.QualName -> ModRefImpSpec -> Gen (Located RdrName)
    mkRdrNameUnqualUnsafe (LFC.QualName q) impSpec = do
      -- Emit the usage for imports, but don't use it
      emitModRef ModRef
        { modRefModule = LF.qualModule q
        , modRefOrigin = importOriginFromPackageRef (envConfig env) (LF.qualPackage q)
        , modRefImpSpec = impSpec
        }

      let occName = LF.qualObject q
          bracketOccName :: OccName -> OccName
          bracketOccName name = mkOccName (occNameSpace name) ("(" <> occNameString name <> ")")
          bracketedOccName =
            if isSymOcc occName then bracketOccName occName else occName
      pure $ noLoc $ mkRdrUnqual bracketedOccName

    -- Tuples become "(,)" in LFC.QualName, which `isSymOcc` returns false for, as the brackets have
    -- already been applied.
    -- This function checks isSymOcc and for tuples
    isSymOccOrTuple :: OccName -> Bool
    isSymOccOrTuple name =
        isSymOcc name || isTuple (occNameString name)
      where
        isTuple :: String -> Bool
        isTuple s = s == "(" <> replicate (length s - 2) ',' <> ")"

    -- If the qualName is a symbol, we keep it unqualified (as {-# COMPLETE #-} dont support qualified symbols)
    mkRdrNameUnqualUnsafeIfSymbol :: LFC.QualName -> Gen (Located RdrName)
    mkRdrNameUnqualUnsafeIfSymbol name@(LFC.QualName q) =
        if isSymOccOrTuple (LF.qualObject q)
          then mkRdrNameUnqualUnsafe name NoImpSpec
          else noLoc <$> mkRdrNameQual name

    -- Only allows unqual if the name comes from the same package and module
    mkRdrNameUnqual :: LFC.QualName -> Gen (Located RdrName)
    mkRdrNameUnqual name@(LFC.QualName q) =
        if LF.qualPackage q /= LF.SelfPackageId || LF.qualModule q /= lfModName
          then pure $ error "Tried to call mkRdrNameUnqual on non-local package/module"
          else mkRdrNameUnqualUnsafe name QualifiedImpSpec

    mkFieldLblRdrNameQual :: FieldLbl LFC.QualName -> Gen (Located (FieldLbl RdrName))
    mkFieldLblRdrNameQual = fmap noLoc . traverse mkRdrNameQual

    allExports :: Gen [LIE GhcPs]
    allExports = sequence $ do
        LF.DefValue {dvalBinder=(name, ty)} <- NM.toList . LF.moduleValues $ envMod env
        -- We don't really care about the order of exports
        -- Export both re-exports and explicit exports with the same mechanism
        Just _ <- [LFC.unReExportName name <|> (guard usesExplicitExports >> LFC.unExportName name)]
        Just export <- [LFC.decodeExportInfo ty]
        mkLIE export
        where
            mkLIE :: LFC.ExportInfo -> [Gen (LIE GhcPs)]
            mkLIE = fmap (fmap noLoc) . \case
                LFC.ExportInfoVal name ->
                    pure $ IEVar NoExt
                        <$> mkWrappedRdrNameQual IEName name
                LFC.ExportInfoPattern name ->
                    pure $ IEVar NoExt
                        <$> mkWrappedRdrNameQual IEPattern name
                -- Classes that are duplicated in non-data-dependencies are replaced with re-exports of the other class
                -- (for compatibility with old stdlibs)
                -- As such, we do not want to export definitions that have already been re-exported/replaced
                LFC.ExportInfoTC name _ _ | qualNameToSynName name `MS.member` classReexportMap -> []
                LFC.ExportInfoTC name pieces fields ->
                    pure $ IEThingWith NoExt
                        <$> mkWrappedRdrNameQual IEType name
                        <*> pure NoIEWildcard
                        <*> mapM (mkWrappedRdrNameQual IEName) pieces
                        <*> mapM mkFieldLblRdrNameQual fields

    -- We only reexport self (i.e. module Self) when not using explicit exports
    selfReexport :: [Gen (LIE GhcPs)]
    selfReexport =
      [ pure . noLoc $ IEModuleContents noExt (noLoc ghcModName)
      | not usesExplicitExports
      ]

    classReexports :: [Gen (LIE GhcPs)]
    classReexports = map snd3 (MS.elems classReexportMap)

    classReexportMap ::
      MS.Map
        LF.TypeSynName    -- Class name
        ( LF.PackageId    -- Package that defined it
        , Gen (LIE GhcPs) -- Reexport entry
        , [T.Text]        -- Class methods
        )
    classReexportMap = MS.fromList $ do
        synDef@LF.DefTypeSyn{..} <- NM.toList . LF.moduleSynonyms $ envMod env
        Just fields <- [getTypeClassFields synType]
        let methods = mapMaybe (getClassMethodName . fst) fields
        LF.TypeSynName [name] <- [synName]
        Just (pkgId, depDef) <- [envLookupDepClass synName env]
        guard (safeToReexport env synDef depDef)
        let occName = mkOccName clsName (T.unpack name)
        pure . (\x -> (synName,(pkgId, x, methods))) $ do
            ghcMod <- genModule env (LF.ImportedPackageId pkgId) (LF.moduleName (envMod env))
            pure . noLoc . IEThingAll noExt
                . noLoc . IEName . noLoc
                $ mkOrig ghcMod occName

    reexportedClasses :: MS.Map LF.TypeSynName LF.PackageId
    reexportedClasses = MS.map fst3 classReexportMap

    reexportedClassMethods :: Set T.Text
    reexportedClassMethods = Set.fromList $ thd3 =<< MS.elems classReexportMap

    classDecls :: [Gen (LHsDecl GhcPs)]
    classDecls = do
        defTypeSyn@LF.DefTypeSyn{..} <- NM.toList . LF.moduleSynonyms $ envMod env
        Just fields <- [getTypeClassFields synType]
        LF.TypeSynName [name] <- [synName]
        guard (synName `MS.notMember` classReexportMap)
        guard (shouldExposeDefTypeSyn defTypeSyn)
        let occName = mkOccName clsName (T.unpack name)
        pure $ do
            supers <- sequence
                [ convTypeLiftingConstraintTuples env reexportedClasses fieldType
                | (fieldName, LF.TUnit LF.:-> fieldType) <- fields
                , isSuperClassField fieldName
                ]
            methods <- sequence
                [ (methodName,) <$> convType env reexportedClasses fieldType
                | (fieldName, LF.TUnit LF.:-> fieldType) <- fields
                , Just methodName <- [getClassMethodName fieldName]
                ]
            params <- mapM (convTyVarBinder env) synParams

            defaultMethods <- sequence
                [ do
                    sig <- convType env reexportedClasses defaultSig
                    bind <- mkStubBind env (mkRdrName methodName) defaultSig
                    pure (methodName, sig, bind)
                | (fieldName, LF.TUnit LF.:-> _) <- fields
                , Just methodName <- [getClassMethodName fieldName]
                , Just LF.DefValue  { dvalBinder = (_, LF.TForalls _ (LF.TSynApp _ _ LF.:-> defaultSig)) }
                    <- [NM.lookup (defaultMethodName methodName) (LF.moduleValues (envMod env))]
                ]

            pure . noLoc . TyClD noExt $ ClassDecl
                { tcdCExt = noExt
                , tcdCtxt = noLoc (map noLoc supers)
                , tcdLName = noLoc $ mkRdrUnqual occName
                , tcdTyVars = HsQTvs noExt params
                , tcdFixity = Prefix
                , tcdFDs = mkFunDeps synName
                , tcdSigs =
                    [ mkOpSig False name ty | (name, ty) <- methods ] ++
                    [ mkOpSig True  name ty | (name, ty, _) <- defaultMethods ] ++
                    mkMinimalSig synName
                , tcdMeths = listToBag
                    [ noLoc bind | (_, _, bind) <- defaultMethods ]
                , tcdATs = [] -- associated types not supported
                , tcdATDefs = []
                , tcdDocs = []
                }
      where
        mkOpSig :: Bool -> T.Text -> HsType GhcPs -> LSig GhcPs
        mkOpSig isDefault methodName methodType =
            noLoc $ ClassOpSig noExt isDefault
                    [mkRdrName methodName]
                    (HsIB noExt (noLoc methodType))

        mkFunDeps :: LF.TypeSynName -> [LHsFunDep GhcPs]
        mkFunDeps synName = fromMaybe [] $ do
            let values = LF.moduleValues (envMod env)
            LF.DefValue{..} <- NM.lookup (LFC.funDepName synName) values
            LF.TForalls _ ty <- pure (snd dvalBinder)
            funDeps <- LFC.decodeFunDeps ty
            pure $ map (noLoc . LFC.mapFunDep (mkRdrName . LF.unTypeVarName)) funDeps

        mkMinimalSig :: LF.TypeSynName -> [LSig GhcPs]
        mkMinimalSig synName = maybeToList $ do
            let values = LF.moduleValues (envMod env)
            LF.DefValue{..} <- NM.lookup (LFC.minimalName synName) values
            lbf <- LFC.decodeLBooleanFormula (snd dvalBinder)
            let lbf' = fmap (fmap mkRdrName) lbf
            Just (noLoc (MinimalSig noExt NoSourceText lbf'))

    synonymDecls :: [Gen (LHsDecl GhcPs)]
    synonymDecls = do
        defTypeSyn <- NM.toList . LF.moduleSynonyms $ envMod env
        Just (synName, synParams, synType) <- [LFC.decodeTypeSynonym defTypeSyn]
        Nothing <- [getTypeClassFields synType]
        LF.TypeSynName [name] <- [synName]
        guard (shouldExposeDefTypeSyn defTypeSyn)
        let occName = mkOccName tcName (T.unpack name)
        pure $ do
            params <- mapM (convTyVarBinder env) synParams
            rhs <- convType env reexportedClasses synType
            pure . noLoc . TyClD noExt $ SynDecl
                { tcdSExt = noExt
                , tcdLName = noLoc $ mkRdrUnqual occName
                , tcdTyVars = HsQTvs noExt params
                , tcdFixity = Prefix
                , tcdRhs = noLoc rhs
                }

    dataTypeDecls :: [Gen (LHsDecl GhcPs)]
    dataTypeDecls = do
        dtype@LF.DefDataType {..} <- NM.toList $ LF.moduleDataTypes $ envMod env
        guard $ shouldExposeDefDataType dtype
        let numberOfNameComponents = length (LF.unTypeConName dataTypeCon)
        -- we should never encounter more than two name components in dalfs.
        unless (numberOfNameComponents <= 2) $
            errTooManyNameComponents $ LF.unTypeConName dataTypeCon
        -- skip generated data types of sums of products construction in daml-lf
        -- the type will be inlined into the definition of the variant in
        -- convDataCons.
        [dataTypeCon0] <- [LF.unTypeConName dataTypeCon]
        let occName = mkOccName varName (T.unpack dataTypeCon0)
        pure $ do
            templateCtx <- mkGhcType env "DamlTemplate"
            interfaceCtx <- mkGhcType env "DamlInterface"
            let
              ctxt = noLoc . fmap noLoc $
                -- We add the DamlTemplate and DamlInterface contexts so
                -- LFConversion picks this up as the right sort of type.
                if
                  | NM.name dtype `NM.member` LF.moduleTemplates (envMod env) -> [templateCtx]
                  | NM.name dtype `NM.member` LF.moduleInterfaces (envMod env) -> [interfaceCtx]
                  | otherwise -> []
              isNewType = NM.member (LF.ExprValName $ "$newtype" <> dataTypeCon0) $ LF.moduleValues $ envMod env
            cons <- convDataCons dataTypeCon0 dataCons
            mkDataDecl env thisModule ctxt (if isNewType then NewType else DataType) occName dataSerializable dataParams cons

    valueDecls :: [Gen (LHsDecl GhcPs)]
    valueDecls = do
        dval@LF.DefValue {..} <- NM.toList $ LF.moduleValues $ envMod env
        guard $ shouldExposeDefValue dval
        let (lfName, lfType) = dvalBinder
            ltype = noLoc <$> convType env reexportedClasses lfType :: Gen (LHsType GhcPs)
            lname = mkRdrName (LF.unExprValName lfName) :: Located RdrName
            sig = TypeSig noExt [lname] . HsWC noExt . HsIB noExt <$> ltype
            lsigD = noLoc . SigD noExt <$> sig :: Gen (LHsDecl GhcPs)
        let lvalD = noLoc . ValD noExt <$> mkStubBind env lname lfType
        [ lsigD, lvalD ]

    -- Converts
    -- ...constraints => ...args -> returntype
    -- to
    -- (constraints, args, returntype)
    getConstraintsAndTypeArgs :: LF.Type -> ([LF.Type], [LF.Type], LF.Type)
    getConstraintsAndTypeArgs = \case
      (arg LF.:-> t)
        | isConstraint arg -> let (consts, args, ret) = getConstraintsAndTypeArgs t in (arg : consts, args, ret)
        | otherwise -> let (consts, args, ret) = getConstraintsAndTypeArgs t in (consts, arg : args, ret)
      t -> ([], [], t)

    -- Reads the type arguments, value arguments and match type of a pattern via its $mP type
    -- See patsynDecls for more detail on $mP
    extractPatSynTypeData :: LF.Type -> Maybe ([(LF.TypeVarName, LF.Kind)], [LF.Type], LF.Type)
    extractPatSynTypeData (view _TForalls -> (tyargs, getConstraintsAndTypeArgs -> (_, matchtype : builder : _, _))) =
      pure (drop 2 tyargs, dropIfOnlyVoid $ snd3 $ getConstraintsAndTypeArgs builder, matchtype)
      where
        dropIfOnlyVoid :: [LF.Type] -> [LF.Type]
        dropIfOnlyVoid [LF.TCon con] | con == unboxedVoidTCon (LF.versionMajor $ envLfVersion env) = []
        dropIfOnlyVoid ts = ts
    extractPatSynTypeData _ = Nothing

    -- Pattern implementations are replaced by the original def, as per any other stub
    -- however pattern stubs need a valid pattern for the given types in the stubs, there is no "Undefined" type
    -- We use view patterns and explicitly bidirectional patterns to avoid this problem
    -- pattern P a b <...> <- (undefined -> (a, b, <...>)) where P a b <...> = undefined
    -- This appeases the type checker
    -- We identify pattern synonyms by searching for definitions of this form
    -- $mP : forall (rep : *) (r : *) (<...tyargs> : *). <matchtype> -> (<...args> -> r) -> (Void# -> r) -> r
    -- which represents the following pattern:
    -- pattern P : forall <...tyargs> : <...args> -> <matchtype>
    -- Note that for no arguments, `<...args> -> r` will be `Void# -> r`, rather than simply `r`
    -- We determine if a pattern has a builder by existing of a $bP value
    -- There may also be a $mfieldsP which gives field names for record synonyms
    patsynDecls :: [Gen (LHsDecl GhcPs)]
    patsynDecls = do
      LF.DefValue
        { dvalBinder = 
          ( LF.ExprValName (T.stripPrefix "$m" -> Just name)
          , extractPatSynTypeData -> Just (tyargs, args, matchtype)
          )
        } <- NM.toList $ LF.moduleValues $ envMod env
      let hasBuilder = NM.member (LF.ExprValName $ "$b" <> name) $ LF.moduleValues $ envMod env
          mGetFieldNames = do
            LF.DefValue {dvalBinder=(_, LFC.decodeFieldNames -> Just labels)} <-
              NM.lookup (LF.ExprValName $ "$mfields" <> name) $ LF.moduleValues $ envMod env
            pure $ traverse mkRdrNameUnqual labels
          isInfix = NM.member (LF.ExprValName $ "$minfix" <> name) $ LF.moduleValues $ envMod env
          sigDef :: Gen (LHsDecl GhcPs) = do
            -- Pattern synonyms don't like rankN foralls, so we join them into one
            t <- convTypeJoiningForalls env reexportedClasses $ mkTForalls tyargs $ mkTFuns args matchtype
            pure $ noLoc . SigD noExt . PatSynSig noExt [mkRdrName name] $ HsIB noExt $ noLoc t
          patDef :: Gen (LHsDecl GhcPs) = do
            errCall <- mkErrorCall env "patsyn bind"
            let builderStub = mkMatchGroup FromSource [mkSimpleMatch (FunRhs (mkRdrName name) Prefix NoSrcStrict) [nlWildPat | _ <- args] errCall]
                defaultArgNames = (\c -> mkRdrName $ T.pack [c]) <$> take (length args) ['a'..]
            (argConType, argNames) <-
              case (mGetFieldNames, isInfix) of
                (Just getNames, False) -> do
                  names <- getNames
                  pure (RecCon $ (\name -> RecordPatSynField name name) <$> names, names)
                -- Infix always provides 2 args, GHC invariant
                (Nothing, True) -> pure (InfixCon (head defaultArgNames) (defaultArgNames !! 1), defaultArgNames)
                (Nothing, False) -> pure (PrefixCon defaultArgNames, defaultArgNames)
                (Just _, True) -> error $ "Internal error: Pattern " <> T.unpack name <> " is marked as infix and includes labels, invalid pattern encoding."
            pure $ noLoc . ValD noExt . PatSynBind noExt $ PSB
              noExt
              (mkRdrName name)
              argConType
              (ParPat noExt $ noLoc $ ViewPat noExt errCall (TuplePat noExt [VarPat noExt name | name <- argNames] Boxed))
              (if hasBuilder then ExplicitBidirectional builderStub else Unidirectional)
          
      [sigDef, patDef]

    completePragmaDecls :: [Gen (LHsDecl GhcPs)]
    completePragmaDecls = makeCompletePragma <$> getCompleteExprs
      where
        makeCompletePragma :: LFC.LFMetadataCompleteMatch LFC.QualName -> Gen (LHsDecl GhcPs)
        makeCompletePragma match = do
          -- Parser only allows the pragma to contain unqualified names, but supports those names coming from any module/package
          -- (as long as one name comes from this module)
          matchersRdrNames <- traverse (`mkRdrNameUnqualUnsafe` NoImpSpec) $ LFC.matchers match
          -- Similarly, Parser will not allow qualified symbol data types (such as tuple) for the subject, so we unqualify those too
          subjectRdrName <- mkRdrNameUnqualUnsafeIfSymbol $ LFC.subject match
          pure $ noLoc . SigD noExt $ CompleteMatchSig
            noExt 
            NoSourceText
            (noLoc matchersRdrNames)
            (Just subjectRdrName)
        getCompleteExprs :: [LFC.LFMetadataCompleteMatch LFC.QualName]
        getCompleteExprs = do
          LF.DefValue
            { dvalBinder = 
              ( LF.ExprValName (T.stripPrefix "$complete" -> Just _)
              , LFC.decodeLFMetadataCompleteMatch -> Just match
              )
            } <- NM.toList $ LF.moduleValues $ envMod env
          pure match

    warningDecls :: [LHsDecl GhcPs]
    warningDecls = mapMaybe makeWarning getWarningExprs
      where
        makeWarning :: LFC.LFMetadataWarning -> Maybe (LHsDecl GhcPs)
        -- Exclude methods that have been re-exported, as deprecations must be in the same module as the definitions
        makeWarning (LFC.LFMetadataWarning (Just subject) _) | isValOcc subject && T.pack (occNameString subject) `Set.member` reexportedClassMethods = Nothing
        makeWarning (LFC.LFMetadataWarning (Just subject) warningTxt) =
           Just . noLoc . WarningD noExt $ Warnings
            noExt
            (SourceText $ if LFC.warningTxtIsDeprecation warningTxt then "{-# DEPRECATED" else "{-# WARNING")
            [noLoc $ Warning noExt [noLoc $ mkRdrUnqual subject] warningTxt]
        -- TODO[SW]: We do not support module level warnings, as GHC does not reconstruct the source correctly.
        -- This isn't needed for Daml currently, but we should consider adding support for this in the future.
        makeWarning (LFC.LFMetadataWarning Nothing _) = Nothing

        getWarningExprs :: [LFC.LFMetadataWarning]
        getWarningExprs = do
          LF.DefValue
            { dvalBinder = 
              ( LFC.unWarningName -> Just _
              , LFC.decodeLFMetadataWarning -> Just warning
              )
            } <- NM.toList $ LF.moduleValues $ envMod env
          pure warning

    -- | Generate instance declarations from dictionary functions.
    instanceDecls :: [Gen (Maybe (LHsDecl GhcPs))]
    instanceDecls = do
        dval@LF.DefValue {..} <- sortOn (Down . nameKey) $ NM.toList $ LF.moduleValues $ envMod env
        Just dfunSig <- [getDFunSig (LF.versionMajor (envLfVersion env)) dval]
        guard (shouldExposeInstance dval)
        let clsName = LF.qualObject $ dfhName $ dfsHead dfunSig
        let expandedTy = panicOnError $ expandSynonyms (envWorld env) $ snd dvalBinder
        case find (isDuplicate expandedTy . LF.qualObject) (MS.findWithDefault [] clsName $ depInstances $ envDependencyInfo env) of
            Just qualInstance ->
                -- If the instance already exists, we still
                -- need to import it so that we can refer to it from other
                -- instances. Note use of emitModRef directly to specify an EmptyImpSpec,
                -- as we only need instances here. Wildcard imports here can create 
                -- namespace collisions which cause problems for `COMPLETE` pragmas, as they
                -- can only reference names unqualified
                pure $ Nothing <$ emitModRef ModRef
                    { modRefModule = LF.qualModule qualInstance
                    , modRefOrigin = importOriginFromPackageRef (envConfig env) $ LF.qualPackage qualInstance
                    , modRefImpSpec = EmptyImpSpec
                    }
            Nothing -> pure $ do
                polyTy <- HsIB noExt . noLoc <$> convDFunSig env reexportedClasses dfunSig
                binds <- genInstanceBinds dfunSig
                pure . Just . noLoc . InstD noExt . ClsInstD noExt $ ClsInstDecl
                    { cid_ext = noExt
                    , cid_poly_ty = polyTy
                    , cid_binds = binds
                    , cid_sigs = []
                    , cid_tyfam_insts = []
                    , cid_datafam_insts = []
                    , cid_overlap_mode = getOverlapMode (fst dvalBinder)
                    }
      where
        -- Split a DefValue's name, into the lexical part and the numeric part
        -- if it exists. For example, the name "$dFooBar123" is split into a
        -- pair ("$dFooBar", Just 123), and the name "$dFooBar" would be turned
        -- into ("$dFooBar", Nothing). This gives us the correct (or, close
        -- enough) order for recreating dictionary function names in GHC without
        -- mismatches.
        --
        -- See issue #7362, and the corresponding regression test in the
        -- packaging test suite.
        nameKey :: LF.DefValue -> (T.Text, Maybe Int)
        nameKey dval =
            let name = LF.unExprValName (fst (LF.dvalBinder dval))
                (intR,tagR) = T.span isDigit (T.reverse name)
            in (T.reverse tagR, readMay (T.unpack (T.reverse intR)))

        getOverlapMode :: LF.ExprValName -> Maybe (Located OverlapMode)
        getOverlapMode name = do
            dval <- NM.lookup (LFC.overlapModeName name) (LF.moduleValues (envMod env))
            mode <- LFC.decodeOverlapMode (snd (LF.dvalBinder dval))
            Just (noLoc mode)

        genInstanceBinds :: DFunSig -> Gen (LHsBinds GhcPs)
        genInstanceBinds DFunSig{..}
            | DFunHeadNormal{..} <- dfsHead
            , Right (LF.TStruct fields, _warnings) <-
                LF.runGamma (envWorld env) (envLfVersion env) $
                    LF.introTypeVars dfsBinders $ LF.expandSynApp dfhName dfhArgs
            = listToBag <$> sequence
                [ noLoc <$> mkStubBind env (mkRdrName methodName) methodType
                | (fieldName, LF.TUnit LF.:-> methodType) <- fields
                , Just methodName <- [getClassMethodName fieldName]
                ]

            | otherwise
            = pure emptyBag

    interfaceDecls :: [Gen (LHsDecl GhcPs)]
    interfaceDecls = do
        interface <- NM.toList $ LF.moduleInterfaces $ envMod env
        meth <- NM.toList $ LF.intMethods interface
        pure $ do
            interfaceType <- convType env reexportedClasses . LF.TCon . qualify . LF.intName $ interface
            methodType <- convType env reexportedClasses $ LF.ifmType meth
            cls <- mkDesugarType env "HasMethod"
            let methodNameSymbol = HsTyLit noExt $ HsStrTy NoSourceText $ fsFromText $ LF.unMethodName $ LF.ifmName meth
                args =
                    [ interfaceType
                    , methodNameSymbol
                    , methodType
                    ]
                sig :: LHsSigType GhcPs
                sig =
                    HsIB noExt $ noLoc $
                        foldl'
                            (HsAppTy noExt . noLoc)
                            cls
                            (map noLoc args)
            pure $ noLoc . InstD noExt . ClsInstD noExt $ ClsInstDecl
                { cid_ext = noExt
                , cid_poly_ty = sig
                , cid_binds = emptyBag
                , cid_sigs = []
                , cid_tyfam_insts = []
                , cid_datafam_insts = []
                , cid_overlap_mode = Nothing
                }

    fixityDecls :: [Gen (LHsDecl GhcPs)]
    fixityDecls = do
      (name, fixity) <- fixityDefs
      pure $ pure $
        noLoc $
          SigD NoExt $
            FixSig NoExt $
              FixitySig NoExt [mkRdrName name] fixity
      where
        -- NOTE(MA): An OccName is just a string and a namespace. However, in the surface
        -- language, there's no way to specify a fixity for a particular namespace;
        -- e.g. given
        --   data Pair a b = Pair a b
        --   infixr 5 `Pair`
        -- the fixity declaration applies to _both_ the type constructor `Pair`
        -- and the data constructor `Pair`, and there's no way to specify their
        -- fixities separately.
        -- Thus, we discard the namespace information and only keep the string.
        -- The nubbing step is necessary because `mi_fixities` does keep one entry
        -- per name, per namespace, so there will be "duplicates" in the metadata.
        fixityDefs :: [(T.Text, Fixity)]
        fixityDefs
          = filter (shouldExposeFixityDef . fst)
          $ nubOrdOn fst
          $ fmap (first (T.pack . occNameString))
          $ do
            LF.DefValue {dvalBinder=(name, ty)} <- NM.toList . LF.moduleValues $ envMod env
            Just _ <- [LFC.unFixityName name] -- We don't care about the indices
            Just fixity <- [LFC.decodeFixityInfo ty]
            pure fixity

        shouldExposeFixityDef :: T.Text -> Bool
        shouldExposeFixityDef t = t `Set.notMember` reexportedClassMethods

    hiddenRefMap :: HMS.HashMap Ref Bool
    hiddenRefMap = envHiddenRefMap env

    isHidden :: Ref -> Bool
    isHidden ref =
        case HMS.lookup ref hiddenRefMap of
            Nothing -> error
                ("Internal Error: Missing type dependency from hiddenRefMap: "
                <> show ref)
            Just b -> b

    qualify :: a -> LF.Qualified a
    qualify x = LF.Qualified
        { qualPackage = LF.ImportedPackageId (configSelfPkgId config)
        , qualModule = lfModName
        , qualObject = x
        }

    shouldExposeDefDataType :: LF.DefDataType -> Bool
    shouldExposeDefDataType LF.DefDataType{..}
        = not (isHidden (RTypeCon (qualify dataTypeCon)))

    shouldExposeDefTypeSyn :: LF.DefTypeSyn -> Bool
    shouldExposeDefTypeSyn LF.DefTypeSyn{..}
        = not (isHidden (RTypeSyn (qualify synName)))

    patternSynonymRecordNames :: Set.Set T.Text
    patternSynonymRecordNames = Set.fromList $ do
      LF.DefValue
        { dvalBinder = 
          ( LF.ExprValName (T.stripPrefix "$mfields" -> Just _)
          , LFC.decodeFieldNames -> Just labels
          )
        } <- NM.toList $ LF.moduleValues $ envMod env
      fsToText . occNameFS . LF.qualObject . LFC.unQualName <$> labels

    shouldExposeDefValue :: LF.DefValue -> Bool
    shouldExposeDefValue LF.DefValue{..}
        | (lfName, lfType) <- dvalBinder
        = not (isInternalName (LF.unExprValName lfName))
        && not (any isHidden (DL.toList (refsFromType lfType)))
        && (LF.moduleNameString lfModName /= "GHC.Prim")
        && not (LF.unExprValName lfName `Set.member` classMethodNames)
        && not (LF.unExprValName lfName `Set.member` patternSynonymRecordNames)

    isInternalName :: T.Text -> Bool
    isInternalName t = case T.stripPrefix "$" t of
      Nothing -> False
      Just s -> T.any (not . GHC.Lexeme.isVarSymChar) s

    shouldExposeInstance :: LF.DefValue -> Bool
    shouldExposeInstance LF.DefValue{..}
        = isDFunBody dvalBody
        && not (isHidden (RValue (qualify (fst dvalBinder))))

    convDataCons :: T.Text -> LF.DataCons -> Gen [LConDecl GhcPs]
    convDataCons dataTypeCon0 = \case
        LF.DataRecord fields -> do
            fields' <- mapM (uncurry (mkConDeclField env)) fields
            pure [ mkConDecl occName (RecCon (noLoc fields')) ]
        LF.DataVariant cons -> do
            let hasExactlyOneConstructor = length cons == 1
            sequence
                [ mkConDecl (occNameFor conName) <$> convConDetails hasExactlyOneConstructor ty
                | (conName, ty) <- cons
                ]
        LF.DataEnum cons -> do
            when (length cons == 1) (void $ mkGhcType env "DamlEnum")
                -- Single constructor enums spawn a reference to
                -- GHC.Types.DamlEnum in the daml-preprocessor.
            pure
                [ mkConDecl (occNameFor conName) (PrefixCon [])
                | conName <- cons
                ]
        LF.DataInterface -> do
            opaque <- mkGhcType env "Opaque"
            pure [mkConDecl occName (PrefixCon [noLoc opaque])]
      where
        occName = mkOccName varName (T.unpack dataTypeCon0)
        occNameFor (LF.VariantConName c) = mkOccName varName (T.unpack c)

        mkConDecl :: OccName -> HsConDeclDetails GhcPs -> LConDecl GhcPs
        mkConDecl conName details = noLoc $ ConDeclH98
            { con_ext = noExt
            , con_name = noLoc $ mkConRdr env thisModule conName
            , con_forall = noLoc False -- No foralls from existentials
            , con_ex_tvs = [] -- No existential type vars.
            , con_mb_cxt = Nothing
            , con_doc = Nothing
            , con_args = details
            }

        convConDetails :: Bool -> LF.Type -> Gen (HsConDeclDetails GhcPs)
        convConDetails hasExactlyOneConstructor = \case
            -- nullary variant constructor (see issue #7207)
            --
            -- We translate a variant constructor `C ()` to `C` in Daml. But
            -- if it's the only constructor, we leave it as `C ()` to distinguish
            -- it from an enum type.
            LF.TUnit | not hasExactlyOneConstructor ->
                pure $ PrefixCon []

            -- variant record constructor
            LF.TConApp LF.Qualified{..} _
                | LF.TypeConName ns <- qualObject
                , length ns == 2 ->
                    case MS.lookup ns (sumProdRecords $ envMod env) of
                        Nothing ->
                            error $ "Internal error: Could not find generated record type: " <> T.unpack (T.intercalate "." ns)
                        Just fs ->
                            RecCon . noLoc <$> mapM (uncurry (mkConDeclField env)) fs

            -- normal payload
            ty ->
                PrefixCon . pure . noLoc <$> convType env reexportedClasses ty

    -- imports needed by the module declarations
    imports
     =
        [ modRefImport config modRef
        | modRef@ModRef{..} <- Set.toList modRefs
         -- don’t import ourselves
        , not (modRefModule == lfModName && modRefOrigin == FromPackage (configSelfPkgId config))
        -- GHC.Prim doesn’t need to and cannot be explicitly imported (it is not exposed since the interface file is black magic
        -- hardcoded in GHC).
        , modRefModule /= LF.ModuleName ["CurrentSdk", "GHC", "Prim"]
        ]

getTypeClassFields :: LF.Type -> Maybe [(LF.FieldName, LF.Type)]
getTypeClassFields = \case
    LF.TStruct fields | all isTypeClassField fields -> Just fields
    LF.TUnit -> Just []
        -- Type classes with no fields are translated to TUnit
        -- since LF structs need to have a non-zero number of
        -- fields.
    _ -> Nothing

isTypeClassField :: (LF.FieldName, LF.Type) -> Bool
isTypeClassField = \case
    (fieldName, LF.TUnit LF.:-> _) ->
        isSuperClassField fieldName || isJust (getClassMethodName fieldName)
    _ ->
        False

mkConRdr :: Env -> Module -> OccName -> RdrName
mkConRdr env thisModule
 | envQualifyThisModule env = mkOrig thisModule
 | otherwise = mkRdrUnqual

mkDataDecl :: Env -> Module -> LHsContext GhcPs -> NewOrData -> OccName -> LF.IsSerializable -> [(LF.TypeVarName, LF.Kind)] -> [LConDecl GhcPs] -> Gen (LHsDecl GhcPs)
mkDataDecl env thisModule ctxt newOrData occName isSerializable tyVars cons = do
    tyVars' <- mapM (convTyVarBinder env) tyVars
    derivs <- case configSerializableInference (envConfig env) of
        ExplicitSerializable | LF.getIsSerializable isSerializable -> do
            serializeClass <- mkDesugarType env "Serializable"
            pure
                [ noLoc $ HsDerivingClause
                    { deriv_clause_ext = noExt
                    , deriv_clause_strategy = Nothing
                    , deriv_clause_tys = noLoc
                        [ HsIB noExt $ noLoc serializeClass
                        ]
                    }
                ]
        _ -> pure []
    pure . noLoc . TyClD noExt $ DataDecl
        { tcdDExt = noExt
        , tcdLName = noLoc $ mkConRdr env thisModule occName
        , tcdTyVars = HsQTvs noExt tyVars'
        , tcdFixity = Prefix
        , tcdDataDefn =
            HsDataDefn
                { dd_ext = noExt
                , dd_ND = newOrData
                , dd_ctxt = ctxt
                , dd_cType = Nothing
                , dd_kindSig = Nothing
                , dd_cons = cons
                , dd_derivs = noLoc derivs
                }
        }

-- | Make a binding of the form "x = error \"data-dependency stub\"". If a qualified name is passed,
-- we turn the left-hand side into the unqualified form of that name (LHS
-- must always be unqualified), and the right-hand side remains qualified.
mkStubBind :: Env -> Located RdrName -> LF.Type -> Gen (HsBind GhcPs)
mkStubBind env lname ty = do
    -- Producing an expression that GHC will accept for
    -- an arbitrary type:
    --
    -- 1. A simple recursive binding x = x falls apart in the presence of
    --    AllowAmbiguousTypes.
    -- 2. TypeApplications could in theory fix this but GHC is
    --    extremely pedantic when it comes to which type variables are
    --    in scope, e.g., the following is an error
    --
    --    f :: (forall a. Show a => a -> String)
    --    f = f @a -- not in scope error
    --
    --    So making that actually work is very annoying.
    -- 3. One would hope that just calling `error` does the trick but that
    --    fails due to ImpredicativeTypes in something like Lens s t a b -> Lens s t a b.
    --
    -- The solution we use is to count the number of arguments and add wildcard
    -- matches so that the type variable in `error`s type only needs to be
    -- unified with the non-impredicative result.
    lexpr <- mkErrorCall env "data-dependency stub"
    let args = countFunArgs ty
    let lgrhs = noLoc $ GRHS noExt [] lexpr :: LGRHS GhcPs (LHsExpr GhcPs)
        grhss = GRHSs noExt [lgrhs] (noLoc $ EmptyLocalBinds noExt)
        lnameUnqual = noLoc . mkRdrUnqual . rdrNameOcc $ unLoc lname
        matchContext = FunRhs lnameUnqual Prefix NoSrcStrict
        lmatch = noLoc $ Match noExt matchContext (replicate args $ noLoc (WildPat noExt)) Nothing grhss
        lalts = noLoc [lmatch]
        bind = FunBind noExt lnameUnqual (MG noExt lalts Generated) WpHole []
    pure bind
  where
    countFunArgs = \case
        (arg LF.:-> t)
          | isConstraint arg -> countFunArgs t
          | otherwise -> 1 + countFunArgs t
        LF.TForall _ t -> countFunArgs t
        _ -> 0


mkErrorCall :: Env -> String -> Gen (LHsExpr GhcPs)
mkErrorCall env msg = do
    ghcErr <- genStableModule env primUnitId (LF.ModuleName ["GHC", "Err"])
    dataString <- genStableModule env primUnitId (LF.ModuleName ["Data", "String"])
    let errorFun = noLoc $ HsVar noExt $ noLoc $ mkOrig ghcErr $ mkOccName varName "error" :: LHsExpr GhcPs
    let fromStringFun = noLoc $ HsVar noExt $ noLoc $ mkOrig dataString $ mkOccName varName "fromString" :: LHsExpr GhcPs
    let errorMsg = noLoc $ HsLit noExt (HsString (SourceText $ show msg) $ mkFastString msg) :: LHsExpr GhcPs
    pure $ noLoc $ HsPar noExt $ noLoc $ HsApp noExt errorFun (noLoc $ HsPar noExt $ noLoc $ HsApp noExt fromStringFun errorMsg)

mkConDeclField :: ComponentVersioned => Env -> LF.FieldName -> LF.Type -> Gen (LConDeclField GhcPs)
mkConDeclField env fieldName fieldTy = do
    fieldTy' <- convType env MS.empty fieldTy
    pure . noLoc $ ConDeclField
        { cd_fld_ext = noExt
        , cd_fld_doc = Nothing
        , cd_fld_names =
            [ noLoc $ FieldOcc { extFieldOcc = noExt, rdrNameFieldOcc = mkRdrName $ LF.unFieldName fieldName } ]
        , cd_fld_type = noLoc fieldTy'
        }

isConstraint :: LF.Type -> Bool
isConstraint = \case
    LF.TSynApp _ _ -> True
    LF.TStruct fields -> and
        [ isSuperClassField fieldName && isConstraint fieldType
        | (fieldName, fieldType) <- fields
        ]
    _ -> False

genModule :: Env -> LF.SelfOrImportedPackageId -> LF.ModuleName -> Gen Module
genModule env pkgRef modName = do
    let config = envConfig env
        origin = importOriginFromPackageRef config pkgRef
    genModuleAux config origin modName

importOriginFromPackageRef :: Config -> LF.SelfOrImportedPackageId -> ImportOrigin
importOriginFromPackageRef Config {..} = \case
    LF.ImportedPackageId pkgId
        | Just unitId <- MS.lookup pkgId configStablePackages -> FromCurrentSdk unitId
        | otherwise -> FromPackage pkgId
    LF.SelfPackageId -> FromPackage configSelfPkgId

genStableModule :: Env -> UnitId -> LF.ModuleName -> Gen Module
genStableModule env currentSdkPkg = genModuleAux (envConfig env) (FromCurrentSdk currentSdkPkg)

prefixModuleName :: [T.Text] -> LF.ModuleName -> LF.ModuleName
prefixModuleName prefix (LF.ModuleName mod) = LF.ModuleName (prefix <> mod)

prefixDependencyModule :: LF.PackageId -> LF.ModuleName -> LF.ModuleName
prefixDependencyModule (LF.PackageId pkgId) = prefixModuleName ["Pkg_" <> pkgId]

genModuleAux :: Config -> ImportOrigin -> LF.ModuleName -> Gen Module
genModuleAux conf origin moduleName = do
    let modRef = ModRef moduleName origin QualifiedImpSpec
    let ghcModuleName = (unLoc . ideclName . unLoc . modRefImport conf) modRef
    let unitId = case origin of
            FromCurrentSdk unitId -> unitId
            FromPackage pkgId -> configGetUnitId conf (LF.ImportedPackageId pkgId)
    emitModRef modRef
    pure $ mkModule unitId ghcModuleName

-- | We cannot refer to a class C reexported from the current module M using M.C. Therefore
-- we have to rewrite it to the original module. The map only contains type synonyms reexported
-- from the current module.
rewriteClassReexport :: Env -> MS.Map LF.TypeSynName LF.PackageId -> LF.Qualified LF.TypeSynName -> LF.Qualified LF.TypeSynName
rewriteClassReexport env reexported syn@LF.Qualified{..}
  | Just reexportPkgId <- MS.lookup qualObject reexported
  -- Only rewrite a reference to the current module
  , case qualPackage of
        LF.SelfPackageId -> True
        LF.ImportedPackageId synPkgId -> synPkgId == configSelfPkgId (envConfig env)
  , LF.moduleName (envMod env) == qualModule
  = syn { LF.qualPackage = LF.ImportedPackageId reexportPkgId }
  | otherwise = syn


convType :: ComponentVersioned => Env -> MS.Map LF.TypeSynName LF.PackageId -> LF.Type -> Gen (HsType GhcPs)
convType env reexported =
    \case
        LF.TVar tyVarName -> pure $
            HsTyVar noExt NotPromoted $ mkRdrName $ LF.unTypeVarName tyVarName

        ty1 LF.:-> ty2 -> do
            ty1' <- convTypeLiftingConstraintTuples env reexported ty1
            ty2' <- convType env reexported ty2
            pure $ if isConstraint ty1
                then HsParTy noExt (noLoc $ HsQualTy noExt (noLoc [noLoc ty1']) (noLoc ty2'))
                else HsParTy noExt (noLoc $ HsFunTy noExt (noLoc ty1') (noLoc ty2'))

        LF.TSynApp (rewriteClassReexport env reexported -> LF.Qualified{..}) lfArgs -> do
            ghcMod <- genModule env qualPackage qualModule
            let tyname = case LF.unTypeSynName qualObject of
                    [n] -> n
                    ns -> error ("DamlDependencies: unexpected typeclass name " <> show ns)
                tyvar = HsTyVar noExt NotPromoted . noLoc
                    . mkOrig ghcMod . mkOccName clsName $ T.unpack tyname
            args <- mapM (convType env reexported) lfArgs
            pure $ HsParTy noExt (noLoc $ foldl' (HsAppTy noExt . noLoc) tyvar (map noLoc args))

        ty | Just text <- getPromotedText (LF.versionMajor (envLfVersion env)) ty ->
            pure $ HsTyLit noExt (HsStrTy NoSourceText (mkFastString $ T.unpack text))

        LF.TCon LF.Qualified {..}
            | qualModule == LF.ModuleName ["DA", "Types"]
            , [name] <- LF.unTypeConName qualObject
            , Just n <- stripPrefix "Tuple" $ T.unpack name
            , Just i <- readMay n
            , 2 <= i && i <= 20
            -> mkTuple i

        LF.TCon LF.Qualified {..} ->
            case LF.unTypeConName qualObject of
                [name] -> do
                    ghcMod <- genModule env qualPackage qualModule
                    pure . HsTyVar noExt NotPromoted . noLoc
                        . mkOrig ghcMod . mkOccName varName $ T.unpack name
                cs -> errTooManyNameComponents cs
        LF.TApp ty1 ty2 -> do
            ty1' <- convType env reexported ty1
            ty2' <- convType env reexported ty2
            pure . HsParTy noExt . noLoc $ HsAppTy noExt (noLoc ty1') (noLoc ty2')
        LF.TBuiltin builtinTy -> convBuiltInTy env builtinTy
        LF.TForall {..} -> do
            binder <- convTyVarBinder env forallBinder
            body <- convType env reexported forallBody
            pure . HsParTy noExt . noLoc $ HsForAllTy noExt [binder] (noLoc body)

        ty@(LF.TStruct fls)
            | isConstraint ty -> do
                fieldTys <- mapM (convTypeLiftingConstraintTuples env reexported . snd) fls
                pure $ HsTupleTy noExt HsConstraintTuple (map noLoc fieldTys)

            | otherwise ->
                error ("Unexpected: Bare LF struct type that does not represent constraint tuple in data-dependencies. " <> show ty)

        LF.TNat n -> pure $
            HsTyLit noExt (HsNumTy NoSourceText (LF.fromTypeLevelNat n))
  where
    mkTuple :: Int -> Gen (HsType GhcPs)
    mkTuple i =
        pure $ HsTyVar noExt NotPromoted $
        noLoc $ mkRdrUnqual $ occName $ tupleTyConName BoxedTuple i

-- | We need to lift constraint tuples up to type synonyms
-- when they occur in a function domain or in an instance context,
-- otherwise GHC will expand them out as regular constraints.
-- See issues https://github.com/digital-asset/daml/issues/9663,
--            https://github.com/digital-asset/daml/issues/11455
convTypeLiftingConstraintTuples :: ComponentVersioned => Env -> MS.Map LF.TypeSynName LF.PackageId -> LF.Type -> Gen (HsType GhcPs)
convTypeLiftingConstraintTuples env reexported = go where
    go = \case
        ty@(LF.TStruct fls) | isConstraint ty -> do
            let freeVars = map LF.unTypeVarName . Set.toList $ LF.freeVars ty
            fieldTys <- mapM (go . snd) fls
            tupleTyName <- freshTypeName env
            emitHsDecl . noLoc . TyClD noExt $ SynDecl
                { tcdSExt = noExt
                , tcdLName = tupleTyName
                , tcdTyVars = HsQTvs noExt $ map mkUserTyVar freeVars
                , tcdFixity = Prefix
                , tcdRhs = noLoc $ HsTupleTy noExt HsConstraintTuple (map noLoc fieldTys)
                }
            pure $ foldl'
                (\ accum freeVar ->
                    HsParTy noExt
                    . noLoc . HsAppTy noExt (noLoc accum)
                    . noLoc . HsTyVar noExt NotPromoted
                    $ mkRdrName freeVar )
                (HsTyVar noExt NotPromoted tupleTyName)
                freeVars

        ty ->
            convType env reexported ty

-- Pattern synonyms do not like separated foralls for each type variable, but our construction of LF types keeps these separate
-- This method folds root foralls into one before converting the rest of the type
-- It is equivalent to `convType` if the root node is not a TForall
convTypeJoiningForalls :: ComponentVersioned => Env -> MS.Map LF.TypeSynName LF.PackageId -> LF.Type -> Gen (HsType GhcPs)
convTypeJoiningForalls env reexported =
    \case
        LF.TForalls forallBinders forallBody -> do
            binders <- traverse (convTyVarBinder env) forallBinders
            body <- convType env reexported forallBody
            pure . HsParTy noExt . noLoc $ HsForAllTy noExt binders (noLoc body)
        t -> convType env reexported t

convBuiltInTy :: ComponentVersioned => Env -> LF.BuiltinType -> Gen (HsType GhcPs)
convBuiltInTy env =
    \case
        LF.BTInt64 -> mkGhcType env "Int"
        LF.BTText -> mkGhcType env "Text"
        LF.BTTimestamp -> mkLfInternalType env "Time"
        LF.BTDate -> mkLfInternalType env "Date"
        LF.BTParty -> mkLfInternalType env "Party"
        LF.BTUnit -> pure $ mkTyConTypeUnqual unitTyCon
        LF.BTBool -> mkGhcType env "Bool"
        LF.BTList -> pure $ mkTyConTypeUnqual listTyCon
        LF.BTUpdate -> mkLfInternalType env "Update"
        LF.BTContractId -> mkLfInternalType env "ContractId"
        LF.BTOptional -> mkLfInternalPrelude env "Optional"
        LF.BTTextMap -> mkLfInternalType env "TextMap"
        LF.BTGenMap -> mkLfInternalType env "Map"
        LF.BTArrow -> pure $ mkTyConTypeUnqual funTyCon
        LF.BTNumeric -> mkGhcType env "Numeric"
        LF.BTAny -> mkLfInternalType env "Any"
        LF.BTTypeRep -> mkLfInternalType env "TypeRep"
        LF.BTRoundingMode -> mkGhcType env "RoundingMode"
        LF.BTBigNumeric -> mkGhcType env "BigNumeric"
        LF.BTAnyException -> mkLfInternalType env "AnyException"
        LF.BTFailureCategory -> mkInternalFailTypes env "FailureCategory"

errTooManyNameComponents :: [T.Text] -> a
errTooManyNameComponents cs =
    error $
    "Internal error: Dalf contains type constructors with more than two name components: " <>
    (T.unpack $ T.intercalate "." cs)

convKind :: Env -> LF.Kind -> Gen (LHsKind GhcPs)
convKind env = \case
    LF.KStar -> pure . noLoc $ HsStarTy noExt False
    LF.KNat -> noLoc <$> mkGhcType env "Nat"
    LF.KArrow k1 k2 -> do
        k1' <- convKind env k1
        k2' <- convKind env k2
        pure . noLoc . HsParTy noExt . noLoc $ HsFunTy noExt k1' k2'

convTyVarBinder :: Env -> (LF.TypeVarName, LF.Kind) -> Gen (LHsTyVarBndr GhcPs)
convTyVarBinder env = \case
    (LF.TypeVarName tyVar, LF.KStar) ->
        pure $ mkUserTyVar tyVar
    (LF.TypeVarName tyVar, kind) ->
        mkKindedTyVar tyVar <$> convKind env kind

mkUserTyVar :: T.Text -> LHsTyVarBndr GhcPs
mkUserTyVar =
    noLoc .
    UserTyVar noExt . noLoc . mkRdrUnqual . mkOccName tvName . T.unpack

mkKindedTyVar :: T.Text -> LHsKind GhcPs -> LHsTyVarBndr GhcPs
mkKindedTyVar name = noLoc .
    (KindedTyVar noExt . noLoc . mkRdrUnqual . mkOccName tvName $ T.unpack name)

mkRdrName :: T.Text -> Located RdrName
mkRdrName = noLoc . mkRdrUnqual . mkOccName varName . T.unpack

sumProdRecords :: LF.Module -> MS.Map [T.Text] [(LF.FieldName, LF.Type)]
sumProdRecords m =
    MS.fromList
        [ (dataTyCon, fs)
        | LF.DefDataType {..} <- NM.toList $ LF.moduleDataTypes m
        , let dataTyCon = LF.unTypeConName dataTypeCon
        , length dataTyCon == 2
        , LF.DataRecord fs <- [dataCons]
        ]

mkStableType :: Env -> UnitId -> LF.ModuleName -> String -> Gen (HsType GhcPs)
mkStableType env unitId modName tyName = do
    ghcMod <- genStableModule env unitId modName
    pure . HsTyVar noExt NotPromoted . noLoc
        . mkOrig ghcMod $ mkOccName varName tyName

mkGhcType :: Env -> String -> Gen (HsType GhcPs)
mkGhcType env = mkStableType env primUnitId $
    LF.ModuleName ["GHC", "Types"]

mkLfInternalType :: ComponentVersioned => Env -> String -> Gen (HsType GhcPs)
mkLfInternalType env = mkStableType env damlStdlib $
    LF.ModuleName ["DA", "Internal", "LF"]

mkDesugarType :: Env -> String -> Gen (HsType GhcPs)
mkDesugarType env = mkStableType env primUnitId $
    LF.ModuleName ["DA", "Internal", "Desugar"]

mkLfInternalPrelude :: ComponentVersioned => Env -> String -> Gen (HsType GhcPs)
mkLfInternalPrelude env = mkStableType env damlStdlib $
    LF.ModuleName ["DA", "Internal", "Prelude"]

mkInternalFailTypes :: ComponentVersioned => Env -> String -> Gen (HsType GhcPs)
mkInternalFailTypes env = mkStableType env damlStdlib $
    LF.ModuleName ["DA", "Internal", "Fail", "Types"]

mkTyConTypeUnqual :: TyCon -> HsType GhcPs
mkTyConTypeUnqual tyCon = HsTyVar noExt NotPromoted . noLoc $ mkRdrUnqual (occName name)
    where name = getName tyCon

-- | Generate the full source for a daml-lf package.
generateSrcPkgFromLf :: ComponentVersioned => Config -> LF.Package -> [(NormalizedFilePath, String)]
generateSrcPkgFromLf envConfig pkg = do
    mod <- NM.toList $ LF.packageModules pkg
    let fp =
            toNormalizedFilePath' $
            (joinPath $ map T.unpack $ LF.unModuleName $ LF.moduleName mod) <.>
            ".daml"
    pure
        ( fp
        , unlines header ++
          (showSDocForUser fakeDynFlags alwaysQualify $
           ppr $ generateSrcFromLf $ env mod))
  where
    env envMod = Env {..}
    envQualifyThisModule = False
    envDependencyInfo = configDependencyInfo envConfig
    envWorld = buildWorld envConfig
    envHiddenRefMap = buildHiddenRefMap envConfig envWorld
    header =
        [ "{-# LANGUAGE NoDamlSyntax #-}"
        , "{-# LANGUAGE NoImplicitPrelude #-}"
        , "{-# LANGUAGE NoOverloadedStrings #-}"
        , "{-# LANGUAGE TypeOperators #-}"
        , "{-# LANGUAGE UndecidableInstances #-}"
        , "{-# LANGUAGE AllowAmbiguousTypes #-}"
        , "{-# LANGUAGE MagicHash #-}"
        , "{-# LANGUAGE DatatypeContexts #-}"
        , "{-# LANGUAGE PatternSynonyms #-}"
        , "{-# OPTIONS_GHC -Wno-unused-imports -Wno-missing-methods -Wno-deprecations -Wno-x-crypto -Wno-x-exceptions #-}"
        ]

-- | A reference that can appear in a type or expression. We need to track
-- all of these in order to control what gets hidden in data-dependencies.
data Ref
    = RTypeCon (LF.Qualified LF.TypeConName)
        -- ^ necessary to track hidden types and old-style typeclasses
    | RTypeSyn (LF.Qualified LF.TypeSynName)
        -- ^ necessary to track hidden new-style typeclasses
    | RValue (LF.Qualified LF.ExprValName)
        -- ^ necessary to track hidden typeclass instances
    deriving (Eq, Ord, Show, Generic)

instance Hashable Ref

type RefGraph = HMS.HashMap Ref (Bool, [Ref])

-- | Calculate the set of all references that should be hidden.
buildHiddenRefMap :: Config -> LF.World -> HMS.HashMap Ref Bool
buildHiddenRefMap config world =
    case leastFixedPointBy (||) refGraphList of
        Left ref -> error
            ("Internal error: missing reference in RefGraph "
            <> show ref)
        Right m -> m
  where
    refGraphList :: [(Ref, Bool, [Ref])]
    refGraphList =
        [ (ref, hidden, deps)
        | (ref, (hidden, deps)) <- HMS.toList refGraph
        ]

    refGraph :: RefGraph
    refGraph = foldl' visitRef HMS.empty (rootRefs config world)

    visitRef :: RefGraph -> Ref -> RefGraph
    visitRef !refGraph ref
        | HMS.member ref refGraph
            = refGraph -- already in the map
        | ref == RTypeCon (erasedTCon (LF.versionMajor (LF.getWorldSelfPkgLfVersion world)))
            = HMS.insert ref (True, []) refGraph -- Erased is always erased

        | RTypeCon tcon <- ref
        , Right defDataType <- LF.lookupDataType tcon world
        , refs <- DL.toList (refsFromDefDataType defDataType)
        , hidden <- defDataTypeIsOldTypeClass defDataType
        , refGraph' <- HMS.insert ref (hidden, refs) refGraph
            = foldl' visitRef refGraph' refs

        | RTypeSyn tsyn <- ref
        , Right defTypeSyn <- LF.lookupTypeSyn tsyn world
        , refs <- DL.toList (refsFromDefTypeSyn defTypeSyn)
        , refGraph' <- HMS.insert ref (False, refs) refGraph
            = foldl' visitRef refGraph' refs

        | RValue val <- ref
        , Right dval <- LF.lookupValue val world
        , -- we only care about typeclass instances
          refs <- if hasDFunSig (LF.versionMajor (LF.getWorldSelfPkgLfVersion world)) dval
            then DL.toList (refsFromDFun dval)
            else mempty
        , refGraph' <- HMS.insert ref (False, refs) refGraph
            = foldl' visitRef refGraph' refs

        | otherwise
            = error ("Unknown reference to type dependency " <> show ref)

-- | Get the list of type constructors that this type references.
-- This uses difference lists to reduce overhead.
refsFromType :: LF.Type -> DL.DList Ref
refsFromType = go
  where
    go = \case
        LF.TCon tcon -> pure (RTypeCon tcon)
        LF.TSynApp tsyn xs -> pure (RTypeSyn tsyn) <> foldMap go xs
        LF.TVar _ -> mempty
        LF.TBuiltin _ -> mempty
        LF.TNat _ -> mempty
        LF.TApp a b -> go a <> go b
        LF.TForall _ b -> go b
        LF.TStruct fields -> foldMap (go . snd) fields

refsFromDefTypeSyn :: LF.DefTypeSyn -> DL.DList Ref
refsFromDefTypeSyn = refsFromType . LF.synType

refsFromDefDataType :: LF.DefDataType -> DL.DList Ref
refsFromDefDataType = refsFromDataCons . LF.dataCons

refsFromDataCons :: LF.DataCons -> DL.DList Ref
refsFromDataCons = \case
    LF.DataRecord fields -> foldMap (refsFromType . snd) fields
    LF.DataVariant cons -> foldMap (refsFromType . snd) cons
    LF.DataEnum _ -> mempty
    LF.DataInterface -> mempty

rootRefs :: Config -> LF.World -> DL.DList Ref
rootRefs config world =
    fold
        [ modRootRefs
            (LF.versionMajor (LF.getWorldSelfPkgLfVersion world))
            (configSelfPkgId config)
            mod
        | mod <- NM.toList (LF.getWorldSelfPkgModules world)
        ]

modRootRefs :: LF.MajorVersion -> LF.PackageId -> LF.Module -> DL.DList Ref
modRootRefs major pkgId mod = fold
    [ DL.fromList
        [ RTypeCon (qualify (LF.dataTypeCon defDataType))
        | defDataType <- NM.toList (LF.moduleDataTypes mod)
        ]
    , DL.fromList
        [ RTypeSyn (qualify (LF.synName defTypeSyn))
        | defTypeSyn <- NM.toList (LF.moduleSynonyms mod)
        ]
    , DL.fromList
        [ RValue (qualify (fst dvalBinder))
        | dval@LF.DefValue{..} <- NM.toList (LF.moduleValues mod)
        , hasDFunSig major dval
        ]
    , fold
        [ refsFromType (snd dvalBinder)
        | dval@LF.DefValue{..} <- NM.toList (LF.moduleValues mod)
        , not (hasDFunSig major dval)
        ]
    ]
  where
    qualify :: a -> LF.Qualified a
    qualify = LF.Qualified (LF.ImportedPackageId pkgId) (LF.moduleName mod)

-- | Check that an expression matches the body of a dictionary function.
isDFunBody :: LF.Expr -> Bool
isDFunBody = \case
    LF.ETyLam _ body -> isDFunBody body
    LF.ETmLam _ body -> isDFunBody body
    LF.EStructCon _ -> True
    LF.EUnit -> True
    _ -> False

-- | Get the relevant references from a dictionary function.
refsFromDFun :: LF.DefValue -> DL.DList Ref
refsFromDFun LF.DefValue{..}
    = refsFromType (snd dvalBinder)
    <> refsFromDFunBody dvalBody

-- | Extract instance references from a dictionary function, and possibly some
-- more value references that get swept up by accident. This is general enough
-- to catch both @$f...@ generic dictionary functions, and @$d...@ specialised
-- dictionary functions.
--
-- Read https://wiki.haskell.org/Inlining_and_Specialisation for more info on
-- dictionary function specialisation.
refsFromDFunBody :: LF.Expr -> DL.DList Ref
refsFromDFunBody = \case
    LF.ETyLam _ body -> refsFromDFunBody body
    LF.ETmLam (_, ty) body -> refsFromType ty <> refsFromDFunBody body
    LF.EStructCon fields -> foldMap refsFromDFunField fields
    LF.EStructProj _fieldName a -> refsFromDFunBody a
    LF.ETyApp a b -> refsFromDFunBody a <> refsFromType b
    LF.ETmApp a b -> refsFromDFunBody a <> refsFromDFunBody b
    LF.EVal val -> pure (RValue val)
    LF.ELet (LF.Binding (_, ty) a) b -> refsFromType ty <> refsFromDFunBody a <> refsFromDFunBody b
    LF.EBuiltinFun _ -> mempty
    LF.EVar _ -> mempty
    t -> error ("Unhandled expression type in dictionary function body: " <> show t)
  where
    -- | We only care about superclasses instances.
    refsFromDFunField :: (LF.FieldName, LF.Expr) -> DL.DList Ref
    refsFromDFunField (fieldName, fieldBody)
        | isSuperClassField fieldName
        = refsFromDFunBody fieldBody

        | otherwise
        = mempty

-- | Determine whether a data type def is for an old-style
-- typeclass. By "old-style" I mean a typeclass based on
-- nominal LF record types. There's no foolproof way of
-- determining this, but we can approximate it by taking
-- advantage of the typeclass sanitization that is introduced
-- during LF conversion: every field in a typeclass dictionary
-- is represented by a type @() -> _@ due to sanitization.
-- Thus, if a type is given by a record, and the record has
-- at least one field, and every field in the record is a
-- function from unit, then there's a good chance this
-- record represents an old-style typeclass.
--
-- The caveat here is that if a user creates a record that
-- matches these criteria, it will be treated as an old-style
-- typeclass and therefore any functions that use this type
-- will not be exposed via the data-dependency mechanism,
-- (see 'generateSrcFromLf').
defDataTypeIsOldTypeClass :: LF.DefDataType -> Bool
defDataTypeIsOldTypeClass LF.DefDataType{..}
    | LF.DataRecord fields <- dataCons
    = notNull fields && all isDesugarField fields

    | otherwise
    = False
  where
    isDesugarField :: (LF.FieldName, LF.Type) -> Bool
    isDesugarField (_fieldName, fieldType) =
        case fieldType of
            LF.TUnit LF.:-> _ -> True
            _ -> False

getClassMethodName :: LF.FieldName -> Maybe T.Text
getClassMethodName (LF.FieldName fieldName) =
    T.stripPrefix "m_" fieldName

isSuperClassField :: LF.FieldName -> Bool
isSuperClassField (LF.FieldName fieldName) =
    "s_" `T.isPrefixOf` fieldName

defaultMethodName :: T.Text -> LF.ExprValName
defaultMethodName name = LF.ExprValName ("$dm" <> name)

-- | Signature data for a dictionary function.
data DFunSig = DFunSig
    { dfsBinders :: ![(LF.TypeVarName, LF.Kind)] -- ^ foralls
    , dfsContext :: ![LF.Type] -- ^ constraints
    , dfsHead :: !DFunHead
    , dfsSuper :: ![(LF.SelfOrImportedPackageId, LF.ModuleName)]
        -- ^ references from superclass dependencies
    }

-- | Instance declaration head
data DFunHead
    = DFunHeadGetSetField -- ^ GetField or SetField instance
          { dfhName :: LF.Qualified LF.TypeSynName -- ^ name of type synonym
          , dfhField :: !T.Text -- ^ first arg (a type level string)
          , dfhArgs :: [LF.Type] -- ^ rest of the args
          }
    | DFunHeadNormal -- ^ Normal, i.e., non-{Get,Set}Field, instance
          { dfhName :: LF.Qualified LF.TypeSynName -- ^ name of type synonym
          , dfhArgs :: [LF.Type] -- ^ arguments
          }

-- | Is this the type signature for a dictionary function? Note that this
-- accepts both generic dictionary functions "$f..." and specialised
-- dictionary functions "$d...".
hasDFunSig :: LF.MajorVersion -> LF.DefValue -> Bool
hasDFunSig major dval = isJust (getDFunSig major dval)

-- | Break a value type signature down into a dictionary function signature.
getDFunSig :: LF.MajorVersion -> LF.DefValue -> Maybe DFunSig
getDFunSig major LF.DefValue {dvalBinder = (_, valType), ..} = do
    (dfsBinders, dfsContext, dfhName, dfhArgs) <- go valType
    dfsHead <- if isGetSetField dfhName
        then do
            (symbolTy : dfhArgs) <- Just dfhArgs
            -- The first argument should have a Symbol, translated to LF as a PromotedText.
            dfhField <- getPromotedText major symbolTy
            guard (not $ T.null dfhField)
            Just DFunHeadGetSetField {..}
        else do
          guard (not $ isIP dfhName)
          Just DFunHeadNormal {..}
    let dfsSuper = getSuperclassReferences dvalBody
    pure $ DFunSig {..}
  where
    -- | Break a dictionary function type down into a tuple
    -- (foralls, constraints, synonym name, args).
    go = \case
        LF.TForall b rest -> do
            (bs, cs, name, args) <- go rest
            Just (b:bs, cs, name, args)
        (LF.:->) c rest -> do
            guard (isConstraint c)
            (bs, cs, name, args) <- go rest
            Just (bs, c:cs, name, args)
        LF.TSynApp name args -> do
            Just ([], [], name, args)
        _ ->
            Nothing

    -- | Is this an instance of the GetField or SetField typeclasses?
    isGetSetField :: LF.Qualified LF.TypeSynName -> Bool
    isGetSetField LF.Qualified{..} =
        qualModule == LF.ModuleName ["DA", "Internal", "Record"]
        && qualObject `elem` [ LF.TypeSynName ["GetField"]
                             , LF.TypeSynName ["SetField"]
                             ]

    -- | Is this an implicit parameters instance?
    -- Those need to be filtered out since
    -- 1: They are not regular instances anyway and shouldn’t be made available.
    -- 2: They are not unique so this actually breaks compilation.
    isIP :: LF.Qualified LF.TypeSynName -> Bool
    isIP LF.Qualified{..} =
        qualModule == LF.ModuleName ["GHC", "Classes"]
        && qualObject == LF.TypeSynName ["IP"]

getSuperclassReferences :: LF.Expr -> [(LF.SelfOrImportedPackageId, LF.ModuleName)]
getSuperclassReferences body =
    [ (qualPackage, qualModule)
    | RValue LF.Qualified{..} <- DL.toList (refsFromDFunBody body)
    , isDFunName qualObject
    ]

isDFunName :: LF.ExprValName -> Bool
isDFunName (LF.ExprValName t) = any (`T.isPrefixOf` t) ["$f", "$d"]

-- | Convert dictionary function signature into a Daml type.
convDFunSig :: ComponentVersioned => Env -> MS.Map LF.TypeSynName LF.PackageId -> DFunSig -> Gen (HsType GhcPs)
convDFunSig env reexported DFunSig{..} = do
    binders <- mapM (convTyVarBinder env) dfsBinders
    context <- mapM (convTypeLiftingConstraintTuples env reexported) dfsContext
    let headName = rewriteClassReexport env reexported (dfhName dfsHead)
    ghcMod <- genModule env (LF.qualPackage headName) (LF.qualModule headName)
    let cls = case LF.unTypeSynName (LF.qualObject headName) of
            [n] -> HsTyVar noExt NotPromoted . noLoc $ mkOrig ghcMod . mkOccName clsName $ T.unpack n
            ns -> error ("DamlDependencies: unexpected typeclass name " <> show ns)
    mapM_ (uncurry (genModule env)) dfsSuper
    args <- case dfsHead of
      DFunHeadGetSetField{..} -> do
          let arg0 = HsTyLit noExt . HsStrTy NoSourceText . mkFastString $ T.unpack dfhField
          args <- mapM (convType env reexported) dfhArgs
          pure (arg0 : args)
      DFunHeadNormal{..} -> do mapM (convType env reexported) dfhArgs
    pure
      . HsParTy noExt . noLoc
      . HsForAllTy noExt binders . noLoc
      . HsQualTy noExt (noLoc (map noLoc context)) . noLoc
      $ foldl' (HsAppTy noExt . noLoc) cls (map noLoc args)

getPromotedText :: LF.MajorVersion -> LF.Type -> Maybe T.Text
getPromotedText major = \case
    LF.TApp (LF.TCon qtcon) argTy
        | qtcon == promotedTextTCon major
        ->
            case argTy of
                LF.TStruct [(LF.FieldName text, LF.TUnit)]
                    | T.length text >= 1 && T.head text == '_' ->
                        Just (T.tail text) -- strip leading underscore
                _ ->
                    error ("Unexpected argument type to DA.Internal.PromotedText: " <> show argTy)
    _ -> Nothing

stableTCon ::
    LF.MajorVersion -> [T.Text] -> T.Text -> LF.Qualified LF.TypeConName
stableTCon major moduleName tconName =
    LF.Qualified
        { qualPackage = LF.ImportedPackageId (stablePackageIdByModuleNamePartial major qualModule)
        , qualModule = qualModule
        , qualObject = LF.TypeConName [tconName]
        }
  where
    qualModule = LF.ModuleName moduleName

erasedTCon :: LF.MajorVersion -> LF.Qualified LF.TypeConName
erasedTCon major =
    stableTCon
        major
        ["DA", "Internal", "Erased"]
        "Erased"

promotedTextTCon :: LF.MajorVersion -> LF.Qualified LF.TypeConName
promotedTextTCon major =
    stableTCon
        major
        ["DA", "Internal", "PromotedText"]
        "PromotedText"

unboxedVoidTCon :: LF.MajorVersion -> LF.Qualified LF.TypeConName
unboxedVoidTCon major =
    stableTCon
        major
        ["GHC", "Prim"]
        "Void#"

-- | Returns the ID of the stable package for the given major version and module
-- name, throws if it doesn't exist.
stablePackageIdByModuleNamePartial :: LF.MajorVersion -> LF.ModuleName -> LF.PackageId
stablePackageIdByModuleNamePartial major mod =
    fst $
        fromJustNote
            errorMsg
            ((major, mod) `MS.lookup` stablePackageByModuleName)
  where
    errorMsg =
        concat
            [ "expecting stable package "
            , show mod
            , " for major LF version "
            , LF.renderMajorVersion major
            , " to exist"
            ]
