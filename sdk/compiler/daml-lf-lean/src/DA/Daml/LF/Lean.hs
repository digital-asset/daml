-- Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
-- SPDX-License-Identifier: Apache-2.0

{-# LANGUAGE OverloadedStrings #-}

-- | Translate the main packages of DARs to Lean, in the shape of @sdk/daml-lean@'s embedding
-- of Daml-LF (@DamlLean.LF@): one Lean file per package, one Lean namespace per LF module, LF
-- names kept verbatim.
--
-- The generator covers what the examples of the plan need (@daml-lean/docs/plan.md@, phases 1
-- and 2: @SimpleAsset@ and @SimpleDvP@) and fails with a clear error on anything else:
--
-- * one module per package; non-parametric records whose fields are builtin scalars, contract
--   ids or other records of the translated packages; @DA.Types:Tuple2@ as Lean's @×@;
-- * templates without keys or interfaces; choices whose controllers, observers and body are
--   lifted definitions applied to the template parameter and the argument, as damlc emits them;
-- * definitions reached from the templates of all the packages translated together, whose
--   bodies use @let@, @case@, record construction, projection and update, @create@,
--   @exercise@, @fetch@, @upure@, @ubind@, and calls;
-- * calls to other packages, named by module and definition, with type arguments appended
--   to the name and dictionary arguments (@$f…@) dropped: @assert \@Update $fCanAssertUpdate@
--   becomes @DA.Internal.Assert.assert_Update@. Lean definitions of the names that are not in a
--   translated package (the standard library) are written by hand in @DamlLean.Stdlib@.
--
-- Packages translated together are one unit: a definition of one of them is translated if the
-- templates of any of them reach it, into the file of the package that defines it. A choice
-- body that exercises a choice of the same packages needs that choice first; a cycle is
-- recursion through the choice table and is not supported.
--
-- This is sound because LF references are static: a package names the code it calls by package
-- id, so an exercise in one package runs exactly the choice of the package it was compiled
-- against, as with static linking. Code bound at run time (an upgraded package version chosen by
-- vetting, plan step 3.3; an interface choice, step 4.5) needs each package translated on its
-- own, with calls going through the vetted package table: TODO(generator-linking).
--
-- Every definition is translated to a Lean function into @LF@ or, if its type ends in
-- @Update@, into @Update@. A pure subexpression (no call, update or throw) stays a Lean term.
module DA.Daml.LF.Lean
    ( generate
    , generateFromDar
    , generateFromDars
    , writeUtf8
    ) where

import Codec.Archive.Zip (toArchive)
import Control.Lens (toListOf, universeOf)
import Control.Monad (foldM, forM, unless, when)
import qualified Data.ByteString as BS
import qualified Data.ByteString.Lazy as BSL
import Data.Char (isAlpha, isAlphaNum)
import qualified Data.Data.Lens as DL
import Data.Either (lefts, rights)
import qualified Data.Map.Strict as M
import Data.Maybe (isJust)
import qualified Data.NameMap as NM
import qualified Data.Set as S
import Data.Text (Text)
import qualified Data.Text as T
import qualified Data.Text.Encoding as TE

import DA.Daml.LF.Ast
import DA.Daml.LF.Ast.FreeVars (freeVarsInExpr, isFreeExprVar)
import DA.Daml.LF.Proto3.Archive.Decode (DecodingMode (..), decodeArchive)
import DA.Daml.LF.Reader (Dalfs (..), readDalfs)

type G = Either String

unsupported :: String -> G a
unsupported msg = Left ("not supported yet (plan.md, phases 1 and 2 cover SimpleAsset and SimpleDvP only): " <> msg)

-- | Read the DAR and translate its main package (@damlc lean@).
generateFromDar :: FilePath -> IO (Either String Text)
generateFromDar dar = fmap (fmap head) (generateFromDars [(dar, "DamlLean.Target.Main")])

-- | Read the DARs and translate their main packages together, each to the Lean module named
-- next to it. The results are in the order of the DARs.
generateFromDars :: [(FilePath, Text)] -> IO (Either String [Text])
generateFromDars dars = do
    archives <- forM dars $ \(dar, _) -> toArchive <$> BSL.readFile dar
    pure $ do
        decoded <- forM archives $ \a -> do
            ds <- readDalfs a
            let decode bs = either (Left . show) Right (decodeArchive DecodeAsDependency (BSL.toStrict bs))
            mainP <- decode (mainDalf ds)
            deps <- mapM decode (dalfs ds)
            pure (mainP, deps)
        let allPkgs = M.fromList (concat [ m : ds | (m, ds) <- decoded ])
            targets = [ (pid, pkg, lmod) | (((pid, pkg), _), (_, lmod)) <- zip decoded dars ]
        generate allPkgs targets

-- | Write UTF-8 whatever the locale, to stdout for @-@: the output has @«…»@ and @→@.
writeUtf8 :: FilePath -> Text -> IO ()
writeUtf8 "-" = BS.putStr . TE.encodeUtf8
writeUtf8 fp = BS.writeFile fp . TE.encodeUtf8

------------------------------------------------------------------------------------------------
-- The packages translated together

-- | What is translated: the target packages, decoded as dependencies (so every name is
-- qualified by its package id), with their definitions by name.
data Bundle = Bundle
    { wTargets :: M.Map PackageId (Package, Text)
      -- ^ The target packages, with the Lean module each goes to.
    , wVals :: M.Map Key DefValue
    , wTpls :: M.Map Key Template
    , wTypes :: M.Map Key DefDataType
    }

-- | A definition, template, type or choice of a target package.
data Key
    = KVal PackageId ModuleName ExprValName
    | KTpl PackageId ModuleName TypeConName
    | KChoice PackageId ModuleName TypeConName ChoiceName
    | KType PackageId ModuleName TypeConName
    deriving (Eq, Ord, Show)

keyPkg :: Key -> PackageId
keyPkg (KVal p _ _) = p
keyPkg (KTpl p _ _) = p
keyPkg (KChoice p _ _ _) = p
keyPkg (KType p _ _) = p

qualPid :: Qualified a -> PackageId
qualPid q = case qualPackage q of
    ImportedPackageId p -> p
    SelfPackageId -> error "daml-lf-lean: SelfPackageId in a package decoded as a dependency"

valKey :: Qualified ExprValName -> Key
valKey q = KVal (qualPid q) (qualModule q) (qualObject q)

templateKey :: Qualified TypeConName -> Key
templateKey q = KTpl (qualPid q) (qualModule q) (qualObject q)

typeKey :: Qualified TypeConName -> Key
typeKey q = KType (qualPid q) (qualModule q) (qualObject q)

bundle :: [(PackageId, Package, Text)] -> Bundle
bundle targets = Bundle
    { wTargets = M.fromList [ (pid, (pkg, lmod)) | (pid, pkg, lmod) <- targets ]
    , wVals = M.fromList [ (KVal pid (moduleName m) (dvalName v), v { dvalBody = removeLocations (dvalBody v) })
                         | (pid, m) <- mods, v <- NM.toList (moduleValues m) ]
    , wTpls = M.fromList [ (KTpl pid (moduleName m) (tplTypeCon t), t)
                         | (pid, m) <- mods, t <- NM.toList (moduleTemplates m) ]
    , wTypes = M.fromList [ (KType pid (moduleName m) (dataTypeCon d), d)
                          | (pid, m) <- mods, d <- NM.toList (moduleDataTypes m) ]
    }
  where mods = [ (pid, m) | (pid, pkg, _) <- targets, m <- NM.toList (packageModules pkg) ]

-- | Translate the target packages: each to the text of its Lean file. The output does not
-- depend on package ids, so that it does not change when only an id does.
generate :: M.Map PackageId Package -> [(PackageId, Package, Text)] -> G [Text]
generate _allPkgs targets = do
    forM_' targets $ \(_, pkg, _) -> case NM.toList (packageModules pkg) of
        [_] -> pure ()
        ms -> unsupported ("a package with " <> show (length ms) <> " modules")
    let w = bundle targets
    when (M.null (wTpls w)) $ unsupported "packages without templates"
    mapM_ checkTemplate (M.elems (wTpls w))
    order <- topo w (concat [ [ (KTpl pid (moduleName m) (tplTypeCon t), t) | m <- NM.toList (packageModules pkg), t <- NM.toList (moduleTemplates m) ] | (pid, pkg, _) <- targets ])
    types <- reachedDataTypes w order
    forM targets $ \(pid, pkg, _) -> generatePackage w order types pid pkg
  where forM_' xs f = mapM_ f xs

generatePackage :: Bundle -> [Key] -> S.Set Key -> PackageId -> Package -> G Text
generatePackage w order types pid pkg = do
    let m = head (NM.toList (packageModules pkg))
        tpls = NM.toList (moduleTemplates m)
        env = Env
            { envWorld = w
            , envPkg = pid
            , envPkgName = unPackageName (packageName (packageMetadata pkg))
            , envModule = moduleName m
            , envSingleTemplate = length tpls == 1
            }
        mine = filter ((== pid) . keyPkg) order
        dataTypes = [ d | d <- NM.toList (moduleDataTypes m), KType pid (moduleName m) (dataTypeCon d) `S.member` types ]
    typeDecls <- mapM (dataTypeDecl env) dataTypes
    codecs <- mapM (codecDecl env) dataTypes
    defs <- forM mine $ \k -> case k of
        KVal{} -> maybe (Left ("no definition " <> show k)) (valueDecl env) (M.lookup k (wVals w))
        KTpl{} -> maybe (Left ("no template " <> show k)) (templateDecl env) (M.lookup k (wTpls w))
        KChoice p mn t c -> case M.lookup (KTpl p mn t) (wTpls w) of
            Just tpl | Just ch <- NM.lookup c (tplChoices tpl) -> choiceDecl env tpl ch
            _ -> Left ("no choice " <> show k)
        KType{} -> pure []
    let imports = [ lmod | (p, (_, lmod)) <- M.toList (wTargets w), p /= pid, p `S.member` referencedPkgs pkg ]
    pure $ T.unlines $ concat
        [ header env imports
        , section "Types"
        , concat typeDecls
        , concat codecs
        , concatMap (templateIdDecl env) tpls
        , section "Definitions, templates and choices, in dependency order"
        , concat defs
        , section "The package"
        , packageDecl env tpls
        , ["end " <> moduleNs env]
        ]

-- | The packages a package refers to.
referencedPkgs :: Package -> S.Set PackageId
referencedPkgs pkg = S.fromList [ p | ImportedPackageId p <- toListOf DL.template (packageModules pkg) ]

data Env = Env
    { envWorld :: Bundle
    , envPkg :: PackageId
    , envPkgName :: Text
    , envModule :: ModuleName
    , envSingleTemplate :: Bool
    }

moduleNs :: Env -> Text
moduleNs = T.intercalate "." . unModuleName . envModule

header :: Env -> [Text] -> [Text]
header env imports =
    [ "import DamlLean.LF.Attr"
    , "import DamlLean.LF.Builtins"
    , "import DamlLean.Stdlib.Phase1"
    , "import DamlLean.LF.Ledger"
    ] ++ map ("import " <>) imports ++
    [ ""
    , "/-!"
    , "# `" <> envPkgName env <> "`, generated from its DAR"
    , ""
    , "Generated by `damlc lean` (`compiler/daml-lf-lean`) from the main package of the DAR."
    , "Do not edit: change the generator and regenerate."
    , ""
    , "- One Lean namespace per LF module; LF names kept verbatim, in `«…»` where Lean needs it."
    , "- Only what the templates of the packages translated together reach is translated."
    , "- Records become structures with `encode`/`decode` to `LedgerModel.Value`, fields positional,"
    , "  and the round-trip lemma `decode_encode`."
    , "- Every definition is a function into `LF`, or into `Update` if its type ends in `Update`;"
    , "  a pure subexpression stays a Lean term, `let` stays `let`, `case` becomes `match`."
    , "- A template becomes a `Template` value `<T>.template`, each choice a `Choice` value"
    , "  `<T>.Choices.<choice>`, and the type of its argument an instance of `IsTemplate`, through"
    , "  which proofs read the active contracts (`DamlLean.LF.Contracts`)."
    , "- Templates are identified by package name and qualified name, not package id."
    , "- Every definition is in the simp set `daml_gen`, and every template and choice in"
    , "  `daml_tpl`, so that proofs can unfold the code without naming damlc's lifted definitions,"
    , "  and keep the choices that a choice exercises folded, to use their summaries."
    , "- `ensure` translates damlc's `PreconditionFailed` throw without its message"
    , "  (`ASSUMPTIONS.md`, A1)."
    , "-/"
    , ""
    , "namespace " <> moduleNs env
    , ""
    , "open LedgerModel DamlLean.LF"
    , ""
    ]

section :: Text -> [Text]
section title = ["/-! ## " <> title <> " -/", ""]

------------------------------------------------------------------------------------------------
-- Names

leanKeywords :: S.Set Text
leanKeywords = S.fromList
    [ "at", "by", "do", "else", "end", "for", "from", "fun", "have", "if", "import", "in"
    , "instance", "let", "match", "mut", "namespace", "open", "return", "section", "show"
    , "then", "theorem", "try", "catch", "finally", "unless", "where", "with", "def"
    , "structure", "class", "deriving", "variable", "universe", "example", "abbrev", "inductive"
    , "Type", "Prop", "Sort", "break", "continue", "local", "private", "protected"
    ]

-- | An identifier, in guillemets unless Lean accepts it as is.
ident :: Text -> Text
ident t
    | Just (c, rest) <- T.uncons t
    , isAlpha c || c == '_'
    , T.all (\x -> isAlphaNum x || x == '_' || x == '\'') rest
    , not (t `S.member` leanKeywords) = t
    | otherwise = "«" <> t <> "»"

var :: ExprVarName -> Text
var = ident . unExprVarName

field :: FieldName -> Text
field = ident . unFieldName

-- | The namespace to prefix a name with: none inside its own module.
qualModule' :: Env -> Qualified a -> Maybe Text
qualModule' env q
    | isSelf env q = Nothing
    | otherwise = Just (T.intercalate "." (unModuleName (qualModule q)))

prefixed :: Maybe Text -> Text -> Text
prefixed mb n = maybe n (\m -> m <> "." <> n) mb

isSelf :: Env -> Qualified a -> Bool
isSelf env q = case qualPackage q of
    SelfPackageId -> qualModule q == envModule env
    ImportedPackageId p -> p == envPkg env && qualModule q == envModule env

isTarget :: Env -> Qualified a -> Bool
isTarget env q = case qualPackage q of
    ImportedPackageId p -> p `M.member` wTargets (envWorld env)
    SelfPackageId -> True

-- | A type constructor, e.g. @SimpleAsset@ or @DA.Internal.Template.Archive@.
tyConRef :: Env -> Qualified TypeConName -> Text
tyConRef env q = prefixed (qualModule' env q) (T.intercalate "." (map ident (unTypeConName (qualObject q))))

tyConLF :: Qualified TypeConName -> Text
tyConLF q = T.intercalate "." (unModuleName (qualModule q)) <> ":" <> T.intercalate "." (unTypeConName (qualObject q))

-- | The template value's prefix: the type constructor's name.
tplRef :: Env -> Qualified TypeConName -> Text
tplRef = tyConRef

selfTyCon :: Env -> TypeConName -> Qualified TypeConName
selfTyCon env t = Qualified (ImportedPackageId (envPkg env)) (envModule env) t

isTuple2 :: Qualified TypeConName -> Bool
isTuple2 q = unModuleName (qualModule q) == ["DA", "Types"] && unTypeConName (qualObject q) == ["Tuple2"]

------------------------------------------------------------------------------------------------
-- Types

splitFun :: Type -> ([Type], Type)
splitFun (TBuiltin BTArrow `TApp` a `TApp` b) = let (as, r) = splitFun b in (a : as, r)
splitFun t = ([], t)

ty :: Env -> Type -> G Text
ty env t = case t of
    TBuiltin b -> builtinTy b
    TCon q `TApp` a `TApp` b | isTuple2 q -> (\x y -> x <> " × " <> y) <$> tyA env a <*> tyA env b
    TCon q -> pure (tyConRef env q)
    TBuiltin BTContractId `TApp` _ -> pure "ContractId"
    TBuiltin BTList `TApp` a -> ("List " <>) <$> tyA env a
    TBuiltin BTOptional `TApp` a -> ("Option " <>) <$> tyA env a
    TBuiltin BTUpdate `TApp` a -> ("Update " <>) <$> tyA env a
    _ -> unsupported ("the type " <> show t)
  where
    builtinTy b = case b of
        BTParty -> pure "Party"
        BTText -> pure "String"
        BTBool -> pure "Bool"
        BTUnit -> pure "Unit"
        BTInt64 -> pure "Int"
        _ -> unsupported ("the builtin type " <> show b)

tyA :: Env -> Type -> G Text
tyA env t = do
    s <- ty env t
    pure (if T.any (== ' ') s then "(" <> s <> ")" else s)

-- | The suffix a type argument adds to a name: @assert \@Update@ is @assert_Update@.
tySuffix :: Type -> G Text
tySuffix t = case t of
    TBuiltin b -> case b of
        BTParty -> pure "Party"
        BTText -> pure "Text"
        BTBool -> pure "Bool"
        BTUnit -> pure "Unit"
        BTInt64 -> pure "Int64"
        BTUpdate -> pure "Update"
        _ -> unsupported ("the type argument " <> show t)
    TCon q -> pure (T.intercalate "_" (unTypeConName (qualObject q)))
    _ -> unsupported ("the type argument " <> show t)

------------------------------------------------------------------------------------------------
-- What the templates reach

checkTemplate :: Template -> G ()
checkTemplate t = do
    unless (null (tplKey t)) $ unsupported "contract keys"
    unless (NM.null (tplImplements t)) $ unsupported "interface instances"

-- | The template's precondition. Its @PreconditionFailed@ throw is translated without the
-- message, so 'subExprs' does not reach the message.
precondition :: Template -> Expr
precondition = removeLocations . tplPrecondition

isPreconditionFailed :: Type -> Bool
isPreconditionFailed (TCon q) =
    unTypeConName (qualObject q) == ["PreconditionFailed"]
    && unModuleName (qualModule q) == ["DA", "Exception", "PreconditionFailed"]
isPreconditionFailed _ = False

-- | The subexpressions, outermost first, without the message of a @PreconditionFailed@.
subExprs :: Expr -> [Expr]
subExprs e = case e of
    EThrow _ t _ | isPreconditionFailed t -> [e]
    _ -> e : concatMap subExprs (toListOf DL.uniplate e)

-- | The definitions, templates and choices of the target packages an expression uses, in order
-- of occurrence.
deps :: Bundle -> Expr -> [Key]
deps w e = concatMap dep (subExprs e)
  where
    known k m = [ k | k `M.member` m ]
    tpl q = known (templateKey q) (wTpls w)
    dep (EVal q) = known (valKey q) (wVals w)
    dep (EUpdate (UCreate q _)) = tpl q
    dep (EUpdate (UFetch q _)) = tpl q
    dep (EUpdate (UExercise q ch _ _)) =
        tpl q ++ [ KChoice (qualPid q) (qualModule q) (qualObject q) ch | not (null (tpl q)) ]
    dep _ = []

templateExprs :: Template -> [Expr]
templateExprs t = map removeLocations [tplSignatories t, tplObservers t] ++ [precondition t]

choiceExprs :: TemplateChoice -> [Expr]
choiceExprs c = map removeLocations ([chcControllers c] ++ maybe [] pure (chcObservers c) ++ [chcUpdate c])

-- | What a node needs translated before it.
nodeDeps :: Bundle -> Key -> [Key]
nodeDeps w k = case k of
    KVal{} -> maybe [] (deps w . dvalBody) (M.lookup k (wVals w))
    KTpl{} -> maybe [] (concatMap (deps w) . templateExprs) (M.lookup k (wTpls w))
    KChoice p m t c -> KTpl p m t : case M.lookup (KTpl p m t) (wTpls w) of
        Just tpl | Just ch <- NM.lookup c (tplChoices tpl) -> concatMap (deps w) (choiceExprs ch)
        _ -> []
    KType{} -> []

-- | The definitions, templates and choices in dependency order: a depth-first walk from each
-- template of the target packages, in the order of the packages and of their templates (not
-- by package id, which changes with every change to the Daml), then from each choice.
topo :: Bundle -> [(Key, Template)] -> G [Key]
topo w tplsInOrder = reverse . snd <$> foldM (visit []) (S.empty, []) roots
  where
    roots = [ k | (k, _) <- tplsInOrder ]
         ++ [ KChoice p m (tplTypeCon t) (chcName c) | (KTpl p m _, t) <- tplsInOrder, c <- NM.toList (tplChoices t) ]
    visit path (done, out) k
        | k `S.member` done = pure (done, out)
        | k `elem` path = case k of
            KChoice{} -> unsupported ("recursion through the choice table, at " <> show k)
            _ -> unsupported ("recursion, through " <> show k)
        | otherwise = do
            (done', out') <- foldM (visit (k : path)) (done, out) (nodeDeps w k)
            pure (S.insert k done', k : out')

-- | The records of the target packages that the translated nodes reach, through their types,
-- the expressions they contain, and the fields of the records reached.
reachedDataTypes :: Bundle -> [Key] -> G (S.Set Key)
reachedDataTypes w order = pure (go S.empty direct)
  where
    known q = [ typeKey q | typeKey q `M.member` wTypes w ]
    tyConsIn :: [Type] -> [Qualified TypeConName]
    tyConsIn ts = concatMap (toListOf DL.template) ts
    exprTyCons :: Expr -> [Qualified TypeConName]
    exprTyCons = toListOf DL.template
    direct = concatMap known $ concat
        [ case k of
            KVal{} -> maybe [] (\v -> tyConsIn [dvalType v] ++ exprTyCons (dvalBody v)) (M.lookup k (wVals w))
            KTpl p m t -> Qualified (ImportedPackageId p) m t
                : maybe [] (concatMap exprTyCons . templateExprs) (M.lookup k (wTpls w))
            KChoice p m t c -> case M.lookup (KTpl p m t) (wTpls w) >>= NM.lookup c . tplChoices of
                Just ch -> tyConsIn [chcReturnType ch, snd (chcArgBinder ch)] ++ concatMap exprTyCons (choiceExprs ch)
                Nothing -> []
            KType{} -> []
        | k <- order ]
    fieldsOf k = case M.lookup k (wTypes w) of
        Just DefDataType { dataCons = DataRecord fs } -> concatMap known (tyConsIn (map snd fs))
        _ -> []
    go s [] = s
    go s (k : ks)
        | k `S.member` s = go s ks
        | otherwise = go (S.insert k s) (fieldsOf k ++ ks)

------------------------------------------------------------------------------------------------
-- Records

recordFields :: DefDataType -> G [(FieldName, Type)]
recordFields d = do
    unless (null (dataParams d)) $ unsupported ("the type parameters of " <> show (dataTypeCon d))
    case dataCons d of
        DataRecord fs -> pure fs
        _ -> unsupported ("variants, enums and interfaces: " <> show (dataTypeCon d))

dataTypeDecl :: Env -> DefDataType -> G [Text]
dataTypeDecl env d = do
    fs <- recordFields d
    let name = T.intercalate "." (unTypeConName (dataTypeCon d))
    fieldLines <- forM fs $ \(f, t) -> (\s -> "  " <> field f <> " : " <> s) <$> ty env t
    pure $
        [ "/-- LF: `" <> tyConLF (selfTyCon env (dataTypeCon d)) <> "` -/"
        , "structure " <> ident name <> " where" ]
        ++ fieldLines
        ++ ["  deriving Repr, DecidableEq", ""]

-- | How a record field is encoded and decoded: a @Value@ constructor around the field, or the
-- codec of another record, whose decoding can fail and is bound in a @do@ block.
data FieldCodec = Scalar Text | Nested Text

fieldCodec :: Env -> Type -> G FieldCodec
fieldCodec env t = case t of
    TBuiltin BTParty -> pure (Scalar "party")
    TBuiltin BTText -> pure (Scalar "text")
    TBuiltin BTBool -> pure (Scalar "bool")
    TBuiltin BTInt64 -> pure (Scalar "int64")
    TBuiltin BTContractId `TApp` _ -> pure (Scalar "contractId")
    TCon q | isTarget env q -> pure (Nested (tyConRef env q))
    _ -> unsupported ("a record field of type " <> show t)

codecDecl :: Env -> DefDataType -> G [Text]
codecDecl env d = do
    fs <- recordFields d
    codecs <- mapM (fieldCodec env . snd) fs
    let t = tyConRef env (selfTyCon env (dataTypeCon d))
        r = if null fs then "_" else "r"
        enc = [ case c of
                  Scalar k -> "." <> k <> " r." <> field f
                  Nested n -> n <> ".encode r." <> field f
              | ((f, _), c) <- zip fs codecs ]
        pat = [ case c of
                  Scalar k -> "." <> k <> " " <> field f
                  Nested _ -> field f
              | ((f, _), c) <- zip fs codecs ]
        nested = [ (field f, n) | ((f, _), Nested n) <- zip fs codecs ]
        result = "⟨" <> T.intercalate ", " (map (field . fst) fs) <> "⟩"
        rhs = if null nested
            then [" => some " <> result]
            else " => do" : [ "    let " <> f <> " ← " <> n <> ".decode " <> f | (f, n) <- nested ]
                 ++ ["    pure " <> result]
    pure $
        [ "def " <> t <> ".encode (" <> r <> " : " <> t <> ") : Value := .record [" <> T.intercalate ", " enc <> "]"
        , "def " <> t <> ".decode : Value → Option " <> t
        , "  | .record [" <> T.intercalate ", " pat <> "]" <> head rhs ]
        ++ tail rhs ++
        [ "  | _ => none"
        , ""
        , "@[simp] theorem " <> t <> ".decode_encode (r : " <> t <> ") : " <> t <> ".decode (" <> t <> ".encode r) = some r := by"
        , "  cases r; simp [" <> T.intercalate ", " ([t <> ".encode", t <> ".decode"] ++ [ n <> ".decode_encode" | (_, n) <- nested ]) <> "]"
        , ""
        ]

templateIdDecl :: Env -> Template -> [Text]
templateIdDecl env t =
    [ "/-- The template's id: package name and `Module:Entity`. -/"
    , "def " <> tplRef env q <> ".templateId : TemplateId := ⟨" <> lit (envPkgName env) <> ", " <> lit (tyConLF q) <> "⟩"
    , "" ]
  where q = selfTyCon env (tplTypeCon t)

lit :: Text -> Text
lit s = "\"" <> T.concatMap esc s <> "\""
  where
    esc '"' = "\\\""
    esc '\\' = "\\\\"
    esc '\n' = "\\n"
    esc '\t' = "\\t"
    esc c = T.singleton c

------------------------------------------------------------------------------------------------
-- Expressions

-- | No call, update or throw: a Lean term.
isPure :: Expr -> Bool
isPure e = all ok (universeOf DL.uniplate e)
  where
    ok EVal{} = False
    ok EUpdate{} = False
    ok EThrow{} = False
    ok ETmLam{} = False
    ok _ = True

collectApps :: Expr -> (Expr, [Either Type Expr])
collectApps (ETmApp f a) = let (h, as) = collectApps f in (h, as ++ [Right a])
collectApps (ETyApp f t) = let (h, as) = collectApps f in (h, as ++ [Left t])
collectApps e = (e, [])

-- | A type-class dictionary, which the translation drops (see the module header).
isDictionary :: Expr -> Bool
isDictionary e = case fst (collectApps e) of
    EVal q -> "$f" `T.isPrefixOf` unExprValName (qualObject q)
    _ -> False

builtinName :: BuiltinExpr -> G Text
builtinName b = case b of
    BEEqual -> pure "EQUAL"
    _ -> unsupported ("the builtin " <> show b)

-- | The head of an application, with type arguments appended to its name.
headName :: Env -> Expr -> [Type] -> G Text
headName env h tys = do
    sfx <- mapM tySuffix tys
    let withTys n = T.intercalate "_" (n : sfx)
    case h of
        EVal q -> pure (prefixed (qualModule' env q) (ident (withTys (unExprValName (qualObject q)))))
        EBuiltinFun b -> ident . withTys <$> builtinName b
        _ -> unsupported ("an application of " <> show h)

-- | An application, its arguments translated by @arg@.
app :: Env -> (Expr -> G Text) -> Expr -> G Text
app env arg e = do
    let (h, as) = collectApps e
    name <- headName env h (lefts as)
    args <- mapM arg (filter (not . isDictionary) (rights as))
    pure (T.unwords (name : args))

-- | A pure expression as a Lean term.
pureT :: Env -> Expr -> G Text
pureT env e = case e of
    EVar x -> pure (var x)
    EBuiltinFun (BEBool b) -> pure (if b then "true" else "false")
    EBuiltinFun (BEText s) -> pure (lit s)
    EBuiltinFun BEUnit -> pure "()"
    ERecCon (TypeConApp q _) fs
        | isTuple2 q, Just a <- lookup (FieldName "_1") fs, Just b <- lookup (FieldName "_2") fs ->
            (\x y -> "(" <> x <> ", " <> y <> ")") <$> pureT env a <*> pureT env b
        | isTarget env q -> do
            vs <- forM fs $ \(f, v) -> (\s -> field f <> " := " <> s) <$> pureT env v
            pure ("{ " <> T.intercalate ", " vs <> " : " <> tyConRef env q <> " }")
        | otherwise -> unsupported ("constructing a record of " <> show q)
    ERecProj (TypeConApp q _) f r
        | isTuple2 q, f == FieldName "_1" -> (<> ".1") <$> pureA env r
        | isTuple2 q, f == FieldName "_2" -> (<> ".2") <$> pureA env r
        | otherwise -> (\s -> s <> "." <> field f) <$> pureA env r
    ERecUpd _ f r u -> (\s v -> "{ " <> s <> " with " <> field f <> " := " <> v <> " }") <$> pureT env r <*> pureT env u
    ENil _ -> pure "[]"
    ECons _ h t -> (\a b -> a <> " :: " <> b) <$> pureA env h <*> pureA env t
    ECase s alts -> do
        st <- pureT env s
        -- A `match` in an alternative is parenthesised, or it would take the alternatives after it.
        let alt a@ECase{} = pureA env a
            alt a = pureT env a
        as <- forM alts $ \(CaseAlternative p a) -> (\pt at -> "| " <> pt <> " => " <> at) <$> pat env p <*> alt a
        pure ("match " <> st <> " with " <> T.unwords as)
    ETmApp{} -> app env (pureA env) e
    ETyApp{} -> app env (pureA env) e
    _ -> unsupported ("the expression " <> show e)

-- | A pure expression as an argument: in parentheses unless atomic.
pureA :: Env -> Expr -> G Text
pureA env e = do
    s <- pureT env e
    pure $ case e of
        EVar{} -> s
        EBuiltinFun{} -> s
        ERecProj{} -> s
        ERecUpd{} -> s
        ERecCon{} -> s
        ENil{} -> s
        _ -> "(" <> s <> ")"

pat :: Env -> CasePattern -> G Text
pat env p = case p of
    CPBool b -> pure (if b then "true" else "false")
    CPUnit -> pure "()"
    CPNil -> pure "[]"
    CPCons h t -> pure (var h <> " :: " <> var t)
    CPNone -> pure "none"
    CPSome x -> pure ("some " <> var x)
    CPDefault -> pure "_"
    CPEnum q c -> pure (tyConRef env q <> "." <> ident (unVariantConName c))
    CPVariant{} -> unsupported "variant patterns"

-- | What a computation may refer to: inside a template's @ensure@, the template.
data Scope = Scope
    { scopeTemplate :: Maybe (Qualified TypeConName, ExprVarName)
    }

noScope :: Scope
noScope = Scope Nothing

-- | The template value of a template of the target packages.
templateValue :: Env -> Qualified TypeConName -> G Text
templateValue env q
    | isJust (M.lookup (templateKey q) (wTpls (envWorld env))) = pure (tplRef env q <> ".template")
    | otherwise = unsupported ("a template outside the packages translated together: " <> show q)

-- | A single monadic call; impure arguments are bound with @(← …)@.
callT :: Env -> Scope -> Expr -> G Text
callT env sc e = case e of
    EUpdate (UCreate q a) -> do
        t <- templateValue env q
        (\s -> "create " <> t <> " " <> s) <$> argT env sc a
    EUpdate (UExercise q ch c a) -> do
        t <- templateValue env q
        (\cs as -> T.unwords ["exercise", t, tplRef env q <> ".Choices." <> ident (unChoiceName ch), cs, as])
            <$> argT env sc c <*> argT env sc a
    EUpdate (UFetch q c) -> do
        t <- templateValue env q
        (\cs -> "fetch " <> t <> " " <> cs) <$> argT env sc c
    _ -> app env (argT env sc) e

argT :: Env -> Scope -> Expr -> G Text
argT env sc a
    | isPure a = pureA env a
    | Just es <- listLit a = (\ss -> "[" <> T.intercalate ", " ss <> "]") <$> mapM (argT env sc) es
    | otherwise = (\s -> "(← " <> s <> ")") <$> callT env sc a

-- | The elements of a list literal.
listLit :: Expr -> Maybe [Expr]
listLit (ECons _ h t) = (h :) <$> listLit t
listLit (ENil _) = Just []
listLit _ = Nothing

binder :: ExprVarName -> Expr -> Text
binder x body
    | isFreeExprVar x (freeVarsInExpr body) = var x
    | otherwise = "_"

-- | A computation, as the lines of a @do@ block.
comp :: Env -> Scope -> Expr -> G [Text]
comp env sc e = case e of
    ELet (Binding (x, t) b) body -> do
        l <- if isPure b
            then (\tt bt -> "let " <> binder x body <> " : " <> tt <> " := " <> bt) <$> ty env t <*> pureT env b
            else (\bt -> "let " <> binder x body <> " ← " <> bt) <$> callT env sc b
        (l :) <$> comp env sc body
    EUpdate (UBind (Binding (x, _) b) body) -> do
        l <- (\bt -> "let " <> binder x body <> " ← " <> bt) <$> callT env sc b
        (l :) <$> comp env sc body
    EUpdate (UPure _ v) | isPure v -> (\s -> ["pure " <> s]) <$> pureA env v
    ECase s alts | not (isPure e) -> do
        hdr <- if isPure s then ("match " <>) <$> pureT env s else ("match ← " <>) <$> callT env sc s
        as <- forM alts $ \(CaseAlternative p a) -> do
            pt <- pat env p
            ls <- comp env sc a
            pure $ case ls of
                [l] -> ["| " <> pt <> " => " <> l]
                _ -> ("| " <> pt <> " =>") : map ("    " <>) ls
        pure ((hdr <> " with") : concat as)
    EThrow _ t _
        | isPreconditionFailed t, Just (q, this) <- scopeTemplate sc ->
            pure ["throw (Err.preconditionFailed " <> tplRef env q <> ".templateId (" <> tplRef env q <> ".encode " <> var this <> "))"]
    _ | isPure e -> (\s -> ["pure " <> s]) <$> pureA env e
      | otherwise -> (: []) <$> callT env sc e

-- | A definition: its first line, ending in @:=@, then its body, as one line or a @do@ block.
defn :: Text -> [Text] -> [Text]
defn first [l] | not ("←" `T.isInfixOf` l) = [first, "  " <> l]
defn first ls = (first <> " do") : map ("  " <>) ls

------------------------------------------------------------------------------------------------
-- Definitions

-- | Take @n@ parameters off a definition's body, floating the @let@s between its lambdas
-- inwards, and eta-expanding when the body has fewer lambdas than its type has arrows.
peel :: [Type] -> Expr -> ([(ExprVarName, Type)], [Binding], Expr)
peel [] e = ([], [], e)
peel (_ : ts) (ETmLam b e) = let (ps, ls, r) = peel ts e in (b : ps, ls, r)
peel ts (ELet b e) = let (ps, ls, r) = peel ts e in (ps, b : ls, r)
peel ts e = (fresh, [], mkETmApps e (map (EVar . fst) fresh))
  where fresh = [ (ExprVarName ("x" <> T.pack (show i)), t) | (i, t) <- zip [1 :: Int ..] ts ]

param :: Env -> Expr -> (ExprVarName, Type) -> G Text
param env b (x, t) = do
    tt <- ty env t
    let used = isFreeExprVar x (freeVarsInExpr b)
    pure ("(" <> (if used then var x else ident ("_" <> unExprVarName x)) <> " : " <> tt <> ")")

valueDecl :: Env -> DefValue -> G [Text]
valueDecl env v = do
    let (argTys, resTy) = splitFun (dvalType v)
        (ps, ls, r) = peel argTys (dvalBody v)
        b = mkELets ls r
    params <- mapM (param env b) ps
    res <- case resTy of
        TBuiltin BTUpdate `TApp` a -> ("Update " <>) <$> tyA env a
        _ -> ("LF " <>) <$> tyA env resTy
    ls' <- comp env noScope b
    pure $
        [ "/-- LF: `" <> moduleNs env <> ":" <> unExprValName (dvalName v) <> "`" <> loc (dvalLocation v) <> " -/"
        , "@[daml_gen] def " <> ident (unExprValName (dvalName v)) <> " " <> T.unwords params <> " :" ]
        ++ defn ("    " <> res <> " :=") ls' ++ [""]

loc :: Maybe SourceLoc -> Text
loc (Just l) | slocStartLine l > 0 = ", Daml line " <> T.pack (show (slocStartLine l + 1))
loc _ = ""  -- none, or line 0: what damlc gives the definitions it derives

-- | @f x1 … xn@ with the given variables, as @f@.
directRef :: Env -> String -> [ExprVarName] -> Expr -> G Text
directRef env what xs e = case collectApps e of
    (h@EVal{}, as) | [ y | Right (EVar y) <- as ] == xs, length as == length xs -> headName env h []
    _ -> unsupported (what <> " that is not a definition applied to " <> show (map unExprVarName xs) <> ": " <> show e)

ensureName :: Env -> Qualified TypeConName -> Text
ensureName env q = if envSingleTemplate env then "ensure" else tplRef env q <> ".ensure"

templateDecl :: Env -> Template -> G [Text]
templateDecl env t = do
    let q = selfTyCon env (tplTypeCon t)
        this = tplParam t
        tn = tplRef env q
        pre = precondition t
    sigs <- directRef env "signatories" [this] (removeLocations (tplSignatories t))
    obs <- directRef env "observers" [this] (removeLocations (tplObservers t))
    ens <- comp env (Scope (Just (q, this))) pre
    let thisP = if isFreeExprVar this (freeVarsInExpr pre) || any isThrow (universeOf DL.uniplate pre)
            then var this else ident ("_" <> unExprVarName this)
        isThrow EThrow{} = True
        isThrow _ = False
    pure $
        [ "/-- The template's `ensure` clause. -/" ]
        ++ defn ("@[daml_gen] def " <> ensureName env q <> " (" <> thisP <> " : " <> tn <> ") : LF Bool :=") ens ++
        [ ""
        , "/-- LF: `template " <> tyConLF q <> "`" <> loc (tplLocation t) <> " -/"
        , "@[daml_tpl] def " <> tn <> ".template : Template " <> tn <> " where"
        , "  id := " <> tn <> ".templateId"
        , "  encode := " <> tn <> ".encode"
        , "  decode := " <> tn <> ".decode"
        , "  signatories := " <> sigs
        , "  observers := " <> obs
        , "  ensure := " <> ensureName env q
        , ""
        , "instance : IsTemplate " <> tn <> " := ⟨" <> tn <> ".template, " <> tn <> ".decode_encode⟩"
        , ""
        , "@[simp] theorem " <> tn <> ".tpl : tpl " <> tn <> " = " <> tn <> ".template := rfl"
        , "" ]

-- | The encoder of a value of a type, as a function: point-free where it is one constructor or
-- codec.
resultEncoder :: Env -> Type -> G Text
resultEncoder env t = case t of
    TBuiltin BTUnit -> pure "fun _ => .unit"
    TCon q `TApp` _ `TApp` _ | isTuple2 q -> ("fun r => " <>) <$> encodeT env t "r"
    _ -> encodeT env t ""

-- | The encoding of @x@ at type @t@; with @x@ empty, the encoder itself.
encodeT :: Env -> Type -> Text -> G Text
encodeT env t x = case t of
    TBuiltin BTUnit -> pure (if T.null x then "fun _ => .unit" else ".unit")
    TBuiltin BTParty -> pure (ap ".party")
    TBuiltin BTText -> pure (ap ".text")
    TBuiltin BTBool -> pure (ap ".bool")
    TBuiltin BTContractId `TApp` _ -> pure (ap ".contractId")
    TCon q `TApp` a `TApp` b | isTuple2 q, not (T.null x) ->
        (\ea eb -> ".record [" <> ea <> ", " <> eb <> "]") <$> encodeT env a (x <> ".1") <*> encodeT env b (x <> ".2")
    TCon q -> pure (ap (tyConRef env q <> ".encode"))
    _ -> unsupported ("a choice result of type " <> show t)
  where ap f = if T.null x then f else f <> " " <> x

choiceDecl :: Env -> Template -> TemplateChoice -> G [Text]
choiceDecl env t c = do
    let q = selfTyCon env (tplTypeCon t)
        tn = tplRef env q
        this = tplParam t
        (arg, argTy) = chcArgBinder c
        cn = unChoiceName (chcName c)
    when (chcAuthorizers c /= Nothing) $ unsupported "choice authorizers"
    argT' <- tyA env argTy
    argRef <- case argTy of
        TCon aq -> pure (tyConRef env aq)
        _ -> unsupported ("a choice argument of type " <> show argTy)
    resT <- tyA env (chcReturnType c)
    ctrl <- directRef env "a controller" [this, arg] (removeLocations (chcControllers c))
    obs <- case fmap removeLocations (chcObservers c) of
        Nothing -> pure "fun _ _ => pure []"
        Just ENil{} -> pure "fun _ _ => pure []"
        Just o -> directRef env "a choice observer" [this, arg] o
    bdy <- directRef env "a choice body" [chcSelfBinder c, this, arg] (removeLocations (chcUpdate c))
    enc <- resultEncoder env (chcReturnType c)
    pure
        [ "/-- LF: `choice " <> cn <> "` of `" <> tyConLF q <> "`" <> loc (chcLocation c) <> " -/"
        , "@[daml_tpl] def " <> tn <> ".Choices." <> ident cn <> " : Choice " <> tn <> " " <> argT' <> " " <> resT <> " where"
        , "  name := " <> lit cn
        , "  consuming := " <> (if chcConsuming c then "true" else "false")
        , "  controllers := " <> ctrl
        , "  observers := " <> obs
        , "  encodeArg := " <> argRef <> ".encode"
        , "  decodeArg := " <> argRef <> ".decode"
        , "  encodeResult := " <> enc
        , "  body := " <> bdy
        , "" ]

packageDecl :: Env -> [Template] -> [Text]
packageDecl env tpls = concatMap entry tpls ++
    [ "/-- The package's templates by id: the vetted code when this package alone is on the ledger. -/"
    , "def package : Package := fun tid =>" ]
    ++ [ "  " <> (if i == 0 then "if" else "else if") <> " tid = " <> tn t <> ".templateId then some " <> tn t <> ".entry"
       | (i, t) <- zip [0 :: Int ..] tpls ]
    ++ ["  else none", ""]
  where
    tn t = tplRef env (selfTyCon env (tplTypeCon t))
    entry t =
        [ "/-- The template with its choices. -/"
        , "def " <> tn t <> ".entry : PkgTemplate :="
        , "  ⟨" <> tn t <> ".template,"
        , "    [" <> T.intercalate ", " [ "⟨" <> tn t <> ".Choices." <> ident (unChoiceName (chcName c)) <> "⟩" | c <- NM.toList (tplChoices t) ] <> "]⟩"
        , "" ]
