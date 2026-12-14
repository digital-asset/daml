-- Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
-- SPDX-License-Identifier: Apache-2.0

{-# LANGUAGE OverloadedStrings #-}

-- | Translate the main package of a DAR to Lean, in the shape of @sdk/daml-lean@'s embedding
-- of Daml-LF (@DamlLean.LF@): one Lean namespace per LF module, LF names kept verbatim.
--
-- This is the generator's first version (@daml-lean/docs/lf-embedding/plan.md@, step 1.7). It
-- covers what @SimpleAsset@ needs and fails with a clear error on anything else:
--
-- * one module; non-parametric records whose fields are builtin scalars;
-- * templates without keys or interfaces; choices whose controllers, observers and body are
--   lifted definitions applied to the template parameter and the argument, as damlc emits them;
-- * definitions reached from the templates, whose bodies use @let@, @case@, record
--   projection and update, @create@, @upure@, @ubind@, and calls;
-- * calls to other packages, named by module and definition, with type arguments appended
--   to the name and dictionary arguments (@$f…@) dropped: @assert \@Update $fCanAssertUpdate@
--   becomes @DA.Internal.Assert.assert_Update@. Lean definitions of those names are written
--   by hand in @DamlLean.Stdlib@.
--
-- Every definition is translated to a Lean function into @LF@ or, if its type ends in
-- @Update@, into @Update@. A pure subexpression (no call, update or throw) stays a Lean term.
module DA.Daml.LF.Lean
    ( generate
    , generateFromDar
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
import Data.Maybe (mapMaybe)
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
unsupported msg = Left ("not supported yet (plan.md, phase 1 covers SimpleAsset only): " <> msg)

-- | Read the DAR and translate its main package.
generateFromDar :: FilePath -> IO (Either String Text)
generateFromDar dar = do
    bytes <- BSL.readFile dar
    pure $ do
        dalfs <- readDalfs (toArchive bytes)
        (_, pkg) <- either (Left . show) Right $
            decodeArchive DecodeAsMain (BSL.toStrict (mainDalf dalfs))
        generate pkg

-- | Write UTF-8 whatever the locale, to stdout for @-@: the output has @«…»@ and @→@.
writeUtf8 :: FilePath -> Text -> IO ()
writeUtf8 "-" = BS.putStr . TE.encodeUtf8
writeUtf8 fp = BS.writeFile fp . TE.encodeUtf8

-- | Translate a package. The output does not depend on the package id, so that it does not
-- change when only the id does.
generate :: Package -> G Text
generate pkg = do
    m <- case NM.toList (packageModules pkg) of
        [m] -> pure m
        ms -> unsupported ("a package with " <> show (length ms) <> " modules")
    let tpls = NM.toList (moduleTemplates m)
        env = Env
            { envPkgName = unPackageName (packageName (packageMetadata pkg))
            , envModule = moduleName m
            , envSingleTemplate = length tpls == 1
            }
    when (null tpls) $ unsupported "a package without templates"
    mapM_ (checkTemplate) tpls
    let vals = M.fromList [ (dvalName v, v { dvalBody = removeLocations (dvalBody v) })
                          | v <- NM.toList (moduleValues m) ]
    order <- topo env vals tpls
    let usedVals = [ v | NodeVal v <- order ]
    dataTypes <- reachedDataTypes env m tpls (mapMaybe (`M.lookup` vals) usedVals)
    typeDecls <- mapM (dataTypeDecl env) dataTypes
    codecs <- mapM (codecDecl env) dataTypes
    defs <- forM order $ \case
        NodeVal n -> maybe (Left ("no definition " <> show n)) (valueDecl env) (M.lookup n vals)
        NodeTemplate t -> templateDecl env t
    choices <- forM tpls $ \t -> mapM (choiceDecl env t) (NM.toList (tplChoices t))
    let pkgDecls = packageDecl env tpls
    pure $ T.unlines $ concat
        [ header env
        , section "Types"
        , concat typeDecls
        , concat codecs
        , concatMap (templateIdDecl env) tpls
        , section "Definitions, as damlc emitted them"
        , concat defs
        , section "Choices"
        , concat (concat choices)
        , section "The package"
        , pkgDecls
        , ["end " <> moduleNs env]
        ]

data Env = Env
    { envPkgName :: Text
    , envModule :: ModuleName
    , envSingleTemplate :: Bool
    }

moduleNs :: Env -> Text
moduleNs = T.intercalate "." . unModuleName . envModule

header :: Env -> [Text]
header env =
    [ "import DamlLean.LF.Attr"
    , "import DamlLean.LF.Builtins"
    , "import DamlLean.Stdlib.Phase1"
    , "import DamlLean.LF.Ledger"
    , ""
    , "/-!"
    , "# `" <> envPkgName env <> "`, generated from its DAR"
    , ""
    , "Generated by `damlc lean` (`compiler/daml-lf-lean`) from the main package of the DAR."
    , "Do not edit: change the generator and regenerate."
    , ""
    , "- One Lean namespace per LF module; LF names kept verbatim, in `«…»` where Lean needs it."
    , "- Only what the templates reach is translated."
    , "- Records become structures with `encode`/`decode` to `LedgerModel.Value`, fields positional."
    , "- Every definition is a function into `LF`, or into `Update` if its type ends in `Update`;"
    , "  a pure subexpression stays a Lean term, `let` stays `let`, `case` becomes `match`."
    , "- A template becomes a `Template` value `<T>.template`, each choice a `Choice` value"
    , "  `<T>.Choices.<choice>`."
    , "- Templates are identified by package name and qualified name, not package id."
    , "- Every definition, template and choice is in the simp set `daml_gen`, so that proofs can"
    , "  unfold the code without naming damlc's lifted definitions."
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

qualModule' :: Env -> Qualified a -> Maybe Text
qualModule' env q = case qualPackage q of
    SelfPackageId | qualModule q == envModule env -> Nothing
    _ -> Just (T.intercalate "." (unModuleName (qualModule q)))

prefixed :: Maybe Text -> Text -> Text
prefixed mb n = maybe n (\m -> m <> "." <> n) mb

isSelf :: Env -> Qualified a -> Bool
isSelf env q = qualPackage q == SelfPackageId && qualModule q == envModule env

-- | A type constructor, e.g. @SimpleAsset@ or @DA.Internal.Template.Archive@.
tyConRef :: Env -> Qualified TypeConName -> Text
tyConRef env q = prefixed (qualModule' env q) (T.intercalate "." (map ident (unTypeConName (qualObject q))))

tyConLF :: Env -> Qualified TypeConName -> Text
tyConLF env q = moduleNs env <> ":" <> T.intercalate "." (unTypeConName (qualObject q))

-- | The template value's prefix: the type constructor's name.
tplRef :: Env -> Qualified TypeConName -> Text
tplRef = tyConRef

selfTyCon :: Env -> TypeConName -> Qualified TypeConName
selfTyCon env t = Qualified SelfPackageId (envModule env) t

------------------------------------------------------------------------------------------------
-- Types

splitFun :: Type -> ([Type], Type)
splitFun (TBuiltin BTArrow `TApp` a `TApp` b) = let (as, r) = splitFun b in (a : as, r)
splitFun t = ([], t)

ty :: Env -> Type -> G Text
ty env t = case t of
    TBuiltin b -> builtinTy b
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

data Node = NodeVal ExprValName | NodeTemplate Template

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

-- | The nodes an expression depends on, in order of occurrence.
deps :: Env -> M.Map ExprValName DefValue -> M.Map TypeConName Template -> Expr -> [Either ExprValName TypeConName]
deps env vals tpls e = concatMap dep (subExprs e)
  where
    dep (EVal q) | isSelf env q, qualObject q `M.member` vals = [Left (qualObject q)]
    dep (EUpdate (UCreate q _)) | isSelf env q, qualObject q `M.member` tpls = [Right (qualObject q)]
    dep _ = []

templateExprs :: Template -> [Expr]
templateExprs t = map removeLocations [tplSignatories t, tplObservers t] ++ [precondition t]

choiceExprs :: TemplateChoice -> [Expr]
choiceExprs c = map removeLocations ([chcControllers c] ++ maybe [] pure (chcObservers c) ++ [chcUpdate c])

-- | The definitions and templates in dependency order: a depth-first walk from each
-- template, then from its choices.
topo :: Env -> M.Map ExprValName DefValue -> [Template] -> G [Node]
topo env vals tpls = reverse . snd <$> foldM visitRoot (S.empty, []) roots
  where
    tplMap = M.fromList [(tplTypeCon t, t) | t <- tpls]
    roots = concat [ Right (tplTypeCon t) : concatMap (deps env vals tplMap) (concatMap choiceExprs (NM.toList (tplChoices t))) | t <- tpls ]
    visitRoot acc k = visit [] acc k
    visit path (done, out) k
        | k `S.member` done = pure (done, out)
        | k `elem` path = unsupported ("recursion, through " <> show k)
        | otherwise = do
            let ds = case k of
                    Left n -> maybe [] (deps env vals tplMap . dvalBody) (M.lookup n vals)
                    Right t -> maybe [] (concatMap (deps env vals tplMap) . templateExprs) (M.lookup t tplMap)
            (done', out') <- foldM (visit (k : path)) (done, out) ds
            node <- case k of
                Left n -> pure (NodeVal n)
                Right t -> maybe (Left "template") (pure . NodeTemplate) (M.lookup t tplMap)
            pure (S.insert k done', node : out')

-- | The module's records that the templates, their choices and the definitions reach.
reachedDataTypes :: Env -> Module -> [Template] -> [DefValue] -> G [DefDataType]
reachedDataTypes env m tpls vals = pure [ d | d <- NM.toList (moduleDataTypes m), dataTypeCon d `S.member` closure ]
  where
    typesOf :: [Type] -> [TypeConName]
    typesOf ts = [ qualObject q | t <- ts, q <- toListOf DL.template t, isSelf env q ]
    direct = map tplTypeCon tpls
        ++ typesOf ([ chcReturnType c | t <- tpls, c <- NM.toList (tplChoices t) ]
                    ++ [ snd (chcArgBinder c) | t <- tpls, c <- NM.toList (tplChoices t) ]
                    ++ map dvalType vals)
    fieldsOf n = case NM.lookup n (moduleDataTypes m) of
        Just DefDataType { dataCons = DataRecord fs } -> typesOf (map snd fs)
        _ -> []
    closure = go S.empty direct
    go s [] = s
    go s (n : ns)
        | n `S.member` s = go s ns
        | otherwise = go (S.insert n s) (fieldsOf n ++ ns)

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
        [ "/-- LF: `" <> tyConLF env (selfTyCon env (dataTypeCon d)) <> "` -/"
        , "structure " <> ident name <> " where" ]
        ++ fieldLines
        ++ ["  deriving Repr, DecidableEq", ""]

-- | How a field is encoded: a @Value@ constructor taking the field, or a constant.
fieldCodec :: Type -> G (Text -> Text, Text -> Text)
fieldCodec t = case t of
    TBuiltin BTParty -> ctor "party"
    TBuiltin BTText -> ctor "text"
    TBuiltin BTBool -> ctor "bool"
    TBuiltin BTInt64 -> ctor "int64"
    TBuiltin BTContractId `TApp` _ -> ctor "contractId"
    _ -> unsupported ("a record field of type " <> show t)
  where
    ctor c = pure (\x -> "." <> c <> " " <> x, \x -> "." <> c <> " " <> x)

codecDecl :: Env -> DefDataType -> G [Text]
codecDecl env d = do
    fs <- recordFields d
    codecs <- mapM (fieldCodec . snd) fs
    let t = tyConRef env (selfTyCon env (dataTypeCon d))
        r = if null fs then "_" else "r"
        enc = [ e ("r." <> field f) | ((f, _), (e, _)) <- zip fs codecs ]
        pat = [ p (field f) | ((f, _), (_, p)) <- zip fs codecs ]
    pure
        [ "def " <> t <> ".encode (" <> r <> " : " <> t <> ") : Value := .record [" <> T.intercalate ", " enc <> "]"
        , "def " <> t <> ".decode : Value → Option " <> t
        , "  | .record [" <> T.intercalate ", " pat <> "] => some ⟨" <> T.intercalate ", " (map (field . fst) fs) <> "⟩"
        , "  | _ => none"
        , ""
        ]

templateIdDecl :: Env -> Template -> [Text]
templateIdDecl env t =
    [ "/-- The template's id: package name and `Module:Entity`. -/"
    , "def " <> tplRef env q <> ".templateId : TemplateId := ⟨" <> lit (envPkgName env) <> ", " <> lit (tyConLF env q) <> "⟩"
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
    ERecProj _ f r -> (\s -> s <> "." <> field f) <$> pureA env r
    ERecUpd _ f r u -> (\s v -> "{ " <> s <> " with " <> field f <> " := " <> v <> " }") <$> pureT env r <*> pureT env u
    ENil _ -> pure "[]"
    ECons _ h t -> (\a b -> a <> " :: " <> b) <$> pureA env h <*> pureA env t
    ECase s alts -> do
        st <- pureT env s
        as <- forM alts $ \(CaseAlternative p a) -> (\pt at -> "| " <> pt <> " => " <> at) <$> pat env p <*> pureT env a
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

-- | A single monadic call; impure arguments are bound with @(← …)@.
callT :: Env -> Scope -> Expr -> G Text
callT env sc e = case e of
    EUpdate (UCreate q a) -> (\s -> "create " <> tplRef env q <> ".template " <> s) <$> argT env sc a
    _ -> app env (argT env sc) e

argT :: Env -> Scope -> Expr -> G Text
argT env sc a
    | isPure a = pureA env a
    | otherwise = (\s -> "(← " <> s <> ")") <$> callT env sc a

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
        , "/-- LF: `template " <> tyConLF env q <> "`" <> loc (tplLocation t) <> " -/"
        , "@[daml_gen] def " <> tn <> ".template : Template " <> tn <> " where"
        , "  id := " <> tn <> ".templateId"
        , "  encode := " <> tn <> ".encode"
        , "  decode := " <> tn <> ".decode"
        , "  signatories := " <> sigs
        , "  observers := " <> obs
        , "  ensure := " <> ensureName env q
        , "" ]

resultEncoder :: Env -> Type -> G Text
resultEncoder env t = case t of
    TBuiltin BTUnit -> pure "fun _ => .unit"
    TBuiltin BTParty -> pure ".party"
    TBuiltin BTText -> pure ".text"
    TBuiltin BTBool -> pure ".bool"
    TBuiltin BTContractId `TApp` _ -> pure ".contractId"
    TCon q -> pure (tyConRef env q <> ".encode")
    _ -> unsupported ("a choice result of type " <> show t)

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
        [ "/-- LF: `choice " <> cn <> "` of `" <> tyConLF env q <> "`" <> loc (chcLocation c) <> " -/"
        , "@[daml_gen] def " <> tn <> ".Choices." <> ident cn <> " : Choice " <> tn <> " " <> argT' <> " " <> resT <> " where"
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
