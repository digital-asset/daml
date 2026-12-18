import DamlLean.LF.Attr
import DamlLean.LF.Contracts
import DamlLean.LF.Effects
import Std.Tactic.Do

/-!
# The standard tactic for effect summaries

`daml_eff [lemmas]` proves an effect summary of a choice or a create (plan, steps 2.0 and 2.2),
stated with the standard assertion `At ps A n` (`DamlLean.LF.Contracts`):

1. it unfolds the `exercise` the summary is about, then that choice and its template
   (`daml_tpl`), then the generated code (`daml_gen`), down to the primitives. The choices that
   the body exercises stay folded;
2. `vcgen` runs, with the specs of `create` and `fetch` and the effect summaries (`@[spec]`) of
   the choices the body exercises: so a summary is proved from the summaries of its callees,
   not by unfolding them;
3. it takes apart the standard precondition, and closes what is left with `simp_all`, given the
   lemmas, unfolding the typed views (`A ? cid`, `A ⊎ (n, x)`) into what the primitives check
   and store, and then `grind`, which also splits the `match`es that `||` and `&&` become.

A choice that exercises another needs that choice's summary as a `@[spec]`: `vcgen` reports
"no spec found" otherwise. The measures of step 2.0 count the summaries `daml_eff` proves alone
(`gate/measures.py`).
-/

namespace DamlLean.LF

open Lean Meta Elab Tactic in
/-- Split, in the main goal, every hypothesis that is an `∃` or an `∧` up to reducible
unfolding (so `At` is split and `Active.WF` is not), until none is left. -/
partial def splitHyps : TacticM Unit := withMainContext do
  for d in (← getLCtx) do
    if d.isImplementationDetail then continue
    let ty ← whnfR (← instantiateMVars d.type)
    if ty.isAppOfArity ``Exists 2 || ty.isAppOfArity ``And 2 then
      let gs ← (← getMainGoal).cases d.fvarId
      replaceMainGoal (gs.map (·.mvarId)).toList
      splitHyps
      return

/-- Split every `∃` and `∧` among the hypotheses: what the effect summaries of callees give,
after `vcgen`, taken apart so that `simp_all` can rewrite with it. -/
elab "daml_split" : tactic => splitHyps

open Lean Meta Elab Tactic in
/-- For every hypothesis `List.lookup cid A = some c` with a hypothesis `D c.arg = some t`, add
`A ? cid = some t`, if the template of `t`'s type checks and decodes so (`Active.fetch?_of_lookup`,
the remaining facts by `simp_all`). -/
def foldLookups : TacticM Unit := withMainContext do
  let lctx ← getLCtx
  for hl in lctx do
    let some (_, lhs, rhs) := (← instantiateMVars hl.type).eq? | continue
    unless lhs.isAppOfArity ``List.lookup 5 && rhs.isAppOfArity ``Option.some 2 do continue
    let c := rhs.appArg!
    for hd in lctx do
      let some (_, l, r) := (← instantiateMVars hd.type).eq? | continue
      let isArg : Expr → Bool
        | .proj ``Contract 1 e => e == c
        | e => e.isAppOfArity ``Contract.arg 1 && e.appArg! == c
      unless r.isAppOfArity ``Option.some 2 && l.isApp && isArg l.appArg! do continue
      let ty ← inferType r.appArg!
      let g ← getMainGoal
      try
        let f ← mkAppOptM ``Active.fetch?_of_lookup
          #[ty, none, none, none, r.appArg!, c, mkFVar hl.fvarId]
        let (side, _, _) ← forallMetaTelescopeReducing (← inferType f)
        for m in side do
          let [] ← Tactic.run m.mvarId! (evalTactic (← `(tactic| simp_all [daml_tpl])))
            | throwError "unsolved"
        let pf ← instantiateMVars (mkAppN f side)
        let (_, g') ← g.note `hfold pf
        replaceMainGoal [g']
      catch _ => pure ()

/-- `daml_fold`: what `exercise` and `fetch` check, as `A ? cid = some t` (`foldLookups`).
TODO(vcgen): not needed once `exercise` has a spec stated with `A ? cid`. -/
elab "daml_fold" : tactic => foldLookups

open Lean.Parser.Tactic in
/-- Prove an effect summary: unfold the code, `vcgen` with the callees' summaries,
`simp_all [lemmas]`, `grind`. -/
syntax (name := damlEff) "daml_eff" (" [" simpLemma,* "]")? : tactic

macro_rules
  | `(tactic| daml_eff) => `(tactic| daml_eff [])
  | `(tactic| daml_eff [$ts,*]) => `(tactic| (
      -- TODO(vcgen): `exercise` as a spec too, then it is not unfolded here.
      try simp only [exercise]
      try simp only [daml_tpl]
      try simp only [daml_gen]
      vcgen [failWith]
      all_goals try obtain ⟨rfl, rfl, rfl⟩ := ‹_ ∧ _›
      all_goals first
        -- A choice that exercises none: unfold the views into what the primitives check and
        -- store.
        | (simp_all [subsetB, Active.fetch?_eq_some, Active.store_def, Contract.of, LF.value?,
            daml_gen, daml_tpl, $ts,*] <;> grind)
        -- A choice that exercises others: take their summaries apart and reason with the
        -- views, the ids of well-formed contracts below the counter.
        | ((try simp_all [subsetB, daml_gen, daml_tpl, $ts,*]) <;> daml_fold <;> daml_split <;>
           (try simp_all [$ts,*]) <;> (try subst_vars) <;> (try simp_all [$ts,*]) <;>
           grind [Active.fetch?_store, Active.without_store, Active.without_comm,
             Active.fetch?_without, → Active.WF.lt_of_get?, Active.WF.without_self,
             Active.signatories_of_lookup])))

end DamlLean.LF
