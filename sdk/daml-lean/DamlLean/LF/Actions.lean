import DamlLean.LF.System
import DamlLean.LF.Validity

/-!
# The ledger seen by an app's actions (phase F, step F.5)

REVIEW(maintainer): proposed statements, the forms of plan steps 4.3 and 3.3, stated before
phases 3 and 4 prove refinements again (plan, phase F).

**Phase 4's proof idea** (plan, phase 4, agreed 2026-12-13): an app is a set of packages.
Once other code is vetted beside the app, the parties of a model step are those who authorize
the app's outermost actions in a commit, not the commit's requesters. `appActions` finds those
actions with their authorizers; `RefinesByActions` says that the app refines a model action by
action. With only the app vetted, every root action is the app's, authorized by the requesters,
and the statement is the per-commit refinement of phase 1, taken one root command at a time.

**Phase 3's vetting** (plan, step 3.3): `ReachableV` lets each party vet its own packages; a
commit runs the code its first requester vetted, and every action must conform to the code of
each of its required authorizers (one way to read well-vetting; ledger time is left out).
-/

namespace DamlLean.LF

open LedgerModel

/-! ## Actions and their effect on the active contracts -/

/-- The template of an action's contract. -/
def _root_.LedgerModel.Action.templateId : Action → TemplateId
  | .create n => n.templateId
  | .exercise n _ => n.templateId
  | .fetch n => n.templateId

mutual
/-- What an action does to the active contracts, as the engine does it: a create adds its
contract; a consuming exercise removes its contract, then its consequences apply in order; a
fetch changes nothing. -/
def _root_.LedgerModel.Action.applyTo : Action → Active → Active
  | .create n, A => (n.cid, ⟨n.templateId, n.arg, n.signatories, n.observers⟩) :: A
  | .fetch _, A => A
  | .exercise n cs, A =>
    applyAll cs (match n.kind with | .consuming => A - n.cid | .nonconsuming => A)
  termination_by structural a => a

/-- The actions in order. -/
def applyAll : List Action → Active → Active
  | [], A => A
  | a :: as, A => applyAll as (a.applyTo A)
  termination_by structural as => as
end

/-! ## An app and its actions -/

/-- An app: a set of packages, by package id. Its contracts are those of its packages'
templates; for SimpleAsset alone, one package; for SimpleDvP with SimpleAsset, two. -/
abbrev App := List String

/-- Whether a template belongs to the app. -/
def App.owns (app : App) (t : TemplateId) : Bool := app.contains t.packageId

mutual
/-- The app's outermost actions in an action authorized by `ctx`, each with its authorizers: the
action itself if its template is the app's (its consequences are part of it); within an
exercise of other code, those of its consequences, which the exercised contract's signatories
and the actors authorize (`LedgerModel.AuthCtx`). -/
def appActionsOf (app : App) (ctx : List Party) : Action → List (List Party × Action)
  | a@(.create n) => if app.owns n.templateId then [(ctx, a)] else []
  | a@(.fetch n) => if app.owns n.templateId then [(ctx, a)] else []
  | a@(.exercise n cs) =>
    if app.owns n.templateId then [(ctx, a)] else appActions app (n.signatories ++ n.actors) cs
  termination_by structural a => a

/-- The same for a list of actions authorized by `ctx`, in order. -/
def appActions (app : App) (ctx : List Party) : List Action → List (List Party × Action)
  | [] => []
  | a :: as => appActionsOf app ctx a ++ appActions app ctx as
  termination_by structural as => as
end

/-- The app's active contracts. -/
def Active.restrict (app : App) (A : Active) : Active :=
  A.filter (fun p => app.owns p.2.templateId)

/-- The app's actions taken one after another are steps of `S`, each by the action's
authorizers, between the abstractions before and after it. -/
inductive ActionSteps {α : Type} (S : Refinement.System α) (abs : Active → α) :
    Active → List (List Party × Action) → Prop
  | nil (A : Active) : ActionSteps S abs A []
  | cons (A : Active) (ps : List Party) (a : Action) (rest : List (List Party × Action)) :
      S.Steps ps (abs A) (abs (a.applyTo A)) → ActionSteps S abs (a.applyTo A) rest →
      ActionSteps S abs A ((ps, a) :: rest)

/-- **The statement of plan step 4.3** (proposed). With vetted code `pkg`, which includes the
app's packages, the app refines `S` under `abs` action by action: the abstraction of the empty
ledger is `S`'s start; it reads only the app's contracts; and every commit from a reachable
state is, outermost app action by outermost app action, steps of `S` by that action's
authorizers. Commands of other code that exercise the app's choices thus count with the parties
who authorize those exercises, not with the commit's requesters. That a commit's effect on the
app's contracts is the effect of its app actions is a fact of the ledger model, proved once
(`commit_restrict`, to come). -/
def RefinesByActions {α : Type} (pkg : Package) (app : App)
    (S : Refinement.System α) (abs : Active → α) : Prop :=
  abs [] = S.init ∧
  (∀ A, abs A = abs (A.restrict app)) ∧
  ∀ s req s' cm, Reachable pkg s → s.commit pkg req = .ok (s', cm) →
    ActionSteps S abs (s.active.restrict app) (appActions app req.requesters cm.tx)

/-! ## Vetting per party (the form of plan step 3.3, a sketch) -/

/-- Each party's vetted code. Ledger time, and so changes of vetting, are left out. -/
abbrev Vetting := Party → Package

/-- The ledger states reachable when each party vets its own code: a commit runs the code of its
first requester, and each action of it conforms to the contract model of the code of each of
its required authorizers. With one package for all parties this is `Reachable`, plus
conformance, which `reachable_valid` proves for well-behaved code. -/
inductive ReachableV (V : Vetting) : LedgerState → Prop
  | empty : ReachableV V .empty
  | commit {s s' : LedgerState} {req : CommitReq} {cm : Commit} {p : Party} :
      ReachableV V s → req.requesters.head? = some p →
      s.commit (V p) req = .ok (s', cm) →
      (∀ a ∈ cm.tx, ∀ q ∈ a.requiredAuthorizers, codeModel (V q) a) →
      ReachableV V s'

end DamlLean.LF
