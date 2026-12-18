/-
Authorization (LMD:701-812).
-/
import LedgerModel.Basis.Structure

namespace LedgerModel

namespace Action

/-- `AuthCtx a b ctx`: `b` is a proper subaction of `a`, and its authorization
context, determined within `a`, is `ctx` (LMD:747-753). The signatories of the
input contract and the actors of an Exercise jointly authorize every
consequence. The context of `a` itself comes from outside `a` (LMD:778-779). -/
inductive AuthCtx : Action → Action → List Party → Prop
  | consequence {c : Action} {n : ExerciseNode} {cs : List Action} :
      c ∈ cs → AuthCtx (exercise n cs) c (n.signatories ++ n.actors)
  | nested {b c : Action} {ctx : List Party} {n : ExerciseNode} {cs : List Action} :
      c ∈ cs → AuthCtx c b ctx → AuthCtx (exercise n cs) b ctx

theorem AuthCtx.properSub {a b : Action} {ctx : List Party} (h : AuthCtx a b ctx) :
    b ⊏ a := by
  induction h with
  | consequence hc => exact .intro hc (.refl _)
  | nested hc _ ih => exact .intro hc ih.sub

/-- LMD:787: for every proper subaction, the authorization context contains all
the required authorizers of the subaction. -/
def InternallyWellAuthorized (a : Action) : Prop :=
  ∀ b ctx, AuthCtx a b ctx → b.requiredAuthorizers ⊆ ctx

/-- LMD:789, for an action with authorization context `ctx`. -/
def WellAuthorized (ctx : List Party) (a : Action) : Prop :=
  a.InternallyWellAuthorized ∧ a.requiredAuthorizers ⊆ ctx

theorem internallyWellAuthorized_create (n : CreateNode) :
    (create n).InternallyWellAuthorized := by
  intro _ _ h; cases h

theorem internallyWellAuthorized_fetch (n : FetchNode) :
    (fetch n).InternallyWellAuthorized := by
  intro _ _ h; cases h

/-- Recursive characterization: an Exercise action is internally well-authorized
iff each consequence is well-authorized in the context made of the input
contract's signatories and the actors. -/
theorem internallyWellAuthorized_exercise (n : ExerciseNode) (cs : List Action) :
    (exercise n cs).InternallyWellAuthorized ↔
      ∀ c ∈ cs, c.WellAuthorized (n.signatories ++ n.actors) := by
  constructor
  · intro h c hc
    exact ⟨fun b ctx hb => h b ctx (.nested hc hb), h c _ (.consequence hc)⟩
  · intro h b ctx hb
    cases hb with
    | consequence hc => exact (h _ hc).2
    | nested hc hb' => exact (h _ hc).1 _ _ hb'

end Action

/-- Internal well-authorization carries over to subactions: a subaction
determines the same authorization contexts below it. -/
theorem Action.InternallyWellAuthorized.sub {a b : Action} (h : a.InternallyWellAuthorized)
    (hb : b ⊑ a) : b.InternallyWellAuthorized := by
  induction hb with
  | refl => exact h
  | consequence hc _ ih =>
    exact ih fun x ctx hx => h x ctx (.nested hc hx)

/-- LMD:791: every root action is well-authorized, with the requesters as its
authorization context (LMD:749). -/
def Commit.WellAuthorized (cm : Commit) : Prop :=
  ∀ a ∈ cm.tx, a.WellAuthorized cm.requesters

end LedgerModel
