import Std.WP
import Std.Tactic.Do
open Std.WP

set_option experimental.vcgen true

inductive Err where
  | arith (msg : String) | user (msg : String) | match_
  deriving Repr, DecidableEq

/-- ok / fail / diverge (`none`). -/
abbrev LF := ExceptT Err Option

def divInt (a b : Int) : LF Int :=
  if b = 0 then throw (.arith "div by zero") else pure (a / b)

def collatz (n : Int) (steps : Int) : LF Int :=
  if n ≤ 1 then pure steps
  else if n % 2 = 0 then do
    let m ← divInt n 2
    collatz m (steps + 1)
  else collatz (3 * n + 1) (steps + 1)
partial_fixpoint

#check (inferInstance : WPMonad LF _ _)

@[spec] theorem divInt_spec (a b : Int) (h : b ≠ 0) :
    ⦃ True ⦄ divInt a b ⦃ fun r => r = a / b ⦄ := by
  unfold divInt; simp [h]; vcgen

structure Env where
  authorizers : List String
  now : Int
structure Ledger where
  active : List (Nat × Int)
  nextId : Nat

abbrev Update := ReaderT Env (StateT Ledger LF)
#check (inferInstance : WPMonad Update _ _)

def create (amt : Int) : Update Nat := do
  if amt ≤ 0 then throw (Err.user "ensure")
  let s ← get
  set { s with active := (s.nextId, amt) :: s.active, nextId := s.nextId + 1 }
  pure s.nextId

def mint2 (a b : Int) : Update (Nat × Nat) := do
  let x ← create a
  let y ← create b
  pure (x, y)

def total (l : Ledger) : Int := (l.active.map (·.2)).sum

-- partial correctness w.r.t. failure and divergence: epost = ⊤
theorem mint2_total (a b : Int) (t : Int) :
    ⦃ fun _ l => total l = t ⦄ mint2 a b ⦃ fun _ _ l => total l = t + a + b; (fun _ => True, fun _ => True) ⦄ := by
  vcgen [mint2, create]
  all_goals simp_all [total] <;> try grind
