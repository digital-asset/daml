import DamlLean.Target.SimpleDvP
import DamlLean.Proofs.SimpleAsset.Valid

/-!
# Ledgers with `SimpleAsset` and `SimpleDvP` vetted are valid (phase F, step F.4)

Step 1.6 for code that calls other code: every choice body of the two packages keeps the run
invariant, nested exercises included, so every ledger on which both are vetted is valid for the
contract model of their code (`DamlLean.LF.reachable_valid`). The bodies are taken in call
order: `SimpleAsset`'s choices, then `Settle` and `Accept`, which `AcceptAndSettle` and
`Execute` call.
-/

namespace DamlLean.Proofs.SimpleDvP

open LedgerModel DamlLean.LF _root_.SimpleDvP

/-- The two packages, as vetted together. -/
abbrev pkg : Package := SimpleDvP.package.union SimpleAsset.package

/-- A computation of `LF` run inside an update leaves the run state as it is. -/
theorem lift_preserves {p : Package} {α : Type} (x : LF α) :
    PreservesRunValid p (liftM x : Update α) := by
  intro σ₀ auths st a st' hinv hrun
  simp only [Update.run, liftM, monadLift, MonadLiftT.monadLift, MonadLift.monadLift,
    ReaderT.run, StateT.run, StateT.lift, ExceptT.run, bind, ExceptT.bind, ExceptT.mk] at hrun
  cases hx : x.run with
  | none => simp_all [ExceptT.run]
  | some r => cases r <;> simp_all [ExceptT.run, ExceptT.bindCont, pure, ExceptT.pure, ExceptT.mk]

theorem asset_template : pkg SimpleAsset.SimpleAsset.template.id = some SimpleAsset.SimpleAsset.entry := by
  simp [pkg, Package.union, SimpleDvP.package, SimpleAsset.package, SimpleAsset.SimpleAsset.template,
    SimpleDvP.templateId, ProposeSimpleDvP.templateId, AcceptAndSettleDvP.templateId,
    SimpleAsset.SimpleAsset.templateId]

theorem dvp_template : pkg SimpleDvP.template.id = some SimpleDvP.entry := by
  simp [pkg, Package.union, SimpleDvP.package, SimpleDvP.template, SimpleDvP.templateId,
    ProposeSimpleDvP.templateId, AcceptAndSettleDvP.templateId]

theorem propose_template : pkg ProposeSimpleDvP.template.id = some ProposeSimpleDvP.entry := by
  simp [pkg, Package.union, SimpleDvP.package, ProposeSimpleDvP.template,
    ProposeSimpleDvP.templateId, AcceptAndSettleDvP.templateId]

theorem accept_template : pkg AcceptAndSettleDvP.template.id = some AcceptAndSettleDvP.entry := by
  simp [pkg, Package.union, SimpleDvP.package, AcceptAndSettleDvP.template, AcceptAndSettleDvP.templateId]

theorem transfer_body (cid : ContractId) (t : SimpleAsset.SimpleAsset) (b : SimpleAsset.Transfer) :
    PreservesRunValid pkg (SimpleAsset.SimpleAsset.Choices.Transfer.body cid t b) :=
  create_preserves asset_template _

theorem transfer_preserves (c : ContractId) (arg : SimpleAsset.Transfer) :
    PreservesRunValid pkg (exercise SimpleAsset.SimpleAsset.template
      SimpleAsset.SimpleAsset.Choices.Transfer c arg) :=
  exercise_preserves (chs := SimpleAsset.SimpleAsset.entry.choices) asset_template
    (by simp only [SimpleAsset.SimpleAsset.entry]; exact List.mem_cons_self) transfer_body c arg

theorem settle_body (cid : ContractId) (t : SimpleDvP) (b : Settle) :
    PreservesRunValid pkg (SimpleDvP.Choices.Settle.body cid t b) := by
  simp only [SimpleDvP.Choices.Settle, daml_gen]
  refine bind_preserves ?_ (fun _ => ?_)
  · split <;> first | exact pure_preserves _ | exact throw_preserves _
  refine bind_preserves (transfer_preserves _ _) (fun _ => ?_)
  refine bind_preserves (transfer_preserves _ _) (fun _ => ?_)
  exact pure_preserves _

theorem accept_body (cid : ContractId) (t : ProposeSimpleDvP) (b : Accept) :
    PreservesRunValid pkg (ProposeSimpleDvP.Choices.Accept.body cid t b) := by
  simp only [ProposeSimpleDvP.Choices.Accept, daml_gen]
  refine bind_preserves (fetch_preserves asset_template _) (fun _ => ?_)
  refine bind_preserves (lift_preserves _) (fun _ => ?_)
  refine bind_preserves ?_ (fun _ => create_preserves dvp_template _)
  split <;> first | exact pure_preserves _ | exact throw_preserves _

theorem accept_preserves (c : ContractId) (arg : Accept) :
    PreservesRunValid pkg (exercise ProposeSimpleDvP.template ProposeSimpleDvP.Choices.Accept c arg) :=
  exercise_preserves (chs := ProposeSimpleDvP.entry.choices) propose_template
    (by simp only [ProposeSimpleDvP.entry]; exact List.mem_cons_self) accept_body c arg

theorem settle_preserves (c : ContractId) (arg : Settle) :
    PreservesRunValid pkg (exercise SimpleDvP.template SimpleDvP.Choices.Settle c arg) :=
  exercise_preserves (chs := SimpleDvP.entry.choices) dvp_template
    (by simp only [SimpleDvP.entry]; exact List.mem_cons_self) settle_body c arg

theorem acceptAndSettle_body (cid : ContractId) (t : ProposeSimpleDvP) (b : AcceptAndSettle) :
    PreservesRunValid pkg (ProposeSimpleDvP.Choices.AcceptAndSettle.body cid t b) := by
  simp only [ProposeSimpleDvP.Choices.AcceptAndSettle, daml_gen]
  exact bind_preserves (accept_preserves _ _) (fun _ => settle_preserves _ _)

theorem execute_body (cid : ContractId) (t : AcceptAndSettleDvP) (b : Execute) :
    PreservesRunValid pkg (AcceptAndSettleDvP.Choices.Execute.body cid t b) := by
  simp only [AcceptAndSettleDvP.Choices.Execute, daml_gen]
  exact bind_preserves (accept_preserves _ _) (fun _ => settle_preserves _ _)

theorem dvp_cases {tid : TemplateId} {e : PkgTemplate} (h : SimpleDvP.package tid = some e) :
    (tid = AcceptAndSettleDvP.templateId ∧ e = AcceptAndSettleDvP.entry) ∨
    (tid = ProposeSimpleDvP.templateId ∧ e = ProposeSimpleDvP.entry) ∨
    (tid = SimpleDvP.templateId ∧ e = SimpleDvP.entry) := by
  simp only [SimpleDvP.package] at h
  by_cases h1 : tid = AcceptAndSettleDvP.templateId <;> by_cases h2 : tid = ProposeSimpleDvP.templateId <;> by_cases h3 : tid = SimpleDvP.templateId <;> simp_all

theorem asset_cases {tid : TemplateId} {e : PkgTemplate} (h : SimpleAsset.package tid = some e) :
    tid = SimpleAsset.SimpleAsset.templateId ∧ e = SimpleAsset.SimpleAsset.entry := by
  simp only [SimpleAsset.package] at h
  by_cases h1 : tid = SimpleAsset.SimpleAsset.templateId <;> simp_all

theorem pkg_cases {tid : TemplateId} {e : PkgTemplate} (h : pkg tid = some e) :
    SimpleDvP.package tid = some e ∨ SimpleAsset.package tid = some e := by
  simp only [pkg, Package.union] at h
  split at h <;> simp_all

theorem present_body (cid : ContractId) (t : SimpleAsset.SimpleAsset) (b : SimpleAsset.Present) :
    PreservesRunValid pkg (SimpleAsset.SimpleAsset.Choices.Present.body cid t b) := by
  simp only [SimpleAsset.SimpleAsset.Choices.Present, daml_gen]
  refine bind_preserves ?_ (fun _ => pure_preserves _)
  split <;> first | exact pure_preserves _ | exact throw_preserves _

/-- The two packages' code is well-behaved, vetted together. -/
theorem wellBehaved : WellBehaved pkg := by
  constructor
  · intro tid e he
    rcases pkg_cases he with h | h
    · rcases dvp_cases h with ⟨rfl, rfl⟩ | ⟨rfl, rfl⟩ | ⟨rfl, rfl⟩ <;> rfl
    · obtain ⟨rfl, rfl⟩ := asset_cases h; rfl
  · intro tid e he sc hsc cid t b
    rcases pkg_cases he with h | h
    · rcases dvp_cases h with ⟨rfl, rfl⟩ | ⟨rfl, rfl⟩ | ⟨rfl, rfl⟩
      · change sc ∈ [⟨AcceptAndSettleDvP.Choices.Archive⟩, ⟨AcceptAndSettleDvP.Choices.Execute⟩] at hsc
        rcases List.mem_cons.mp hsc with rfl | hsc
        · exact pure_preserves _
        rcases List.mem_cons.mp hsc with rfl | hsc
        · exact execute_body _ _ _
        simp at hsc
      · change sc ∈ [⟨ProposeSimpleDvP.Choices.Accept⟩, ⟨ProposeSimpleDvP.Choices.AcceptAndSettle⟩,
          ⟨ProposeSimpleDvP.Choices.Archive⟩] at hsc
        rcases List.mem_cons.mp hsc with rfl | hsc
        · exact accept_body _ _ _
        rcases List.mem_cons.mp hsc with rfl | hsc
        · exact acceptAndSettle_body _ _ _
        rcases List.mem_cons.mp hsc with rfl | hsc
        · exact pure_preserves _
        simp at hsc
      · change sc ∈ [⟨SimpleDvP.Choices.Settle⟩, ⟨SimpleDvP.Choices.Archive⟩] at hsc
        rcases List.mem_cons.mp hsc with rfl | hsc
        · exact settle_body _ _ _
        rcases List.mem_cons.mp hsc with rfl | hsc
        · exact pure_preserves _
        simp at hsc
    · obtain ⟨rfl, rfl⟩ := asset_cases h
      change sc ∈ [⟨SimpleAsset.SimpleAsset.Choices.Transfer⟩, ⟨SimpleAsset.SimpleAsset.Choices.Present⟩,
        ⟨SimpleAsset.SimpleAsset.Choices.Give⟩, ⟨SimpleAsset.SimpleAsset.Choices.Archive⟩] at hsc
      rcases List.mem_cons.mp hsc with rfl | hsc
      · exact transfer_body _ _ _
      rcases List.mem_cons.mp hsc with rfl | hsc
      · exact present_body _ _ _
      rcases List.mem_cons.mp hsc with rfl | hsc
      · exact create_preserves asset_template _
      rcases List.mem_cons.mp hsc with rfl | hsc
      · exact pure_preserves _
      simp at hsc

/-- **Step 1.6 for `SimpleAsset` and `SimpleDvP`.** Every ledger on which both are vetted is
valid for the contract model of their code, with the binding of its Creates. -/
theorem reachable_valid {s : LedgerState} (h : Reachable pkg s) :
    s.ledger.Valid s.ledger.createBinding (codeModel pkg) :=
  DamlLean.LF.reachable_valid wellBehaved h

end DamlLean.Proofs.SimpleDvP
