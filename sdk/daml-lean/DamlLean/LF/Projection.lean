import DamlLean.LF.Validity
import LedgerModel.Basis.ConsistencyProjection

/-!
# Projections of reachable ledgers (the projection lens)

A second check of the Lean ledger model against `LedgerModel`, through privacy: each party sees
only its projection of the ledger (LMD:969-1044). `LedgerModel` proves that projections preserve
consistency for a contract's stakeholders and reflect it from its signatories
(`LedgerModel.Basis.ConsistencyProjection`). Applied to `reachable_valid`, this gives what each
party sees of a reachable ledger: for every contract it is a stakeholder of, its projection is
consistent.
-/

namespace DamlLean.LF

open LedgerModel

/-- **The projection lens.** On every ledger that well-behaved code reaches, the projection for
any parties `P` is consistent for every contract with a stakeholder in `P`, by the binding of
`reachable_valid`. -/
theorem reachable_project_consistent {pkg : Package} (hd : WellBehaved pkg) {s : LedgerState}
    (h : Reachable pkg s) :
    ∃ bind, s.ledger.Valid bind (codeModel pkg) ∧
      ∀ (P : Party → Prop) [DecidablePred P] (cid : ContractId) (p : Party), P p →
        (p ∈ (bind cid).signatories ∨ p ∈ (bind cid).observers) →
        ConsistentFor (ProjectedUpdate.nodesList (s.ledger.project P)) cid := by
  obtain ⟨bind, hv⟩ := reachable_valid hd h
  obtain ⟨hcons, -, -, hwf⟩ := (Ledger.valid_iff bind _ _).1 hv
  exact ⟨bind, hv, fun P _ cid p hp hst =>
    Ledger.project_consistentFor_of_stakeholder hwf.2.1 hp hst (hcons cid)⟩

end DamlLean.LF
