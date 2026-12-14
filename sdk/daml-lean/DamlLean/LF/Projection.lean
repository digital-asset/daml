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
any parties `P` is consistent for every contract with a stakeholder in `P`: a signatory or
observer its Create records. -/
theorem reachable_project_consistent {pkg : Package} (hd : WellBehaved pkg) {s : LedgerState}
    (h : Reachable pkg s) (P : Party → Prop) [DecidablePred P] (cid : ContractId) {p : Party}
    (hp : P p)
    (hst : p ∈ (s.ledger.createBinding cid).signatories ∨
      p ∈ (s.ledger.createBinding cid).observers) :
    ConsistentFor (ProjectedUpdate.nodesList (s.ledger.project P)) cid := by
  obtain ⟨hcons, -, -, hwf⟩ := (Ledger.valid_iff _ _ _).1 (reachable_valid hd h)
  exact Ledger.project_consistentFor_of_stakeholder hwf.2.1 hp hst (hcons cid)

end DamlLean.LF
