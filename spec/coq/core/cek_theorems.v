(* Each statement of cek_statements.v, proved, and its assumptions printed.

   The proofs live in cek_pure_safety.v (over cek_poly.v) and cek_equiv.v (over
   cek_step.v); here each theorem's TYPE is the statement, so Coq checks that
   the proof proves exactly what cek_statements.v says.  //:proofs_build_test
   fails unless every `Print Assumptions` below reports "Closed under the global
   context": no axiom, no admit, no Parameter anywhere beneath it. *)

From CEK Require Import cek_generated cek_statements.
From CEK Require cek_pure_safety cek_equiv.

Theorem type_progress : Progress.
Proof. exact cek_pure_safety.progress. Qed.

Theorem type_preservation : Preservation.
Proof. exact cek_pure_safety.preservation. Qed.

(* Progress + preservation, chained over the closure. *)
Theorem type_safety : Safety.
Proof.
  intros tD st0 st' Hwf Hok Hsteps.
  induction Hsteps as [ st0 | st0 st1 st2 Hstep Hsteps IH ]; intros Hok0.
  - eapply type_progress; eassumption.
  - apply IH. eapply type_preservation; eassumption.
Qed.

Theorem step_iff_stepf : Step_iff_stepf.
Proof. exact cek_equiv.step_iff_stepf. Qed.

Theorem step_deterministic : Step_deterministic.
Proof. exact cek_equiv.step_deterministic. Qed.

Theorem nf_iff : Nf_iff.
Proof. exact cek_equiv.nf_iff. Qed.

Print Assumptions type_progress.
Print Assumptions type_preservation.
Print Assumptions type_safety.
Print Assumptions step_iff_stepf.
Print Assumptions step_deterministic.
Print Assumptions nf_iff.
