(* Pure-core CEK type safety.

   Every well-typed pure state either is an answer or takes a step, and stepping
   preserves well-typedness -- i.e. a well-typed source expression reduces
   type-safely to what the PURE fragment considers a value.  Stated RELATIONALLY
   on `step` (the machine is non-deterministic only on ill-typed states, so
   preservation must hold for EVERY successor, which `stepf` cannot name), and
   threading erasure through `state_ok` (well-typedness reaches the erased
   runtime term via `te ~~> e`).

   Depends on //:cek_generated_vo and //:cek_poly_vo.

   Shape of the proof:
   - Canonical forms (below) reused by both theorems.
   - Erasure inversion is by induction on the erase_e derivation: ere_tlam /
     ere_tapp are collapsing wrappers, so `erase_e te (exp_comp (lexp_atom a))`
     does NOT force te to be an atom.
   - progress: ret states dispatch on the frame (kapp is an arity trichotomy
     over the make_list_var / app_list_var spines); eval states erasure-invert
     the head and fire the matching step rule.  `is_answer` (not is_final)
     admits the two well-typed pure normal forms with no step: an ask (resolved
     by the ledger loop) and an uncaught throw at halt.
   - preservation: `eval_pres` per erased head, `eq_pres` per operand shape,
     ret/throw per frame via kont_ok inversion. *)

From CEK Require Import cek_generated cek_statements cek_poly.
Require Import List String ZArith Lia.
Import ListNotations.


(* ===================================================================== *)
(* Canonical forms: a value well-typed at a head type has the matching   *)
(* introduction shape.  Reusable across progress and preservation.       *)
(* ===================================================================== *)

Lemma canon_bool : forall tD v,
    val_ok tD v t_bool ->
    v = val_const (constbool boollit_true) \/ v = val_const (constbool boollit_false).
Proof. intros tD v H; inversion H; subst; auto. Qed.

Lemma canon_unit : forall tD v,
    val_ok tD v t_unit -> v = val_const constunit.
Proof. intros tD v H; inversion H; subst; auto. Qed.

Lemma canon_arr : forall tD v ts t',
    val_ok tD v (t_arr_multi ts t') ->
    exists xs e5 E5, v = val_clo xs e5 E5.
Proof. intros tD v ts t' H; inversion H; subst; eauto. Qed.

Lemma canon_option : forall tD v t5,
    val_ok tD v (t_tapp t_option t5) ->
    v = val_none \/ exists uw, v = val_some uw.
Proof. intros tD v t5 H; inversion H; subst; eauto. Qed.

Lemma canon_list : forall tD v t5,
    val_ok tD v (t_tapp t_listty t5) ->
    v = val_nil \/ exists uw1 uw2, v = val_cons uw1 uw2.
Proof. intros tD v t5 H; inversion H; subst; eauto. Qed.

(* val_ok_to_any / val_ok_to_any_exception are the unique rules producing t_any /
   t_anyexception, so these canonical forms are unambiguous. *)
Lemma canon_any : forall tD v,
    val_ok tD v t_any -> exists T v', v = val_to_any T v'.
Proof. intros tD v H; inversion H; subst; eauto. Qed.

Lemma canon_anyexception : forall tD v,
    val_ok tD v t_anyexception -> exists T v', v = val_to_any_exception T v'.
Proof. intros tD v H; inversion H; subst; eauto. Qed.

Lemma canon_interface : forall tD v Iface,
    val_ok tD v (t_interface Iface) -> exists T v', v = val_to_interface Iface T v'.
Proof. intros tD v Iface H; inversion H; subst; eauto. Qed.

Lemma canon_cid : forall tD v T,
    val_ok tD v (t_tapp t_contractid (t_name T Nil_list_t)) -> exists cid5, v = val_cid cid5.
Proof. intros tD v T H; inversion H; subst; eauto. Qed.

Lemma canon_cid_interface : forall tD v Iface,
    val_ok tD v (t_tapp t_contractid (t_interface Iface)) -> exists cid5, v = val_cid cid5.
Proof. intros tD v Iface H; inversion H; subst; eauto. Qed.

(* ===================================================================== *)
(* kont_ok inversion at a specific frame head.                            *)
(* ===================================================================== *)

Lemma kont_kapp_arr : forall tD args K t ans,
    kont_ok tD (kont_kapp args K) t ans -> exists ts t'', t = t_arr_multi ts t''.
Proof. intros tD args K t ans H; inversion H; subst; eauto. Qed.

(* A value at t is a value at every generalization of t (val_ok_gen, iterated);
   likewise a suspended payload. *)
Lemma val_ok_gens : forall t s, gen t s -> forall tD v, val_ok tD v t -> val_ok tD v s.
Proof.
  intros t s H; induction H; intros tD v Hv;
    [ exact Hv | eapply val_ok_gen; [ match goal with IH : forall _ _, val_ok _ _ _ -> _ |- _ => eapply IH; exact Hv end | eassumption ] ].
Qed.

Lemma uv_ok_gens : forall t s, gen t s -> forall tD uv, uv_ok tD uv t -> uv_ok tD uv s.
Proof.
  intros t s H; induction H; intros tD uv Hv;
    [ exact Hv | eapply uv_ok_gen; [ match goal with IH : forall _ _, uv_ok _ _ _ -> _ |- _ => eapply IH; exact Hv end | eassumption ] ].
Qed.

(* gen is transitive, and reaches a non-forall only reflexively. *)
Lemma gen_trans : forall a b, gen a b -> forall c, gen b c -> gen a c.
Proof.
  intros a b Hab c Hbc; revert a Hab; induction Hbc; intros a Hab; [ exact Hab | ].
  eapply gen_forall; [ apply IHHbc; exact Hab | assumption ].
Qed.

Lemma gen_nonforall : forall a b, gen a b -> (forall al k5 c, b <> t_forall al k5 c) -> a = b.
Proof.
  intros a b H Hn; inversion H; subst; [ reflexivity | exfalso; eapply Hn; reflexivity ].
Qed.

(* A continuation accepting t accepts anything t generalizes: the slack lives
   in the binding/returning frames; kapp/keq consume an arrow / Bool, which
   nothing but itself generalizes to. *)
Lemma kont_ok_gen : forall tD K t t', kont_ok tD K t t' -> forall t0, gen t0 t -> kont_ok tD K t0 t'.
Proof.
  intros tD K t t' Hk t0 Hg; inversion Hk; subst;
    (* kapp/keq and the try/catch frames consume a fixed non-forall type *)
    try solve [ rewrite (gen_nonforall _ _ Hg) by (intros ? ? ? Hc; simpl in Hc; discriminate); assumption ].
  - apply kont_ok_halt. eapply gen_trans; eassumption.
  - eapply kont_ok_klet; try eassumption. eapply gen_trans; eassumption.
  - eapply kont_ok_kbind; try eassumption. eapply gen_trans; eassumption.
Qed.

(* A kont_keq frame consumes a Bool -- whether it was typed directly (kont_ok_keq)
   or as the head of a struct/rec fold (kont_ok_keq_list, whose index is
   build_keq_list, which does not reduce on a variable list). *)
Lemma kont_keq_bool : forall tD uv1 uv2 K t ans,
    kont_ok tD (kont_keq uv1 uv2 K) t ans -> t = t_bool.
Proof. intros tD uv1 uv2 K t ans H; inversion H; subst; reflexivity. Qed.

(* ===================================================================== *)
(* Progress, ret side: a well-typed returning state is final or steps.   *)
(* Frame dispatch only -- no erasure inversion.  The kapp arity           *)
(* trichotomy is discharged in kapp_tri / kapp_steps above.              *)
(* ===================================================================== *)

(* append with the spine-nil on the right is the identity (the fold walks the
   left list, so the right nil never contributes). *)
Lemma app_list_nat_nil_r : forall l, app_list_nat l Nil_list_nat = l.
Proof. induction l; simpl; [ reflexivity | rewrite IHl; reflexivity ]. Qed.

Lemma app_list_updatevalue_nil_r :
  forall l, app_list_updatevalue l Nil_list_updatevalue = l.
Proof. induction l; simpl; [ reflexivity | rewrite IHl; reflexivity ]. Qed.

(* projections of the zipped param/arg spine, matching the shapes the three
   step_kapp_* constructors quantify over. *)
Notation zip_fst xu := (make_list_var (map_list_nat_updatevalue (fun (x_:nat) (uv_:updatevalue) => x_) xu)).
Notation zip_snd xu := (make_list_updatevalue (map_list_nat_updatevalue (fun (x_:nat) (uv_:updatevalue) => uv_) xu)).

(* The kapp arity trichotomy: any closure param list xs and any argument list
   args land in exactly one of the three constructor shapes -- a zipped common
   prefix with (exact) nothing left, (under) leftover params, or (over) leftover
   args.  Proved by walking the two lists together. *)
Lemma kapp_tri : forall (xs : list_nat) (args : list_updatevalue),
    (exists xu, xs = zip_fst xu /\ args = zip_snd xu)
    \/ (exists xu x rest,
          xs = app_list_var (zip_fst xu)
                 (app_list_var (Cons_list_var x Nil_list_var) (app_list_var rest Nil_list_var))
          /\ args = zip_snd xu)
    \/ (exists xu uv rest,
          xs = zip_fst xu
          /\ args = app_list_updatevalue (zip_snd xu)
                 (app_list_updatevalue (Cons_list_updatevalue uv Nil_list_updatevalue)
                                        (app_list_updatevalue rest Nil_list_updatevalue))).
Proof.
  induction xs as [ | x xs' IH ]; intros args.
  - (* no params left *)
    destruct args as [ | uv rest ].
    + left. exists Nil_list_nat_updatevalue. split; reflexivity.
    + (* over: all args are surplus *)
      right; right. exists Nil_list_nat_updatevalue, uv, rest.
      split; simpl; [ reflexivity | ].
      rewrite app_list_updatevalue_nil_r. reflexivity.
  - (* a param x remains *)
    destruct args as [ | uv args' ].
    + (* under: all params are surplus *)
      right; left. exists Nil_list_nat_updatevalue, x, xs'.
      split; simpl; [ | reflexivity ].
      rewrite app_list_nat_nil_r. reflexivity.
    + (* zip (x,uv) onto the recursive result *)
      destruct (IH args') as [ (xu & Hx & Ha) | [ (xu & x0 & rest & Hx & Ha) | (xu & uv0 & rest & Hx & Ha) ] ].
      * left. exists (Cons_list_nat_updatevalue x uv xu).
        simpl. rewrite <- Hx, <- Ha. split; reflexivity.
      * right; left. exists (Cons_list_nat_updatevalue x uv xu), x0, rest.
        simpl. rewrite <- Ha. rewrite Hx. split; reflexivity.
      * right; right. exists (Cons_list_nat_updatevalue x uv xu), uv0, rest.
        simpl. rewrite <- Hx. rewrite Ha. split; reflexivity.
Qed.

Lemma kapp_steps : forall xs e5 E5 args K,
    exists st', step (state_ret (uval_value (val_clo xs e5 E5)) (kont_kapp args K)) st'.
Proof.
  intros xs e5 E5 args K.
  destruct (kapp_tri xs args)
    as [ (xu & -> & ->) | [ (xu & x & rest & -> & ->) | (xu & uv & rest & -> & ->) ] ].
  - eexists. apply step_kapp_exact.
  - eexists. apply step_kapp_under.
  - eexists. apply step_kapp_over.
Qed.

Lemma ret_progress : forall tD v K t ans,
    val_ok tD v t -> kont_ok tD K t ans ->
    is_final (state_ret (uval_value v) K) \/
    exists st', step (state_ret (uval_value v) K) st'.
Proof.
  intros tD v K t ans Hv Hk.
  destruct K.
  - (* halt *) left. exists (uval_value v). reflexivity.
  - (* klet *) right. eexists. apply step_klet.
  - (* kapp *)
    apply kont_kapp_arr in Hk as (ts & t'' & ->).
    apply canon_arr in Hv as (xs & e5 & E5 & ->).
    right. apply kapp_steps.
  - (* kbind: steps unconditionally (binds the resolved value, runs the rest) *)
    right. eexists. apply step_kbind.
  - (* krunbind: consumes Update t; a plain value is never Update-typed *)
    exfalso. inversion Hk; subst. inversion Hv.
  - (* ktrycatch: the try ask answered unit; run the body under the catch frame *)
    inversion Hk; subst. pose proof (canon_unit _ _ Hv); subst.
    right. eexists. apply step_try_catch_ktry.
  - (* kcatch1: the body returned normally; drop the frame *)
    right. eexists. apply step_try_catch_nothrow.
  - (* kcatch2: the catch ask answered unit; run the handler *)
    inversion Hk; subst. pose proof (canon_unit _ _ Hv); subst.
    right. eexists. apply step_try_catch_entercatch.
  - (* kcatching: the handler answered None (rethrow) or Some (continue) *)
    inversion Hk; subst.
    destruct (canon_option _ _ _ Hv) as [ -> | [uv ->] ]; right.
    + eexists. apply step_try_catch_rethrow.
    + eexists. apply step_try_catch_caught.
  - (* keq *)
    apply kont_keq_bool in Hk as ->.
    destruct (canon_bool _ _ Hv) as [ -> | -> ]; right.
    + eexists. eapply step_eq_kont_t.
    + eexists. eapply step_eq_kont_f.
Qed.

(* Ret-side progress for every payload: a plain value dispatches via ret_progress
   (any frame); a suspended payload is well-typed only under the frames whose
   step rule accepts a non-value uv (halt is final, the others step). *)
Lemma ret_progress_full : forall tD uv K,
    state_ok tD (state_ret uv K) ->
    is_final (state_ret uv K) \/ exists st', step (state_ret uv K) st'.
Proof.
  intros tD uv K Hok.
  inversion Hok; subst.
  - (* ret_val: plain value, any frame *)
    eapply ret_progress; eauto.
  - (* ret_susp_halt: suspended payload at halt is the final answer *)
    left. exists uv. reflexivity.
  - (* ret_susp_klet: suspended payload let-bound into the env *)
    right. eexists. apply step_klet.
  - (* ret_susp_kbind: likewise bind-bound *)
    right. eexists. apply step_kbind.
  - (* ret_susp_krunbind: RUN the returned update value (dispatch like bind) *)
    right.
    match goal with Hf : kont_ok _ (kont_krunbind _ _ _ _) _ _ |- _ => inversion Hf; subst end;
    destruct uv as [ v | uw | e' E' | uq ].
    + exfalso; match goal with Hu : uv_ok _ (uval_value _) _ |- _ => inversion Hu; subst end;
      match goal with Hval : val_ok _ _ _ |- _ => inversion Hval end.
    + eexists. apply step_krunbind_pure.
    + eexists. apply step_krunbind_embed.
    + eexists. apply step_krunbind_ask.
  - (* ret_susp_kcatch1: the try body finished; drop the catch frame *)
    right. eexists. apply step_try_catch_nothrow.
Qed.

(* ===================================================================== *)
(* Erasure + typing inversion for a variable atom, modulo the tlam/tapp   *)
(* wrappers erasure drops.                                                *)
(* ===================================================================== *)

(* A term binding is transparent to a kind-context extension. *)
Lemma bind_strip_k : forall G al k5 x t0,
    bind (ctx_cons_k G al k5) x t0 -> bind G x t0.
Proof. intros G al k5 x t0 H; inversion H; subst; assumption. Qed.

(* A well-formed environment realizes every term binding of its context. *)
Lemma env_bound : forall tD E (G : rG) x t0,
    env_ok tD E G -> bind G x t0 -> exists uv, ELookup E x uv.
Proof.
  intros tD E G x t0 Henv; revert x t0; induction Henv; intros x0 t0 Hb.
  - inversion Hb.
  - inversion Hb; subst.
    + eexists; apply ELookup_here.
    + destruct (IHHenv _ _ ltac:(eassumption)) as [uw Hl].
      eexists; apply ELookup_there; [ congruence | exact Hl ].
  - simpl in Hb; inversion Hb; subst. eapply IHHenv; eassumption.
  - simpl in Hb; inversion Hb; subst. eapply IHHenv; eassumption.
  - simpl in Hb. eapply IHHenv; eassumption.
Qed.

(* erase_e te (var x), whatever type-abstraction/application wrappers te
   carries, forces the source context to bind x. *)
Lemma erase_atom_var_bound : forall te erhs,
    erase_e te erhs ->
    forall x, erhs = exp_comp (lexp_atom (atom_var x)) ->
    forall tD G t, typing tD G te t -> exists t0, bind G x t0.
Proof.
  intros te erhs H.
  induction H; intros x0 Herhs tD0 G0 t0 Htyp; try discriminate Herhs.
  - (* ere_var *) inversion Herhs; subst; inversion Htyp; subst. eexists; eassumption.
  - (* ere_tlam *) inversion Herhs; subst; inversion Htyp; subst.
    destruct (IHerase_e _ eq_refl _ _ _ ltac:(eassumption)) as [t1 Hb].
    exists t1. eapply bind_strip_k; eassumption.
  - (* ere_tapp *) inversion Herhs; subst; inversion Htyp; subst.
    eapply IHerase_e; [ reflexivity | eassumption ].
Qed.

(* Payoff: a variable atom under a well-typed, well-realized eval state
   evaluates (its lookup succeeds). *)
Lemma aeval_var_progress : forall tD (G : rG) E te t x,
    erase_e te (exp_comp (lexp_atom (atom_var x))) ->
    typing tD G te t -> env_ok tD E G ->
    exists uv, aeval E (atom_var x) uv.
Proof.
  intros tD G E te t x Her Htyp Henv.
  destruct (erase_atom_var_bound _ _ Her _ eq_refl _ _ _ Htyp) as [t0 Hb].
  destruct (env_bound _ _ _ _ _ Henv Hb) as [uv Hl].
  exists uv. apply ae_var. exact Hl.
Qed.

(* A captured atom may itself be a closure, so closeval-progress (the captured
   environment evaluates) and aeval-progress (an atom evaluates) are mutually
   recursive; they are proved together by induction on the erase_e/erase_C
   derivations.  Motive on erase_e: "if the ERASED target is an atom, it
   evaluates"; on erase_C: "the captured environment evaluates".

   Erasure drops tlam/tapp, so a captured atom's typing witness can be
   wrapped, and typ_tlam types the body under a kind-EXTENDED context; env_ok's
   cons_k rule (a type variable has no runtime counterpart) lets the induction
   descend through those wrappers while still resolving variable lookups. *)

Scheme erase_e_mi := Induction for erase_e Sort Prop
  with erase_C_mi := Induction for erase_C Sort Prop.
Combined Scheme erase_e_C_mut from erase_e_mi, erase_C_mi.

(* invert the target = (lexp_atom a) equation; invert the sole typing hypothesis *)
Ltac eq_atom := match goal with H : _ = exp_comp (lexp_atom _) |- _ => inversion H; subst; clear H end.
Ltac inv_typ  := match goal with H : typing _ _ _ _ |- _ => inversion H; subst end.

Lemma aeval_closeval_prog :
  (forall te e (H: erase_e te e),
     forall a, e = exp_comp (lexp_atom a) ->
     forall tD (G : rG) t, typing tD G te t ->
     forall E, env_ok tD E G ->
     exists uv, aeval E a uv)
  /\
  (forall tC C (H: erase_C tC C),
     forall tD (G : rG), closenv_ok tD G tC ->
     forall E, env_ok tD E G ->
     exists E', closeval E C E').
Proof.
  apply erase_e_C_mut; intros; try discriminate.
  - (* ere_const *) eq_atom. eexists; apply ae_const.
  - (* ere_var *) eq_atom. inv_typ.
    match goal with
    | [ He : env_ok _ _ _, Hb : bind _ _ _ |- _ ] =>
        destruct (env_bound _ _ _ _ _ He Hb) as [uv Hl] end.
    eexists; apply ae_var; exact Hl.
  - (* ere_cid *) eq_atom. eexists; apply ae_cid.
  - (* ere_clos: capture the environment via the erase_C IH, no need to run the body *)
    eq_atom. inv_typ.
    match goal with
    | [ He : env_ok _ _ _, Hc : closenv_ok _ _ _,
        IH : forall _ _, closenv_ok _ _ _ -> forall _, env_ok _ _ _ -> exists _, closeval _ _ _ |- _ ] =>
        destruct (IH _ _ Hc _ He) as [E' Hce] end.
    eexists; eapply ae_clos; exact Hce.
  - (* ere_none *) eq_atom. eexists; apply ae_none.
  - (* ere_nil *) eq_atom. eexists; apply ae_nil.
  - (* ere_tlam: erasure drops it; descend with a kind-extended env_ok *)
    match goal with H : _ = exp_comp (lexp_atom _) |- _ => inversion H; subst end.
    inv_typ.
    match goal with
    | [ IH : forall a, exp_comp (lexp_atom _) = exp_comp (lexp_atom a) -> _ |- _ ] =>
        eapply IH; [ reflexivity | | eapply env_ok_cons_k with (t5 := t_unit); [ eassumption | reflexivity | eassumption ] ]; simpl; eassumption end.
  - (* ere_tapp: erasure drops it; same context *)
    eq_atom. inv_typ.
    match goal with
    | [ IH : forall a, exp_comp (lexp_atom _) = exp_comp (lexp_atom a) -> _ |- _ ] =>
        eapply IH; [ reflexivity | eassumption | eassumption ] end.
  - (* erc_empty *) eexists; apply closeval_nil.
  - (* erc_cons: head atom via the erase_e IH, tail via the erase_C IH *)
    match goal with H : closenv_ok _ _ (tclos_cons _ _ _ _) |- _ => inversion H; subst end.
    match goal with
    | [ He : env_ok _ _ _, Hc : closenv_ok _ _ ?tc,
        IH : forall _ _, closenv_ok _ _ ?tc -> forall _, env_ok _ _ _ -> exists _, closeval _ _ _ |- _ ] =>
        destruct (IH _ _ Hc _ He) as [E' Hce] end.
    match goal with
    | [ He : env_ok _ _ _, Ht : typing _ _ (texp_comp (tlexp_atom _)) _,
        IH : forall a, exp_comp (lexp_atom _) = exp_comp (lexp_atom a) -> _ |- _ ] =>
        destruct (IH _ eq_refl _ _ _ Ht _ He) as [uv Hae] end.
    eexists; eapply closeval_cons; [ exact Hae | exact Hce ].
  - (* erc_kind: a type-variable entry captures nothing *)
    match goal with H : closenv_ok _ _ (tclos_kind _ _ _) |- _ => inversion H; subst end.
    match goal with
    | [ He : env_ok _ _ _, Hc : closenv_ok _ _ ?tc,
        IH : forall _ _, closenv_ok _ _ ?tc -> forall _, env_ok _ _ _ -> exists _, closeval _ _ _ |- _ ] =>
        exact (IH _ _ Hc _ He) end.
Qed.

Lemma clos_aeval_progress : forall tD (G : rG) E te t xs e5 C5,
    erase_e te (exp_comp (lexp_atom (atom_clos xs e5 C5))) ->
    typing tD G te t -> env_ok tD E G ->
    exists uv, aeval E (atom_clos xs e5 C5) uv.
Proof.
  intros tD G E te t xs e5 C5 Her Htyp Henv.
  destruct aeval_closeval_prog as [Pe _].
  eapply Pe; [ exact Her | reflexivity | exact Htyp | exact Henv ].
Qed.

Lemma aeval_progress : forall tD (G : rG) E te t a,
    erase_e te (exp_comp (lexp_atom a)) ->
    typing tD G te t -> env_ok tD E G ->
    exists uv, aeval E a uv.
Proof.
  intros tD G E te t a Her Htyp Henv. destruct a.
  - eexists; apply ae_const.
  - eapply aeval_var_progress; eauto.
  - eexists; apply ae_cid.
  - eapply clos_aeval_progress; eauto.
  - eexists; apply ae_none.
  - eexists; apply ae_nil.
Qed.

(* Progress for an eval-state whose expression is an atom. *)
Lemma eval_atom_progress : forall tD (G : rG) E te t a K,
    erase_e te (exp_comp (lexp_atom a)) ->
    typing tD G te t -> env_ok tD E G ->
    exists st', step (state_eval (exp_comp (lexp_atom a)) E K) st'.
Proof.
  intros tD G E te t a K Her Htyp Henv.
  destruct (aeval_progress _ _ _ _ _ _ Her Htyp Henv) as [uv Hae].
  eexists. apply step_atom. exact Hae.
Qed.

(* The env binds UPDATE values (a bind's variable holds a suspended
   computation), so a lookup yields a uv with its uv_ok. *)
Lemma env_ok_uvok : forall tD E (G : rG), env_ok tD E G ->
  forall x t, bind G x t -> exists uv, ELookup E x uv /\ uv_ok tD uv (⟦G⟧ t).
Proof.
  intros tD E G H; induction H; intros x0 t0 Hb.
  - inversion Hb.
  - inversion Hb; subst.
    + eexists; split; [ apply ELookup_here | eassumption ].
    + destruct (IHenv_ok _ _ ltac:(eassumption)) as [uw [Hl Hv]].
      eexists; split; [ apply ELookup_there; [ congruence | exact Hl ] | exact Hv ].
  - (* a kind binding comes with its instantiation, inert on the bound type *)
    simpl in Hb; inversion Hb; subst.
    destruct (IHenv_ok _ _ ltac:(eassumption)) as [uw [Hl Hv]].
    exists uw; split; [ exact Hl | simpl; inst_inert; exact Hv ].
  - (* a re-declaration repeats the instantiation in force: inert *)
    simpl in Hb; inversion Hb; subst.
    destruct (IHenv_ok _ _ ltac:(eassumption)) as [uw [Hl Hv]].
    exists uw; split; [ exact Hl | simpl ].
    first [ match goal with Ha : tsubst_t _ (t_tvar _) = _, Hc : ftv_t _ = nil |- _ =>
              rewrite (inst_again_inert _ _ _ Ha Hc) end
          | match goal with Hc : ftv_t (tsubst_t _ (t_tvar _)) = nil |- _ =>
              rewrite (inst_again_inert _ _ _ eq_refl Hc) end ]; exact Hv.
  - simpl in Hb. destruct (IHenv_ok _ _ Hb) as [uw [Hl Hv]].
    exists uw; split; [ exact Hl | simpl; inst_inert; exact Hv ].
Qed.

(* A type at which every uv is a plain value: not Update _ (pure, get_time and
   every update question type there) and not a forall (uv_ok_gen may wrap a
   suspended payload, `let x = \\al. pure a`). *)
Definition plain (t5 : t) : Prop :=
  (forall t', t5 <> t_tapp t_update t') /\ (forall al k5 t', t5 <> t_forall al k5 t').

Lemma uv_ok_nonupd : forall tD uv t, uv_ok tD uv t -> plain t ->
  exists v, uv = uval_value v /\ val_ok tD v t.
Proof.
  intros tD uv t H [Hn Hf]; inversion H; subst; eauto;
    solve [ exfalso; eapply Hn; reflexivity | exfalso; eapply Hf; reflexivity ].
Qed.

(* A variable at a non-Update type therefore holds a well-typed VALUE. *)
Lemma env_ok_valok : forall tD E (G : rG), env_ok tD E G ->
  forall x t, bind G x t -> plain (⟦G⟧ t) ->
  exists v, ELookup E x (uval_value v) /\ val_ok tD v (⟦G⟧ t).
Proof.
  intros tD E G Henv x t Hb Hn.
  destruct (env_ok_uvok _ _ _ Henv _ _ Hb) as [uv [Hl Huv]].
  destruct (uv_ok_nonupd _ _ _ Huv Hn) as [v [Heq Hv]]; subst. eauto.
Qed.

Lemma env_ok_lookup_value : forall tD E (G : rG), env_ok tD E G ->
  forall x t, bind G x t -> plain (⟦G⟧ t) ->
  exists v, ELookup E x (uval_value v).
Proof.
  intros tD E G Henv x t Hb Hn.
  destruct (env_ok_valok _ _ _ Henv _ _ Hb Hn) as [v [Hl _]]. eauto.
Qed.

(* aeval yields a VALUE at a non-Update type: every aeval rule but ae_var
   outputs a value, and a variable at such a type holds one (uv_ok_value).
   Needed by the value-consuming heads (to_any/to_any_exception/throw/...),
   all of whose argument types are nominal. *)
Lemma aeval_value_k : forall tD (G : rG) E ta t a,
    erase_e (texp_comp (tlexp_atom ta)) (exp_comp (lexp_atom a)) ->
    typing tD G (texp_comp (tlexp_atom ta)) t -> env_ok tD E G ->
    plain (⟦G⟧ t) ->
    exists v, aeval E a (uval_value v).
Proof.
  intros tD G E ta t a Her Htyp Henv Hn. destruct a.
  - eexists; apply ae_const.
  - (* a bare typed atom has no tlam/tapp wrapper, so the variable's binding
       type IS t *)
    inversion Her; subst. inversion Htyp; subst.
    match goal with Hb : bind _ _ _ |- _ =>
      destruct (env_ok_lookup_value _ _ _ Henv _ _ Hb Hn) as [v Hl] end.
    eexists; apply ae_var; exact Hl.
  - eexists; apply ae_cid.
  - destruct aeval_closeval_prog as [Pe _].
    destruct (Pe _ _ Her _ eq_refl _ _ _ Htyp _ Henv) as [uv Hae].
    inversion Hae; subst. eexists; eassumption.
  - eexists; apply ae_none.
  - eexists; apply ae_nil.
Qed.

(* Eval-head progress, single-atom head template (variant).  The sub-atom's
   aeval is delivered by aeval_closeval_prog (Pe), which already handles the
   tlam/tapp wrappers for ATOMS; the only wrapper on the HEAD itself is tlam
   (the sole erase rule whose image is a compound head it did not build), so we
   induct on erase_e to peel it, threading env_ok through the kind binding
   typ_tlam introduces.  Every other erase constructor has a different image and
   dies by discriminate. *)
Lemma eval_variant_progress :
  forall te e (Her : erase_e te e) T V a,
    e = exp_comp (lexp_variant T V a) ->
    forall tD (G : rG) t, typing tD G te t ->
    forall E, env_ok tD E G ->
    forall K, exists st', step (state_eval e E K) st'.
Proof.
  intros te e Her.
  induction Her; intros T0 V0 a0 He tD G t Htyp E Henv K; try discriminate.
  - (* ere_tlam: peel, descending with a kind-extended env_ok *)
    inversion Htyp; subst.
    eapply IHHer; [ exact He | | eapply env_ok_cons_k with (t5 := t_unit); [ eassumption | reflexivity | eassumption ] ]; simpl; eassumption.
  - (* ere_variant: direct.  Sub-atom aeval via Pe, then step_variant. *)
    inversion He; subst.
    inversion Htyp; subst.
    destruct aeval_closeval_prog as [Pe _].
    assert (Hae : exists uv, aeval E a0 uv)
      by (eapply Pe; [ eassumption | reflexivity | eassumption | eassumption ]).
    destruct Hae as [uv Hae].
    eexists; eapply step_variant; exact Hae.
Qed.

(* option constructor: same single-atom template as variant. *)
Lemma eval_some_progress :
  forall te e (Her : erase_e te e) a,
    e = exp_comp (lexp_some a) ->
    forall tD (G : rG) t, typing tD G te t ->
    forall E, env_ok tD E G ->
    forall K, exists st', step (state_eval e E K) st'.
Proof.
  intros te e Her.
  induction Her; intros a0 He tD G t Htyp E Henv K; try discriminate.
  - inversion Htyp; subst.
    eapply IHHer; [ exact He | | eapply env_ok_cons_k with (t5 := t_unit); [ eassumption | reflexivity | eassumption ] ]; simpl; eassumption.
  - inversion He; subst.
    inversion Htyp; subst.
    destruct aeval_closeval_prog as [Pe _].
    assert (Hae : exists uv, aeval E a0 uv)
      by (eapply Pe; [ eassumption | reflexivity | eassumption | eassumption ]).
    destruct Hae as [uv Hae].
    eexists; eapply step_some; exact Hae.
Qed.

(* list constructor: two-atom template; step_cons splits into the two aevals. *)
Lemma eval_cons_progress :
  forall te e (Her : erase_e te e) a1 a2,
    e = exp_comp (lexp_cons a1 a2) ->
    forall tD (G : rG) t, typing tD G te t ->
    forall E, env_ok tD E G ->
    forall K, exists st', step (state_eval e E K) st'.
Proof.
  intros te e Her.
  induction Her; intros b1 b2 He tD G t Htyp E Henv K; try discriminate.
  - inversion Htyp; subst.
    eapply IHHer; [ exact He | | eapply env_ok_cons_k with (t5 := t_unit); [ eassumption | reflexivity | eassumption ] ]; simpl; eassumption.
  - inversion He; subst.
    inversion Htyp; subst.
    destruct aeval_closeval_prog as [Pe _].
    match goal with
    | |- exists _, step (state_eval (exp_comp (lexp_cons ?x ?y)) ?EE _) _ =>
        assert (Hx : exists uv, aeval EE x uv)
          by (eapply Pe with (e := exp_comp (lexp_atom x));
              [ eassumption | reflexivity | eassumption | eassumption ]);
        assert (Hy : exists uv, aeval EE y uv)
          by (eapply Pe with (e := exp_comp (lexp_atom y));
              [ eassumption | reflexivity | eassumption | eassumption ]);
        destruct Hx as [uv1 Hx]; destruct Hy as [uv2 Hy];
        eexists; eapply step_cons; [ exact Hx | exact Hy ]
    end.
Qed.

(* to_any constructor: single-atom, but needs the atom to yield a VALUE
   (aeval_value_k), not just any uv. *)
Lemma eval_to_any_progress :
  forall te e (Her : erase_e te e) T a,
    e = exp_comp (lexp_to_any T a) ->
    forall tD (G : rG) t, typing tD G te t ->
    forall E, env_ok tD E G ->
    forall K, exists st', step (state_eval e E K) st'.
Proof.
  intros te e Her.
  induction Her; intros T0 a0 He tD G t Htyp E Henv K; try discriminate.
  - inversion Htyp; subst.
    eapply IHHer; [ exact He | | eapply env_ok_cons_k with (t5 := t_unit); [ eassumption | reflexivity | eassumption ] ]; simpl; eassumption.
  - inversion He; subst.
    inversion Htyp; subst.
    assert (Hv : exists v, aeval E a0 (uval_value v))
      by (eapply aeval_value_k; [ eassumption | eassumption | eassumption | split; discriminate ]).
    destruct Hv as [v Hv].
    eexists; eapply step_to_any; exact Hv.
Qed.

(* to_any_exception constructor: same single-atom-value template. *)
Lemma eval_to_any_exception_progress :
  forall te e (Her : erase_e te e) T a,
    e = exp_comp (lexp_to_any_exception T a) ->
    forall tD (G : rG) t, typing tD G te t ->
    forall E, env_ok tD E G ->
    forall K, exists st', step (state_eval e E K) st'.
Proof.
  intros te e Her.
  induction Her; intros T0 a0 He tD G t Htyp E Henv K; try discriminate.
  - inversion Htyp; subst.
    eapply IHHer; [ exact He | | eapply env_ok_cons_k with (t5 := t_unit); [ eassumption | reflexivity | eassumption ] ]; simpl; eassumption.
  - inversion He; subst.
    inversion Htyp; subst.
    assert (Hv : exists v, aeval E a0 (uval_value v))
      by (eapply aeval_value_k; [ eassumption | eassumption | eassumption | split; discriminate ]).
    destruct Hv as [v Hv].
    eexists; eapply step_to_any_exception; exact Hv.
Qed.

(* equality entry: both atoms must yield VALUES; steps into the eq-state. *)
Lemma eval_equality_progress :
  forall te e (Her : erase_e te e) a1 a2,
    e = exp_comp (lexp_equality a1 a2) ->
    forall tD (G : rG) t, typing tD G te t ->
    forall E, env_ok tD E G ->
    forall K, exists st', step (state_eval e E K) st'.
Proof.
  intros te e Her.
  induction Her; intros b1 b2 He tD G t Htyp E Henv K; try discriminate.
  - inversion Htyp; subst.
    eapply IHHer; [ exact He | | eapply env_ok_cons_k with (t5 := t_unit); [ eassumption | reflexivity | eassumption ] ]; simpl; eassumption.
  - inversion He; subst.
    inversion Htyp; subst.
    match goal with
    | |- exists _, step (state_eval (exp_comp (lexp_equality ?x ?y)) ?EE _) _ =>
        assert (Hx : exists uv, aeval EE x uv)
          by (destruct aeval_closeval_prog as [Pe _]; match goal with Hx_ : erase_e (texp_comp (tlexp_atom _)) (exp_comp (lexp_atom x)) |- _ => eapply Pe; [ exact Hx_ | reflexivity | eassumption | eassumption ] end);
        assert (Hy : exists uv, aeval EE y uv)
          by (destruct aeval_closeval_prog as [Pe _]; match goal with Hx_ : erase_e (texp_comp (tlexp_atom _)) (exp_comp (lexp_atom y)) |- _ => eapply Pe; [ exact Hx_ | reflexivity | eassumption | eassumption ] end);
        destruct Hx as [v1 Hx]; destruct Hy as [v2 Hy];
        eexists;
        eapply step_eq_eq;
          [ exact Hx | exact Hy ]
    end.
Qed.

(* throw: its argument is the raw exception value (ta : T); aeval it to a value,
   which step_throw wraps into the thrown to_any_exception. *)
Lemma eval_throw_progress :
  forall te e (Her : erase_e te e) T a,
    e = exp_comp (lexp_throw T a) ->
    forall tD (G : rG) t, typing tD G te t ->
    forall E, env_ok tD E G ->
    forall K, exists st', step (state_eval e E K) st'.
Proof.
  intros te e Her.
  induction Her; intros T0 a0 He tD G t Htyp E Henv K; try discriminate.
  - inversion Htyp; subst.
    eapply IHHer; [ exact He | | eapply env_ok_cons_k with (t5 := t_unit); [ eassumption | reflexivity | eassumption ] ]; simpl; eassumption.
  - inversion He; subst. inversion Htyp; subst.
    match goal with Hsub : typing _ _ (texp_comp (tlexp_atom _)) _,
                    Hersub : erase_e (texp_comp (tlexp_atom _)) _ |- _ =>
      destruct (aeval_value_k _ _ _ _ _ _ Hersub Hsub Henv ltac:(split; discriminate)) as [v Hae] end.
    eexists; eapply step_throw; exact Hae.
Qed.

(* Shared for the interface eliminators: a sub-atom at an interface type is a
   variable (only rule giving t_interface Iface), realized by env_ok with a
   value canon_interface pins to a val_to_interface at that same Iface. *)
Lemma sub_aeval_interface : forall tD (G : rG) E ta a Iface,
  erase_e (texp_comp (tlexp_atom ta)) (exp_comp (lexp_atom a)) ->
  typing tD G (texp_comp (tlexp_atom ta)) (t_interface Iface) ->
  env_ok tD E G ->
  exists T v, aeval E a (uval_value (val_to_interface Iface T v)).
Proof.
  intros tD G E ta a Iface Her Htyp Henv.
  inversion Htyp; subst.
  inversion Her; subst.
  match goal with Hb : bind _ _ _ |- _ =>
    destruct (env_ok_valok _ _ _ Henv _ _ Hb ltac:(split; discriminate)) as [w [Hl Hvok]] end.
  destruct (canon_interface _ _ _ Hvok) as [T [v Hveq]]; subst.
  eexists; eexists; apply ae_var; exact Hl.
Qed.

(* from_any eliminator.  Sub-atom : Any.  No bare atom other than a variable can
   have type Any (const/cid/none/nil have fixed types, a closure is an arrow), so
   inverting the sub-atom typing forces a var; env_ok realizes it with a value
   which canon_any pins to a val_to_any, and decidable Tname equality selects the
   _t / _f rule. *)
Lemma eval_from_any_progress :
  forall te e (Her : erase_e te e) T a,
    e = exp_comp (lexp_from_any T a) ->
    forall tD (G : rG) t, typing tD G te t ->
    forall E, env_ok tD E G ->
    forall K, exists st', step (state_eval e E K) st'.
Proof.
  intros te e Her.
  induction Her; intros T0 a0 He tD G t Htyp E Henv K; try discriminate.
  - inversion Htyp; subst.
    eapply IHHer; [ exact He | | eapply env_ok_cons_k with (t5 := t_unit); [ eassumption | reflexivity | eassumption ] ]; simpl; eassumption.
  - inversion He; subst.
    inversion Htyp; subst.
    match goal with Hsub : typing _ _ (texp_comp (tlexp_atom _)) t_any |- _ =>
      inversion Hsub; subst end.
    match goal with Herx : erase_e (texp_comp (tlexp_atom (tatom_var _))) _ |- _ =>
      inversion Herx; subst end.
    match goal with Hb : bind _ _ _ |- _ =>
      destruct (env_ok_valok _ _ _ Henv _ _ Hb ltac:(split; discriminate)) as [w [Hl Hvok]] end.
    destruct (canon_any _ _ Hvok) as [T2 [v Hveq]]; subst.
    destruct (eq_Tname T0 T2) as [Heq | Hne].
    + subst. eexists; eapply step_from_any_t; apply ae_var; exact Hl.
    + eexists; eapply step_from_any_f; [ apply ae_var; exact Hl | exact Hne ].
Qed.

(* from_any_exception eliminator: same shape at type AnyException. *)
Lemma eval_from_any_exception_progress :
  forall te e (Her : erase_e te e) T a,
    e = exp_comp (lexp_from_any_exception T a) ->
    forall tD (G : rG) t, typing tD G te t ->
    forall E, env_ok tD E G ->
    forall K, exists st', step (state_eval e E K) st'.
Proof.
  intros te e Her.
  induction Her; intros T0 a0 He tD G t Htyp E Henv K; try discriminate.
  - inversion Htyp; subst.
    eapply IHHer; [ exact He | | eapply env_ok_cons_k with (t5 := t_unit); [ eassumption | reflexivity | eassumption ] ]; simpl; eassumption.
  - inversion He; subst.
    inversion Htyp; subst.
    match goal with Hsub : typing _ _ (texp_comp (tlexp_atom _)) t_anyexception |- _ =>
      inversion Hsub; subst end.
    match goal with Herx : erase_e (texp_comp (tlexp_atom (tatom_var _))) _ |- _ =>
      inversion Herx; subst end.
    match goal with Hb : bind _ _ _ |- _ =>
      destruct (env_ok_valok _ _ _ Henv _ _ Hb ltac:(split; discriminate)) as [w [Hl Hvok]] end.
    destruct (canon_anyexception _ _ Hvok) as [T2 [v Hveq]]; subst.
    destruct (eq_Tname T0 T2) as [Heq | Hne].
    + subst. eexists; eapply step_from_any_exception_t; apply ae_var; exact Hl.
    + eexists; eapply step_from_any_exception_f; [ apply ae_var; exact Hl | exact Hne ].
Qed.

(* Interface eliminators.  All take one interface-typed sub-atom (handled by
   sub_aeval_interface) and then apply their step rule; from_interface splits on
   decidable Tname equality, the others step unconditionally (to a ret or ask). *)
Lemma eval_from_interface_progress :
  forall te e (Her : erase_e te e) Iface T a,
    e = exp_comp (lexp_interface_expr (iexpr_from_interface Iface T a)) ->
    forall tD (G : rG) t, typing tD G te t ->
    forall E, env_ok tD E G ->
    forall K, exists st', step (state_eval e E K) st'.
Proof.
  intros te e Her.
  induction Her; intros Iface0 T0 a0 He tD G t Htyp E Henv K; try discriminate.
  - inversion Htyp; subst.
    eapply IHHer; [ exact He | | eapply env_ok_cons_k with (t5 := t_unit); [ eassumption | reflexivity | eassumption ] ]; simpl; eassumption.
  - inversion He; subst. inversion Htyp; subst.
    match goal with Hsub : typing _ _ (texp_comp (tlexp_atom _)) (t_interface _),
                    Hersub : erase_e (texp_comp (tlexp_atom _)) _ |- _ =>
      destruct (sub_aeval_interface _ _ _ _ _ _ Hersub Hsub Henv) as [T2 [v Hae]] end.
    destruct (eq_Tname T0 T2) as [Heq | Hne].
    + subst. eexists; eapply step_from_interface_t; exact Hae.
    + eexists; eapply step_from_interface_f; [ exact Hae | exact Hne ].
Qed.

Lemma eval_to_required_interface_progress :
  forall te e (Her : erase_e te e) Iface1 Iface2 a,
    e = exp_comp (lexp_interface_expr (iexpr_to_required_interface Iface1 Iface2 a)) ->
    forall tD (G : rG) t, typing tD G te t ->
    forall E, env_ok tD E G ->
    forall K, exists st', step (state_eval e E K) st'.
Proof.
  intros te e Her.
  induction Her; intros I1 I2 a0 He tD G t Htyp E Henv K; try discriminate.
  - inversion Htyp; subst.
    eapply IHHer; [ exact He | | eapply env_ok_cons_k with (t5 := t_unit); [ eassumption | reflexivity | eassumption ] ]; simpl; eassumption.
  - inversion He; subst. inversion Htyp; subst.
    match goal with Hsub : typing _ _ (texp_comp (tlexp_atom _)) (t_interface _),
                    Hersub : erase_e (texp_comp (tlexp_atom _)) _ |- _ =>
      destruct (sub_aeval_interface _ _ _ _ _ _ Hersub Hsub Henv) as [T2 [v Hae]] end.
    eexists; eapply step_to_required_interface; exact Hae.
Qed.

Lemma eval_view_interface_progress :
  forall te e (Her : erase_e te e) Iface a,
    e = exp_comp (lexp_interface_expr (iexpr_view_interface Iface a)) ->
    forall tD (G : rG) t, typing tD G te t ->
    forall E, env_ok tD E G ->
    forall K, exists st', step (state_eval e E K) st'.
Proof.
  intros te e Her.
  induction Her; intros Iface0 a0 He tD G t Htyp E Henv K; try discriminate.
  - inversion Htyp; subst.
    eapply IHHer; [ exact He | | eapply env_ok_cons_k with (t5 := t_unit); [ eassumption | reflexivity | eassumption ] ]; simpl; eassumption.
  - inversion He; subst. inversion Htyp; subst.
    match goal with Hsub : typing _ _ (texp_comp (tlexp_atom _)) (t_interface _),
                    Hersub : erase_e (texp_comp (tlexp_atom _)) _ |- _ =>
      destruct (sub_aeval_interface _ _ _ _ _ _ Hersub Hsub Henv) as [T2 [v Hae]] end.
    eexists; eapply step_view_interface; exact Hae.
Qed.

Lemma eval_call_interface_progress :
  forall te e (Her : erase_e te e) Iface l a,
    e = exp_comp (lexp_interface_expr (iexpr_call_interface Iface l a)) ->
    forall tD (G : rG) t, typing tD G te t ->
    forall E, env_ok tD E G ->
    forall K, exists st', step (state_eval e E K) st'.
Proof.
  intros te e Her.
  induction Her; intros Iface0 l0 a0 He tD G t Htyp E Henv K; try discriminate.
  - inversion Htyp; subst.
    eapply IHHer; [ exact He | | eapply env_ok_cons_k with (t5 := t_unit); [ eassumption | reflexivity | eassumption ] ]; simpl; eassumption.
  - inversion He; subst. inversion Htyp; subst.
    match goal with Hsub : typing _ _ (texp_comp (tlexp_atom _)) (t_interface _),
                    Hersub : erase_e (texp_comp (tlexp_atom _)) _ |- _ =>
      destruct (sub_aeval_interface _ _ _ _ _ _ Hersub Hsub Henv) as [T2 [v Hae]] end.
    eexists; eapply step_call_interface; exact Hae.
Qed.

Lemma eval_interface_signatory_progress :
  forall te e (Her : erase_e te e) Iface a,
    e = exp_comp (lexp_interface_expr (iexpr_interface_signatory Iface a)) ->
    forall tD (G : rG) t, typing tD G te t ->
    forall E, env_ok tD E G ->
    forall K, exists st', step (state_eval e E K) st'.
Proof.
  intros te e Her.
  induction Her; intros Iface0 a0 He tD G t Htyp E Henv K; try discriminate.
  - inversion Htyp; subst.
    eapply IHHer; [ exact He | | eapply env_ok_cons_k with (t5 := t_unit); [ eassumption | reflexivity | eassumption ] ]; simpl; eassumption.
  - inversion He; subst. inversion Htyp; subst.
    match goal with Hsub : typing _ _ (texp_comp (tlexp_atom _)) (t_interface _),
                    Hersub : erase_e (texp_comp (tlexp_atom _)) _ |- _ =>
      destruct (sub_aeval_interface _ _ _ _ _ _ Hersub Hsub Henv) as [T2 [v Hae]] end.
    eexists; eapply step_interface_signatory; exact Hae.
Qed.

Lemma eval_interface_observer_progress :
  forall te e (Her : erase_e te e) Iface a,
    e = exp_comp (lexp_interface_expr (iexpr_interface_observer Iface a)) ->
    forall tD (G : rG) t, typing tD G te t ->
    forall E, env_ok tD E G ->
    forall K, exists st', step (state_eval e E K) st'.
Proof.
  intros te e Her.
  induction Her; intros Iface0 a0 He tD G t Htyp E Henv K; try discriminate.
  - inversion Htyp; subst.
    eapply IHHer; [ exact He | | eapply env_ok_cons_k with (t5 := t_unit); [ eassumption | reflexivity | eassumption ] ]; simpl; eassumption.
  - inversion He; subst. inversion Htyp; subst.
    match goal with Hsub : typing _ _ (texp_comp (tlexp_atom _)) (t_interface _),
                    Hersub : erase_e (texp_comp (tlexp_atom _)) _ |- _ =>
      destruct (sub_aeval_interface _ _ _ _ _ _ Hersub Hsub Henv) as [T2 [v Hae]] end.
    eexists; eapply step_interface_observer; exact Hae.
Qed.

Lemma eval_interface_typerep_progress :
  forall te e (Her : erase_e te e) Iface a,
    e = exp_comp (lexp_interface_expr (iexpr_interface_typerep Iface a)) ->
    forall tD (G : rG) t, typing tD G te t ->
    forall E, env_ok tD E G ->
    forall K, exists st', step (state_eval e E K) st'.
Proof.
  intros te e Her.
  induction Her; intros Iface0 a0 He tD G t Htyp E Henv K; try discriminate.
  - inversion Htyp; subst.
    eapply IHHer; [ exact He | | eapply env_ok_cons_k with (t5 := t_unit); [ eassumption | reflexivity | eassumption ] ]; simpl; eassumption.
  - inversion He; subst. inversion Htyp; subst.
    match goal with Hsub : typing _ _ (texp_comp (tlexp_atom _)) (t_interface _),
                    Hersub : erase_e (texp_comp (tlexp_atom _)) _ |- _ =>
      destruct (sub_aeval_interface _ _ _ _ _ _ Hersub Hsub Henv) as [T2 [v Hae]] end.
    eexists; eapply step_interface_typerep; exact Hae.
Qed.

(* Shared for the cid-consuming update ops: a sub-atom at a ContractId type is
   either a variable (realized by env_ok, value pinned by canon_cid) or a cid
   literal (aeval directly). *)
Lemma sub_aeval_cid : forall tD (G : rG) E ta a T,
  erase_e (texp_comp (tlexp_atom ta)) (exp_comp (lexp_atom a)) ->
  typing tD G (texp_comp (tlexp_atom ta)) (t_tapp t_contractid (t_name T Nil_list_t)) ->
  env_ok tD E G ->
  exists cid5, aeval E a (uval_value (val_cid cid5)).
Proof.
  intros tD G E ta a T Her Htyp Henv.
  inversion Htyp; subst.
  - inversion Her; subst.
    match goal with Hb : bind _ _ _ |- _ =>
      destruct (env_ok_valok _ _ _ Henv _ _ Hb ltac:(split; discriminate)) as [w [Hl Hvok]] end.
    destruct (canon_cid _ _ _ Hvok) as [cid5 Hveq]; subst.
    eexists; apply ae_var; exact Hl.
  - inversion Her; subst. eexists; apply ae_cid.
Qed.

(* Interface contract-ids arise only from create_interface (held in variables); a
   literal cid never types at ContractId Iface, so the sub-atom is always a var. *)
Lemma sub_aeval_cid_interface : forall tD (G : rG) E ta a Iface,
  erase_e (texp_comp (tlexp_atom ta)) (exp_comp (lexp_atom a)) ->
  typing tD G (texp_comp (tlexp_atom ta)) (t_tapp t_contractid (t_interface Iface)) ->
  env_ok tD E G ->
  exists cid5, aeval E a (uval_value (val_cid cid5)).
Proof.
  intros tD G E ta a Iface Her Htyp Henv.
  inversion Htyp; subst.
  inversion Her; subst.
  match goal with Hb : bind _ _ _ |- _ =>
    destruct (env_ok_valok _ _ _ Henv _ _ Hb ltac:(split; discriminate)) as [w [Hl Hvok]] end.
  destruct (canon_cid_interface _ _ _ Hvok) as [cid5 Hveq]; subst.
  eexists; apply ae_var; exact Hl.
Qed.

(* Update-monad eval heads.  try_catch steps unconditionally (to an ask); pure and
   the create/*_by_key ops evaluate their single atom to a value (aeval_value_k);
   fetch/fetch_interface need a cid (sub_aeval_cid).  All produce a ret or ask. *)
Lemma eval_try_catch_progress :
  forall te e (Her : erase_e te e) e1 x e2,
    e = exp_comp (lexp_update_expr (update_try_catch e1 x e2)) ->
    forall tD (G : rG) t, typing tD G te t ->
    forall E, env_ok tD E G ->
    forall K, exists st', step (state_eval e E K) st'.
Proof.
  intros te e Her.
  induction Her; intros f1 y f2 He tD G t Htyp E Henv K; try discriminate.
  - inversion Htyp; subst.
    eapply IHHer; [ exact He | | eapply env_ok_cons_k with (t5 := t_unit); [ eassumption | reflexivity | eassumption ] ]; simpl; eassumption.
  - inversion He; subst. eexists; eapply step_try_catch_asktry.
Qed.

Ltac update_value_head step_lemma :=
  match goal with
  | Hsub : typing _ _ (texp_comp (tlexp_atom _)) _,
    Hersub : erase_e (texp_comp (tlexp_atom _)) _,
    Henv0 : env_ok _ _ _ |- _ =>
      let v := fresh "v" in let Hae := fresh "Hae" in let Pe := fresh "Pe" in
      destruct aeval_closeval_prog as [Pe _];
      destruct (Pe _ _ Hersub _ eq_refl _ _ _ Hsub _ Henv0) as [v Hae];
      eexists; eapply step_lemma; exact Hae
  end.

Lemma eval_pure_progress :
  forall te e (Her : erase_e te e) a,
    e = exp_comp (lexp_update_expr (update_pure a)) ->
    forall tD (G : rG) t, typing tD G te t ->
    forall E, env_ok tD E G ->
    forall K, exists st', step (state_eval e E K) st'.
Proof.
  intros te e Her.
  induction Her; intros a0 He tD G t Htyp E Henv K; try discriminate.
  - inversion Htyp; subst.
    eapply IHHer; [ exact He | | eapply env_ok_cons_k with (t5 := t_unit); [ eassumption | reflexivity | eassumption ] ]; simpl; eassumption.
  - inversion He; subst. inversion Htyp; subst. update_value_head step_pure.
Qed.

Lemma eval_create_progress :
  forall te e (Her : erase_e te e) T a,
    e = exp_comp (lexp_update_expr (update_create T a)) ->
    forall tD (G : rG) t, typing tD G te t ->
    forall E, env_ok tD E G ->
    forall K, exists st', step (state_eval e E K) st'.
Proof.
  intros te e Her.
  induction Her; intros T0 a0 He tD G t Htyp E Henv K; try discriminate.
  - inversion Htyp; subst.
    eapply IHHer; [ exact He | | eapply env_ok_cons_k with (t5 := t_unit); [ eassumption | reflexivity | eassumption ] ]; simpl; eassumption.
  - inversion He; subst. inversion Htyp; subst. update_value_head step_create.
Qed.

Lemma eval_create_interface_progress :
  forall te e (Her : erase_e te e) Iface a,
    e = exp_comp (lexp_update_expr (update_create_interface Iface a)) ->
    forall tD (G : rG) t, typing tD G te t ->
    forall E, env_ok tD E G ->
    forall K, exists st', step (state_eval e E K) st'.
Proof.
  intros te e Her.
  induction Her; intros Iface0 a0 He tD G t Htyp E Henv K; try discriminate.
  - inversion Htyp; subst.
    eapply IHHer; [ exact He | | eapply env_ok_cons_k with (t5 := t_unit); [ eassumption | reflexivity | eassumption ] ]; simpl; eassumption.
  - inversion He; subst. inversion Htyp; subst. update_value_head step_create_interface.
Qed.

Lemma eval_fetch_by_key_progress :
  forall te e (Her : erase_e te e) T a,
    e = exp_comp (lexp_update_expr (update_fetch_by_key T a)) ->
    forall tD (G : rG) t, typing tD G te t ->
    forall E, env_ok tD E G ->
    forall K, exists st', step (state_eval e E K) st'.
Proof.
  intros te e Her.
  induction Her; intros T0 a0 He tD G t Htyp E Henv K; try discriminate.
  - inversion Htyp; subst.
    eapply IHHer; [ exact He | | eapply env_ok_cons_k with (t5 := t_unit); [ eassumption | reflexivity | eassumption ] ]; simpl; eassumption.
  - inversion He; subst. inversion Htyp; subst. update_value_head step_fetch_by_key.
Qed.

Lemma eval_lookup_n_by_key_progress :
  forall te e (Her : erase_e te e) T n a,
    e = exp_comp (lexp_update_expr (update_lookup_n_by_key T n a)) ->
    forall tD (G : rG) t, typing tD G te t ->
    forall E, env_ok tD E G ->
    forall K, exists st', step (state_eval e E K) st'.
Proof.
  intros te e Her.
  induction Her; intros T0 n0 a0 He tD G t Htyp E Henv K; try discriminate.
  - inversion Htyp; subst.
    eapply IHHer; [ exact He | | eapply env_ok_cons_k with (t5 := t_unit); [ eassumption | reflexivity | eassumption ] ]; simpl; eassumption.
  - inversion He; subst. inversion Htyp; subst. update_value_head step_lookup_n_by_key.
Qed.

Lemma eval_fetch_progress :
  forall te e (Her : erase_e te e) T a,
    e = exp_comp (lexp_update_expr (update_fetch T a)) ->
    forall tD (G : rG) t, typing tD G te t ->
    forall E, env_ok tD E G ->
    forall K, exists st', step (state_eval e E K) st'.
Proof.
  intros te e Her.
  induction Her; intros T0 a0 He tD G t Htyp E Henv K; try discriminate.
  - inversion Htyp; subst.
    eapply IHHer; [ exact He | | eapply env_ok_cons_k with (t5 := t_unit); [ eassumption | reflexivity | eassumption ] ]; simpl; eassumption.
  - inversion He; subst. inversion Htyp; subst.
    match goal with Hsub : typing _ _ (texp_comp (tlexp_atom _)) (t_tapp t_contractid _),
                    Hersub : erase_e (texp_comp (tlexp_atom _)) _ |- _ =>
      destruct (sub_aeval_cid _ _ _ _ _ _ Hersub Hsub Henv) as [cid5 Hae] end.
    eexists; eapply step_fetch; exact Hae.
Qed.

Lemma eval_exercise_by_key_progress :
  forall te e (Her : erase_e te e) T Ch a1 a2,
    e = exp_comp (lexp_update_expr (update_exercise_by_key T Ch a1 a2)) ->
    forall tD (G : rG) t, typing tD G te t ->
    forall E, env_ok tD E G ->
    forall K, exists st', step (state_eval e E K) st'.
Proof.
  intros te e Her.
  induction Her; intros T0 Ch0 b1 b2 He tD G t Htyp E Henv K; try discriminate.
  - inversion Htyp; subst.
    eapply IHHer; [ exact He | | eapply env_ok_cons_k with (t5 := t_unit); [ eassumption | reflexivity | eassumption ] ]; simpl; eassumption.
  - inversion He; subst. inversion Htyp; subst.
    match goal with
    | |- exists _, step (state_eval (exp_comp (lexp_update_expr (update_exercise_by_key _ _ ?x ?y))) ?EE _) _ =>
        assert (H1 : exists uv, aeval EE x uv)
          by (destruct aeval_closeval_prog as [Pe _]; match goal with Hx_ : erase_e (texp_comp (tlexp_atom _)) (exp_comp (lexp_atom x)) |- _ => eapply Pe; [ exact Hx_ | reflexivity | eassumption | eassumption ] end);
        assert (H2 : exists uv, aeval EE y uv)
          by (destruct aeval_closeval_prog as [Pe _]; match goal with Hx_ : erase_e (texp_comp (tlexp_atom _)) (exp_comp (lexp_atom y)) |- _ => eapply Pe; [ exact Hx_ | reflexivity | eassumption | eassumption ] end);
        destruct H1 as [v1 H1]; destruct H2 as [v2 H2];
        eexists; eapply step_exercise_by_key; [ exact H1 | exact H2 ]
    end.
Qed.

Lemma eval_exercise_progress :
  forall te e (Her : erase_e te e) T Ch a1 a2,
    e = exp_comp (lexp_update_expr (update_exercise T Ch a1 a2)) ->
    forall tD (G : rG) t, typing tD G te t ->
    forall E, env_ok tD E G ->
    forall K, exists st', step (state_eval e E K) st'.
Proof.
  intros te e Her.
  induction Her; intros T0 Ch0 b1 b2 He tD G t Htyp E Henv K; try discriminate.
  - inversion Htyp; subst.
    eapply IHHer; [ exact He | | eapply env_ok_cons_k with (t5 := t_unit); [ eassumption | reflexivity | eassumption ] ]; simpl; eassumption.
  - inversion He; subst. inversion Htyp; subst.
    match goal with
    | |- exists _, step (state_eval (exp_comp (lexp_update_expr (update_exercise _ _ ?x ?y))) ?EE _) _ =>
        assert (H1 : exists cid5, aeval EE x (uval_value (val_cid cid5)))
          by (eapply sub_aeval_cid with (a := x); [ eassumption | eassumption | eassumption ]);
        assert (H2 : exists uv, aeval EE y uv)
          by (destruct aeval_closeval_prog as [Pe _]; match goal with Hx_ : erase_e (texp_comp (tlexp_atom _)) (exp_comp (lexp_atom y)) |- _ => eapply Pe; [ exact Hx_ | reflexivity | eassumption | eassumption ] end);
        destruct H1 as [cid5 H1]; destruct H2 as [v H2];
        eexists; eapply step_exercise; [ exact H1 | exact H2 ]
    end.
Qed.

Lemma eval_fetch_interface_progress :
  forall te e (Her : erase_e te e) Iface a,
    e = exp_comp (lexp_update_expr (update_fetch_interface Iface a)) ->
    forall tD (G : rG) t, typing tD G te t ->
    forall E, env_ok tD E G ->
    forall K, exists st', step (state_eval e E K) st'.
Proof.
  intros te e Her.
  induction Her; intros Iface0 a0 He tD G t Htyp E Henv K; try discriminate.
  - inversion Htyp; subst.
    eapply IHHer; [ exact He | | eapply env_ok_cons_k with (t5 := t_unit); [ eassumption | reflexivity | eassumption ] ]; simpl; eassumption.
  - inversion He; subst. inversion Htyp; subst.
    match goal with Hsub : typing _ _ (texp_comp (tlexp_atom _)) (t_tapp t_contractid (t_interface _)),
                    Hersub : erase_e (texp_comp (tlexp_atom _)) _ |- _ =>
      destruct (sub_aeval_cid_interface _ _ _ _ _ _ Hersub Hsub Henv) as [cid5 Hae] end.
    eexists; eapply step_fetch_interface; exact Hae.
Qed.

Lemma eval_exercise_interface_progress :
  forall te e (Her : erase_e te e) Iface Ch a1 a2 a3,
    e = exp_comp (lexp_update_expr (update_exercise_interface Iface Ch a1 a2 a3)) ->
    forall tD (G : rG) t, typing tD G te t ->
    forall E, env_ok tD E G ->
    forall K, exists st', step (state_eval e E K) st'.
Proof.
  intros te e Her.
  induction Her; intros Iface0 Ch0 b1 b2 b3 He tD G t Htyp E Henv K; try discriminate.
  - inversion Htyp; subst.
    eapply IHHer; [ exact He | | eapply env_ok_cons_k with (t5 := t_unit); [ eassumption | reflexivity | eassumption ] ]; simpl; eassumption.
  - inversion He; subst. inversion Htyp; subst.
    match goal with
    | |- exists _, step (state_eval (exp_comp (lexp_update_expr (update_exercise_interface _ _ ?x ?y ?z))) ?EE _) _ =>
        assert (H1 : exists cid5, aeval EE x (uval_value (val_cid cid5)))
          by (eapply sub_aeval_cid_interface with (a := x); [ eassumption | eassumption | eassumption ]);
        assert (H2 : exists uv, aeval EE y uv)
          by (destruct aeval_closeval_prog as [Pe _]; match goal with Hx_ : erase_e (texp_comp (tlexp_atom _)) (exp_comp (lexp_atom y)) |- _ => eapply Pe; [ exact Hx_ | reflexivity | eassumption | eassumption ] end);
        assert (H3 : exists uv, aeval EE z uv)
          by (destruct aeval_closeval_prog as [Pe _]; match goal with Hx_ : erase_e (texp_comp (tlexp_atom _)) (exp_comp (lexp_atom z)) |- _ => eapply Pe; [ exact Hx_ | reflexivity | eassumption | eassumption ] end);
        destruct H1 as [cid5 H1]; destruct H2 as [v1 H2]; destruct H3 as [v2 H3];
        eexists; eapply step_exercise_interface; [ exact H1 | exact H2 | exact H3 ]
    end.
Qed.

(* unsafe_from_interface: a2 : Iface (an interface value) + a1 : ContractId Iface.
   Decidable Tname eq on the op's T vs the value's T2: equal -> _t (returns the
   value); unequal -> _f (needs the cid a1) -> throws a failure status. *)
Lemma eval_unsafe_from_interface_progress :
  forall te e (Her : erase_e te e) Iface T a1 a2,
    e = exp_comp (lexp_interface_expr (iexpr_unsafe_from_interface Iface T a1 a2)) ->
    forall tD (G : rG) t, typing tD G te t ->
    forall E, env_ok tD E G ->
    forall K, exists st', step (state_eval e E K) st'.
Proof.
  intros te e Her.
  induction Her; intros Iface0 T0 b1 b2 He tD G t Htyp E Henv K; try discriminate.
  - inversion Htyp; subst.
    eapply IHHer; [ exact He | | eapply env_ok_cons_k with (t5 := t_unit); [ eassumption | reflexivity | eassumption ] ]; simpl; eassumption.
  - inversion He; subst. inversion Htyp; subst.
    match goal with
    | |- exists _, step (state_eval (exp_comp (lexp_interface_expr (iexpr_unsafe_from_interface _ _ ?x ?y))) ?EE _) _ =>
        assert (H2 : exists T2 v, aeval EE y (uval_value (val_to_interface Iface0 T2 v)))
          by (eapply sub_aeval_interface with (a := y); [ eassumption | eassumption | eassumption ]);
        destruct H2 as [T2 [v H2]];
        destruct (eq_Tname T0 T2) as [Heq | Hne];
        [ subst; eexists; eapply step_unsafe_from_interface_t; exact H2
        | assert (H1 : exists cid5, aeval EE x (uval_value (val_cid cid5)))
            by (eapply sub_aeval_cid_interface with (a := x); [ eassumption | eassumption | eassumption ]);
          destruct H1 as [cid5 H1];
          eexists; eapply step_unsafe_from_interface_f; [ exact H2 | exact Hne | exact H1 ] ]
    end.
Qed.

(* from_required / unsafe_from_required: both hand the Iface1 value (a for
   from_required; a2 for unsafe, with the cid a1) to the driver loop as an ask,
   unconditionally -- whether T implements Iface2 is the loop's question. *)
Lemma eval_from_required_interface_progress :
  forall te e (Her : erase_e te e) Iface1 Iface2 a,
    e = exp_comp (lexp_interface_expr (iexpr_from_required_interface Iface1 Iface2 a)) ->
    forall tD (G : rG) t, typing tD G te t ->
    forall E, env_ok tD E G ->
    forall K, exists st', step (state_eval e E K) st'.
Proof.
  intros te e Her.
  induction Her; intros I1 I2 a0 He tD G t Htyp E Henv K; try discriminate.
  - inversion Htyp; subst.
    eapply IHHer; [ exact He | | eapply env_ok_cons_k with (t5 := t_unit); [ eassumption | reflexivity | eassumption ] ]; simpl; eassumption.
  - inversion He; subst. inversion Htyp; subst.
    match goal with Hsub : typing _ _ (texp_comp (tlexp_atom _)) (t_interface _),
                    Hersub : erase_e (texp_comp (tlexp_atom _)) _ |- _ =>
      destruct (sub_aeval_interface _ _ _ _ _ _ Hersub Hsub Henv) as [T2 [v Hae]] end.
    eexists; eapply step_from_required_interface; exact Hae.
Qed.

Lemma eval_unsafe_from_required_interface_progress :
  forall te e (Her : erase_e te e) Iface1 Iface2 a1 a2,
    e = exp_comp (lexp_interface_expr (iexpr_unsafe_from_required_interface Iface1 Iface2 a1 a2)) ->
    forall tD (G : rG) t, typing tD G te t ->
    forall E, env_ok tD E G ->
    forall K, exists st', step (state_eval e E K) st'.
Proof.
  intros te e Her.
  induction Her; intros I1 I2 b1 b2 He tD G t Htyp E Henv K; try discriminate.
  - inversion Htyp; subst.
    eapply IHHer; [ exact He | | eapply env_ok_cons_k with (t5 := t_unit); [ eassumption | reflexivity | eassumption ] ]; simpl; eassumption.
  - inversion He; subst. inversion Htyp; subst.
    match goal with
    | |- exists _, step (state_eval (exp_comp (lexp_interface_expr (iexpr_unsafe_from_required_interface _ _ ?x ?y))) ?EE _) _ =>
        assert (H2 : exists T2 v, aeval EE y (uval_value (val_to_interface I1 T2 v)))
          by (eapply sub_aeval_interface with (a := y); [ eassumption | eassumption | eassumption ]);
        destruct H2 as [T2 [v H2]];
        assert (H1 : exists cid5, aeval EE x (uval_value (val_cid cid5)))
          by (eapply sub_aeval_cid_interface with (a := x); [ eassumption | eassumption | eassumption ]);
        destruct H1 as [cid5 H1];
        eexists; eapply step_unsafe_from_required_interface; [ exact H2 | exact H1 ]
    end.
Qed.

(* Throw-side progress.  Throw propagates through every non-halt frame (a
   failure status also through a catch frame; an exception at a catch frame
   asks the driver to roll back); throw-at-halt is an uncaught exception
   (is_answer). *)
Lemma throw_progress : forall tD err K,
    state_ok tD (state_throw err K) ->
    is_answer (state_throw err K) \/ exists st', step (state_throw err K) st'.
Proof.
  intros tD err K Hok.
  assert (Hk : exists t t', kont_ok tD K t t')
    by (inversion Hok; subst; eauto).
  destruct Hk as [t [t' Hkont]].
  destruct K.
  - (* halt: uncaught exception, an answer *)
    left. right. right. exists err. reflexivity.
  - (* klet *) right. eexists. apply step_throw_klet.
  - (* kapp *) right. eexists. apply step_throw_kapp.
  - (* kbind *) right. eexists. apply step_throw_kbind.
  - (* krunbind: a throw pops the run-and-bind frame like kbind *)
    right. eexists. apply step_throw_krunbind.
  - (* ktrycatch: only on top during the try ask; a throw pops it *)
    right. eexists. apply step_throw_ktrycatch_fs.
  - (* kcatch1: an exception is handed to the driver, a failure status pops *)
    right. destruct err as [ T v | fs ].
    + eexists. apply step_try_catch_askcatch.
    + eexists. apply step_throw_kcatch1.
  - (* kcatch2 *) right. eexists. apply step_throw_kcatch2.
  - (* kcatching *) right. eexists. apply step_kcatching.
  - (* keq: kont_ok forces value operands (uval_value) *)
    inversion Hkont; subst. right. eexists. apply step_throw_eq.
Qed.




(* ===================================================================== *)
(* Field lookup: struct/record projection and update.  The type row and   *)
(* the value row share their labels (one l_v_t_list in val_ok_*_mk), so a *)
(* label the type lookup finds is present in the value row.  Records also *)
(* need the tDelta to say T is a record (tD_recDef functional, exclusive  *)
(* with tD_varDef/tD_enDef).                                              *)
(* ===================================================================== *)
(* ---- row helpers: labels of a type row / value row ---- *)

Lemma unmake_make_label_t : forall xs, unmake_list_label_t (make_list_label_t xs) = xs.
Proof. induction xs as [ | [l t] xs IH]; simpl; congruence. Qed.

Lemma unmake_make_label_uv : forall xs,
    unmake_list_label_updatevalue (make_list_label_updatevalue xs) = xs.
Proof. induction xs as [ | [l uv] xs IH]; simpl; congruence. Qed.

Lemma make_unmake_label_uv : forall L,
    make_list_label_updatevalue (unmake_list_label_updatevalue L) = L.
Proof. induction L; simpl; congruence. Qed.

Lemma unmake_app_label_t : forall L M,
    unmake_list_label_t (app_list_label_t L M) = unmake_list_label_t L ++ unmake_list_label_t M.
Proof. induction L; simpl; intros; congruence. Qed.

Lemma make_app_label_uv : forall xs ys,
    make_list_label_updatevalue (xs ++ ys)
    = app_list_label_updatevalue (make_list_label_updatevalue xs) (make_list_label_updatevalue ys).
Proof. induction xs as [ | [l uv] xs IH]; simpl; intros; congruence. Qed.

Definition labels_t (L : list_label_t) : list label := map fst (unmake_list_label_t L).
Definition labels_uv (L : list_label_updatevalue) : list label :=
  map fst (unmake_list_label_updatevalue L).



(* ---- lookup: a found label is in the row; a present label is found ---- *)
(* The generated cons-form lookups carry a [++ nil] on the row tail; strip it and
   expose clean cons-form constructors. *)
Lemma app_nil_r_llu : forall L, app_list_label_updatevalue L Nil_list_label_updatevalue = L.
Proof. induction L; cbn; congruence. Qed.

Lemma llu_here : forall l uv rest, l_uv_list_lookup (Cons_list_label_updatevalue l uv rest) l uv.
Proof.
  intros. replace (Cons_list_label_updatevalue l uv rest)
    with (app_list_label_updatevalue (Cons_list_label_updatevalue l uv Nil_list_label_updatevalue)
            (app_list_label_updatevalue rest Nil_list_label_updatevalue))
    by (cbn; rewrite app_nil_r_llu; reflexivity).
  apply l_uv_list_lookup_here.
Qed.

Lemma llu_there : forall l l' uv uv' rest,
    l <> l' -> l_uv_list_lookup rest l uv ->
    l_uv_list_lookup (Cons_list_label_updatevalue l' uv' rest) l uv.
Proof.
  intros l l' uv uv' rest Hne Hl. replace (Cons_list_label_updatevalue l' uv' rest)
    with (app_list_label_updatevalue (Cons_list_label_updatevalue l' uv' Nil_list_label_updatevalue)
            (app_list_label_updatevalue rest Nil_list_label_updatevalue))
    by (cbn; rewrite app_nil_r_llu; reflexivity).
  apply l_uv_list_lookup_there; assumption.
Qed.

Lemma l_t_list_lookup_in : forall L l t,
    l_t_list_lookup L l t -> In l (labels_t L).
Proof.
  intros L l t H; induction H; unfold labels_t in *;
    rewrite !unmake_app_label_t, !map_app; apply in_or_app.
  - left. simpl. auto.
  - right. rewrite app_nil_r. exact IHl_t_list_lookup.
Qed.

Lemma l_uv_list_lookup_total_list : forall xs l,
    In l (map fst xs) -> exists uv, l_uv_list_lookup (make_list_label_updatevalue xs) l uv.
Proof.
  induction xs as [ | [l0 uv0] xs IH]; intros l Hin; simpl in Hin.
  - inversion Hin.
  - simpl. destruct (string_dec l0 l) as [ -> | Hne ].
    + eexists. apply llu_here.
    + destruct Hin as [Hin | Hin]; [ symmetry in Hin; congruence | ].
      destruct (IH _ Hin) as [uv Hl]. eexists. apply llu_there; [ congruence | exact Hl ].
Qed.

Lemma l_uv_list_lookup_total : forall L l,
    In l (labels_uv L) -> exists uv, l_uv_list_lookup L l uv.
Proof.
  intros L l Hin. rewrite <- (make_unmake_label_uv L).
  apply l_uv_list_lookup_total_list. exact Hin.
Qed.

(* ---- canonical form: struct ---- *)

(* The fold walks the value row, the type row and the label column in lockstep,
   so all three carry the same labels. *)
Lemma struct_fold_labels : forall tD R L ls,
    val_ok_struct_mk_fold tD R L ls -> labels_uv R = ls /\ labels_t L = ls.
Proof.
  intros tD R L ls H; induction H as [ tD | tD v_ t_ l_ R L ls Hv Hf IH ];
    unfold labels_uv, labels_t in *; simpl; [ auto | destruct IH; split; congruence ].
Qed.

Lemma rec_fold_labels : forall tD tal R L,
    val_ok_rec_mk_fold tD tal R L -> labels_uv R = labels_t L.
Proof.
  intros tD tal R L H; induction H as [ tD tal | tD tal v_ t_ l_ R L Hv Hf IH ];
    unfold labels_uv, labels_t in *; simpl; congruence.
Qed.

Lemma canon_struct : forall tD v L,
    val_ok tD v (t_struct L) ->
    exists R ls, v = val_struct R /\ val_ok_struct_mk_fold tD R L ls /\ labels_nodup ls.
Proof. intros tD v L H; inversion H; subst; eauto 6. Qed.

(* the field-lookup lemma: a struct value typed at a struct type has every field
   the TYPE has *)
Lemma struct_field_present : forall tD v L l t,
    val_ok tD v (t_struct L) -> l_t_list_lookup L l t ->
    exists R uv, v = val_struct R /\ l_uv_list_lookup R l uv.
Proof.
  intros tD v L l t Hv Hl.
  destruct (canon_struct _ _ _ Hv) as [R [ls [Hveq [Hf _]]]]; subst.
  destruct (struct_fold_labels _ _ _ _ Hf) as [HR HL].
  apply l_t_list_lookup_in in Hl. rewrite HL in Hl.
  edestruct l_uv_list_lookup_total as [uv Huv]; [ rewrite HR; exact Hl | ].
  eauto.
Qed.

(* ---- rows as Coq lists: the snoc-style lookups against the cons-style fold ---- *)

Lemma labels_nodup_NoDup : forall ls, labels_nodup ls -> NoDup ls.
Proof.
  intros ls H; induction H; constructor; [ | assumption ].
  match goal with Hn : label_notin _ _ |- _ =>
    clear -Hn; induction Hn; simpl; [ auto | intros [ -> | Hin ]; [ congruence | auto ] ] end.
Qed.

Lemma lookup_In_t : forall L l t5, l_t_list_lookup L l t5 -> In (l, t5) (unmake_list_label_t L).
Proof.
  intros L l t5 H; induction H; rewrite !unmake_app_label_t; apply in_or_app;
    [ left; simpl; auto | right; rewrite app_nil_r; assumption ].
Qed.

Lemma unmake_app_label_uv : forall L M,
    unmake_list_label_updatevalue (app_list_label_updatevalue L M)
    = unmake_list_label_updatevalue L ++ unmake_list_label_updatevalue M.
Proof. intros L M; induction L; simpl; congruence. Qed.

Lemma lookup_In_uv : forall R l uv, l_uv_list_lookup R l uv -> In (l, uv) (unmake_list_label_updatevalue R).
Proof.
  intros R l uv H; induction H; rewrite !unmake_app_label_uv; apply in_or_app;
    [ left; simpl; auto | right; rewrite app_nil_r; assumption ].
Qed.

(* The value fold pairs the rows entry by entry. *)
Lemma struct_fold_Forall2 : forall tD R L ls, val_ok_struct_mk_fold tD R L ls ->
    Forall2 (fun p q => fst p = fst q /\ uv_ok tD (snd p) (snd q))
            (unmake_list_label_updatevalue R) (unmake_list_label_t L).
Proof.
  intros tD R L ls H; induction H; simpl; constructor; simpl; auto.
Qed.

Lemma Forall2_In_NoDup : forall (A B : Type) (P : label * A -> label * B -> Prop) xs ys,
    Forall2 (fun p q => fst p = fst q /\ P p q) xs ys -> NoDup (map fst xs) ->
    forall l a b, In (l, a) xs -> In (l, b) ys -> P (l, a) (l, b).
Proof.
  intros A B P xs ys H; induction H as [ | [l1 a1] [l2 b1] xs ys [Hl HP] Hf IH ]; intros Hnd l a b Hx Hy.
  - contradiction.
  - simpl in Hl; subst l2. simpl in Hnd; apply NoDup_cons_iff in Hnd as [Hnin Hnd].
    destruct Hx as [Hx | Hx]; destruct Hy as [Hy | Hy].
    + inversion Hx; inversion Hy; subst; exact HP.
    + inversion Hx; subst. exfalso; apply Hnin.
      match goal with Hf : Forall2 _ xs ys |- _ =>
        clear -Hf Hy; induction Hf as [ | [l1 a1] [l2 b1] xs ys [Hl _] _ IH ]; [ contradiction | ];
        destruct Hy as [Hy | Hy]; [ inversion Hy; subst; simpl in Hl; subst; left; reflexivity | right; auto ] end.
    + inversion Hy; subst. exfalso; apply Hnin. apply in_map with (f := fst) in Hx; exact Hx.
    + apply IH; assumption.
Qed.

(* A well-typed struct's field at l has the type the row gives l. *)
Lemma struct_field_typed : forall tD R L ls, val_ok_struct_mk_fold tD R L ls -> labels_nodup ls ->
    forall l t5 uv, l_t_list_lookup L l t5 -> l_uv_list_lookup R l uv -> uv_ok tD uv t5.
Proof.
  intros tD R L ls Hf Hnd l t5 uv Hl Hr.
  destruct (struct_fold_labels _ _ _ _ Hf) as [HR HL].
  pose proof (Forall2_In_NoDup _ _ _ _ _ (struct_fold_Forall2 _ _ _ _ Hf)
                ltac:(unfold labels_uv in HR; rewrite HR; apply labels_nodup_NoDup; exact Hnd)
                _ _ _ (lookup_In_uv _ _ _ Hr) (lookup_In_t _ _ _ Hl)) as Hp.
  exact Hp.
Qed.

(* Updating a field with a value of its type keeps the row well-typed. *)
Lemma struct_update_fold : forall tD R L ls, val_ok_struct_mk_fold tD R L ls -> labels_nodup ls ->
    forall l t5 uv', l_t_list_lookup L l t5 -> uv_ok tD uv' t5 ->
    val_ok_struct_mk_fold tD (l_uv_row_update l uv' R) L ls.
Proof.
  intros tD R L ls Hf Hnd l t5 uv' Hl Hu.
  pose proof (labels_nodup_NoDup _ Hnd) as HN.
  destruct (struct_fold_labels _ _ _ _ Hf) as [_ HL]; unfold labels_t in HL.
  apply lookup_In_t in Hl. clear Hnd.
  revert HN HL Hl Hu; induction Hf as [ | tD0 uv_ t_ l_ R L ls Huv Hf IH ]; intros HN HL Hl Hu; simpl.
  - constructor.
  - simpl in HL; injection HL as HL.
    apply NoDup_cons_iff in HN as [Hnin HN].
    destruct (string_dec l_ l) as [ -> | Hne ].
    + (* the updated field: its type is the head's, by distinctness *)
      destruct Hl as [Hl | Hl]; [ inversion Hl; subst; constructor; assumption | ].
      exfalso; apply Hnin. rewrite <- HL. apply in_map with (f := fst) in Hl; exact Hl.
    + constructor; [ assumption | apply IH; [ assumption | exact HL | | exact Hu ] ].
      destruct Hl as [Hl | Hl]; [ inversion Hl; congruence | exact Hl ].
Qed.

(* ---- tDelta lookups: functional, and record/variant/enum exclusive ---- *)

Lemma tD_recDef_fun : forall tD T r1, tD_recDef tD T r1 -> forall r2, tD_recDef tD T r2 -> r1 = r2.
Proof.
  intros tD T r1 H; induction H; intros r2 H2; inversion H2; subst; try congruence; auto.
Qed.

Lemma tD_recDef_name : forall tD T r, tD_recDef tD T r -> In T (tD_data_names tD).
Proof. intros tD T r H; induction H; simpl; auto. Qed.
Lemma tD_varDef_name : forall tD T v, tD_varDef tD T v -> In T (tD_data_names tD).
Proof. intros tD T v H; induction H; simpl; auto. Qed.
Lemma tD_enDef_name : forall tD T e, tD_enDef tD T e -> In T (tD_data_names tD).
Proof. intros tD T e H; induction H; simpl; auto. Qed.

Lemma tD_recDef_varDef_excl : forall tD, tD_wf tD ->
    forall T r, tD_recDef tD T r -> forall vd, tD_varDef tD T vd -> False.
Proof.
  unfold tD_wf; induction tD; intros Hwf Tn r Hr vd Hv; simpl in Hwf;
    inversion Hr; subst; inversion Hv; subst;
    try match goal with H : NoDup (_ :: _) |- _ => apply NoDup_cons_iff in H; destruct H end;
    try solve [ eauto ];
    try match goal with H : ~ In ?T _, H' : tD_varDef _ ?T _ |- _ => exact (H (tD_varDef_name _ _ _ H')) end;
    try match goal with H : ~ In ?T _, H' : tD_recDef _ ?T _ |- _ => exact (H (tD_recDef_name _ _ _ H')) end;
    congruence.
Qed.

Lemma tD_recDef_enDef_excl : forall tD, tD_wf tD ->
    forall T r, tD_recDef tD T r -> forall ed, tD_enDef tD T ed -> False.
Proof.
  unfold tD_wf; induction tD; intros Hwf Tn r Hr ed He; simpl in Hwf;
    inversion Hr; subst; inversion He; subst;
    try match goal with H : NoDup (_ :: _) |- _ => apply NoDup_cons_iff in H; destruct H end;
    try solve [ eauto ];
    try match goal with H : ~ In ?T _, H' : tD_enDef _ ?T _ |- _ => exact (H (tD_enDef_name _ _ _ H')) end;
    try match goal with H : ~ In ?T _, H' : tD_recDef _ ?T _ |- _ => exact (H (tD_recDef_name _ _ _ H')) end;
    congruence.
Qed.

(* ---- canonical form: record (needs the tDelta to say T is a record) ---- *)

Lemma canon_rec : forall tD v T ts ps L, tD_wf tD ->
    tD_recDef tD T (recdef_record ps L) ->
    val_ok tD v (t_name T ts) ->
    exists R tal, v = val_rec T R /\ val_ok_rec_mk_fold tD tal R L.
Proof.
  intros tD v T ts ps L Hwf Hrec Hv; inversion Hv; subst.
  - (* rec_mk *)
    match goal with H : tD_recDef _ _ _ |- _ =>
      pose proof (tD_recDef_fun _ _ _ Hrec _ H) as Heq; inversion Heq; subst end.
    eauto.
  - (* variant *)
    match goal with H : tD_varDef_one _ _ _ _ _ |- _ => inversion H; subst end.
    exfalso; eapply tD_recDef_varDef_excl; eassumption.
  - (* enum *)
    match goal with H : tD_enDef_one _ _ _ |- _ => inversion H; subst end.
    exfalso; eapply tD_recDef_enDef_excl; eassumption.
Qed.

Lemma rec_field_present : forall tD v T ts ps L l t, tD_wf tD ->
    tD_recDef tD T (recdef_record ps L) ->
    val_ok tD v (t_name T ts) -> l_t_list_lookup L l t ->
    exists R uv, v = val_rec T R /\ l_uv_list_lookup R l uv.
Proof.
  intros tD v T ts ps L l t Hwf Hrec Hv Hl.
  destruct (canon_rec _ _ _ _ _ _ Hwf Hrec Hv) as [R [tal [Hveq Hf]]]; subst.
  pose proof (rec_fold_labels _ _ _ _ Hf) as HRL.
  apply l_t_list_lookup_in in Hl. rewrite <- HRL in Hl.
  edestruct l_uv_list_lookup_total as [uv Huv]; [ exact Hl | ].
  eauto.
Qed.

(* Sub-atom at a struct type: only a variable can type there (a struct literal is
   a lexp, every other atom has a fixed non-struct type), and env_ok realizes it
   with a well-typed value. *)
Lemma sub_aeval_struct : forall tD (G : rG) E ta a L,
  erase_e (texp_comp (tlexp_atom ta)) (exp_comp (lexp_atom a)) ->
  typing tD G (texp_comp (tlexp_atom ta)) (t_struct L) ->
  env_ok tD E G ->
  exists v, aeval E a (uval_value v) /\ val_ok tD v (⟦G⟧ (t_struct L)).
Proof.
  intros tD G E ta a L Her Htyp Henv.
  inversion Htyp; subst; inversion Her; subst.
  match goal with Hb : bind _ _ _ |- _ =>
    destruct (env_ok_valok _ _ _ Henv _ _ Hb ltac:(split; discriminate)) as [w [Hl Hvok]] end.
  eexists; split; [ apply ae_var; exact Hl | exact Hvok ].
Qed.

(* Sub-atom at a named type T [ts]: same argument. *)
Lemma sub_aeval_name : forall tD (G : rG) E ta a T ts,
  erase_e (texp_comp (tlexp_atom ta)) (exp_comp (lexp_atom a)) ->
  typing tD G (texp_comp (tlexp_atom ta)) (t_name T ts) ->
  env_ok tD E G ->
  exists v, aeval E a (uval_value v) /\ val_ok tD v (⟦G⟧ (t_name T ts)).
Proof.
  intros tD G E ta a T ts Her Htyp Henv.
  inversion Htyp; subst; inversion Her; subst.
  match goal with Hb : bind _ _ _ |- _ =>
    destruct (env_ok_valok _ _ _ Henv _ _ Hb ltac:(split; discriminate)) as [w [Hl Hvok]] end.
  eexists; split; [ apply ae_var; exact Hl | exact Hvok ].
Qed.

Lemma eval_struct_proj_progress :
  forall te e (Her : erase_e te e) a l,
    e = exp_comp (lexp_struct_proj a l) ->
    forall tD (G : rG) t, typing tD G te t ->
    forall E, env_ok tD E G ->
    forall K, exists st', step (state_eval e E K) st'.
Proof.
  intros te e Her.
  induction Her; intros a0 l0 He tD G t Htyp E Henv K; try discriminate.
  - inversion Htyp; subst.
    eapply IHHer; [ exact He | | eapply env_ok_cons_k with (t5 := t_unit); [ eassumption | reflexivity | eassumption ] ]; simpl; eassumption.
  - inversion He; subst. inversion Htyp; subst.
    match goal with Hsub : typing _ _ (texp_comp (tlexp_atom _)) (t_struct _),
                    Hersub : erase_e (texp_comp (tlexp_atom _)) _ |- _ =>
      destruct (sub_aeval_struct _ _ _ _ _ _ Hersub Hsub Henv) as [v [Hae Hvok]] end.
    match goal with Hl : l_t_list_lookup _ _ _ |- _ =>
      destruct (struct_field_present _ _ _ _ _ Hvok (lookup_tsubst _ _ _ Hl _)) as [R [uv [Hveq Hlk]]] end; subst.
    eexists; eapply step_struct_proj; eassumption.
Qed.

Lemma eval_rec_proj_progress :
  forall te e (Her : erase_e te e) a l T,
    e = exp_comp (lexp_rec_proj a l T) ->
    forall tD (G : rG) t, tD_wf tD -> typing tD G te t ->
    forall E, env_ok tD E G ->
    forall K, exists st', step (state_eval e E K) st'.
Proof.
  intros te e Her.
  induction Her; intros a0 l0 T0 He tD G t Hwf Htyp E Henv K; try discriminate.
  - inversion Htyp; subst.
    eapply IHHer; [ exact He | exact Hwf | | eapply env_ok_cons_k with (t5 := t_unit); [ eassumption | reflexivity | eassumption ] ]; simpl; eassumption.
  - inversion He; subst. inversion Htyp; subst.
    match goal with Hsub : typing _ _ (texp_comp (tlexp_atom _)) (t_name _ _),
                    Hersub : erase_e (texp_comp (tlexp_atom _)) _ |- _ =>
      destruct (sub_aeval_name _ _ _ _ _ _ _ Hersub Hsub Henv) as [v [Hae Hvok]] end.
    match goal with Hrec : tD_recDef _ _ _, Hl : l_t_list_lookup _ _ _ |- _ =>
      destruct (rec_field_present _ _ _ _ _ _ _ _ Hwf Hrec Hvok Hl) as [R [uv [Hveq Hlk]]] end; subst.
    eexists; eapply step_rec_proj; eassumption.
Qed.

(* Updates: l_uv_row_update is a total function, so the row premise is eq_refl;
   progress only needs the struct sub-atom to be a struct and the new field's
   atom to evaluate. *)
Lemma eval_struct_update_progress :
  forall te e (Her : erase_e te e) a l a',
    e = exp_comp (lexp_struct_update a l a') ->
    forall tD (G : rG) t, typing tD G te t ->
    forall E, env_ok tD E G ->
    forall K, exists st', step (state_eval e E K) st'.
Proof.
  intros te e Her.
  induction Her; intros a0 l0 a0' He tD G t Htyp E Henv K; try discriminate.
  - inversion Htyp; subst.
    eapply IHHer; [ exact He | | eapply env_ok_cons_k with (t5 := t_unit); [ eassumption | reflexivity | eassumption ] ]; simpl; eassumption.
  - inversion He; subst. inversion Htyp; subst.
    match goal with Hsub : typing _ _ (texp_comp (tlexp_atom _)) (t_struct _),
                    Hersub : erase_e (texp_comp (tlexp_atom _)) (exp_comp (lexp_atom a0)) |- _ =>
      destruct (sub_aeval_struct _ _ _ _ _ _ Hersub Hsub Henv) as [v [Hae Hvok]] end.
    destruct (canon_struct _ _ _ Hvok) as [R [ls [Hveq _]]]; subst.
    destruct aeval_closeval_prog as [Pe _].
    match goal with Hsub' : typing _ _ (texp_comp (tlexp_atom _)) _,
                    Hersub' : erase_e (texp_comp (tlexp_atom _)) (exp_comp (lexp_atom a0')) |- _ =>
      destruct (Pe _ _ Hersub' _ eq_refl _ _ _ Hsub' _ Henv) as [uv' Hae'] end.
    eexists; eapply step_struct_update; [ exact Hae | exact Hae' | reflexivity ].
Qed.

Lemma eval_rec_update_progress :
  forall te e (Her : erase_e te e) T a l a',
    e = exp_comp (lexp_rec_update T a l a') ->
    forall tD (G : rG) t, tD_wf tD -> typing tD G te t ->
    forall E, env_ok tD E G ->
    forall K, exists st', step (state_eval e E K) st'.
Proof.
  intros te e Her.
  induction Her; intros T0 a0 l0 a0' He tD G t Hwf Htyp E Henv K; try discriminate.
  - inversion Htyp; subst.
    eapply IHHer; [ exact He | exact Hwf | | eapply env_ok_cons_k with (t5 := t_unit); [ eassumption | reflexivity | eassumption ] ]; simpl; eassumption.
  - inversion He; subst. inversion Htyp; subst.
    match goal with Hsub : typing _ _ (texp_comp (tlexp_atom _)) (t_name _ _),
                    Hersub : erase_e (texp_comp (tlexp_atom _)) (exp_comp (lexp_atom a0)) |- _ =>
      destruct (sub_aeval_name _ _ _ _ _ _ _ Hersub Hsub Henv) as [v [Hae Hvok]] end.
    match goal with Hrec : tD_recDef _ _ _ |- _ =>
      destruct (canon_rec _ _ _ _ _ _ Hwf Hrec Hvok) as [R [tal [Hveq _]]] end; subst.
    destruct aeval_closeval_prog as [Pe _].
    match goal with Hsub' : typing _ _ (texp_comp (tlexp_atom _)) _,
                    Hersub' : erase_e (texp_comp (tlexp_atom _)) (exp_comp (lexp_atom a0')) |- _ =>
      destruct (Pe _ _ Hersub' _ eq_refl _ _ _ Hsub' _ Henv) as [uv' Hae'] end.
    eexists; eapply step_rec_update; [ exact Hae | exact Hae' | reflexivity ].
Qed.

(* ===================================================================== *)
(* Builder heads (struct_mk / rec_mk / textmap / genmap).  The erasure    *)
(* fold, the typing fold and the machine fold walk ONE row in lockstep,   *)
(* so every erased atom has a typed twin and evaluates                     *)
(* (aeval_closeval_prog); the machine fold then follows by induction on    *)
(* the erasure fold.                                                       *)
(* ===================================================================== *)

Lemma struct_mk_fold_progress : forall lta la,
    ere_struct_mk_fold lta la ->
    forall tD (G : rG) lt ls, typ_struct_mk_fold tD G lta lt ls ->
    forall E, env_ok tD E G ->
    exists luv, step_struct_mk_fold E la luv.
Proof.
  intros lta la Hf; induction Hf as [ | ta_ a_ l_ lta la Her Hf IH ];
    intros tD G lt ls Ht E Henv.
  - eexists; apply step_struct_mk_fold_nil.
  - inversion Ht; subst.
    destruct aeval_closeval_prog as [Pe _].
    match goal with Hsub : typing _ _ (texp_comp (tlexp_atom ta_)) _ |- _ =>
      destruct (Pe _ _ Her _ eq_refl _ _ _ Hsub _ Henv) as [uv Hae] end.
    match goal with Ht' : typ_struct_mk_fold _ _ lta _ _ |- _ =>
      destruct (IH _ _ _ _ Ht' _ Henv) as [luv Hstep] end.
    eexists; eapply step_struct_mk_fold_cons; eassumption.
Qed.

Lemma eval_struct_mk_progress :
  forall te e (Her : erase_e te e) L,
    e = exp_comp (lexp_struct_mk L) ->
    forall tD (G : rG) t, typing tD G te t ->
    forall E, env_ok tD E G ->
    forall K, exists st', step (state_eval e E K) st'.
Proof.
  intros te e Her.
  induction Her; intros L0 He tD G t Htyp E Henv K; try discriminate.
  - inversion Htyp; subst.
    eapply IHHer; [ exact He | | eapply env_ok_cons_k with (t5 := t_unit); [ eassumption | reflexivity | eassumption ] ]; simpl; eassumption.
  - inversion He; subst. inversion Htyp; subst.
    match goal with Hf : ere_struct_mk_fold _ _, Ht : typ_struct_mk_fold _ _ _ _ _ |- _ =>
      destruct (struct_mk_fold_progress _ _ Hf _ _ _ _ Ht _ Henv) as [luv Hstep] end.
    eexists; eapply step_struct_mk; exact Hstep.
Qed.

(* rec_mk's field row is typed by a struct-typing premise, so its erasure fold
   is the struct one up to the (unused) type-argument parameter. *)
Lemma rec_mk_fold_to_struct : forall ts lta la,
    ere_rec_mk_fold ts lta la -> ere_struct_mk_fold lta la.
Proof. intros ts lta la H; induction H; constructor; assumption. Qed.

Lemma step_struct_fold_to_rec : forall E la luv,
    step_struct_mk_fold E la luv -> step_rec_mk_fold E la luv.
Proof. intros E la luv H; induction H; constructor; assumption. Qed.

Lemma eval_rec_mk_progress :
  forall te e (Her : erase_e te e) T L,
    e = exp_comp (lexp_rec_mk T L) ->
    forall tD (G : rG) t, typing tD G te t ->
    forall E, env_ok tD E G ->
    forall K, exists st', step (state_eval e E K) st'.
Proof.
  intros te e Her.
  induction Her; intros T0 L0 He tD G t Htyp E Henv K; try discriminate.
  - inversion Htyp; subst.
    eapply IHHer; [ exact He | | eapply env_ok_cons_k with (t5 := t_unit); [ eassumption | reflexivity | eassumption ] ]; simpl; eassumption.
  - inversion He; subst. inversion Htyp; subst.
    match goal with Hs : typing _ _ (texp_comp (tlexp_struct_mk _)) (t_struct _) |- _ =>
      inversion Hs; subst end.
    match goal with Hf : ere_rec_mk_fold _ _ _, Ht : typ_struct_mk_fold _ _ _ _ _ |- _ =>
      destruct (struct_mk_fold_progress _ _ (rec_mk_fold_to_struct _ _ _ Hf) _ _ _ _ Ht _ Henv)
        as [luv Hstep] end.
    eexists; eapply step_rec_mk; apply step_struct_fold_to_rec; exact Hstep.
Qed.

Lemma textmap_fold_progress : forall lta la,
    ere_textmap_fold lta la ->
    forall tD (G : rG) t5, typ_textmap_fold tD G t5 lta ->
    forall E, env_ok tD E G ->
    exists luv, step_textmap_fold E la luv.
Proof.
  intros lta la Hf; induction Hf as [ | ta_ a_ tl_ lta la Her Hf IH ];
    intros tD G t5 Ht E Henv.
  - eexists; apply step_textmap_fold_nil.
  - inversion Ht; subst.
    destruct aeval_closeval_prog as [Pe _].
    match goal with Hsub : typing _ _ (texp_comp (tlexp_atom ta_)) _ |- _ =>
      destruct (Pe _ _ Her _ eq_refl _ _ _ Hsub _ Henv) as [uv Hae] end.
    match goal with Ht' : typ_textmap_fold _ _ _ lta |- _ =>
      destruct (IH _ _ _ Ht' _ Henv) as [luv Hstep] end.
    eexists; eapply step_textmap_fold_cons; eassumption.
Qed.

Lemma eval_textmap_progress :
  forall te e (Her : erase_e te e) L,
    e = exp_comp (lexp_textmap L) ->
    forall tD (G : rG) t, typing tD G te t ->
    forall E, env_ok tD E G ->
    forall K, exists st', step (state_eval e E K) st'.
Proof.
  intros te e Her.
  induction Her; intros L0 He tD G t Htyp E Henv K; try discriminate.
  - inversion Htyp; subst.
    eapply IHHer; [ exact He | | eapply env_ok_cons_k with (t5 := t_unit); [ eassumption | reflexivity | eassumption ] ]; simpl; eassumption.
  - inversion He; subst. inversion Htyp; subst.
    match goal with Hf : ere_textmap_fold _ _, Ht : typ_textmap_fold _ _ _ _ |- _ =>
      destruct (textmap_fold_progress _ _ Hf _ _ _ Ht _ Henv) as [luv Hstep] end.
    eexists; eapply step_textmap; exact Hstep.
Qed.

Lemma genmap_fold_progress : forall lta la,
    ere_genmap_fold lta la ->
    forall tD (G : rG) t1 t2, typ_genmap_fold tD G t1 t2 lta ->
    forall E, env_ok tD E G ->
    exists luv, step_genmap_fold E la luv.
Proof.
  intros lta la Hf; induction Hf as [ | ta_ ta'_ a_ a'_ lta la Hent Hf IH ];
    intros tD G t1 t2 Ht E Henv.
  - eexists; apply step_genmap_fold_nil.
  - inversion Ht; subst.
    match goal with Hg : genmap_entry _ _ _ _ _ _ |- _ => inversion Hg; subst end.
    inversion Hent; subst.
    destruct aeval_closeval_prog as [Pe _].
    match goal with Hsub : typing _ _ (texp_comp (tlexp_atom ta_)) _,
                    Her : erase_e (texp_comp (tlexp_atom ta_)) _ |- _ =>
      destruct (Pe _ _ Her _ eq_refl _ _ _ Hsub _ Henv) as [uv Hae] end.
    match goal with Hsub : typing _ _ (texp_comp (tlexp_atom ta'_)) _,
                    Her : erase_e (texp_comp (tlexp_atom ta'_)) _ |- _ =>
      destruct (Pe _ _ Her _ eq_refl _ _ _ Hsub _ Henv) as [uv' Hae'] end.
    match goal with Ht' : typ_genmap_fold _ _ _ _ lta |- _ =>
      destruct (IH _ _ _ _ Ht' _ Henv) as [luv Hstep] end.
    eexists; eapply step_genmap_fold_cons; [ apply gmev_mk; eassumption | eassumption ].
Qed.

Lemma eval_genmap_progress :
  forall te e (Her : erase_e te e) L,
    e = exp_comp (lexp_genmap L) ->
    forall tD (G : rG) t, typing tD G te t ->
    forall E, env_ok tD E G ->
    forall K, exists st', step (state_eval e E K) st'.
Proof.
  intros te e Her.
  induction Her; intros L0 He tD G t Htyp E Henv K; try discriminate.
  - inversion Htyp; subst.
    eapply IHHer; [ exact He | | eapply env_ok_cons_k with (t5 := t_unit); [ eassumption | reflexivity | eassumption ] ]; simpl; eassumption.
  - inversion He; subst. inversion Htyp; subst.
    match goal with Hf : ere_genmap_fold _ _, Ht : typ_genmap_fold _ _ _ _ _ |- _ =>
      destruct (genmap_fold_progress _ _ Hf _ _ _ _ Ht _ Henv) as [luv Hstep] end.
    eexists; eapply step_genmap; exact Hstep.
Qed.

(* to_interface constructor: single-atom-value template (as to_any). *)
Lemma eval_to_interface_progress :
  forall te e (Her : erase_e te e) Iface T a,
    e = exp_comp (lexp_interface_expr (iexpr_to_interface Iface T a)) ->
    forall tD (G : rG) t, typing tD G te t ->
    forall E, env_ok tD E G ->
    forall K, exists st', step (state_eval e E K) st'.
Proof.
  intros te e Her.
  induction Her; intros Iface0 T0 a0 He tD G t Htyp E Henv K; try discriminate.
  - inversion Htyp; subst.
    eapply IHHer; [ exact He | | eapply env_ok_cons_k with (t5 := t_unit); [ eassumption | reflexivity | eassumption ] ]; simpl; eassumption.
  - inversion He; subst.
    inversion Htyp; subst.
    assert (Hv : exists v, aeval E a0 (uval_value v))
      by (eapply aeval_value_k; [ eassumption | eassumption | eassumption | split; discriminate ]).
    destruct Hv as [v Hv].
    eexists; eapply step_to_interface; exact Hv.
Qed.

(* ===================================================================== *)
(* app: closure in function position + argument fold.                     *)
(* ===================================================================== *)
Lemma app_list_ta_nil_r : forall l, app_list_ta l Nil_list_ta = l.
Proof. induction l; simpl; congruence. Qed.

(* Function position: only a variable or a closure literal types at an arrow. *)
Lemma sub_aeval_arr : forall tD (G : rG) E ta a ts t',
  erase_e (texp_comp (tlexp_atom ta)) (exp_comp (lexp_atom a)) ->
  typing tD G (texp_comp (tlexp_atom ta)) (t_arr_multi ts t') ->
  env_ok tD E G ->
  exists xs e5 E', aeval E a (uval_value (val_clo xs e5 E')).
Proof.
  intros tD G E ta a ts t' Her Htyp Henv.
  destruct aeval_closeval_prog as [Pe _].
  destruct (Pe _ _ Her _ eq_refl _ _ _ Htyp _ Henv) as [uv Hae].
  inversion Htyp; subst; inversion Her; subst.
  - (* var *)
    match goal with Hb : bind _ _ _ |- _ =>
      destruct (env_ok_valok _ _ _ Henv _ _ Hb ltac:(split; discriminate)) as [w [Hl Hvok]] end.
    destruct (canon_arr _ _ _ _ Hvok) as [xs [e5 [E' Hveq]]]; subst.
    eexists; eexists; eexists; apply ae_var; exact Hl.
  - (* clos *)
    inversion Hae; subst. eauto.
Qed.

Lemma app_fold_progress : forall lta la,
    ere_app_fold lta la ->
    forall tD (G : rG) lt, typ_app_fold tD G lta lt ->
    forall E, env_ok tD E G ->
    forall xs, exists luv, step_app_kapp_fold E xs la luv.
Proof.
  intros lta la Hf; induction Hf as [ | ta_ a_ lta la Her Hf IH ]; intros tD G lt Ht E Henv xs.
  - eexists; apply step_app_kapp_fold_nil.
  - inversion Ht; subst.
    destruct aeval_closeval_prog as [Pe _].
    match goal with Hsub : typing _ _ (texp_comp (tlexp_atom ta_)) _ |- _ =>
      destruct (Pe _ _ Her _ eq_refl _ _ _ Hsub _ Henv) as [uv Hae] end.
    match goal with Ht' : typ_app_fold _ _ lta _ |- _ =>
      destruct (IH _ _ _ Ht' _ Henv xs) as [luv Hstep] end.
    eexists; eapply step_app_kapp_fold_cons; eassumption.
Qed.

(* app: the function atom is a closure (sub_aeval_arr); the argument row is
   typed head-first (ta' : t5, then the fold) while erasure folds it whole, so
   rebuild the typing fold for ta' :: ta_list and walk once. *)
Lemma eval_app_progress :
  forall te e (Her : erase_e te e) a L,
    e = exp_comp (lexp_app a L) ->
    forall tD (G : rG) t, typing tD G te t ->
    forall E, env_ok tD E G ->
    forall K, exists st', step (state_eval e E K) st'.
Proof.
  intros te e Her.
  induction Her; intros a0 L0 He tD G t Htyp E Henv K; try discriminate.
  - inversion Htyp; subst.
    eapply IHHer; [ exact He | | eapply env_ok_cons_k with (t5 := t_unit); [ eassumption | reflexivity | eassumption ] ]; simpl; eassumption.
  - inversion He; subst. inversion Htyp; subst.
    match goal with Hsub : typing _ _ (texp_comp (tlexp_atom _)) (t_arr_multi _ _),
                    Hersub : erase_e (texp_comp (tlexp_atom _)) (exp_comp (lexp_atom a0)) |- _ =>
      destruct (sub_aeval_arr _ _ _ _ _ _ _ Hersub Hsub Henv) as [xs [e5 [E' Hae]]];
      clear Hsub Hersub end.
    match goal with Hf : ere_app_fold _ _, Ht : typ_app_fold _ _ _ _,
                    Hsub' : typing _ _ (texp_comp (tlexp_atom _)) _ |- _ =>
      simpl in Hf; rewrite app_list_ta_nil_r in Hf;
      destruct (app_fold_progress _ _ Hf _ _ _ (typ_app_fold_cons _ _ _ _ _ _ Hsub' Ht) _ Henv xs)
        as [luv Hstep] end.
    eexists; eapply step_app_kapp; eassumption.
Qed.

(* ===================================================================== *)
(* case: pattern-match totality.  The pattern typing fixes the arm list's   *)
(* shape per scrutinee type; the erasure fold carries it to the erased     *)
(* arms; canonical forms pick the arm, and for variants pat_list_lookup    *)
(* is total over the constructors the definition lists.                    *)
(* ===================================================================== *)
(* A well-typed atom at a NON-ARROW type evaluates to a value of that type.
   (Closures are the one atom whose val_ok needs closure preservation, and they
   only type at arrows; every other atom's val_ok mirrors its typing rule.) *)
Lemma atom_valok : forall tD (G : rG) E ta a t,
  erase_e (texp_comp (tlexp_atom ta)) (exp_comp (lexp_atom a)) ->
  typing tD G (texp_comp (tlexp_atom ta)) t ->
  env_ok tD E G ->
  (forall ts t', ⟦G⟧ t <> t_arr_multi ts t') ->
  plain (⟦G⟧ t) ->
  exists v, aeval E a (uval_value v) /\ val_ok tD v (⟦G⟧ t).
Proof.
  intros tD G E ta a t Her Htyp Henv Hnarr Hnupd.
  inversion Htyp; subst; inversion Her; subst;
    try solve [ eexists; split; [ constructor | simpl; constructor; assumption ] ].
  - (* var *)
    match goal with Hb : bind _ _ _ |- _ =>
      destruct (env_ok_valok _ _ _ Henv _ _ Hb Hnupd) as [w [Hl Hvok]] end.
    eexists; split; [ apply ae_var; exact Hl | exact Hvok ].
  - (* clos: excluded *)
    exfalso; eapply Hnarr; reflexivity.
Qed.

(* ---- variants ---- *)

Lemma tD_varDef_fun : forall tD T v1, tD_varDef tD T v1 -> forall v2, tD_varDef tD T v2 -> v1 = v2.
Proof.
  intros tD T v1 H; induction H; intros v2 H2; inversion H2; subst; try congruence; auto.
Qed.

Lemma tD_varDef_enDef_excl : forall tD, tD_wf tD ->
    forall T v, tD_varDef tD T v -> forall ed, tD_enDef tD T ed -> False.
Proof.
  unfold tD_wf; induction tD; intros Hwf Tn v Hv ed He; simpl in Hwf;
    inversion Hv; subst; inversion He; subst;
    try match goal with H : NoDup (_ :: _) |- _ => apply NoDup_cons_iff in H; destruct H end;
    try solve [ eauto ];
    try match goal with H : ~ In ?T _, H' : tD_enDef _ ?T _ |- _ => exact (H (tD_enDef_name _ _ _ H')) end;
    try match goal with H : ~ In ?T _, H' : tD_varDef _ ?T _ |- _ => exact (H (tD_varDef_name _ _ _ H')) end;
    congruence.
Qed.

Lemma canon_variant : forall tD v T ts ps VL, tD_wf tD ->
    tD_varDef tD T (vardef_variant ps VL) ->
    val_ok tD v (t_name T ts) ->
    exists V uv t5, v = val_variant T V uv /\ V_t_list_lookup VL V t5.
Proof.
  intros tD v T ts ps VL Hwf Hvar Hv; inversion Hv; subst.
  - (* rec_mk *)
    exfalso; eapply tD_recDef_varDef_excl; eassumption.
  - (* variant *)
    match goal with H : tD_varDef_one _ _ _ _ _ |- _ => inversion H; subst end.
    match goal with H : tD_varDef _ _ _ |- _ =>
      pose proof (tD_varDef_fun _ _ _ Hvar _ H) as Heq; inversion Heq; subst end.
    eauto.
  - (* enum *)
    match goal with H : tD_enDef_one _ _ _ |- _ => inversion H; subst end.
    exfalso; eapply tD_varDef_enDef_excl; eassumption.
Qed.

Definition vnames (VL : list_Varname_t) : list Varname := map fst (unmake_list_Varname_t VL).

Lemma unmake_app_Varname_t : forall L M,
    unmake_list_Varname_t (app_list_Varname_t L M)
    = unmake_list_Varname_t L ++ unmake_list_Varname_t M.
Proof. induction L; simpl; intros; congruence. Qed.

Lemma V_t_list_lookup_in : forall VL V t5, V_t_list_lookup VL V t5 -> In V (vnames VL).
Proof.
  intros VL V t5 H; induction H; unfold vnames in *;
    rewrite !unmake_app_Varname_t, !map_app; apply in_or_app.
  - left. simpl. auto.
  - right. rewrite app_nil_r. exact IHV_t_list_lookup.
Qed.

(* The arms of a variant case, after erasure, are record patterns for T whose
   constructor column is the variant definition's. *)
Definition mk_arm (T : Tname) (p : Varname * nat * e) : pat :=
  pat_record T (fst (fst p)) (snd (fst p)) (snd p).

Lemma case_arms : forall tpats pats,
    ere_case_fold tpats pats ->
    forall tD G t5 T tal VL tl, pattyp_variant_fold tD G t5 T tal tpats VL tl ->
    exists arms, pats = make_list_pat (map (mk_arm T) arms)
              /\ map (fun p => fst (fst p)) arms = vnames VL.
Proof.
  intros tpats pats Hf; induction Hf as [ | tpat_ pat_ tpats pats Hp Hf IH ];
    intros tD G t5 T tal VL tl Ht; inversion Ht; subst.
  - exists nil; auto.
  - inversion Hp; subst.
    match goal with Ht' : pattyp_variant_fold _ _ _ _ _ tpats _ _ |- _ =>
      destruct (IH _ _ _ _ _ _ _ Ht') as [arms [Hp' Hv']] end.
    exists ((V_, x_, e5) :: arms); unfold mk_arm, vnames in *; simpl.
    split; [ rewrite Hp'; reflexivity | rewrite Hv'; reflexivity ].
Qed.

Lemma make_app_pat : forall xs ys,
    make_list_pat (xs ++ ys) = app_list_pat (make_list_pat xs) (make_list_pat ys).
Proof. induction xs; simpl; intros; congruence. Qed.

(* clean cons-form constructors for the variant-pattern lookup *)
Lemma app_nil_r_pat : forall L, app_list_pat L Nil_list_pat = L.
Proof. induction L; cbn; congruence. Qed.

Lemma plu_here : forall T V x e rest,
    pat_list_lookup (Cons_list_pat (pat_record T V x e) rest) T V x e.
Proof.
  intros. replace (Cons_list_pat (pat_record T V x e) rest)
    with (app_list_pat (Cons_list_pat (pat_record T V x e) Nil_list_pat) (app_list_pat rest Nil_list_pat))
    by (cbn; rewrite app_nil_r_pat; reflexivity).
  apply pat_list_lookup_here.
Qed.

Lemma plu_there : forall T V x e V' x' e' rest,
    V <> V' -> pat_list_lookup rest T V x e ->
    pat_list_lookup (Cons_list_pat (pat_record T V' x' e') rest) T V x e.
Proof.
  intros T V x e V' x' e' rest Hne Hl. replace (Cons_list_pat (pat_record T V' x' e') rest)
    with (app_list_pat (Cons_list_pat (pat_record T V' x' e') Nil_list_pat) (app_list_pat rest Nil_list_pat))
    by (cbn; rewrite app_nil_r_pat; reflexivity).
  apply pat_list_lookup_there; assumption.
Qed.

Lemma pat_list_lookup_total : forall T arms V,
    In V (map (fun p => fst (fst p)) arms) ->
    exists x e5, pat_list_lookup (make_list_pat (map (mk_arm T) arms)) T V x e5.
Proof.
  intros T arms; induction arms as [ | [[V0 x0] e0] arms IH ]; intros V Hin; simpl in Hin.
  - inversion Hin.
  - unfold mk_arm; simpl. destruct (string_dec V0 V) as [ -> | Hne ].
    + eexists; eexists. apply plu_here.
    + destruct Hin as [Hin | Hin]; [ symmetry in Hin; congruence | ].
      destruct (IH _ Hin) as [x [e5 Hl]]. eexists; eexists. apply plu_there; [ congruence | exact Hl ].
Qed.

(* ---- the head ---- *)

Ltac peel_arm :=
  match goal with Hf : ere_case_fold (Cons_list_tpat _ _) _ |- _ =>
    inversion Hf; subst; clear Hf;
    match goal with Hp : erase_pat _ _ |- _ => inversion Hp; subst; clear Hp end end.
Ltac peel_nil :=
  match goal with Hf : ere_case_fold Nil_list_tpat _ |- _ => inversion Hf; subst; clear Hf end.

Lemma eval_case_progress :
  forall te e (Her : erase_e te e) a L,
    e = exp_comp (lexp_case a L) ->
    forall tD (G : rG) t, tD_wf tD -> typing tD G te t ->
    forall E, env_ok tD E G ->
    forall K, exists st', step (state_eval e E K) st'.
Proof.
  intros te e Her.
  induction Her; intros a0 L0 He tD G t Hwf Htyp E Henv K; try discriminate.
  - inversion Htyp; subst.
    eapply IHHer; [ exact He | exact Hwf | | eapply env_ok_cons_k with (t5 := t_unit); [ eassumption | reflexivity | eassumption ] ]; simpl; eassumption.
  - inversion He; subst. inversion Htyp; subst.
    match goal with Hpt : pattern_typing _ _ _ _ _ |- _ => inversion Hpt; subst end;
    match goal with Hsub : typing _ _ (texp_comp (tlexp_atom _)) _,
                    Hersub : erase_e (texp_comp (tlexp_atom _)) (exp_comp (lexp_atom a0)) |- _ =>
      destruct (atom_valok _ _ _ _ _ _ Hersub Hsub Henv ltac:(discriminate) ltac:(split; discriminate)) as [v [Hae Hvok]] end.
    + (* unit *)
      peel_arm; peel_nil.
      pose proof (canon_unit _ _ Hvok); subst.
      eexists; eapply step_case_unit; exact Hae.
    + (* bool *)
      match goal with Hf : ere_case_fold _ _ |- _ => simpl in Hf end.
      peel_arm; peel_arm; peel_nil.
      destruct (canon_bool _ _ Hvok); subst.
      * eexists; eapply step_case_bool_t; exact Hae.
      * eexists; eapply step_case_bool_f; exact Hae.
    + (* variant *)
      match goal with Hvar : tD_varDef _ _ _ |- _ =>
        destruct (canon_variant _ _ _ _ _ _ Hwf Hvar Hvok) as [V [uv [t5 [Hveq Hlk]]]] end; subst.
      match goal with Hf : ere_case_fold _ _, Hpf : pattyp_variant_fold _ _ _ _ _ _ _ _ |- _ =>
        destruct (case_arms _ _ Hf _ _ _ _ _ _ _ Hpf) as [arms [Hpats Hvs]] end; subst.
      apply V_t_list_lookup_in in Hlk. rewrite <- Hvs in Hlk.
      destruct (pat_list_lookup_total T _ _ Hlk) as [x [e5 Hl]].
      eexists; eapply step_case_rec; eassumption.
    + (* option *)
      match goal with Hf : ere_case_fold _ _ |- _ => simpl in Hf end.
      peel_arm; peel_arm; peel_nil.
      destruct (canon_option _ _ _ Hvok) as [Hn | [uv Hs]]; subst.
      * eexists; eapply step_case_none; exact Hae.
      * eexists; eapply step_case_some; exact Hae.
    + (* list *)
      match goal with Hf : ere_case_fold _ _ |- _ => simpl in Hf end.
      peel_arm; peel_arm; peel_nil.
      destruct (canon_list _ _ _ Hvok) as [Hn | [uv1 [uv2 Hc]]]; subst.
      * eexists; eapply step_case_nil; exact Hae.
      * eexists; eapply step_case_cons; exact Hae.
Qed.

(* ===================================================================== *)
(* The eq-state.  Both operands share one type, so their canonical forms   *)
(* align (val_ok inversion on both, tD_wf killing the rec/variant/enum      *)
(* cross pairs); base types split on decidable equality, rows zip along    *)
(* the shared type row, maps split on length.                             *)
(* ===================================================================== *)
(* ---- decidable equality on constants ---- *)
Lemma eq_const : forall x y : const, {x = y} + {x <> y}.
Proof.
  decide equality;
    try solve [ apply eq_int64lit | apply eq_datelit | apply eq_timestamplit
              | apply eq_textlit | apply eq_partylit | apply eq_bigint
              | apply Z.eq_dec | apply string_dec | apply Nat.eq_dec ];
    decide equality;
    try solve [ apply eq_int64lit | apply eq_n | apply eq_bigint | apply Z.eq_dec | apply Nat.eq_dec ].
Qed.

(* ---- zipping two rows typed along ONE type row ---- *)
Lemma struct_rows_zip : forall tD R1 L ls1,
    val_ok_struct_mk_fold tD R1 L ls1 ->
    forall R2 ls2, val_ok_struct_mk_fold tD R2 L ls2 ->
    exists Z, R1 = make_list_label_updatevalue
                     (map_list_label_updatevalue_updatevalue (fun l uv uw => (l, uv)) Z)
           /\ R2 = make_list_label_updatevalue
                     (map_list_label_updatevalue_updatevalue (fun l uv uw => (l, uw)) Z).
Proof.
  intros tD R1 L ls1 H; induction H as [ tD | tD v_ t_ l_ R1 L ls1 Hv Hf IH ];
    intros R2 ls2 H2; inversion H2; subst.
  - exists Nil_list_label_updatevalue_updatevalue; auto.
  - match goal with Hf2 : val_ok_struct_mk_fold _ ?R2 L _ |- _ =>
      destruct (IH _ _ Hf2) as [Z [HZ1 HZ2]] end; subst.
    eexists (Cons_list_label_updatevalue_updatevalue l_ v_ _ Z); simpl; eauto.
Qed.

Lemma rec_rows_zip : forall tD tal R1 L,
    val_ok_rec_mk_fold tD tal R1 L ->
    forall tal2 R2, val_ok_rec_mk_fold tD tal2 R2 L ->
    exists Z, R1 = make_list_label_updatevalue
                     (map_list_label_updatevalue_updatevalue (fun l uv uw => (l, uv)) Z)
           /\ R2 = make_list_label_updatevalue
                     (map_list_label_updatevalue_updatevalue (fun l uv uw => (l, uw)) Z).
Proof.
  intros tD tal R1 L H; induction H as [ tD tal | tD tal v_ t_ l_ R1 L Hv Hf IH ];
    intros tal2 R2 H2; inversion H2; subst.
  - exists Nil_list_label_updatevalue_updatevalue; auto.
  - match goal with Hf2 : val_ok_rec_mk_fold _ _ ?R2 L |- _ =>
      destruct (IH _ _ Hf2) as [Z [HZ1 HZ2]] end; subst.
    eexists (Cons_list_label_updatevalue_updatevalue l_ v_ _ Z); simpl; eauto.
Qed.

(* map entries: two entry lists of equal length zip positionally *)
Lemma mapentries_zip : forall m1 m2,
    map_len m1 = map_len m2 ->
    exists Z, m1 = make_list_mapentry
                     (map_list_updatevalue_updatevalue_updatevalue_updatevalue
                        (fun uv uv' uw uw' => me_entry uv uv') Z)
           /\ m2 = make_list_mapentry
                     (map_list_updatevalue_updatevalue_updatevalue_updatevalue
                        (fun uv uv' uw uw' => me_entry uw uw') Z).
Proof.
  unfold map_len; induction m1 as [ | [a b] m1 IH ]; intros m2 Hlen; destruct m2 as [ | [c d] m2 ];
    simpl in Hlen; try discriminate.
  - exists Nil_list_updatevalue_updatevalue_updatevalue_updatevalue; auto.
  - destruct (IH m2 ltac:(congruence)) as [Z [HZ1 HZ2]]; subst.
    exists (Cons_list_updatevalue_updatevalue_updatevalue_updatevalue a b c d Z); auto.
Qed.

(* ---- the eq-state ---- *)
Ltac tD_excl :=
  exfalso;
  match goal with
  | Hr : tD_recDef ?tD ?T _, Hv : tD_varDef_one ?tD ?T _ _ _ |- _ =>
      inversion Hv; subst; eapply tD_recDef_varDef_excl; eassumption
  | Hr : tD_recDef ?tD ?T _, He : tD_enDef_one ?tD ?T _ |- _ =>
      inversion He; subst; eapply tD_recDef_enDef_excl; eassumption
  | Hv : tD_varDef_one ?tD ?T _ _ _, He : tD_enDef_one ?tD ?T _ |- _ =>
      inversion Hv; inversion He; subst; eapply tD_varDef_enDef_excl; eassumption
  end.

Ltac eq_dec_split dec c1 c2 rule_t rule_f :=
  destruct (dec c1 c2) as [Heq | Hne];
  [ inversion Heq; subst; eexists; eapply rule_t | eexists; eapply rule_f; exact Hne ].

Lemma eq_state_progress : forall tD v1 v2 t5 K, tD_wf tD -> tD_ok tD ->
    val_ok tD v1 t5 -> val_ok tD v2 t5 ->
    exists st', step (state_cmp (uval_value v1) (uval_value v2) K) st'.
Proof.
  intros tD v1 v2 t5 K Hwf Hsk Hv1 Hv2.
  revert v2 Hv2; induction Hv1; intros w Hw; inversion Hw; subst; try tD_excl;
  match goal with
  (* generalization: both sides are at forall al. t; instantiate the right one
     at the left one's rigid constant *)
  | IH : tD_wf _ -> tD_ok _ -> forall _, val_ok _ _ _ -> exists _, _ |- _ =>
      eapply IH; [ assumption | assumption | eapply val_ok_inst; [ exact Hsk | exact Hw | reflexivity ] ]
  (* constants *)
  | |- exists _, step (state_cmp (uval_value (val_const ?c1)) (uval_value (val_const ?c2)) _) _ =>
      eq_dec_split eq_const c1 c2 step_eq_const_t step_eq_const_f
  | |- exists _, step (state_cmp (uval_value (val_cid ?c1)) (uval_value (val_cid ?c2)) _) _ =>
      eq_dec_split eq_cid c1 c2 step_eq_cid_t step_eq_cid_f
  | |- exists _, step (state_cmp (uval_value (val_enum _ ?c1)) (uval_value (val_enum _ ?c2)) _) _ =>
      eq_dec_split eq_Ename c1 c2 step_eq_enum_t step_eq_enum_f
  | |- exists _, step (state_cmp (uval_value (val_typerep ?c1)) (uval_value (val_typerep ?c2)) _) _ =>
      eq_dec_split eq_Tname c1 c2 step_eq_typerep_t step_eq_typerep_f
  | |- exists _, step (state_cmp (uval_value (val_to_any ?c1 _)) (uval_value (val_to_any ?c2 _)) _) _ =>
      eq_dec_split eq_Tname c1 c2 step_eq_to_any step_eq_to_any_f
  | |- exists _, step (state_cmp (uval_value (val_to_any_exception ?c1 _)) (uval_value (val_to_any_exception ?c2 _)) _) _ =>
      eq_dec_split eq_Tname c1 c2 step_eq_to_any_exception step_eq_to_any_exception_f
  | |- exists _, step (state_cmp (uval_value (val_to_interface _ ?c1 _)) (uval_value (val_to_interface _ ?c2 _)) _) _ =>
      eq_dec_split eq_Tname c1 c2 step_eq_to_interface step_eq_to_interface_f
  | |- exists _, step (state_cmp (uval_value (val_variant _ ?c1 _)) (uval_value (val_variant _ ?c2 _)) _) _ =>
      eq_dec_split eq_Varname c1 c2 step_eq_variant step_eq_variant_f
  (* closures *)
  | |- exists _, step (state_cmp (uval_value (val_clo _ _ _)) (uval_value (val_clo _ _ _)) _) _ =>
      eexists; eapply step_eq_fun
  (* option / list *)
  | |- exists _, step (state_cmp (uval_value val_none) (uval_value val_none) _) _ => eexists; eapply step_eq_none_none
  | |- exists _, step (state_cmp (uval_value val_none) (uval_value (val_some _)) _) _ => eexists; eapply step_eq_none_some
  | |- exists _, step (state_cmp (uval_value (val_some _)) (uval_value val_none) _) _ => eexists; eapply step_eq_some_none
  | |- exists _, step (state_cmp (uval_value (val_some _)) (uval_value (val_some _)) _) _ => eexists; eapply step_eq_some_some
  | |- exists _, step (state_cmp (uval_value val_nil) (uval_value val_nil) _) _ => eexists; eapply step_eq_nil_nil
  | |- exists _, step (state_cmp (uval_value val_nil) (uval_value (val_cons _ _)) _) _ => eexists; eapply step_eq_nil_cons
  | |- exists _, step (state_cmp (uval_value (val_cons _ _)) (uval_value val_nil) _) _ => eexists; eapply step_eq_cons_nil
  | |- exists _, step (state_cmp (uval_value (val_cons _ _)) (uval_value (val_cons _ _)) _) _ => eexists; eapply step_eq_cons_cons
  (* rows *)
  | Hf1 : val_ok_struct_mk_fold _ ?R1 ?L _, Hf2 : val_ok_struct_mk_fold _ ?R2 ?L _
    |- exists _, step (state_cmp (uval_value (val_struct ?R1)) (uval_value (val_struct ?R2)) _) _ =>
      destruct (struct_rows_zip _ _ _ _ Hf1 _ _ Hf2) as [Z [HZ1 HZ2]]; subst;
      eexists; eapply step_eq_struct
  | Hr1 : tD_recDef ?tD ?T (recdef_record _ ?L1), Hr2 : tD_recDef ?tD ?T (recdef_record _ ?L2),
    Hf1 : val_ok_rec_mk_fold _ _ ?R1 ?L1, Hf2 : val_ok_rec_mk_fold _ _ ?R2 ?L2
    |- exists _, step (state_cmp (uval_value (val_rec _ ?R1)) (uval_value (val_rec _ ?R2)) _) _ =>
      pose proof (tD_recDef_fun _ _ _ Hr1 _ Hr2) as Hreq; inversion Hreq; subst;
      destruct (rec_rows_zip _ _ _ _ Hf1 _ _ Hf2) as [Z [HZ1 HZ2]]; subst;
      eexists; eapply step_eq_rec
  (* maps *)
  | |- exists _, step (state_cmp (uval_value (val_textmap ?m1)) (uval_value (val_textmap ?m2)) _) _ =>
      destruct (Nat.eq_dec (map_len m1) (map_len m2)) as [Hlen | Hlen];
      [ destruct (mapentries_zip _ _ Hlen) as [Z [HZ1 HZ2]]; subst; eexists; eapply step_eq_textmap
      | eexists; eapply step_eq_textmap_f; exact Hlen ]
  | |- exists _, step (state_cmp (uval_value (val_genmap ?m1)) (uval_value (val_genmap ?m2)) _) _ =>
      destruct (Nat.eq_dec (map_len m1) (map_len m2)) as [Hlen | Hlen];
      [ destruct (mapentries_zip _ _ Hlen) as [Z [HZ1 HZ2]]; subst; eexists; eapply step_eq_genmap
      | eexists; eapply step_eq_genmap_f; exact Hlen ]
  end.
Qed.

(* A plain value typed as a uv is typed as a value (uv_ok_value, through any
   uv_ok_gen wrappers, which val_ok_gen absorbs). *)
Lemma uv_ok_value_inv : forall tD uv t, uv_ok tD uv t ->
  forall v, uv = uval_value v -> val_ok tD v t.
Proof.
  intros tD uv t H; induction H; intros v0 Heq; try discriminate.
  - inversion Heq; subst; assumption.
  - eapply val_ok_gen;
      [ match goal with IH : forall _, _ = _ -> val_ok _ _ _ |- _ => apply IH; assumption end
      | assumption ].
Qed.

(* The eq-state over update values: a suspended operand on either side throws
   (equality_on_updates); two values reduce to eq_state_progress. *)
Lemma eq_state_progress_uv : forall tD uv1 uv2 t5 K, tD_wf tD -> tD_ok tD ->
    uv_ok tD uv1 t5 -> uv_ok tD uv2 t5 ->
    exists st', step (state_cmp uv1 uv2 K) st'.
Proof.
  intros tD uv1 uv2 t5 K Hwf Hsk H1 H2.
  destruct uv1 as [v1 | | | ];
    [ | eexists; apply step_eq_susp_pure_l | eexists; apply step_eq_susp_embed_l
      | eexists; apply step_eq_susp_uq_l ].
  destruct uv2 as [v2 | | | ];
    [ | eexists; apply step_eq_susp_pure_r | eexists; apply step_eq_susp_embed_r
      | eexists; apply step_eq_susp_uq_r ].
  eapply eq_state_progress with (t5 := t5);
    [ eassumption | eassumption
    | eapply uv_ok_value_inv; [ exact H1 | reflexivity ]
    | eapply uv_ok_value_inv; [ exact H2 | reflexivity ] ].
Qed.

(* bind: the atom has type Update t, so it is a variable (no other atom types
   there) holding a uv that uv_ok pins to pure / embed_expr / an update
   question -- a value at an Update type is impossible -- each with its rule. *)
Lemma val_ok_not_update : forall tD v t', val_ok tD v (t_tapp t_update t') -> False.
Proof. intros tD v t' H; inversion H. Qed.

Lemma sub_aeval_update : forall tD (G : rG) E ta a t5,
  erase_e (texp_comp (tlexp_atom ta)) (exp_comp (lexp_atom a)) ->
  typing tD G (texp_comp (tlexp_atom ta)) (t_tapp t_update t5) ->
  env_ok tD E G ->
  exists uv, aeval E a uv /\ uv_ok tD uv (⟦G⟧ (t_tapp t_update t5)).
Proof.
  intros tD G E ta a t5 Her Htyp Henv.
  inversion Htyp; subst; inversion Her; subst.
  match goal with Hb : bind _ _ _ |- _ =>
    destruct (env_ok_uvok _ _ _ Henv _ _ Hb) as [uv [Hl Huv]] end.
  eexists; split; [ apply ae_var; exact Hl | exact Huv ].
Qed.

Lemma eval_bind_progress :
  forall te e (Her : erase_e te e) x a e2,
    e = exp_comp (lexp_update_expr (update_bind x a e2)) ->
    forall tD (G : rG) t, typing tD G te t ->
    forall E, env_ok tD E G ->
    forall K, exists st', step (state_eval e E K) st'.
Proof.
  intros te e Her.
  induction Her; intros x0 a0 e0 He tD G t Htyp E Henv K; try discriminate.
  - inversion Htyp; subst.
    eapply IHHer; [ exact He | | eapply env_ok_cons_k with (t5 := t_unit); [ eassumption | reflexivity | eassumption ] ]; simpl; eassumption.
  - inversion He; subst. inversion Htyp; subst.
    match goal with Hsub : typing _ _ (texp_comp (tlexp_atom _)) (t_tapp t_update _),
                    Hersub : erase_e (texp_comp (tlexp_atom _)) (exp_comp (lexp_atom a0)) |- _ =>
      destruct (sub_aeval_update _ _ _ _ _ _ Hersub Hsub Henv) as [uv [Hae Huv]] end.
    destruct uv as [v | uv' | e' | uq ].
    + exfalso; inversion Huv; subst; eapply val_ok_not_update; eassumption.
    + eexists; eapply step_bind_pure; exact Hae.
    + eexists; eapply step_bind_embed_expr; exact Hae.
    + eexists; eapply step_bind; exact Hae.
Qed.

(* ===================================================================== *)
(* PROGRESS.                                                              *)
(* ===================================================================== *)

Theorem progress : forall tD st5, tD_wf tD -> tD_ok tD ->
    state_ok tD st5 -> is_answer st5 \/ exists st', step st5 st'.
Proof.
  intros tD st5 Hwf Hsk Hok.
  destruct st5 as [e E K | uv1 uv2 K | uv K | dv K | err K].
  - (* state_eval: per head *)
    right. inversion Hok; subst.
    destruct e as [le | x le e'].
    + (* exp_comp le *)
      destruct le;
        try match goal with |- context [lexp_update_expr ?u] => destruct u end;
        try match goal with |- context [lexp_interface_expr ?i] => destruct i end;
        match goal with
        | |- exists _, step (state_eval (exp_comp (lexp_atom _)) _ _) _ =>
            eapply eval_atom_progress; eauto
        | |- exists _, step (state_eval (exp_comp (lexp_toplevel _)) _ _) _ =>
            eexists; apply step_toplevel
        | |- exists _, step (state_eval (exp_comp (lexp_builtin _)) _ _) _ =>
            eexists; apply step_builtin
        | |- exists _, step (state_eval (exp_comp (lexp_enum _ _)) _ _) _ =>
            eexists; apply step_enum
        | |- exists _, step (state_eval (exp_comp (lexp_typerep _)) _ _) _ =>
            eexists; apply step_typerep
        | |- exists _, step (state_eval (exp_comp (lexp_variant _ _ _)) _ _) _ =>
            eapply eval_variant_progress;
              [ eassumption | reflexivity | eassumption | eassumption ]
        | |- exists _, step (state_eval (exp_comp (lexp_some _)) _ _) _ =>
            eapply eval_some_progress;
              [ eassumption | reflexivity | eassumption | eassumption ]
        | |- exists _, step (state_eval (exp_comp (lexp_cons _ _)) _ _) _ =>
            eapply eval_cons_progress;
              [ eassumption | reflexivity | eassumption | eassumption ]
        | |- exists _, step (state_eval (exp_comp (lexp_struct_mk _)) _ _) _ =>
            eapply eval_struct_mk_progress;
              [ eassumption | reflexivity | eassumption | eassumption ]
        | |- exists _, step (state_eval (exp_comp (lexp_rec_mk _ _)) _ _) _ =>
            eapply eval_rec_mk_progress;
              [ eassumption | reflexivity | eassumption | eassumption ]
        | |- exists _, step (state_eval (exp_comp (lexp_textmap _)) _ _) _ =>
            eapply eval_textmap_progress;
              [ eassumption | reflexivity | eassumption | eassumption ]
        | |- exists _, step (state_eval (exp_comp (lexp_genmap _)) _ _) _ =>
            eapply eval_genmap_progress;
              [ eassumption | reflexivity | eassumption | eassumption ]
        | |- exists _, step (state_eval (exp_comp (lexp_to_any _ _)) _ _) _ =>
            eapply eval_to_any_progress;
              [ eassumption | reflexivity | eassumption | eassumption ]
        | |- exists _, step (state_eval (exp_comp (lexp_to_any_exception _ _)) _ _) _ =>
            eapply eval_to_any_exception_progress;
              [ eassumption | reflexivity | eassumption | eassumption ]
        | |- exists _, step (state_eval (exp_comp (lexp_equality _ _)) _ _) _ =>
            eapply eval_equality_progress;
              [ eassumption | reflexivity | eassumption | eassumption ]
        | |- exists _, step (state_eval (exp_comp (lexp_from_any _ _)) _ _) _ =>
            eapply eval_from_any_progress;
              [ eassumption | reflexivity | eassumption | eassumption ]
        | |- exists _, step (state_eval (exp_comp (lexp_from_any_exception _ _)) _ _) _ =>
            eapply eval_from_any_exception_progress;
              [ eassumption | reflexivity | eassumption | eassumption ]
        | |- exists _, step (state_eval (exp_comp (lexp_throw _ _)) _ _) _ =>
            eapply eval_throw_progress;
              [ eassumption | reflexivity | eassumption | eassumption ]
        | |- exists _, step (state_eval (exp_comp (lexp_interface_expr (iexpr_from_interface _ _ _))) _ _) _ =>
            eapply eval_from_interface_progress;
              [ eassumption | reflexivity | eassumption | eassumption ]
        | |- exists _, step (state_eval (exp_comp (lexp_interface_expr (iexpr_to_required_interface _ _ _))) _ _) _ =>
            eapply eval_to_required_interface_progress;
              [ eassumption | reflexivity | eassumption | eassumption ]
        | |- exists _, step (state_eval (exp_comp (lexp_interface_expr (iexpr_view_interface _ _))) _ _) _ =>
            eapply eval_view_interface_progress;
              [ eassumption | reflexivity | eassumption | eassumption ]
        | |- exists _, step (state_eval (exp_comp (lexp_interface_expr (iexpr_call_interface _ _ _))) _ _) _ =>
            eapply eval_call_interface_progress;
              [ eassumption | reflexivity | eassumption | eassumption ]
        | |- exists _, step (state_eval (exp_comp (lexp_interface_expr (iexpr_interface_signatory _ _))) _ _) _ =>
            eapply eval_interface_signatory_progress;
              [ eassumption | reflexivity | eassumption | eassumption ]
        | |- exists _, step (state_eval (exp_comp (lexp_interface_expr (iexpr_interface_observer _ _))) _ _) _ =>
            eapply eval_interface_observer_progress;
              [ eassumption | reflexivity | eassumption | eassumption ]
        | |- exists _, step (state_eval (exp_comp (lexp_interface_expr (iexpr_interface_typerep _ _))) _ _) _ =>
            eapply eval_interface_typerep_progress;
              [ eassumption | reflexivity | eassumption | eassumption ]
        | |- exists _, step (state_eval (exp_comp (lexp_interface_expr (iexpr_unsafe_from_interface _ _ _ _))) _ _) _ =>
            eapply eval_unsafe_from_interface_progress;
              [ eassumption | reflexivity | eassumption | eassumption ]
        | |- exists _, step (state_eval (exp_comp (lexp_interface_expr (iexpr_from_required_interface _ _ _))) _ _) _ =>
            eapply eval_from_required_interface_progress;
              [ eassumption | reflexivity | eassumption | eassumption ]
        | |- exists _, step (state_eval (exp_comp (lexp_interface_expr (iexpr_unsafe_from_required_interface _ _ _ _))) _ _) _ =>
            eapply eval_unsafe_from_required_interface_progress;
              [ eassumption | reflexivity | eassumption | eassumption ]
        | |- exists _, step (state_eval (exp_comp (lexp_update_expr (update_try_catch _ _ _))) _ _) _ =>
            eapply eval_try_catch_progress;
              [ eassumption | reflexivity | eassumption | eassumption ]
        | |- exists _, step (state_eval (exp_comp (lexp_update_expr (update_pure _))) _ _) _ =>
            eapply eval_pure_progress;
              [ eassumption | reflexivity | eassumption | eassumption ]
        | |- exists _, step (state_eval (exp_comp (lexp_update_expr (update_create _ _))) _ _) _ =>
            eapply eval_create_progress;
              [ eassumption | reflexivity | eassumption | eassumption ]
        | |- exists _, step (state_eval (exp_comp (lexp_update_expr (update_create_interface _ _))) _ _) _ =>
            eapply eval_create_interface_progress;
              [ eassumption | reflexivity | eassumption | eassumption ]
        | |- exists _, step (state_eval (exp_comp (lexp_update_expr (update_fetch_by_key _ _))) _ _) _ =>
            eapply eval_fetch_by_key_progress;
              [ eassumption | reflexivity | eassumption | eassumption ]
        | |- exists _, step (state_eval (exp_comp (lexp_update_expr (update_lookup_n_by_key _ _ _))) _ _) _ =>
            eapply eval_lookup_n_by_key_progress;
              [ eassumption | reflexivity | eassumption | eassumption ]
        | |- exists _, step (state_eval (exp_comp (lexp_update_expr (update_fetch _ _))) _ _) _ =>
            eapply eval_fetch_progress;
              [ eassumption | reflexivity | eassumption | eassumption ]
        | |- exists _, step (state_eval (exp_comp (lexp_update_expr (update_exercise_by_key _ _ _ _))) _ _) _ =>
            eapply eval_exercise_by_key_progress;
              [ eassumption | reflexivity | eassumption | eassumption ]
        | |- exists _, step (state_eval (exp_comp (lexp_update_expr (update_exercise _ _ _ _))) _ _) _ =>
            eapply eval_exercise_progress;
              [ eassumption | reflexivity | eassumption | eassumption ]
        | |- exists _, step (state_eval (exp_comp (lexp_update_expr (update_fetch_interface _ _))) _ _) _ =>
            eapply eval_fetch_interface_progress;
              [ eassumption | reflexivity | eassumption | eassumption ]
        | |- exists _, step (state_eval (exp_comp (lexp_update_expr (update_exercise_interface _ _ _ _ _))) _ _) _ =>
            eapply eval_exercise_interface_progress;
              [ eassumption | reflexivity | eassumption | eassumption ]
        | |- exists _, step (state_eval (exp_comp (lexp_struct_proj _ _)) _ _) _ =>
            eapply eval_struct_proj_progress;
              [ eassumption | reflexivity | eassumption | eassumption ]
        | |- exists _, step (state_eval (exp_comp (lexp_rec_proj _ _ _)) _ _) _ =>
            eapply eval_rec_proj_progress;
              [ eassumption | reflexivity | exact Hwf | eassumption | eassumption ]
        | |- exists _, step (state_eval (exp_comp (lexp_struct_update _ _ _)) _ _) _ =>
            eapply eval_struct_update_progress;
              [ eassumption | reflexivity | eassumption | eassumption ]
        | |- exists _, step (state_eval (exp_comp (lexp_rec_update _ _ _ _)) _ _) _ =>
            eapply eval_rec_update_progress;
              [ eassumption | reflexivity | exact Hwf | eassumption | eassumption ]
        | |- exists _, step (state_eval (exp_comp (lexp_interface_expr (iexpr_to_interface _ _ _))) _ _) _ =>
            eapply eval_to_interface_progress;
              [ eassumption | reflexivity | eassumption | eassumption ]
        | |- exists _, step (state_eval (exp_comp (lexp_app _ _)) _ _) _ =>
            eapply eval_app_progress;
              [ eassumption | reflexivity | eassumption | eassumption ]
        | |- exists _, step (state_eval (exp_comp (lexp_case _ _)) _ _) _ =>
            eapply eval_case_progress;
              [ eassumption | reflexivity | exact Hwf | eassumption | eassumption ]
        | |- exists _, step (state_eval (exp_comp (lexp_update_expr (update_bind _ _ _))) _ _) _ =>
            eapply eval_bind_progress;
              [ eassumption | reflexivity | eassumption | eassumption ]
        | |- exists _, step (state_eval (exp_comp (lexp_update_expr (update_embed_expr _))) _ _) _ =>
            eexists; eapply step_embed_expr
        | |- exists _, step (state_eval (exp_comp (lexp_update_expr update_get_time)) _ _) _ =>
            eexists; eapply step_get_time
        end.
    + (* exp_let: always steps *)
      eexists. apply step_let.
  - (* state_cmp: canonical forms align on the shared type *)
    right. inversion Hok; subst. eapply eq_state_progress_uv; eassumption.
  - (* state_ret *)
    destruct (ret_progress_full _ _ _ Hok) as [Hfin | Hstep].
    + left. left. exact Hfin.
    + right. exact Hstep.
  - (* state_ask: every ask is an answer *)
    left. right. left. exists dv, K. reflexivity.
  - (* state_throw *)
    apply (throw_progress _ _ _ Hok).
Qed.

(* ===================================================================== *)
(* PRESERVATION -- infrastructure.                                        *)
(* ===================================================================== *)

(* A variable's binding type and its env value agree. *)
Lemma env_ok_lookup_typed : forall tD E (G : rG), env_ok tD E G ->
  forall x t uv, bind G x t -> ELookup E x uv -> uv_ok tD uv (⟦G⟧ t).
Proof.
  intros tD E G H; induction H; intros x0 t0 uv0 Hb Hl.
  - inversion Hb.
  - inversion Hb; subst; inversion Hl; subst; try congruence; eauto.
  - simpl in Hb; inversion Hb; subst; simpl; inst_inert; eauto.
  - simpl in Hb; inversion Hb; subst; simpl.
    first [ match goal with Ha : tsubst_t _ (t_tvar _) = _, Hc : ftv_t _ = nil |- _ =>
              rewrite (inst_again_inert _ _ _ Ha Hc) end
          | match goal with Hc : ftv_t (tsubst_t _ (t_tvar _)) = nil |- _ =>
              rewrite (inst_again_inert _ _ _ eq_refl Hc) end ]; eauto.
  - simpl in Hb; simpl; inst_inert; eauto.
Qed.

Lemma typ_clos_fold_types : forall tD G tl xtl,
    typ_clos_fold tD G tl xtl -> tl = make_list_t (map_list_nat_t (fun x t => t) xtl).
Proof. intros tD G tl xtl H; induction H; simpl; congruence. Qed.

Ltac eq_te := match goal with H : texp_comp (tlexp_atom _) = texp_comp (tlexp_atom _) |- _ => inversion H; subst; clear H end.
Ltac eq_a  := match goal with H : exp_comp (lexp_atom _) = exp_comp (lexp_atom _) |- _ => inversion H; subst; clear H end.
Ltac inv_ae := match goal with H : aeval _ _ _ |- _ => inversion H; subst; clear H end.

(* Atom evaluation preserves typing; closure capture realizes the closure's
   context.  Mutual on erasure, as aeval_closeval_prog. *)
Lemma aeval_closeval_pres :
  (forall te e (H: erase_e te e),
     forall ta a, te = texp_comp (tlexp_atom ta) -> e = exp_comp (lexp_atom a) ->
     forall tD (G : rG) t, tD_ok tD -> typing tD G te t ->
     forall E, env_ok tD E G ->
     forall uv, aeval E a uv -> uv_ok tD uv (⟦G⟧ t))
  /\
  (forall tC C (H: erase_C tC C),
     forall tD (G : rG), tD_ok tD -> closenv_ok tD G tC ->
     forall E, env_ok tD E G ->
     forall E', closeval E C E' -> env_ok tD E' (realize G tC)).
Proof.
  apply erase_e_C_mut; intros; try discriminate.
  - (* const *) eq_te; eq_a. inv_typ; inv_ae; apply uv_ok_value; constructor.
  - (* var *) eq_te; eq_a. inv_typ; inv_ae.
    eapply env_ok_lookup_typed; eassumption.
  - (* cid *) eq_te; eq_a. inv_typ; inv_ae. apply uv_ok_value; constructor; assumption.
  - (* clos *) eq_te; eq_a. inv_typ; inv_ae.
    match goal with
    | [ Hsk : tD_ok _, Hc : closenv_ok _ _ _, He : env_ok _ _ _, Hce : closeval _ _ _,
        IH : forall _ _, tD_ok _ -> closenv_ok _ _ _ -> forall _, env_ok _ _ _ ->
             forall _, closeval _ _ _ -> env_ok _ _ _ |- _ ] =>
        pose proof (IH _ _ Hsk Hc _ He _ Hce) as Henv' end.
    match goal with Hf : typ_clos_fold _ _ _ _ |- _ =>
      pose proof (typ_clos_fold_types _ _ _ _ Hf); subst end.
    (* the body's source context is the realized closure context's source *)
    match goal with He : env_ok _ _ ?g, Hg : closegam ?tc _, Hc : closenv_ok _ _ ?tc |- _ =>
      rewrite <- (realize_ctx _ _ Hg g) in *;
      rewrite <- (realize_tsubst g tc (kinds_realized_of _ _ _ _ He Hc)) end.
    apply uv_ok_value. eapply val_ok_clo; try eassumption.
    (* the closure's source type is constant-free: regularity at the outer context *)
    match goal with Ht : typing _ (rctx_ctx ?g) (texp_comp (tlexp_atom (tatom_clos _ _ _))) _, He : env_ok _ _ ?g |- _ =>
      eapply typing_fsk; [ exact Ht | eapply env_ok_src_fsk; exact He | assumption ] end.
  - (* none *) eq_te; eq_a. inv_typ; inv_ae; apply uv_ok_value; constructor.
  - (* nil *) eq_te; eq_a. inv_typ; inv_ae; apply uv_ok_value; constructor.
  - (* erc_nil: the base of the closure's context is the outer instantiations *)
    match goal with Hce : closeval _ _ _ |- _ => inversion Hce; subst end.
    unfold realize; simpl. eapply env_ok_insts; eassumption.
  - (* erc_cons *)
    match goal with Hc : closenv_ok _ _ (tclos_cons _ _ _ _) |- _ => inversion Hc; subst end.
    match goal with Hce : closeval _ (clos_cons _ _ _) _ |- _ => inversion Hce; subst end.
    unfold realize; simpl. constructor.
    + match goal with
      | [ Hsk : tD_ok _, Hc : closenv_ok _ _ ?tc, He : env_ok _ _ _, Hce : closeval _ _ _,
          IH : forall _ _, tD_ok _ -> closenv_ok _ _ ?tc -> _ |- _ ] =>
          exact (IH _ _ Hsk Hc _ He _ Hce) end.
    + (* the captured binding's source type is constant-free: it types an atom *)
      match goal with
      | [ Hsk : tD_ok _, Ht : typing _ _ (texp_comp (tlexp_atom _)) _, He : env_ok _ _ _ |- _ ] =>
          eapply typing_fsk; [ exact Ht | eapply env_ok_src_fsk; exact He | exact Hsk ] end.
    + match goal with
      | [ Hsk : tD_ok _, Ht : typing _ _ (texp_comp (tlexp_atom _)) _, He : env_ok _ _ ?g, Hae : aeval _ _ _,
          Hc : closenv_ok _ _ ?tc, IHc : forall _ _, tD_ok _ -> closenv_ok _ _ ?tc -> _,
          IH : forall ta a, texp_comp (tlexp_atom _) = texp_comp (tlexp_atom ta) -> _ |- _ ] =>
          rewrite (rctx_of_tC_tsubst _ _ (proj1 (kinds_realized_insts _ _) (kinds_realized_of _ _ _ _ He Hc))),
                  rctx_insts_sub;
          exact (IH _ _ eq_refl eq_refl _ _ _ Hsk Ht _ He _ Hae) end.
  - (* erc_kind: the realized context gains the type-variable entry *)
    match goal with Hc : closenv_ok _ _ (tclos_kind _ _ _) |- _ => inversion Hc; subst end.
    unfold realize; simpl.
    match goal with
    | [ Hsk : tD_ok _, Hc : closenv_ok _ _ ?tc, He : env_ok _ _ _, Hce : closeval _ _ _, Hkb : kbind _ _ _,
        IH : forall _ _, tD_ok _ -> closenv_ok _ _ ?tc -> _ |- _ ] =>
        pose proof (env_ok_kdom _ _ _ He _ _ Hkb) as Hdom;
        apply env_ok_cons_k_again;
        [ exact (IH _ _ Hsk Hc _ He _ Hce)
        | rewrite (rctx_of_tC_tsubst _ _ (proj1 (kinds_realized_insts _ _) (kinds_realized_of _ _ _ _ He Hc)));
          apply inst_of_eq; rewrite rctx_insts_sub; exact Hdom
        | apply inst_of_closed; rewrite rctx_insts_sub; eapply env_ok_range_closed; exact He ] end.
Qed.

Lemma aeval_pres : forall tD (G : rG) E ta a t uv, tD_ok tD ->
    erase_e (texp_comp (tlexp_atom ta)) (exp_comp (lexp_atom a)) ->
    typing tD G (texp_comp (tlexp_atom ta)) t -> env_ok tD E G ->
    aeval E a uv -> uv_ok tD uv (⟦G⟧ t).
Proof.
  intros; destruct aeval_closeval_pres as [Pe _]; eapply Pe; eauto.
Qed.

(* ===================================================================== *)
(* PRESERVATION -- eval states.                                           *)
(* ===================================================================== *)

(* A payload returning into a continuation that accepts its type is a typed
   state: a value into any frame; a suspended payload only into halt / let /
   bind, the frames that bind or return it -- kapp and keq consume an arrow /
   Bool, at which no payload is suspended. *)
Lemma ret_ok : forall tD uv T K t',
    uv_ok tD uv T -> kont_ok tD K T t' -> state_ok tD (state_ret uv K).
Proof.
  intros tD uv T K t' Hu Hk.
  destruct uv as [ v | | | ];
    [ eapply state_ok_ret_val; [ eapply uv_ok_value_inv; [ exact Hu | reflexivity ] | exact Hk ] | .. ].
  all: destruct K; try solve [ inversion Hk ];
    match goal with
    | |- state_ok _ (state_ret _ kont_halt) => eapply state_ok_ret_susp_halt; exact Hu
    | |- state_ok _ (state_ret _ (kont_klet _ _ _ _)) => eapply state_ok_ret_susp_klet; eassumption
    | |- state_ok _ (state_ret _ (kont_kbind _ _ _ _)) => eapply state_ok_ret_susp_kbind; eassumption
    | |- state_ok _ (state_ret _ (kont_krunbind _ _ _ _)) => eapply state_ok_ret_susp_krunbind; eassumption
    | |- state_ok _ (state_ret _ (kont_kcatch1 _ _ _ _)) => eapply state_ok_ret_susp_kcatch1; eassumption
    | |- state_ok _ (state_ret _ (kont_ktrycatch _ _ _ _ _)) =>
        inversion Hk; subst;
        destruct (uv_ok_nonupd _ _ _ Hu ltac:(split; discriminate)) as [w [Hw _]]; discriminate
    | |- state_ok _ (state_ret _ (kont_kcatch2 _ _ _ _ _ _)) =>
        inversion Hk; subst;
        destruct (uv_ok_nonupd _ _ _ Hu ltac:(split; discriminate)) as [w [Hw _]]; discriminate
    | |- state_ok _ (state_ret _ (kont_kcatching _ _ _)) =>
        inversion Hk; subst;
        destruct (uv_ok_nonupd _ _ _ Hu ltac:(split; discriminate)) as [w [Hw _]]; discriminate
    | |- state_ok _ (state_ret _ (kont_kapp _ _)) =>
        apply kont_kapp_arr in Hk as (ts & t'' & ->);
        destruct (uv_ok_nonupd _ _ _ Hu ltac:(split; discriminate)) as [w [Hw _]]; discriminate
    | |- state_ok _ (state_ret _ (kont_keq _ _ _)) =>
        apply kont_keq_bool in Hk as ->;
        destruct (uv_ok_nonupd _ _ _ Hu ltac:(split; discriminate)) as [w [Hw _]]; discriminate
    end.
Qed.

(* An atom head steps to a return of its evaluation, typed by aeval_pres. *)
Ltac atom_pres :=
  match goal with Hstep : step _ _ |- _ => inversion Hstep; subst end;
  eapply ret_ok; [ eapply aeval_pres; [ eassumption | econstructor; eassumption | eassumption | eassumption | eassumption ]
                 | eassumption ].

(* The payload of a sub-atom, typed at the realized type of its typing: bound
   to the goal's uv, so several atoms in one rule cannot be confused. *)
Ltac atom_arg Hsk Henv :=
  match goal with
  | [ Hae : aeval _ ?a ?uv, Hera : erase_e (texp_comp (tlexp_atom ?ta)) (exp_comp (lexp_atom ?a)),
      Hta : typing _ _ (texp_comp (tlexp_atom ?ta)) _ |- uv_ok _ ?uv _ ] =>
      exact (aeval_pres _ _ _ _ _ _ _ Hsk Hera Hta Henv Hae)
  end.
(* Same for a sub-atom the machine evaluated to a VALUE: pose its val_ok. *)
Ltac payload_val Hsk Henv :=
  match goal with
  | [ Hae : aeval _ ?a (uval_value ?v), Hera : erase_e (texp_comp (tlexp_atom ?ta)) (exp_comp (lexp_atom ?a)),
      Hta : typing _ _ (texp_comp (tlexp_atom ?ta)) _ |- _ ] =>
      pose proof (uv_ok_value_inv _ _ _ (aeval_pres _ _ _ _ _ _ _ Hsk Hera Hta Henv Hae) _ eq_refl) as Hv;
      simpl in Hv
  end.

(* Builder folds: the erasure fold, the typing fold and the machine fold walk one
   row in lockstep, so the built row is typed entry by entry at the realized
   types (mirrors the *_fold_progress lemmas). *)
Lemma struct_mk_fold_pres : forall lta la, ere_struct_mk_fold lta la ->
    forall tD (G : rG) L ls, tD_ok tD -> typ_struct_mk_fold tD G lta L ls ->
    forall E, env_ok tD E G ->
    forall luv, step_struct_mk_fold E la luv ->
    val_ok_struct_mk_fold tD luv (tsubst_label_t_list (rctx_sub G) L) ls.
Proof.
  intros lta la Hf; induction Hf as [ | ta_ a_ l_ lta la Her Hf IH ];
    intros tD G L ls Hsk Ht E Henv luv Hs; inversion Ht; subst; inversion Hs; subst; simpl.
  - constructor.
  - constructor; [ eapply aeval_pres; eassumption | eapply IH; eassumption ].
Qed.

Lemma textmap_fold_pres : forall lta la, ere_textmap_fold lta la ->
    forall tD (G : rG) t5, tD_ok tD -> typ_textmap_fold tD G t5 lta ->
    forall E, env_ok tD E G ->
    forall lme, step_textmap_fold E la lme ->
    val_ok_textmap_fold tD (⟦G⟧ t5) lme.
Proof.
  intros lta la Hf; induction Hf as [ | ta_ a_ s_ lta la Her Hf IH ];
    intros tD G t5 Hsk Ht E Henv lme Hs; inversion Ht; subst; inversion Hs; subst.
  - constructor.
  - constructor; [ | eapply IH; eassumption ].
    constructor; [ apply uv_ok_value; constructor | eapply aeval_pres; eassumption ].
Qed.

Lemma genmap_fold_pres : forall lta la, ere_genmap_fold lta la ->
    forall tD (G : rG) t1 t2, tD_ok tD -> typ_genmap_fold tD G t1 t2 lta ->
    forall E, env_ok tD E G ->
    forall lme, step_genmap_fold E la lme ->
    val_ok_genmap_fold tD (⟦G⟧ t1) (⟦G⟧ t2) lme.
Proof.
  intros lta la Hf; induction Hf as [ | ta_ ta'_ a_ a'_ lta la Hee Hf IH ];
    intros tD G t1 t2 Hsk Ht E Henv lme Hs; inversion Ht; subst; inversion Hs; subst.
  - constructor.
  - constructor; [ | eapply IH; eassumption ].
    inversion Hee; subst.
    match goal with Hge : genmap_entry _ _ _ _ _ _ |- _ => inversion Hge; subst end.
    match goal with Hgv : genmap_eval_entry _ _ _ _ _ |- _ => inversion Hgv; subst end.
    constructor; atom_arg Hsk Henv.
Qed.

(* A case binder takes the payload at the scrutinee's type; that type is
   constant-free by source regularity (typing_fsk at the realized context). *)
Ltac scrut_fsk Hsk Henv :=
  match goal with Hs : typing _ (rctx_ctx ?G) (texp_comp (tlexp_atom _)) ?T |- fsk_t _ = nil =>
    let H := fresh "Hfsk" in
    assert (H : fsk_t T = nil) by (eapply typing_fsk; [ exact Hs | eapply env_ok_src_fsk; exact Henv | exact Hsk ]);
    simpl in H; simpl; exact H
  end.

Lemma app_list_t_nil_r : forall l, app_list_t l Nil_list_t = l.
Proof. induction l; simpl; congruence. Qed.

(* Application: the argument row is typed entry by entry into the kapp frame
   (an argument may be a suspended computation -- uv_ok, like the frame). *)
Lemma app_fold_pres : forall lta la, ere_app_fold lta la ->
    forall tD (G : rG) lt, tD_ok tD -> typ_app_fold tD G lta lt ->
    forall E, env_ok tD E G ->
    forall xs luv, step_app_kapp_fold E xs la luv ->
    kont_ok_kapp_fold tD luv (tsubst_t_list (rctx_sub G) lt).
Proof.
  intros lta la Hf; induction Hf as [ | ta_ a_ lta la Her Hf IH ];
    intros tD G lt Hsk Ht E Henv xs luv Hs; inversion Ht; subst; inversion Hs; subst; simpl.
  - constructor.
  - constructor; [ eapply aeval_pres; eassumption | eapply IH; eassumption ].
Qed.

(* step over a rec_mk field row is the struct one (structurally identical). *)
Lemma step_rec_fold_to_struct : forall E la luv,
    step_rec_mk_fold E la luv -> step_struct_mk_fold E la luv.
Proof. intros E la luv H; induction H; constructor; assumption. Qed.

(* typ_rec_mk_fold's split lists (params / args / substitution) merge into one row. *)
Lemma rec_mk_fold_merge : forall tD (G : rG) LF al_k_list t_list t_al_list,
    typ_rec_mk_fold tD G LF al_k_list t_list t_al_list ->
    exists TAK,
      al_k_list = make_list_typaram_k (map_list_t_nat_k (fun t_ al_ k_ => (al_, k_)) TAK)
      /\ t_list = make_list_t (map_list_t_nat_k (fun t_ al_ k_ => t_) TAK)
      /\ t_al_list = make_list_tsub (map_list_t_nat_k (fun t_ al_ k_ => tsub_mk t_ al_) TAK).
Proof.
  intros tD G LF al_k_list t_list t_al_list H; induction H.
  - exists Nil_list_t_nat_k; simpl; auto.
  - destruct IHtyp_rec_mk_fold as [TAK [H1 [H2 H3]]].
    exists (Cons_list_t_nat_k t_ al_ k_ TAK); simpl; subst; auto.
Qed.

(* The field-type column's bound variables, read off the label row or the raw
   type column, agree. *)
Lemma btv_col_bridge : forall LF,
    btv_label_t_list (make_list_label_t (map_list_label_ta_t_t (fun l ta t t' => (l, t)) LF))
    = btv_t_list (make_list_t (map_list_label_ta_t_t (fun l ta t t' => t) LF)).
Proof. induction LF; simpl; congruence. Qed.

(* A struct value fold at the row (mk_sub TAK)-substituted from L0 is a record
   value fold at L0 with that substitution. *)
Lemma struct_to_rec_fold : forall tD R Lp ls, val_ok_struct_mk_fold tD R Lp ls ->
    forall TAK L0,
    Lp = tsubst_label_t_list (mk_sub (make_list_tsub (map_list_t_nat_k (fun t_ al_ k_ => tsub_mk t_ al_) TAK))) L0 ->
    val_ok_rec_mk_fold tD TAK R L0.
Proof.
  intros tD R Lp ls H; induction H as [ tD | tD v_ t_ l_ R Lp ls Huv Hf IH ];
    intros TAK L0 Heq.
  - destruct L0; simpl in Heq; [ constructor | discriminate ].
  - destruct L0 as [ | l0 t0 L0' ]; simpl in Heq; [ discriminate | ].
    injection Heq as Hl Ht HLp; subst; constructor; [ exact Huv | apply IH; reflexivity ].
Qed.

(* Realizing a field row's whole-row instantiation is instantiating at the
   realized arguments -- the field-row lift of tsubst_tak_compose. *)
Lemma realized_field_row_eq : forall (Lsub : list (nat * t)) TAK L0,
    range_closed Lsub ->
    (forall ga, In ga (btv_label_t_list L0) ->
                ~ In ga (ftv_t_list (make_list_t (map_list_t_nat_k (fun t_ al_ k_ => t_) TAK)))) ->
    incl (ftv_label_t_list L0) (map_list_t_nat_k (fun t_ al_ k_ => al_) TAK) ->
    tsubst_label_t_list Lsub
      (tsubst_label_t_list (mk_sub (make_list_tsub (map_list_t_nat_k (fun t_ al_ k_ => tsub_mk t_ al_) TAK))) L0)
    = tsubst_label_t_list (mk_sub (make_list_tsub (map_list_t_nat_k (fun t_ al_ k_ => tsub_mk t_ al_) (realizeTAK Lsub TAK)))) L0.
Proof.
  intros Lsub TAK L0 Hrc; induction L0 as [ | l0 t0 L0' IH ]; intros Hnc Hftv; simpl.
  - reflexivity.
  - f_equal.
    + apply tsubst_tak_compose;
        [ exact Hrc
        | intros ga Hg; apply Hnc; simpl; apply in_or_app; left; exact Hg
        | intros a Ha; apply Hftv; simpl; apply in_or_app; left; exact Ha ].
    + apply IH;
        [ intros ga Hg; apply Hnc; simpl; apply in_or_app; right; exact Hg
        | intros a Ha; apply Hftv; simpl; apply in_or_app; right; exact Ha ].
Qed.

(* The source rules carry the parameters (al_k_list), the arguments (t_list) and
   the substitution (t_al_list) as three lists related pointwise by a fold; val_ok
   uses the single merged row t_al_k_list.  Recover it. *)
Lemma variant_fold_merge : forall tD (G : rG) al_k_list t_list t_al_list,
    typ_variant_fold tD G al_k_list t_list t_al_list ->
    exists TAK,
      al_k_list = make_list_typaram_k (map_list_t_nat_k (fun t_ al_ k_ => (al_, k_)) TAK)
      /\ t_list = make_list_t (map_list_t_nat_k (fun t_ al_ k_ => t_) TAK)
      /\ t_al_list = make_list_tsub (map_list_t_nat_k (fun t_ al_ k_ => tsub_mk t_ al_) TAK).
Proof.
  intros tD G al_k_list t_list t_al_list H; induction H.
  - exists Nil_list_t_nat_k; simpl; auto.
  - destruct IHtyp_variant_fold as [TAK [H1 [H2 H3]]].
    exists (Cons_list_t_nat_k t_ al_ k_ TAK); simpl; subst; auto.
Qed.

(* Variant construction preserves typing: the runtime payload, typed at the
   realized instance of the arm type, exhibits the value at the realized named
   type.  The realized arguments carry through the arm-type instantiation because
   the row captures nothing (spec nocapture) and the arm type's free variables are
   the variant's parameters (tsubst_tak_compose). *)
Lemma variant_pres : forall tD (G : rG) E T V al_k_list t_list t_al_list t_5 uv,
    tD_ok tD -> env_ok tD E G ->
    tD_varDef_one tD T V al_k_list t_5 ->
    typ_variant_fold tD G al_k_list t_list t_al_list ->
    (forall ga, In ga (btv_t_list (Cons_list_t t_5 Nil_list_t)) -> ~ In ga (ftv_t_list t_list)) ->
    uv_ok tD uv (tsubst_t (rctx_sub G) (tsubst_t (mk_sub t_al_list) t_5)) ->
    val_ok tD (val_variant T V uv) (t_name T (tsubst_t_list (rctx_sub G) t_list)).
Proof.
  intros tD G E T V al_k_list t_list t_al_list t_5 uv Hok Henv Hvd Hfold Hnc Huv.
  destruct (variant_fold_merge _ _ _ _ _ Hfold) as [TAK [Hp [Ha Hs]]].
  subst t_list t_al_list.
  rewrite <- realizeTAK_args.
  apply val_ok_variant with (t_al_k_list := realizeTAK (rctx_sub G) TAK) (t_5 := t_5).
  - rewrite realizeTAK_params; rewrite <- Hp; exact Hvd.
  - rewrite tsubst_tak_compose in Huv;
      [ exact Huv
      | eapply env_ok_range_closed; eassumption
      | intros ga Hg; apply Hnc; simpl; apply in_or_app; left; exact Hg
      | rewrite <- pnames_bridge; rewrite <- Hp;
        eapply tD_varDef_one_ftv; [ exact Hvd | exact (proj1 (proj2 Hok)) ] ].
Qed.

(* Canonical form of a record value, exposing the merged argument row TAK2 (the
   value's type arguments) and the record's field row. *)
Lemma canon_rec_full : forall tD T R ts,
    val_ok tD (val_rec T R) (t_name T ts) ->
    exists TAK2 L2,
      ts = make_list_t (map_list_t_nat_k (fun t_ al_ k_ => t_) TAK2)
      /\ tD_recDef tD T (recdef_record (make_list_typaram_k (map_list_t_nat_k (fun t_ al_ k_ => (al_, k_)) TAK2)) L2)
      /\ val_ok_rec_mk_fold tD TAK2 R L2.
Proof. intros tD T R ts H; inversion H; subst; eauto 6. Qed.

(* The value fold pairs each field value with the (realized-substituted) field
   type; distinct labels make the lookup functional. *)
Lemma rec_fold_Forall2 : forall tD tal R L, val_ok_rec_mk_fold tD tal R L ->
    Forall2 (fun p q => fst p = fst q /\
                        uv_ok tD (snd p)
                          (tsubst_t (mk_sub (make_list_tsub (map_list_t_nat_k (fun t_ al_ k_ => tsub_mk t_ al_) tal))) (snd q)))
            (unmake_list_label_updatevalue R) (unmake_list_label_t L).
Proof. intros tD tal R L H; induction H; simpl; constructor; simpl; auto. Qed.

Lemma rec_field_typed : forall tD tal R L, val_ok_rec_mk_fold tD tal R L -> NoDup (labels_t L) ->
    forall l t5 uv, l_t_list_lookup L l t5 -> l_uv_list_lookup R l uv ->
    uv_ok tD uv (tsubst_t (mk_sub (make_list_tsub (map_list_t_nat_k (fun t_ al_ k_ => tsub_mk t_ al_) tal))) t5).
Proof.
  intros tD tal R L Hf Hnd l t5 uv Hl Hr.
  pose proof (rec_fold_labels _ _ _ _ Hf) as HRL; unfold labels_uv, labels_t in HRL.
  exact (Forall2_In_NoDup _ _ _ _ _ (rec_fold_Forall2 _ _ _ _ Hf)
           ltac:(rewrite HRL; exact Hnd)
           _ _ _ (lookup_In_uv _ _ _ Hr) (lookup_In_t _ _ _ Hl)).
Qed.

(* Updating a field with a value of its (realized-substituted) type keeps the row
   well-typed (mirrors struct_update_fold). *)
Lemma rec_update_fold : forall tD tal R L, val_ok_rec_mk_fold tD tal R L -> NoDup (labels_t L) ->
    forall l t5 uv', l_t_list_lookup L l t5 ->
    uv_ok tD uv' (tsubst_t (mk_sub (make_list_tsub (map_list_t_nat_k (fun t_ al_ k_ => tsub_mk t_ al_) tal))) t5) ->
    val_ok_rec_mk_fold tD tal (l_uv_row_update l uv' R) L.
Proof.
  intros tD tal R L Hf Hnd l t5 uv' Hl Hu.
  unfold labels_t in Hnd; apply lookup_In_t in Hl.
  revert Hnd Hl Hu; induction Hf as [ tD0 tal0 | tD0 tal0 uv_ t_ l_ R L Huv Hf IH ]; intros Hnd Hl Hu; simpl.
  - constructor.
  - simpl in Hnd; apply NoDup_cons_iff in Hnd as [Hnin Hnd].
    destruct (string_dec l_ l) as [ -> | Hne ].
    + destruct Hl as [Hl | Hl]; [ inversion Hl; subst; constructor; assumption | ].
      exfalso; apply Hnin. apply in_map with (f := fst) in Hl; exact Hl.
    + constructor; [ assumption | apply IH; [ exact Hnd | | exact Hu ] ].
      destruct Hl as [Hl | Hl]; [ inversion Hl; congruence | exact Hl ].
Qed.

(* Record projection preserves typing: the projected field, typed at the realized
   instance of its declared type, is what the frame expects.  The value's type
   arguments (TAK2, from canon_rec_full) coincide with the realized source
   arguments because the record declaration fixes the parameter/kind columns
   (tD_recDef functional) and the value's type gives the argument column. *)
Lemma rec_proj_pres : forall tD (G : rG) T TAK l_t_list l t_5 R uv,
    tD_ok tD -> range_closed (rctx_sub G) ->
    tD_recDef tD T (recdef_record (make_list_typaram_k (map_list_t_nat_k (fun t_ al_ k_ => (al_, k_)) TAK)) l_t_list) ->
    l_t_list_lookup l_t_list l t_5 ->
    (forall ga, In ga (btv_t_list (Cons_list_t t_5 Nil_list_t)) ->
                ~ In ga (ftv_t_list (make_list_t (map_list_t_nat_k (fun t_ al_ k_ => t_) TAK)))) ->
    val_ok tD (val_rec T R) (t_name T (tsubst_t_list (rctx_sub G) (make_list_t (map_list_t_nat_k (fun t_ al_ k_ => t_) TAK)))) ->
    l_uv_list_lookup R l uv ->
    uv_ok tD uv (tsubst_t (rctx_sub G) (tsubst_t (mk_sub (make_list_tsub (map_list_t_nat_k (fun t_ al_ k_ => tsub_mk t_ al_) TAK))) t_5)).
Proof.
  intros tD G T TAK l_t_list l t_5 R uv Hok Hrc Hrec Hlk Hnc Hval Hlu.
  destruct (canon_rec_full _ _ _ _ Hval) as [TAK2 [L2 [Hts [Hrec2 Hfold]]]].
  (* the value's type arguments are the realized source arguments *)
  rewrite <- realizeTAK_args in Hts. apply make_list_t_inj in Hts.
  (* the record declaration is functional: parameters and field row coincide *)
  pose proof (tD_recDef_fun _ _ _ Hrec _ Hrec2) as Hd; injection Hd as Hpar HL2.
  apply make_list_nat_k_inj in Hpar.
  assert (HTAK2 : TAK2 = realizeTAK (rctx_sub G) TAK)
    by (apply tak_eq_of_cols;
        [ rewrite <- Hpar; symmetry; apply realizeTAK_params | symmetry; exact Hts ]).
  subst TAK2 L2.
  (* the field's type, from the value, is the realized instantiation *)
  pose proof (rec_field_typed _ _ _ _ Hfold
                ltac:(exact (proj1 (proj2 (proj2 (proj2 Hok))) _ _ _ Hrec))
                _ _ _ Hlk Hlu) as Huv.
  rewrite <- tsubst_tak_compose in Huv;
    [ exact Huv | exact Hrc
    | intros ga Hg; apply Hnc; simpl; apply in_or_app; left; exact Hg
    | rewrite <- pnames_bridge;
      eapply tD_recDef_field_ftv; [ exact Hrec | exact (proj1 (proj2 Hok)) | exact Hlk ] ].
Qed.

(* Record field update preserves typing: the new field value, typed at the field's
   realized instance, keeps the record well-typed at its (unchanged) named type. *)
Lemma rec_update_pres : forall tD (G : rG) T TAK l_t_list l t_5 R uv' uw,
    tD_ok tD -> range_closed (rctx_sub G) ->
    tD_recDef tD T (recdef_record (make_list_typaram_k (map_list_t_nat_k (fun t_ al_ k_ => (al_, k_)) TAK)) l_t_list) ->
    l_t_list_lookup l_t_list l t_5 ->
    (forall ga, In ga (btv_t_list (Cons_list_t t_5 Nil_list_t)) ->
                ~ In ga (ftv_t_list (make_list_t (map_list_t_nat_k (fun t_ al_ k_ => t_) TAK)))) ->
    val_ok tD (val_rec T R) (t_name T (tsubst_t_list (rctx_sub G) (make_list_t (map_list_t_nat_k (fun t_ al_ k_ => t_) TAK)))) ->
    uv_ok tD uv' (tsubst_t (rctx_sub G) (tsubst_t (mk_sub (make_list_tsub (map_list_t_nat_k (fun t_ al_ k_ => tsub_mk t_ al_) TAK))) t_5)) ->
    uw = l_uv_row_update l uv' R ->
    val_ok tD (val_rec T uw) (t_name T (tsubst_t_list (rctx_sub G) (make_list_t (map_list_t_nat_k (fun t_ al_ k_ => t_) TAK)))).
Proof.
  intros tD G T TAK l_t_list l t_5 R uv' uw Hok Hrc Hrec Hlk Hnc Hval Huv' Huw.
  destruct (canon_rec_full _ _ _ _ Hval) as [TAK2 [L2 [Hts [Hrec2 Hfold]]]].
  rewrite <- realizeTAK_args in Hts. apply make_list_t_inj in Hts.
  pose proof (tD_recDef_fun _ _ _ Hrec _ Hrec2) as Hd; injection Hd as Hpar HL2.
  apply make_list_nat_k_inj in Hpar.
  assert (HTAK2 : TAK2 = realizeTAK (rctx_sub G) TAK)
    by (apply tak_eq_of_cols;
        [ rewrite <- Hpar; symmetry; apply realizeTAK_params | symmetry; exact Hts ]).
  subst TAK2 L2 uw.
  (* the new value's type is the realized field instantiation *)
  rewrite tsubst_tak_compose in Huv';
    [ | exact Hrc
      | intros ga Hg; apply Hnc; simpl; apply in_or_app; left; exact Hg
      | rewrite <- pnames_bridge;
        eapply tD_recDef_field_ftv; [ exact Hrec | exact (proj1 (proj2 Hok)) | exact Hlk ] ].
  rewrite <- realizeTAK_args.
  apply val_ok_rec_mk with (t_al_k_list := realizeTAK (rctx_sub G) TAK) (l_t_list := l_t_list);
    [ exact Hrec2 | ].
  eapply rec_update_fold;
    [ exact Hfold | exact (proj1 (proj2 (proj2 (proj2 Hok))) _ _ _ Hrec) | exact Hlk | exact Huv' ].
Qed.

(* Record construction preserves typing: each field value, produced by the struct
   fold at the (realized-substituted) field type, exhibits the record at its named
   type.  Reuses struct_mk_fold_pres, then converts the struct value fold to a
   record value fold once the realized field row is expressed as the record
   declaration's field row under the realized instantiation. *)
Lemma rec_mk_pres : forall tD (G : rG) E T TAK LF la luv ls,
    tD_ok tD -> env_ok tD E G ->
    tD_recDef tD T (recdef_record (make_list_typaram_k (map_list_t_nat_k (fun t_ al_ k_ => (al_, k_)) TAK))
                                  (make_list_label_t (map_list_label_ta_t_t (fun l ta t t' => (l, t)) LF))) ->
    (forall ga, In ga (btv_t_list (make_list_t (map_list_label_ta_t_t (fun l ta t t' => t) LF))) ->
                ~ In ga (ftv_t_list (make_list_t (map_list_t_nat_k (fun t_ al_ k_ => t_) TAK)))) ->
    typ_struct_mk_fold tD G
      (make_list_label_ta (map_list_label_ta_t_t (fun l ta t t' => (l, ta)) LF))
      (make_list_label_t (map_list_label_ta_t_t (fun l ta t t' => (l, t')) LF)) ls ->
    make_list_label_t (map_list_label_ta_t_t (fun l ta t t' => (l, t')) LF)
      = tsubst_label_t_list (mk_sub (make_list_tsub (map_list_t_nat_k (fun t_ al_ k_ => tsub_mk t_ al_) TAK)))
                            (make_list_label_t (map_list_label_ta_t_t (fun l ta t t' => (l, t)) LF)) ->
    ere_struct_mk_fold (make_list_label_ta (map_list_label_ta_t_t (fun l ta t t' => (l, ta)) LF)) la ->
    step_struct_mk_fold E la luv ->
    val_ok tD (val_rec T luv) (t_name T (tsubst_t_list (rctx_sub G) (make_list_t (map_list_t_nat_k (fun t_ al_ k_ => t_) TAK)))).
Proof.
  intros tD G E T TAK LF la luv ls Hok Henv Hrec Hnc Hstruct Heq Here Hstep.
  pose proof (struct_mk_fold_pres _ _ Here _ _ _ _ Hok Hstruct _ Henv _ Hstep) as Hsf.
  rewrite Heq in Hsf.
  rewrite realized_field_row_eq in Hsf;
    [ | eapply env_ok_range_closed; exact Henv
      | rewrite btv_col_bridge; exact Hnc
      | rewrite <- pnames_bridge;
        eapply tD_recDef_fields_ftv; [ exact Hrec | exact (proj1 (proj2 Hok)) ] ].
  pose proof (struct_to_rec_fold _ _ _ _ Hsf (realizeTAK (rctx_sub G) TAK) _ eq_refl) as Hrf.
  rewrite <- realizeTAK_args.
  apply val_ok_rec_mk with (t_al_k_list := realizeTAK (rctx_sub G) TAK)
                           (l_t_list := make_list_label_t (map_list_label_ta_t_t (fun l ta t t' => (l, t)) LF));
    [ rewrite realizeTAK_params; exact Hrec | exact Hrf ].
Qed.

(* ---- case variant arm: bridge the snoc-defined runtime lookup against the
   cons-defined typing fold via membership (as the record-field lemmas do). ---- *)
Lemma unmake_app_pat : forall L M,
    unmake_list_pat (app_list_pat L M) = unmake_list_pat L ++ unmake_list_pat M.
Proof. intros L M; induction L; simpl; congruence. Qed.

Lemma pat_list_lookup_In : forall pats T V x e5,
    pat_list_lookup pats T V x e5 -> In (pat_record T V x e5) (unmake_list_pat pats).
Proof.
  intros pats T V x e5 H; induction H; rewrite !unmake_app_pat; apply in_or_app;
    [ left; simpl; auto | right; rewrite app_nil_r; assumption ].
Qed.

Lemma V_t_list_lookup_In : forall VL V t5,
    V_t_list_lookup VL V t5 -> In (V, t5) (unmake_list_Varname_t VL).
Proof.
  intros VL V t5 H; induction H; rewrite !unmake_app_Varname_t; apply in_or_app;
    [ left; simpl; auto | right; rewrite app_nil_r; assumption ].
Qed.

(* The typed arm for the runtime-selected constructor: from the cons typing fold
   and the erasure fold, the pattern picked out by membership has a typed body at
   the (realized) binder type, and its type is the variant's arm type for V. *)
Lemma variant_arm_typed : forall tD (G : rG) t5 T TAK tpats VL tl,
    pattyp_variant_fold tD G t5 T TAK tpats VL tl ->
    forall pats, ere_case_fold tpats pats ->
    forall V x e5, In (pat_record T V x e5) (unmake_list_pat pats) ->
    exists te tV,
      erase_e te e5
      /\ typing tD (ctx_cons_t G x (tsubst_t (mk_sub (make_list_tsub (map_list_t_nat_k (fun t_ al_ k_ => tsub_mk t_ al_) TAK))) tV)) te t5
      /\ In (V, tV) (unmake_list_Varname_t VL)
      /\ In tV (unmake_list_t tl).
Proof.
  intros tD G t5 T TAK tpats VL tl H;
    induction H as [ tD' G' t5' T' TAK'
                   | tD' G' t5' T' TAK' x_ t_ te_ V_ tps VLt tlt Harm Hf IH ];
    intros pats Here V x e5 Hin.
  - inversion Here; subst; simpl in Hin; contradiction.
  - inversion Here; subst.
    match goal with Hep : erase_pat _ _ |- _ => inversion Hep; subst end.
    simpl in Hin; destruct Hin as [ Heq | Hin ].
    + injection Heq as HV Hx He; subst.
      exists te_, t_; repeat split;
        [ assumption | exact Harm | simpl; left; reflexivity | simpl; left; reflexivity ].
    + match goal with Htail : ere_case_fold tps _ |- _ =>
        destruct (IH _ Htail V x e5 Hin) as [te [tV [Her [Htyp [Hinvl Hintl]]]]] end.
      exists te, tV; repeat split;
        [ exact Her | exact Htyp | simpl; right; exact Hinvl | simpl; right; exact Hintl ].
Qed.

(* an element of a make_list_t row is rigid-constant-free if the row is *)
Lemma fsk_make_list_In : forall xs t5,
    In t5 xs -> fsk_t_list (make_list_t xs) = nil -> fsk_t t5 = nil.
Proof.
  induction xs as [ | x xs IH ]; simpl; intros t5 Hin Hnil; [ contradiction | ].
  apply app_eq_nil in Hnil as [ Hx Hxs ]; destruct Hin as [ <- | Hin ];
    [ exact Hx | apply IH; assumption ].
Qed.

(* the range of a merged-row substitution is the argument column *)
Lemma mk_sub_range_in : forall TAK p,
    In p (mk_sub (make_list_tsub (map_list_t_nat_k (fun t_ al_ k_ => tsub_mk t_ al_) TAK))) ->
    In (snd p) (map_list_t_nat_k (fun t_ al_ k_ => t_) TAK).
Proof.
  induction TAK as [ | t_ al_ k_ TAK IH ]; simpl; intros p Hin; [ contradiction | ].
  destruct Hin as [ <- | Hin ]; simpl; [ left; reflexivity | right; apply IH; exact Hin ].
Qed.

(* Canonical form of a variant value, exposing its type-argument row and arm type. *)
Lemma canon_variant_full : forall tD T V uv ts,
    val_ok tD (val_variant T V uv) (t_name T ts) ->
    exists TAKs arm_s,
      ts = make_list_t (map_list_t_nat_k (fun t_ al_ k_ => t_) TAKs)
      /\ tD_varDef_one tD T V (make_list_typaram_k (map_list_t_nat_k (fun t_ al_ k_ => (al_, k_)) TAKs)) arm_s
      /\ uv_ok tD uv (tsubst_t (mk_sub (make_list_tsub (map_list_t_nat_k (fun t_ al_ k_ => tsub_mk t_ al_) TAKs))) arm_s).
Proof. intros tD T V uv ts H; inversion H; subst; eauto 8. Qed.

(* Case on a variant scrutinee: the selected arm's body, run with the payload
   bound at the (realized) binder type, is well-typed at the case result type.
   The runtime lookup and the typing fold are matched by membership (the arm type
   is unique -- variant_ctors_distinct); the payload's type is the realized binder
   type (variant_arm_typed identifies the arm; tsubst_tak_compose realizes it). *)
Lemma case_variant_pres : forall tD (G : rG) E T TAK t_result VL tpats tl pats a5 ta5 V x uv e5 K t',
    tD_ok tD -> env_ok tD E G ->
    erase_e (texp_comp (tlexp_atom ta5)) (exp_comp (lexp_atom a5)) ->
    typing tD G (texp_comp (tlexp_atom ta5)) (t_name T (make_list_t (map_list_t_nat_k (fun t_ al_ k_ => t_) TAK))) ->
    tD_varDef tD T (vardef_variant (make_list_typaram_k (map_list_t_nat_k (fun t_ al_ k_ => (al_, k_)) TAK)) VL) ->
    (forall ga, In ga (btv_t_list tl) -> ~ In ga (ftv_t_list (make_list_t (map_list_t_nat_k (fun t_ al_ k_ => t_) TAK)))) ->
    pattyp_variant_fold tD G t_result T TAK tpats VL tl ->
    ere_case_fold tpats pats ->
    aeval E a5 (uval_value (val_variant T V uv)) ->
    pat_list_lookup pats T V x e5 ->
    kont_ok tD K (tsubst_t (rctx_sub G) t_result) t' ->
    state_ok tD (state_eval e5 (env_cons E x uv) K).
Proof.
  intros tD G E T TAK t_result VL tpats tl pats a5 ta5 V x uv e5 K t'
         Hok Henv Hera Hta HvarDef Hnc Hfold Herf Hae Hpll Hk.
  pose proof (typing_fsk _ _ _ _ Hta (env_ok_src_fsk _ _ _ Henv) Hok) as Hfsk; simpl in Hfsk.
  pose proof (uv_ok_value_inv _ _ _ (aeval_pres _ _ _ _ _ _ _ Hok Hera Hta Henv Hae) _ eq_refl) as Hval;
    simpl in Hval; rewrite <- realizeTAK_args in Hval.
  destruct (canon_variant_full _ _ _ _ _ Hval) as [TAKs [arm_s [Hts [Hvd_s Huv_s]]]].
  apply make_list_t_inj in Hts.
  inversion Hvd_s; subst.
  match goal with HvarDef_s : tD_varDef tD T (vardef_variant _ ?VLs), HVlk : V_t_list_lookup ?VLs V arm_s |- _ =>
    pose proof (tD_varDef_fun _ _ _ HvarDef _ HvarDef_s) as Hdf; injection Hdf as Hpar HVL; subst end.
  apply make_list_nat_k_inj in Hpar.
  assert (HTAKs : TAKs = realizeTAK (rctx_sub G) TAK)
    by (apply tak_eq_of_cols;
        [ rewrite <- Hpar; symmetry; apply realizeTAK_params | symmetry; exact Hts ]).
  subst TAKs.
  destruct (variant_arm_typed _ _ _ _ _ _ _ _ Hfold _ Herf _ _ _ (pat_list_lookup_In _ _ _ _ _ Hpll))
    as [te [tV [Hte [Htyp [Hinvl Hintl]]]]].
  assert (Harm : arm_s = tV).
  { eapply In_NoDup_fun;
      [ eapply (proj2 (proj2 (proj2 (proj2 Hok)))); exact HvarDef
      | apply V_t_list_lookup_In; eassumption | exact Hinvl ]. }
  subst arm_s.
  rewrite <- tsubst_tak_compose in Huv_s;
    [ | eapply env_ok_range_closed; exact Henv
      | intros ga Hg; apply Hnc; eapply btv_In_list; [ exact Hintl | exact Hg ]
      | rewrite <- pnames_bridge; rewrite Hpar;
        eapply tD_varDef_one_ftv; [ exact Hvd_s | exact (proj1 (proj2 Hok)) ] ].
  eapply state_ok_eval with
    (rG5 := rctx_cons_t G x (tsubst_t (mk_sub (make_list_tsub (map_list_t_nat_k (fun t_ al_ k_ => tsub_mk t_ al_) TAK))) tV)).
  - exact Hte.
  - simpl; exact Htyp.
  - constructor;
      [ exact Henv
      | apply fsk_tsubst_t;
          [ eapply tD_varDef_one_fsk; [ exact Hvd_s | exact (proj1 Hok) ]
          | intros p Hp; eapply fsk_make_list_In; [ apply mk_sub_range_in; exact Hp | exact Hfsk ] ]
      | simpl; exact Huv_s ].
  - simpl; exact Hk.
Qed.

(* The eval_pres rec_mk case, packaged: takes the source premises in their raw
   (split) form and the sub-atom erase/step folds, does the parameter merge and
   struct-typing inversion, and delegates to rec_mk_pres. *)
Lemma eval_rec_mk_pres : forall tD (G : rG) E T LF al_k_list t_list t_al_list la luv,
    tD_ok tD -> env_ok tD E G ->
    tD_recDef tD T (recdef_record al_k_list (make_list_label_t (map_list_label_ta_t_t (fun l ta t t' => (l, t)) LF))) ->
    typ_rec_mk_fold tD G LF al_k_list t_list t_al_list ->
    (forall ga, In ga (btv_t_list (make_list_t (map_list_label_ta_t_t (fun l ta t t' => t) LF))) ->
                ~ In ga (ftv_t_list t_list)) ->
    typing tD G (texp_comp (tlexp_struct_mk (make_list_label_ta (map_list_label_ta_t_t (fun l ta t t' => (l, ta)) LF))))
                (t_struct (make_list_label_t (map_list_label_ta_t_t (fun l ta t t' => (l, t')) LF))) ->
    make_list_label_t (map_list_label_ta_t_t (fun l ta t t' => (l, t')) LF)
      = tsubst_label_t_list (mk_sub t_al_list) (make_list_label_t (map_list_label_ta_t_t (fun l ta t t' => (l, t)) LF)) ->
    ere_rec_mk_fold t_list (make_list_label_ta (map_list_label_ta_t_t (fun l ta t t' => (l, ta)) LF)) la ->
    step_rec_mk_fold E la luv ->
    val_ok tD (val_rec T luv) (t_name T (tsubst_t_list (rctx_sub G) t_list)).
Proof.
  intros tD G E T LF al_k_list t_list t_al_list la luv Hok Henv Hrec Hfold Hnc Hstruct Heq Here Hstep.
  destruct (rec_mk_fold_merge _ _ _ _ _ _ Hfold) as [TAK [Hp [Ha Hs2]]]; subst.
  inversion Hstruct; subst.
  eapply rec_mk_pres;
    [ exact Hok | exact Henv | exact Hrec | exact Hnc | eassumption | exact Heq
    | eapply rec_mk_fold_to_struct; exact Here | apply step_rec_fold_to_struct; exact Hstep ].
Qed.

Lemma eval_pres : forall te e (Her : erase_e te e),
    forall tD (G : rG) t, tD_wf tD -> tD_ok tD -> typing tD G te t ->
    forall E, env_ok tD E G ->
    forall K t', kont_ok tD K (⟦G⟧ t) t' ->
    forall st', step (state_eval e E K) st' -> state_ok tD st'.
Proof.
  intros te e Her; induction Her; intros tD G t Hwf Hsk Htyp E Henv K t' Hk st' Hstep;
    try solve [ atom_pres ];
  match goal with
  (* ---- tlam: run the body with al standing for a fresh rigid constant; the
     frame accepts the body's type because it generalizes to the forall ---- *)
  | Htyp : typing _ _ (texp_comp (tlexp_tlam _ _ _)) _ |- _ =>
    inversion Htyp; subst;
    match goal with Ht0 : typing _ (ctx_cons_k _ ?al ?k) _ ?t0 |- _ =>
      set (L := rctx_sub G) in *;
      set (T := tsubst_t (list_minus2 cek_generated.eq_nat L (al :: nil)) t0) in *;
      set (sk := fresh_sk (fsk_t T)) in *;
      eapply IHHer with (G := rctx_inst (rctx_cons_k G al k) al (t_skolem sk))
    end; try eassumption;
    match goal with
    | |- typing _ _ _ _ => simpl; eassumption
    | |- env_ok _ _ _ => apply env_ok_cons_k; [ exact Henv | reflexivity | simpl; assumption ]
    | |- kont_ok _ _ _ _ =>
        eapply kont_ok_gen; [ exact Hk | ];
        simpl; fold L; fold T;
        eapply gen_forall; [ | apply fresh_sk_notin ];
        rewrite mk_sub1; rewrite (tsubst_cons_split _ _ _ _ (env_ok_range_closed _ _ _ Henv));
        fold L; fold T; apply gen_refl
    end
  (* ---- tapp: erasure drops it; a value at the forall is a value at the instance ---- *)
  | Htyp : typing _ _ (texp_comp (tlexp_tapp _ _)) _ |- _ =>
    inversion Htyp; subst;
    inversion Hstep; subst;
    match goal with
    | [ Hera : erase_e (texp_comp (tlexp_atom _)) (exp_comp (lexp_atom _)),
        Hta : typing _ _ (texp_comp (tlexp_atom _)) (t_forall _ _ _), Hae : aeval _ _ _ |- _ ] =>
        pose proof (aeval_pres _ _ _ _ _ _ _ Hsk Hera Hta Henv Hae) as Hu end;
    simpl in Hu;
    match goal with Hnc : forall ga, In ga (btv_t ?t2) -> ~ In ga (ftv_t ?t1) |- _ =>
      apply (uv_ok_inst _ _ _ _ _ Hsk) with (s := ⟦G⟧ t1) in Hu;
      [ | eapply realized_closed; [ exact Henv | eassumption ] ];
      rewrite <- (tsubst_tapp_compose _ _ _ _ (env_ok_range_closed _ _ _ Henv) Hnc) in Hu end;
    rewrite mk_sub1 in Hk;
    eapply ret_ok; eassumption
  (* ---- let: push the frame; the bound variable's source type is constant-free ---- *)
  | Htyp : typing _ _ (texp_let _ _ _ _) _ |- _ =>
    inversion Htyp; subst;
    inversion Hstep; subst;
    match goal with Ht1 : typing _ _ (texp_comp _) ?t1, Ht2 : typing _ (ctx_cons_t _ _ ?t1) _ _ |- _ =>
      eapply state_ok_eval with (rG5 := G);
        [ eassumption | exact Ht1 | exact Henv
        | eapply kont_ok_klet with (rG5 := G) (s := t1);
          [ exact Henv | eassumption
          | eapply typing_fsk; [ exact Ht1 | eapply env_ok_src_fsk; exact Henv | exact Hsk ]
          | apply gen_refl | exact Ht2 | exact Hk ] ] end
  (* ---- toplevel / builtin: handed to the driver loop; the table's and the
     builtins' types are closed, so the realized type is the source type ---- *)
  | Hstep : step (state_eval (exp_comp (lexp_toplevel _)) _ _) _ |- _ =>
    inversion Htyp; subst; inversion Hstep; subst;
    match goal with Hd : tD_tvalDef _ _ (tvaldef_val _ _) |- _ =>
      rewrite (tsubst_ftv_nil _ _ (tD_tvalDef_ftv _ _ _ _ Hd (proj1 (proj2 Hsk)))) in Hk;
      eapply state_ok_ask_toplevel; [ exact Hd | exact Hk ] end
  | Hstep : step (state_eval (exp_comp (lexp_builtin _)) _ _) _ |- _ =>
    inversion Htyp; subst; inversion Hstep; subst;
    match goal with Hb : builtintyping _ _ |- _ =>
      rewrite (tsubst_ftv_nil _ _ (builtintyping_ftv _ _ Hb)) in Hk;
      eapply state_ok_ask_builtin; [ exact Hb | exact Hk ] end
  (* ---- pure: wrap the payload ---- *)
  | Hstep : step (state_eval (exp_comp (lexp_update_expr (update_pure _))) _ _) _ |- _ =>
    inversion Htyp; subst; inversion Hstep; subst;
    simpl in Hk; refine (ret_ok _ _ _ _ _ _ Hk); apply uv_ok_pure; atom_arg Hsk Henv
  (* ---- get_time: a deferred Update value, like every update question ---- *)
  | Hstep : step (state_eval (exp_comp (lexp_update_expr update_get_time)) _ _) _ |- _ =>
    inversion Htyp; subst; inversion Hstep; subst;
    simpl in Hk; refine (ret_ok _ _ _ _ _ _ Hk); apply uv_ok_get_time
  (* ---- embed_expr: lifts into a thunk capturing E; typed as the nullary clo
     (body's source type realized; fsk via typing_fsk regularity, as in clo) ---- *)
  | Hstep : step (state_eval (exp_comp (lexp_update_expr (update_embed_expr _))) _ _) _ |- _ =>
    inversion Htyp; subst; inversion Hstep; subst;
    refine (ret_ok _ _ _ _ _ _ Hk);
    eapply uv_ok_embed_expr;
      [ exact Henv | eassumption
      | eapply typing_fsk; [ eassumption | eapply env_ok_src_fsk; exact Henv | exact Hsk ]
      | eassumption ]
  (* ---- equality: both operands at the same realized type ---- *)
  | Hstep : step (state_eval (exp_comp (lexp_equality _ _)) _ _) _ |- _ =>
    inversion Htyp; subst; inversion Hstep; subst;
    simpl in Hk; eapply state_ok_eq; [ atom_arg Hsk Henv | atom_arg Hsk Henv | exact Hk ]
  (* ---- throw: any well-formed continuation ---- *)
  | Hstep : step (state_eval (exp_comp (lexp_throw _ _)) _ _) _ |- _ =>
    inversion Htyp; subst; inversion Hstep; subst; payload_val Hsk Henv;
    eapply state_ok_throw; [ constructor; constructor; assumption | exact Hk ]
  (* ---- literals and wrappers: the value rule mirrors the typing rule ---- *)
  | Hstep : step (state_eval (exp_comp (lexp_enum _ _)) _ _) _ |- _ =>
    inversion Htyp; subst; inversion Hstep; subst;
    simpl in Hk; refine (ret_ok _ _ _ _ _ _ Hk); apply uv_ok_value; econstructor; eassumption
  | Hstep : step (state_eval (exp_comp (lexp_typerep _)) _ _) _ |- _ =>
    inversion Htyp; subst; inversion Hstep; subst;
    simpl in Hk; refine (ret_ok _ _ _ _ _ _ Hk); apply uv_ok_value; constructor
  | Hstep : step (state_eval (exp_comp (lexp_to_any _ _)) _ _) _ |- _ =>
    inversion Htyp; subst; inversion Hstep; subst; payload_val Hsk Henv;
    simpl in Hk; refine (ret_ok _ _ _ _ _ _ Hk); apply uv_ok_value; econstructor; eassumption
  | Hstep : step (state_eval (exp_comp (lexp_to_any_exception _ _)) _ _) _ |- _ =>
    inversion Htyp; subst; inversion Hstep; subst; payload_val Hsk Henv;
    simpl in Hk; refine (ret_ok _ _ _ _ _ _ Hk); apply uv_ok_value; econstructor; eassumption
  | Hstep : step (state_eval (exp_comp (lexp_interface_expr (iexpr_to_interface _ _ _))) _ _) _ |- _ =>
    inversion Htyp; subst; inversion Hstep; subst; payload_val Hsk Henv;
    simpl in Hk; refine (ret_ok _ _ _ _ _ _ Hk); apply uv_ok_value; econstructor; eassumption
  (* ---- to_required_interface: the safe upcast.  The payload, known to implement
     Iface2, implements the required Iface1 by impls_closed_under_reqs (tD_ok), so
     it re-exhibits at Iface1 ---- *)
  | Hstep : step (state_eval (exp_comp (lexp_interface_expr (iexpr_to_required_interface _ _ _))) _ _) _ |- _ =>
    inversion Htyp; subst; inversion Hstep; subst; payload_val Hsk Henv;
    match goal with Hv : val_ok _ (val_to_interface _ _ _) _ |- _ => inversion Hv; subst end;
    simpl in Hk; refine (ret_ok _ _ _ _ _ _ Hk); apply uv_ok_value;
    apply val_ok_to_interface; [ eapply (proj1 (proj2 (proj2 Hsk))); eassumption | eassumption ]
  (* ---- builders: rows walked in lockstep ---- *)
  (* ---- try/catch: hand the try to the driver; the frame records the source
     rule's two premises at the realized context ---- *)
  | Hstep : step (state_eval (exp_comp (lexp_update_expr (update_try_catch _ _ _))) _ _) _ |- _ =>
    inversion Htyp; subst; inversion Hstep; subst;
    eapply state_ok_ask_try; eapply kont_ok_ktrycatch; eassumption
  (* ---- case: the scrutinee's canonical form picks the arm; the binders take
     the payload at the scrutinee's type ---- *)
  | Hstep : step (state_eval (exp_comp (lexp_case _ _)) _ _) _ |- _ =>
    inversion Htyp; subst;
    match goal with Hpt : pattern_typing _ _ _ _ _ |- _ => inversion Hpt; subst end;
    match goal with
    (* ---- variant arm: match the runtime lookup to the typing fold by
       membership (case_variant_pres), WITHOUT peeling the arms ---- *)
    | Hfold : pattyp_variant_fold _ _ _ _ _ _ _ _ |- _ =>
      inversion Hstep; subst;
      solve
        [ (* the variant step: unify the value's type family with T, then close *)
          match goal with
          | Hae : aeval _ _ (uval_value (val_variant _ _ _)),
            Hera : erase_e (texp_comp (tlexp_atom _)) _,
            Hta : typing _ _ (texp_comp (tlexp_atom _)) (t_name _ _) |- _ =>
              pose proof (uv_ok_value_inv _ _ _ (aeval_pres _ _ _ _ _ _ _ Hsk Hera Hta Henv Hae) _ eq_refl) as Hvv;
              simpl in Hvv; inversion Hvv; subst
          end;
          eapply case_variant_pres; eassumption
        | (* the other case steps are ill-typed at a variant scrutinee *)
          payload_val Hsk Henv; match goal with Hv : val_ok _ _ _ |- _ => inversion Hv; subst end ]
    (* ---- unit/bool/option/list arms: the arm typing is exposed directly ---- *)
    | _ =>
      match goal with Hf : ere_case_fold _ _ |- _ => simpl in Hf end;
      repeat peel_arm; try peel_nil;
      inversion Hstep; subst; payload_val Hsk Henv;
      match goal with Hv : val_ok _ _ _ |- _ => inversion Hv; subst end;
      solve [ eapply state_ok_eval; [ eassumption | eassumption | eassumption | simpl in Hk; eassumption ]
            | eapply state_ok_eval with (rG5 := rctx_cons_t _ _ _);
              [ eassumption | simpl; eassumption
              | constructor; [ eassumption | scrut_fsk Hsk Henv | simpl; eassumption ]
              | simpl; eassumption ]
            | eapply state_ok_eval with (rG5 := rctx_cons_t (rctx_cons_t _ _ _) _ _);
              [ eassumption | simpl; eassumption
              | constructor; [ constructor; [ eassumption | scrut_fsk Hsk Henv | simpl; eassumption ]
                             | scrut_fsk Hsk Henv | simpl; eassumption ]
              | simpl; eassumption ] ]
    end
  (* ---- application: the closure returns into a kapp frame holding the
     arguments at the realized parameter types ---- *)
  | Hstep : step (state_eval (exp_comp (lexp_app _ _)) _ _) _ |- _ =>
    inversion Htyp; subst; inversion Hstep; subst; payload_val Hsk Henv;
    rewrite app_list_t_nil_r in Hv;
    match goal with Hf : ere_app_fold _ _, Ht : typ_app_fold _ _ _ _,
                    Hsub' : typing _ _ (texp_comp (tlexp_atom _)) _, Hs : step_app_kapp_fold _ _ _ _ |- _ =>
      simpl in Hf; rewrite app_list_ta_nil_r in Hf;
      pose proof (app_fold_pres _ _ Hf _ _ _ Hsk (typ_app_fold_cons _ _ _ _ _ _ Hsub' Ht) _ Henv _ _ Hs) as Hfold
    end;
    simpl in Hk; eapply state_ok_ret_val; [ exact Hv | eapply kont_ok_kapp; [ exact Hfold | exact Hk ] ]
  | Hstep : step (state_eval (exp_comp (lexp_struct_mk _)) _ _) _ |- _ =>
    inversion Htyp; subst; inversion Hstep; subst;
    simpl in Hk; refine (ret_ok _ _ _ _ _ _ Hk); apply uv_ok_value;
    econstructor; [ | eapply struct_mk_fold_pres; eassumption ]; assumption
  | Hstep : step (state_eval (exp_comp (lexp_textmap _)) _ _) _ |- _ =>
    inversion Htyp; subst; inversion Hstep; subst;
    simpl in Hk; refine (ret_ok _ _ _ _ _ _ Hk); apply uv_ok_value;
    econstructor; eapply textmap_fold_pres; eassumption
  | Hstep : step (state_eval (exp_comp (lexp_genmap _)) _ _) _ |- _ =>
    inversion Htyp; subst; inversion Hstep; subst;
    simpl in Hk; refine (ret_ok _ _ _ _ _ _ Hk); apply uv_ok_value;
    econstructor; eapply genmap_fold_pres; eassumption
  (* ---- struct projection / update: the field has the row's type ---- *)
  | Hstep : step (state_eval (exp_comp (lexp_struct_proj _ _)) _ _) _ |- _ =>
    inversion Htyp; subst; inversion Hstep; subst; payload_val Hsk Henv;
    destruct (canon_struct _ _ _ Hv) as [R' [ls [Heq [Hf Hnd]]]]; inversion Heq; subst;
    refine (ret_ok _ _ _ _ _ _ Hk);
    match goal with Hl : l_t_list_lookup _ _ _, Hr : l_uv_list_lookup _ _ _ |- _ =>
      exact (struct_field_typed _ _ _ _ Hf Hnd _ _ _ (lookup_tsubst _ _ _ Hl _) Hr) end
  | Hstep : step (state_eval (exp_comp (lexp_struct_update _ _ _)) _ _) _ |- _ =>
    inversion Htyp; subst; inversion Hstep; subst; payload_val Hsk Henv;
    destruct (canon_struct _ _ _ Hv) as [R' [ls [Heq [Hf Hnd]]]]; inversion Heq; subst;
    simpl in Hk; refine (ret_ok _ _ _ _ _ _ Hk); apply uv_ok_value;
    econstructor; [ exact Hnd | ];
    match goal with Hl : l_t_list_lookup _ _ _ |- _ =>
      eapply struct_update_fold; [ exact Hf | exact Hnd | exact (lookup_tsubst _ _ _ Hl _) | atom_arg Hsk Henv ] end
  (* ---- option / list constructors ---- *)
  | Hstep : step (state_eval (exp_comp (lexp_some _)) _ _) _ |- _ =>
    inversion Htyp; subst; inversion Hstep; subst;
    simpl in Hk; refine (ret_ok _ _ _ _ _ _ Hk); apply uv_ok_value; apply val_ok_some; atom_arg Hsk Henv
  | Hstep : step (state_eval (exp_comp (lexp_cons _ _)) _ _) _ |- _ =>
    inversion Htyp; subst; inversion Hstep; subst;
    simpl in Hk; refine (ret_ok _ _ _ _ _ _ Hk); apply uv_ok_value; apply val_ok_cons; atom_arg Hsk Henv
  (* ---- unwrapping any / anyexception / interface values ---- *)
  | Hstep : step (state_eval (exp_comp (lexp_from_any _ _)) _ _) _ |- _ =>
    inversion Htyp; subst; inversion Hstep; subst; payload_val Hsk Henv;
    match goal with Hv : val_ok _ (val_to_any _ _) _ |- _ => inversion Hv; subst end;
    simpl in Hk; refine (ret_ok _ _ _ _ _ _ Hk); apply uv_ok_value;
    solve [ apply val_ok_some; apply uv_ok_value; assumption | constructor ]
  | Hstep : step (state_eval (exp_comp (lexp_from_any_exception _ _)) _ _) _ |- _ =>
    inversion Htyp; subst; inversion Hstep; subst; payload_val Hsk Henv;
    match goal with Hv : val_ok _ (val_to_any_exception _ _) _ |- _ => inversion Hv; subst end;
    simpl in Hk; refine (ret_ok _ _ _ _ _ _ Hk); apply uv_ok_value;
    solve [ apply val_ok_some; apply uv_ok_value; assumption | constructor ]
  | Hstep : step (state_eval (exp_comp (lexp_interface_expr (iexpr_from_interface _ _ _))) _ _) _ |- _ =>
    inversion Htyp; subst; inversion Hstep; subst; payload_val Hsk Henv;
    match goal with Hv : val_ok _ (val_to_interface _ _ _) _ |- _ => inversion Hv; subst end;
    simpl in Hk; refine (ret_ok _ _ _ _ _ _ Hk); apply uv_ok_value;
    solve [ apply val_ok_some; apply uv_ok_value; assumption | constructor ]
  | Hstep : step (state_eval (exp_comp (lexp_interface_expr (iexpr_unsafe_from_interface _ _ _ _))) _ _) _ |- _ =>
    inversion Htyp; subst; inversion Hstep; subst;
    solve [ eapply state_ok_throw; [ constructor | exact Hk ]
          | payload_val Hsk Henv;
            match goal with Hv : val_ok _ (val_to_interface _ _ _) _ |- _ => inversion Hv; subst end;
            simpl in Hk; refine (ret_ok _ _ _ _ _ _ Hk); apply uv_ok_value; assumption ]
  | Hstep : step (state_eval (exp_comp (lexp_interface_expr (iexpr_interface_typerep _ _))) _ _) _ |- _ =>
    inversion Htyp; subst; inversion Hstep; subst;
    simpl in Hk; refine (ret_ok _ _ _ _ _ _ Hk); apply uv_ok_value; constructor
  (* ---- interface asks: handed to the driver loop ---- *)
  | Hstep : step (state_eval (exp_comp (lexp_interface_expr (iexpr_view_interface _ _))) _ _) _ |- _ =>
    inversion Htyp; subst; inversion Hstep; subst; payload_val Hsk Henv;
    match goal with Hd : tD_intDef_viewtype _ _ _ |- _ =>
      rewrite (tsubst_ftv_nil _ _ (tD_viewtype_ftv _ _ _ Hd (proj1 (proj2 Hsk)))) in Hk end;
    eapply state_ok_ask_view_interface; eassumption
  | Hstep : step (state_eval (exp_comp (lexp_interface_expr (iexpr_call_interface _ _ _))) _ _) _ |- _ =>
    inversion Htyp; subst; inversion Hstep; subst; payload_val Hsk Henv;
    match goal with Hd : tD_intDef_hasmethod _ _ _ _ |- _ =>
      rewrite (tsubst_ftv_nil _ _ (tD_hasmethod_ftv _ _ _ _ Hd (proj1 (proj2 Hsk)))) in Hk end;
    eapply state_ok_ask_call_interface; eassumption
  | Hstep : step (state_eval (exp_comp (lexp_interface_expr (iexpr_interface_signatory _ _))) _ _) _ |- _ =>
    inversion Htyp; subst; inversion Hstep; subst; payload_val Hsk Henv;
    simpl in Hk; eapply state_ok_ask_interface_signatory; eassumption
  | Hstep : step (state_eval (exp_comp (lexp_interface_expr (iexpr_interface_observer _ _))) _ _) _ |- _ =>
    inversion Htyp; subst; inversion Hstep; subst; payload_val Hsk Henv;
    simpl in Hk; eapply state_ok_ask_interface_observer; eassumption
  (* ---- required-interface casts: asks carrying the Iface1 value (+ the cid);
     K consumes the source type, a closed type so [G] computes away ---- *)
  | Hstep : step (state_eval (exp_comp (lexp_interface_expr (iexpr_from_required_interface _ _ _))) _ _) _ |- _ =>
    inversion Htyp; subst; inversion Hstep; subst; payload_val Hsk Henv;
    simpl in Hk; eapply state_ok_ask_from_required_interface; eassumption
  | Hstep : step (state_eval (exp_comp (lexp_interface_expr (iexpr_unsafe_from_required_interface _ _ _ _))) _ _) _ |- _ =>
    inversion Htyp; subst; inversion Hstep; subst;
    match goal with
    | [ Hae : aeval _ ?a (uval_value (val_to_interface _ _ _)), Hera : erase_e (texp_comp (tlexp_atom ?ta)) (exp_comp (lexp_atom ?a)),
        Hta : typing _ _ (texp_comp (tlexp_atom ?ta)) _ |- _ ] =>
        pose proof (uv_ok_value_inv _ _ _ (aeval_pres _ _ _ _ _ _ _ Hsk Hera Hta Henv Hae) _ eq_refl) as Hv; simpl in Hv
    end;
    match goal with
    | [ Hae : aeval _ ?a (uval_value (val_cid _)), Hera : erase_e (texp_comp (tlexp_atom ?ta)) (exp_comp (lexp_atom ?a)),
        Hta : typing _ _ (texp_comp (tlexp_atom ?ta)) _ |- _ ] =>
        pose proof (uv_ok_value_inv _ _ _ (aeval_pres _ _ _ _ _ _ _ Hsk Hera Hta Henv Hae) _ eq_refl) as Hc; simpl in Hc
    end;
    simpl in Hk; eapply state_ok_ask_unsafe_from_required_interface; eassumption
  (* ---- update questions: the question is typed by reading the source rule
     off the machine values; the table's types are closed ---- *)
  | Hstep : step (state_eval (exp_comp (lexp_update_expr (update_create _ _))) _ _) _ |- _ =>
    inversion Htyp; subst; inversion Hstep; subst;
    simpl in Hk; refine (ret_ok _ _ _ _ _ _ Hk); econstructor; [ eassumption | atom_arg Hsk Henv ]
  | Hstep : step (state_eval (exp_comp (lexp_update_expr (update_create_interface _ _))) _ _) _ |- _ =>
    inversion Htyp; subst; inversion Hstep; subst;
    simpl in Hk; refine (ret_ok _ _ _ _ _ _ Hk); econstructor; [ eassumption | atom_arg Hsk Henv ]
  | Hstep : step (state_eval (exp_comp (lexp_update_expr (update_fetch _ _))) _ _) _ |- _ =>
    inversion Htyp; subst; inversion Hstep; subst; payload_val Hsk Henv;
    simpl in Hk; refine (ret_ok _ _ _ _ _ _ Hk); econstructor; eassumption
  | Hstep : step (state_eval (exp_comp (lexp_update_expr (update_fetch_interface _ _))) _ _) _ |- _ =>
    inversion Htyp; subst; inversion Hstep; subst; payload_val Hsk Henv;
    simpl in Hk; refine (ret_ok _ _ _ _ _ _ Hk); econstructor; eassumption
  | Hstep : step (state_eval (exp_comp (lexp_update_expr (update_exercise _ _ _ _))) _ _) _ |- _ =>
    inversion Htyp; subst; inversion Hstep; subst; payload_val Hsk Henv;
    match goal with Hc : tD_ttplDef_chDef _ _ _ (chdef_choice _ _ _ _ _ _ _) |- _ =>
      destruct (tD_chDef_ftv _ _ _ _ _ _ _ _ _ _ Hc (proj1 (proj2 Hsk))) as [Hf5 Hf'] end;
    simpl in Hk; rewrite (tsubst_ftv_nil _ _ Hf') in Hk;
    refine (ret_ok _ _ _ _ _ _ Hk); econstructor; [ eassumption | eassumption | ];
    rewrite <- (tsubst_ftv_nil _ (rctx_sub G) Hf5); atom_arg Hsk Henv
  | Hstep : step (state_eval (exp_comp (lexp_update_expr (update_exercise_interface _ _ _ _ _))) _ _) _ |- _ =>
    inversion Htyp; subst; inversion Hstep; subst; payload_val Hsk Henv;
    match goal with Hc : tD_intDef_chDef _ _ _ (chdef_choice _ _ _ _ _ _ _) |- _ =>
      destruct (tD_intchDef_ftv _ _ _ _ _ _ _ _ _ _ Hc (proj1 (proj2 Hsk))) as [Hf5 Hf'] end;
    simpl in Hk; rewrite (tsubst_ftv_nil _ _ Hf') in Hk;
    refine (ret_ok _ _ _ _ _ _ Hk); econstructor; [ eassumption | eassumption | | ];
    [ rewrite <- (tsubst_ftv_nil _ (rctx_sub G) Hf5); atom_arg Hsk Henv
    | rewrite <- (tsubst_ftv_nil (t_tapp t_option (t_arr_multi (Cons_list_t _ Nil_list_t) t_bool)) (rctx_sub G));
      [ atom_arg Hsk Henv | simpl; rewrite Hf5; reflexivity ] ]
  | Hstep : step (state_eval (exp_comp (lexp_update_expr (update_exercise_by_key _ _ _ _))) _ _) _ |- _ =>
    inversion Htyp; subst; inversion Hstep; subst;
    match goal with Hc : tD_ttplDef_chDef _ _ _ (chdef_choice _ _ _ _ _ _ _), Hkt : tD_ttplDef_keytype _ _ _ |- _ =>
      destruct (tD_chDef_ftv _ _ _ _ _ _ _ _ _ _ Hc (proj1 (proj2 Hsk))) as [Hf2 Hf3];
      pose proof (tD_keytype_ftv _ _ _ Hkt (proj1 (proj2 Hsk))) as Hfk end;
    simpl in Hk; rewrite (tsubst_ftv_nil _ _ Hf3) in Hk;
    refine (ret_ok _ _ _ _ _ _ Hk); econstructor; [ eassumption | eassumption | | ];
    [ rewrite <- (tsubst_ftv_nil _ (rctx_sub G) Hfk); atom_arg Hsk Henv
    | rewrite <- (tsubst_ftv_nil _ (rctx_sub G) Hf2); atom_arg Hsk Henv ]
  | Hstep : step (state_eval (exp_comp (lexp_update_expr (update_fetch_by_key _ _))) _ _) _ |- _ =>
    inversion Htyp; subst; inversion Hstep; subst;
    match goal with Hkt : tD_ttplDef_keytype _ _ _ |- _ =>
      pose proof (tD_keytype_ftv _ _ _ Hkt (proj1 (proj2 Hsk))) as Hfk end;
    simpl in Hk; refine (ret_ok _ _ _ _ _ _ Hk); econstructor; [ eassumption | ];
    rewrite <- (tsubst_ftv_nil _ (rctx_sub G) Hfk); atom_arg Hsk Henv
  | Hstep : step (state_eval (exp_comp (lexp_update_expr (update_lookup_n_by_key _ _ _))) _ _) _ |- _ =>
    inversion Htyp; subst; inversion Hstep; subst;
    match goal with Hkt : tD_ttplDef_keytype _ _ _ |- _ =>
      pose proof (tD_keytype_ftv _ _ _ Hkt (proj1 (proj2 Hsk))) as Hfk end;
    simpl in Hk; refine (ret_ok _ _ _ _ _ _ Hk); econstructor; [ eassumption | ];
    rewrite <- (tsubst_ftv_nil _ (rctx_sub G) Hfk); atom_arg Hsk Henv
  (* ---- bind: a suspended pure binds its payload; a question is asked with a
     bind frame; an embedded expression is untypable as a payload ---- *)
  | Hstep : step (state_eval (exp_comp (lexp_update_expr (update_bind _ _ _))) _ _) _ |- _ =>
    inversion Htyp; subst; inversion Hstep; subst;
    match goal with
    | [ Hae : aeval _ ?a ?uv, Hera : erase_e (texp_comp (tlexp_atom ?ta)) (exp_comp (lexp_atom ?a)),
        Hta : typing _ _ (texp_comp (tlexp_atom ?ta)) _ |- _ ] =>
        pose proof (aeval_pres _ _ _ _ _ _ _ Hsk Hera Hta Henv Hae) as Hu; simpl in Hu end;
    match goal with Hta : typing _ _ (texp_comp (tlexp_atom _)) (t_tapp t_update ?t0) |- _ =>
      assert (Hf0 : fsk_t t0 = nil)
        by (pose proof (typing_fsk _ _ _ _ Hta (env_ok_src_fsk _ _ _ Henv) Hsk) as Hf;
            simpl in Hf; try (apply app_eq_nil in Hf as [_ Hf]); exact Hf) end;
    simpl in Hk;
    solve
      [ (* pure: bind the payload *)
        inversion Hu; subst;
        match goal with Ht2 : typing _ (ctx_cons_t _ _ _) _ _ |- _ =>
          eapply state_ok_eval with (rG5 := rctx_cons_t G _ _);
            [ eassumption | simpl; exact Ht2
            | constructor; [ exact Henv | exact Hf0 | assumption ]
            | simpl; exact Hk ] end
      | (* question: ask with a bind frame *)
        eapply state_ok_ask_update; [ exact Hu | ];
        match goal with Ht2 : typing _ (ctx_cons_t _ _ _) _ _ |- _ =>
          eapply kont_ok_kbind with (rG5 := G);
            [ exact Henv | eassumption | exact Hf0 | apply gen_refl | exact Ht2 | exact Hk ] end
      | (* embedded expression: run the thunk's body under its CAPTURED env with a
           run-and-bind frame.  The thunk types at [rG2](Update t2) and the atom at
           [G](Update t0); the two realized types coincide (inversion of uv_ok gives
           the equation), so the frame consumes the body's realized Update type. *)
        inversion Hu; subst;
        match goal with
        [ Heq : tsubst_t (rctx_sub _) _ = tsubst_t (rctx_sub _) _,
          Ht2 : typing _ (ctx_cons_t _ _ _) _ _ |- _ ] =>
          eapply state_ok_eval; [ | | eassumption | ];
            [ eassumption | eassumption
            | simpl; eapply kont_ok_krunbind with (rG5 := G);
                [ exact Henv | eassumption | exact Hf0 | | exact Ht2 | exact Hk ];
              rewrite Heq; apply gen_refl ] end ]
  (* ---- record construction: each field value, from the struct fold at the
     realized field type, exhibits the record at its named type (rec_mk_pres) ---- *)
  | Hstep : step (state_eval (exp_comp (lexp_rec_mk _ _)) _ _) _ |- _ =>
    inversion Htyp; subst; inversion Hstep; subst;
    simpl in Hk; refine (ret_ok _ _ _ _ _ _ Hk); apply uv_ok_value;
    eapply eval_rec_mk_pres; eassumption
  (* ---- record field update: the new field value keeps the record well-typed at
     its unchanged named type (rec_update_pres) ---- *)
  | Hstep : step (state_eval (exp_comp (lexp_rec_update _ _ _ _)) _ _) _ |- _ =>
    inversion Htyp; subst; inversion Hstep; subst;
    match goal with
    | [ Hae : aeval _ ?a (uval_value (val_rec _ _)), Hera : erase_e (texp_comp (tlexp_atom ?ta)) (exp_comp (lexp_atom ?a)),
        Hta : typing _ _ (texp_comp (tlexp_atom ?ta)) (t_name _ _) |- _ ] =>
        pose proof (uv_ok_value_inv _ _ _ (aeval_pres _ _ _ _ _ _ _ Hsk Hera Hta Henv Hae) _ eq_refl) as Hvrec;
        simpl in Hvrec end;
    match goal with
    | [ Hae : aeval _ ?a ?uv, Hera : erase_e (texp_comp (tlexp_atom ?ta)) (exp_comp (lexp_atom ?a)),
        Hta : typing _ _ (texp_comp (tlexp_atom ?ta)) (tsubst_t (mk_sub _) _) |- _ ] =>
        pose proof (aeval_pres _ _ _ _ _ _ _ Hsk Hera Hta Henv Hae) as Huvnew end;
    simpl in Hk; refine (ret_ok _ _ _ _ _ _ Hk); apply uv_ok_value;
    eapply rec_update_pres;
      [ exact Hsk | eapply env_ok_range_closed; exact Henv | eassumption | eassumption
      | eassumption | exact Hvrec | exact Huvnew | reflexivity ]
  (* ---- record projection: the projected field, typed at the realized instance
     of its declared type, is what the frame expects (rec_proj_pres) ---- *)
  | Hstep : step (state_eval (exp_comp (lexp_rec_proj _ _ _)) _ _) _ |- _ =>
    inversion Htyp; subst; inversion Hstep; subst;
    match goal with
    | [ Hae : aeval _ ?a (uval_value (val_rec _ _)), Hera : erase_e (texp_comp (tlexp_atom ?ta)) (exp_comp (lexp_atom ?a)),
        Hta : typing _ _ (texp_comp (tlexp_atom ?ta)) _ |- _ ] =>
        pose proof (uv_ok_value_inv _ _ _ (aeval_pres _ _ _ _ _ _ _ Hsk Hera Hta Henv Hae) _ eq_refl) as Hvrec;
        simpl in Hvrec end;
    refine (ret_ok _ _ _ _ _ _ Hk);
    eapply rec_proj_pres;
      [ exact Hsk | eapply env_ok_range_closed; exact Henv | eassumption | eassumption
      | eassumption | exact Hvrec | eassumption ]
  (* ---- variant construction: the payload, typed at the realized instance of
     the arm type, exhibits the value at the realized named type (variant_pres) ---- *)
  | Hstep : step (state_eval (exp_comp (lexp_variant _ _ _)) _ _) _ |- _ =>
    inversion Htyp; subst; inversion Hstep; subst;
    simpl in Hk; refine (ret_ok _ _ _ _ _ _ Hk); apply uv_ok_value;
    match goal with
    | [ Hae : aeval _ ?a ?uv, Hera : erase_e (texp_comp (tlexp_atom ?ta)) (exp_comp (lexp_atom ?a)),
        Hta : typing _ _ (texp_comp (tlexp_atom ?ta)) _ |- _ ] =>
        pose proof (aeval_pres _ _ _ _ _ _ _ Hsk Hera Hta Henv Hae) as Huv end;
    eapply variant_pres;
      [ exact Hsk | exact Henv | eassumption | eassumption | eassumption | exact Huv ]
  (* guards: a handled head must not fall through to the catch-all *)
  | Htyp : typing _ _ (texp_comp (tlexp_tlam _ _ _)) _ |- _ => fail 1 "tlam case open"
  | Htyp : typing _ _ (texp_comp (tlexp_tapp _ _)) _ |- _ => fail 1 "tapp case open"
  | Htyp : typing _ _ (texp_let _ _ _ _) _ |- _ => fail 1 "let case open"
  | Hstep : step (state_eval (exp_comp (lexp_toplevel _)) _ _) _ |- _ => fail 1 "toplevel case open"
  | Hstep : step (state_eval (exp_comp (lexp_builtin _)) _ _) _ |- _ => fail 1 "builtin case open"
  | Hstep : step (state_eval (exp_comp (lexp_update_expr (update_pure _))) _ _) _ |- _ => fail 1 "pure case open"
  | Hstep : step (state_eval (exp_comp (lexp_equality _ _)) _ _) _ |- _ => fail 1 "equality case open"
  | Hstep : step (state_eval (exp_comp (lexp_throw _ _)) _ _) _ |- _ => fail 1 "throw case open"
  | Hstep : step (state_eval (exp_comp (lexp_enum _ _)) _ _) _ |- _ => fail 1 "enum case open"
  | Hstep : step (state_eval (exp_comp (lexp_typerep _)) _ _) _ |- _ => fail 1 "typerep case open"
  | Hstep : step (state_eval (exp_comp (lexp_to_any _ _)) _ _) _ |- _ => fail 1 "to_any case open"
  | Hstep : step (state_eval (exp_comp (lexp_to_any_exception _ _)) _ _) _ |- _ => fail 1 "to_any_exception case open"
  | Hstep : step (state_eval (exp_comp (lexp_interface_expr (iexpr_to_interface _ _ _))) _ _) _ |- _ => fail 1 "to_interface case open"
  | Hstep : step (state_eval (exp_comp (lexp_some _)) _ _) _ |- _ => fail 1 "some case open"
  | Hstep : step (state_eval (exp_comp (lexp_cons _ _)) _ _) _ |- _ => fail 1 "cons case open"
  | Hstep : step (state_eval (exp_comp (lexp_from_any _ _)) _ _) _ |- _ => fail 1 "from_any case open"
  | Hstep : step (state_eval (exp_comp (lexp_from_any_exception _ _)) _ _) _ |- _ => fail 1 "from_any_exception case open"
  | Hstep : step (state_eval (exp_comp (lexp_interface_expr (iexpr_from_interface _ _ _))) _ _) _ |- _ => fail 1 "from_interface case open"
  | Hstep : step (state_eval (exp_comp (lexp_interface_expr (iexpr_unsafe_from_interface _ _ _ _))) _ _) _ |- _ => fail 1 "unsafe_from_interface case open"
  | Hstep : step (state_eval (exp_comp (lexp_interface_expr (iexpr_interface_typerep _ _))) _ _) _ |- _ => fail 1 "interface_typerep case open"
  | Hstep : step (state_eval (exp_comp (lexp_interface_expr (iexpr_view_interface _ _))) _ _) _ |- _ => fail 1 "view_interface case open"
  | Hstep : step (state_eval (exp_comp (lexp_interface_expr (iexpr_call_interface _ _ _))) _ _) _ |- _ => fail 1 "call_interface case open"
  | Hstep : step (state_eval (exp_comp (lexp_interface_expr (iexpr_interface_signatory _ _))) _ _) _ |- _ => fail 1 "interface_signatory case open"
  | Hstep : step (state_eval (exp_comp (lexp_interface_expr (iexpr_interface_observer _ _))) _ _) _ |- _ => fail 1 "interface_observer case open"
  | Hstep : step (state_eval (exp_comp (lexp_interface_expr (iexpr_from_required_interface _ _ _))) _ _) _ |- _ => fail 1 "from_required_interface case open"
  | Hstep : step (state_eval (exp_comp (lexp_interface_expr (iexpr_unsafe_from_required_interface _ _ _ _))) _ _) _ |- _ => fail 1 "unsafe_from_required_interface case open"
  | Hstep : step (state_eval (exp_comp (lexp_update_expr (update_create _ _))) _ _) _ |- _ => fail 1 "create case open"
  | Hstep : step (state_eval (exp_comp (lexp_update_expr (update_create_interface _ _))) _ _) _ |- _ => fail 1 "create_interface case open"
  | Hstep : step (state_eval (exp_comp (lexp_update_expr (update_fetch _ _))) _ _) _ |- _ => fail 1 "fetch case open"
  | Hstep : step (state_eval (exp_comp (lexp_update_expr (update_fetch_interface _ _))) _ _) _ |- _ => fail 1 "fetch_interface case open"
  | Hstep : step (state_eval (exp_comp (lexp_update_expr (update_exercise _ _ _ _))) _ _) _ |- _ => fail 1 "exercise case open"
  | Hstep : step (state_eval (exp_comp (lexp_update_expr (update_exercise_interface _ _ _ _ _))) _ _) _ |- _ => fail 1 "exercise_interface case open"
  | Hstep : step (state_eval (exp_comp (lexp_update_expr (update_exercise_by_key _ _ _ _))) _ _) _ |- _ => fail 1 "exercise_by_key case open"
  | Hstep : step (state_eval (exp_comp (lexp_update_expr (update_fetch_by_key _ _))) _ _) _ |- _ => fail 1 "fetch_by_key case open"
  | Hstep : step (state_eval (exp_comp (lexp_update_expr (update_lookup_n_by_key _ _ _))) _ _) _ |- _ => fail 1 "lookup_n_by_key case open"
  | Hstep : step (state_eval (exp_comp (lexp_update_expr (update_bind _ _ _))) _ _) _ |- _ => fail 1 "bind case open"
  | Hstep : step (state_eval (exp_comp (lexp_app _ _)) _ _) _ |- _ => fail 1 "app case open"
  | Hstep : step (state_eval (exp_comp (lexp_update_expr (update_try_catch _ _ _))) _ _) _ |- _ => fail 1 "try_catch case open"
  | Hstep : step (state_eval (exp_comp (lexp_struct_mk _)) _ _) _ |- _ => fail 1 "struct_mk case open"
  | Hstep : step (state_eval (exp_comp (lexp_textmap _)) _ _) _ |- _ => fail 1 "textmap case open"
  | Hstep : step (state_eval (exp_comp (lexp_genmap _)) _ _) _ |- _ => fail 1 "genmap case open"
  | Hstep : step (state_eval (exp_comp (lexp_struct_proj _ _)) _ _) _ |- _ => fail 1 "struct_proj case open"
  | Hstep : step (state_eval (exp_comp (lexp_struct_update _ _ _)) _ _) _ |- _ => fail 1 "struct_update case open"
  | Hstep : step (state_eval (exp_comp (lexp_variant _ _ _)) _ _) _ |- _ => fail 1 "variant case open"
  | Hstep : step (state_eval (exp_comp (lexp_rec_proj _ _ _)) _ _) _ |- _ => fail 1 "rec_proj case open"
  | Hstep : step (state_eval (exp_comp (lexp_rec_update _ _ _ _)) _ _) _ |- _ => fail 1 "rec_update case open"
  | Hstep : step (state_eval (exp_comp (lexp_rec_mk _ _)) _ _) _ |- _ => fail 1 "rec_mk case open"
  | _ => try solve [ inversion Hstep ]
  end.
Qed.

(* ===================================================================== *)
(* Returning a closure into a kapp frame.  typ_app is exact-arity and the *)
(* frame types every argument against the parameter list, so under/over-  *)
(* application is untypable; in the exact case the body runs in the       *)
(* closure's realized context extended by the parameters.                 *)
(* ===================================================================== *)
Definition len_var (l : list_nat) : nat := List.length (unmake_list_nat l).
Definition len_uv (l : list_updatevalue) : nat := List.length (unmake_list_updatevalue l).
Definition len_t (l : list_t) : nat := List.length (unmake_list_t l).

Lemma len_var_app : forall a b, len_var (app_list_var a b) = len_var a + len_var b.
Proof. unfold len_var, app_list_var; induction a; simpl; intros; [ reflexivity | rewrite IHa; reflexivity ]. Qed.
Lemma len_uv_app : forall a b, len_uv (app_list_updatevalue a b) = len_uv a + len_uv b.
Proof. unfold len_uv; induction a; simpl; intros; [ reflexivity | rewrite IHa; reflexivity ]. Qed.
Lemma len_var_cons : forall x l, len_var (Cons_list_var x l) = S (len_var l).
Proof. reflexivity. Qed.
Lemma len_var_nil : len_var Nil_list_var = 0.
Proof. reflexivity. Qed.
Lemma len_uv_cons : forall uv l, len_uv (Cons_list_updatevalue uv l) = S (len_uv l).
Proof. reflexivity. Qed.
Lemma len_uv_nil : len_uv Nil_list_updatevalue = 0.
Proof. reflexivity. Qed.
Lemma len_t_tsubst : forall sub l, len_t (tsubst_t_list sub l) = len_t l.
Proof. unfold len_t; induction l; simpl; [ reflexivity | rewrite IHl; reflexivity ]. Qed.
Lemma len_zip : forall xu, len_var (zip_fst xu) = len_uv (zip_snd xu).
Proof. unfold len_var, len_uv, make_list_var; induction xu; simpl; [ reflexivity | rewrite IHxu; reflexivity ]. Qed.
Lemma len_params : forall xt,
    len_t (make_list_t (map_list_nat_t (fun (x_:nat) (t_:t) => t_) xt))
    = len_var (make_list_var (map_list_nat_t (fun (x_:nat) (t_:t) => x_) xt)).
Proof. unfold len_t, len_var, make_list_var; induction xt; simpl; [ reflexivity | rewrite IHxt; reflexivity ]. Qed.
Lemma kapp_fold_len : forall tD uvs ts, kont_ok_kapp_fold tD uvs ts -> len_uv uvs = len_t ts.
Proof. unfold len_uv, len_t; intros tD uvs ts H; induction H as [ | ? ? ? ? ? ? ? IH ]; simpl; [ reflexivity | rewrite IH; reflexivity ]. Qed.

Lemma unmake_make_nat : forall l, unmake_list_nat (make_list_nat l) = l.
Proof. induction l; simpl; congruence. Qed.
Lemma make_list_var_inj : forall l1 l2, make_list_var l1 = make_list_var l2 -> l1 = l2.
Proof. unfold make_list_var; intros l1 l2 H; rewrite <- (unmake_make_nat l1), <- (unmake_make_nat l2), H; reflexivity. Qed.

Lemma rctx_ctx_fold : forall L (g : rG),
    rctx_ctx (fold_left (fun g p => rctx_cons_t g (fst p) (snd p)) L g)
    = fold_left (fun g p => ctx_cons_t g (fst p) (snd p)) L (rctx_ctx g).
Proof. induction L; simpl; intros; [ reflexivity | rewrite IHL; reflexivity ]. Qed.
Lemma rctx_sub_fold : forall L (g : rG),
    rctx_sub (fold_left (fun g p => rctx_cons_t g (fst p) (snd p)) L g) = rctx_sub g.
Proof. induction L; simpl; intros; [ reflexivity | rewrite IHL; reflexivity ]. Qed.

(* Binding the parameters: the frame's arguments realize the source types. *)
Lemma kapp_env_ok : forall tD (xu : list_nat_updatevalue) (xt : list_nat_t) E (g : rG),
    env_ok tD E g ->
    map_list_nat_updatevalue (fun (x_:nat) (uv_:updatevalue) => x_) xu
      = map_list_nat_t (fun (x_:nat) (t_:t) => x_) xt ->
    fsk_t_list (make_list_t (map_list_nat_t (fun (x_:nat) (t_:t) => t_) xt)) = nil ->
    kont_ok_kapp_fold tD (zip_snd xu)
      (tsubst_t_list (rctx_sub g) (make_list_t (map_list_nat_t (fun (x_:nat) (t_:t) => t_) xt))) ->
    env_ok tD (fold_left (fun e p => env_cons e (fst p) (snd p)) (unmake_list_nat_updatevalue xu) E)
              (fold_left (fun g p => rctx_cons_t g (fst p) (snd p)) (unmake_list_nat_t xt) g).
Proof.
  intros tD xu; induction xu as [ | x uv xu IH ]; intros xt E g Henv Hxs Hfsk Hf;
    destruct xt as [ | x' t' xt ]; simpl in *; try discriminate.
  - assumption.
  - injection Hxs as Hx Hxs; subst x'.
    apply app_eq_nil in Hfsk; destruct Hfsk as [Hfsk1 Hfsk2].
    inversion Hf; subst.
    apply IH; try assumption.
    constructor; assumption.
Qed.

Lemma kapp_exact_pres : forall tD (xu : list_nat_updatevalue) e5 E' K5 t5 t',
    val_ok tD (val_clo (zip_fst xu) e5 E') t5 ->
    kont_ok tD (kont_kapp (zip_snd xu) K5) t5 t' ->
    state_ok tD (state_eval e5 (fold_left (fun e p => env_cons e (fst p) (snd p)) (unmake_list_nat_updatevalue xu) E') K5).
Proof.
  intros tD xu e5 E' K5 t5 t' Hv Hk.
  (* val_ok's gen rule also fits a closure; the kapp frame then wants an arrow
     where the type is a forall, so that branch dies in the frame's inversion.
     The frame's inversion also computes the realized arrow apart. *)
  inversion Hv; subst; inversion Hk; subst.
  match goal with Hxs : make_list_var _ = make_list_var _ |- _ => apply make_list_var_inj in Hxs end.
  match goal with Hfsk : fsk_t (t_arr_multi _ _) = nil |- _ =>
    simpl in Hfsk; apply app_eq_nil in Hfsk; destruct Hfsk as [Hfsk _] end.
  match goal with Ht : typing _ (fold_left _ (unmake_list_nat_t ?xt) (rctx_ctx ?g)) _ _ |- _ =>
    eapply state_ok_eval with (rG5 := fold_left (fun g p => rctx_cons_t g (fst p) (snd p)) (unmake_list_nat_t xt) g) end.
  - eassumption.
  - rewrite rctx_ctx_fold; eassumption.
  - eapply kapp_env_ok; try eassumption. symmetry; eassumption.
  - rewrite rctx_sub_fold; eassumption.
Qed.

Lemma kapp_under_absurd : forall tD (xu : list_nat_updatevalue) x rest e5 E' K5 t5 t' (P : Prop),
    val_ok tD (val_clo (app_list_var (zip_fst xu) (Cons_list_var x (app_list_var rest Nil_list_var))) e5 E') t5 ->
    kont_ok tD (kont_kapp (zip_snd xu) K5) t5 t' -> P.
Proof.
  intros tD xu x rest e5 E' K5 t5 t' P Hv Hk.
  inversion Hv; subst; inversion Hk; subst.
  match goal with Hf : kont_ok_kapp_fold _ _ _ |- _ =>
    apply kapp_fold_len in Hf; rewrite len_t_tsubst, len_params in Hf end.
  match goal with Hxs : make_list_var _ = _ |- _ =>
    apply (f_equal len_var) in Hxs;
    repeat (rewrite len_var_app in Hxs || rewrite len_var_cons in Hxs || rewrite len_var_nil in Hxs) end.
  rewrite len_zip in *. exfalso; lia.
Qed.

Lemma kapp_over_absurd : forall tD (xu : list_nat_updatevalue) uv rest e5 E' K5 t5 t' (P : Prop),
    val_ok tD (val_clo (zip_fst xu) e5 E') t5 ->
    kont_ok tD (kont_kapp (app_list_updatevalue (zip_snd xu)
                 (Cons_list_updatevalue uv (app_list_updatevalue rest Nil_list_updatevalue))) K5) t5 t' -> P.
Proof.
  intros tD xu uv rest e5 E' K5 t5 t' P Hv Hk.
  inversion Hv; subst; inversion Hk; subst.
  match goal with Hf : kont_ok_kapp_fold _ _ _ |- _ =>
    apply kapp_fold_len in Hf; rewrite len_t_tsubst, len_params in Hf;
    repeat (rewrite len_uv_app in Hf || rewrite len_uv_cons in Hf || rewrite len_uv_nil in Hf) end.
  match goal with Hxs : make_list_var _ = make_list_var _ |- _ => apply (f_equal len_var) in Hxs end.
  rewrite len_zip in *. exfalso; lia.
Qed.

(* ===================================================================== *)
(* The eq-state.  Both operands share one type; the structural rules      *)
(* recurse (variant/some/to-wrappers), push keq frames (cons, rows, maps)   *)
(* answer/fail outright.  Two values at a forall are generalized from     *)
(* possibly different constants, so they are first retyped at ONE         *)
(* non-forall instance (val_ok_common, via val_ok_inst).                   *)
(* ===================================================================== *)
Definition nonforall (t5 : t) : Prop := forall al k5 s, t5 <> t_forall al k5 s.

Lemma val_ok_common : forall tD v1 t5, tD_ok tD -> val_ok tD v1 t5 ->
    forall v2, val_ok tD v2 t5 ->
    exists t0, nonforall t0 /\ val_ok tD v1 t0 /\ val_ok tD v2 t0.
Proof.
  intros tD v1 t5 Hsk H; pose proof H as Hkeep; revert Hkeep; induction H; intros Hkeep w Hw;
    try solve [ eexists; split; [ | split; [ exact Hkeep | exact Hw ] ];
                intros ? ? ? Hc; simpl in Hc; discriminate ].
  (* gen: instantiate w at the same constant and recurse *)
  match goal with Hg : val_ok _ w (t_forall ?al _ ?s), Hsk5 : ~ In ?sk (fsk_t ?s) |- _ =>
    pose proof (val_ok_inst _ _ _ _ _ Hsk Hg (t_skolem sk) eq_refl) as Hw'; rewrite <- mk_sub1 in Hw' end.
  eapply IHval_ok; eassumption.
Qed.

(* the snoc-style lookup is functional: it finds the LAST binding of V *)
Lemma unmake_Varname_t_inj : forall L M,
    unmake_list_Varname_t L = unmake_list_Varname_t M -> L = M.
Proof.
  induction L as [ | V t5 L IH ]; intros M H; destruct M as [ | V' t' M ]; simpl in H; try discriminate.
  - reflexivity.
  - injection H as H1 H2 H3; subst; f_equal; apply IH; assumption.
Qed.

Lemma app_nil_r_Vt : forall L, app_list_Varname_t L Nil_list_Varname_t = L.
Proof. induction L; cbn; congruence. Qed.

(* cons-form head/tail injectivity (replaces the old snoc app_inj_tail split) *)
Lemma cons_Varname_t_inj : forall V t5 L V' t' M,
    app_list_Varname_t (Cons_list_Varname_t V t5 Nil_list_Varname_t) (app_list_Varname_t L Nil_list_Varname_t)
    = app_list_Varname_t (Cons_list_Varname_t V' t' Nil_list_Varname_t) (app_list_Varname_t M Nil_list_Varname_t) ->
    L = M /\ V = V' /\ t5 = t'.
Proof.
  intros V t5 L V' t' M H. cbn in H. injection H as HV Ht HLM.
  rewrite !app_nil_r_Vt in HLM. auto.
Qed.

Lemma V_t_list_lookup_fun : forall VL V t1, V_t_list_lookup VL V t1 ->
    forall t2, V_t_list_lookup VL V t2 -> t1 = t2.
Proof.
  intros VL V t1 H; induction H as [ L V0 t0 | L V' t' V0 t0 Hne Hl IH ]; intros t2 H2;
    inversion H2; subst;
    repeat match goal with He : app_list_Varname_t _ _ = app_list_Varname_t _ _ |- _ =>
      rewrite !app_nil_r_Vt in He; subst end;
    solve [ reflexivity | exfalso; congruence | eapply IH; eassumption ].
Qed.

Lemma tD_varDef_one_fun : forall tD T V ps1 t1, tD_varDef_one tD T V ps1 t1 ->
    forall ps2 t2, tD_varDef_one tD T V ps2 t2 -> ps1 = ps2 /\ t1 = t2.
Proof.
  intros tD T V ps1 t1 H1 ps2 t2 H2; inversion H1; subst; inversion H2; subst.
  match goal with Ha : tD_varDef _ _ _, Hb : tD_varDef _ _ (vardef_variant ps2 _) |- _ =>
    pose proof (tD_varDef_fun _ _ _ Ha _ Hb) as Heq; injection Heq as Hps HVL; subst end.
  split; [ reflexivity | eapply V_t_list_lookup_fun; eassumption ].
Qed.

(* a nominal type's parameter row is fixed by its type column and its
   (declared) parameter/kind column *)
Lemma t_nat_k_list_eq : forall L1 L2 : list_t_nat_k,
    make_list_t (map_list_t_nat_k (fun (t_:t) (al_:nat) (k_:k) => t_) L1)
      = make_list_t (map_list_t_nat_k (fun (t_:t) (al_:nat) (k_:k) => t_) L2) ->
    make_list_typaram_k (map_list_t_nat_k (fun (t_:t) (al_:nat) (k_:k) => (al_,k_)) L1)
      = make_list_typaram_k (map_list_t_nat_k (fun (t_:t) (al_:nat) (k_:k) => (al_,k_)) L2) ->
    L1 = L2.
Proof.
  induction L1 as [ | t1 al1 k1 L1 IH ]; intros L2 Ht Hp; destruct L2 as [ | t2 al2 k2 L2 ];
    simpl in *; try discriminate.
  - reflexivity.
  - injection Ht as Ht HtL; injection Hp as Hal Hk HpL; subst; f_equal; apply IH; assumption.
Qed.

(* the keq chains laid down by the row/map equalities are well-typed frames *)
Lemma keq_struct_kont : forall tD Z L ls1,
    val_ok_struct_mk_fold tD (make_list_label_updatevalue
      (map_list_label_updatevalue_updatevalue (fun (l_:label) (uv_:updatevalue) (uw_:updatevalue) => (l_,uv_)) Z)) L ls1 ->
    forall ls2, val_ok_struct_mk_fold tD (make_list_label_updatevalue
      (map_list_label_updatevalue_updatevalue (fun (l_:label) (uv_:updatevalue) (uw_:updatevalue) => (l_,uw_)) Z)) L ls2 ->
    forall K t', kont_ok tD K t_bool t' ->
    kont_ok tD (build_keq_list (make_list_updatevalue_updatevalue
      (map_list_label_updatevalue_updatevalue (fun (l_:label) (uv_:updatevalue) (uw_:updatevalue) => (uv_,uw_)) Z)) K) t_bool t'.
Proof.
  intros tD Z; induction Z as [ | l uv uw Z IH ]; intros L ls1 H1 ls2 H2 K t' Hk; simpl in *.
  - exact Hk.
  - inversion H1; subst; inversion H2; subst.
    eapply kont_ok_keq; [ eassumption | eassumption | eapply IH; eassumption ].
Qed.

Lemma keq_rec_kont : forall tD tal Z L,
    val_ok_rec_mk_fold tD tal (make_list_label_updatevalue
      (map_list_label_updatevalue_updatevalue (fun (l_:label) (uv_:updatevalue) (uw_:updatevalue) => (l_,uv_)) Z)) L ->
    val_ok_rec_mk_fold tD tal (make_list_label_updatevalue
      (map_list_label_updatevalue_updatevalue (fun (l_:label) (uv_:updatevalue) (uw_:updatevalue) => (l_,uw_)) Z)) L ->
    forall K t', kont_ok tD K t_bool t' ->
    kont_ok tD (build_keq_list (make_list_updatevalue_updatevalue
      (map_list_label_updatevalue_updatevalue (fun (l_:label) (uv_:updatevalue) (uw_:updatevalue) => (uv_,uw_)) Z)) K) t_bool t'.
Proof.
  intros tD tal Z; induction Z as [ | l uv uw Z IH ]; intros L H1 H2 K t' Hk; simpl in *.
  - exact Hk.
  - inversion H1; subst; inversion H2; subst.
    eapply kont_ok_keq; [ eassumption | eassumption | eapply IH; eassumption ].
Qed.

Lemma keq2_textmap_kont : forall tD Z t5,
    val_ok_textmap_fold tD t5 (make_list_mapentry (map_list_updatevalue_updatevalue_updatevalue_updatevalue
      (fun (uv_:updatevalue) (uv'_:updatevalue) (uw_:updatevalue) (uw'_:updatevalue) => (me_entry uv_ uv'_)) Z)) ->
    val_ok_textmap_fold tD t5 (make_list_mapentry (map_list_updatevalue_updatevalue_updatevalue_updatevalue
      (fun (uv_:updatevalue) (uv'_:updatevalue) (uw_:updatevalue) (uw'_:updatevalue) => (me_entry uw_ uw'_)) Z)) ->
    forall K t', kont_ok tD K t_bool t' ->
    kont_ok tD (build_keq_list2 (make_list_updatevalue_updatevalue_updatevalue_updatevalue
      (map_list_updatevalue_updatevalue_updatevalue_updatevalue
        (fun (uv_:updatevalue) (uv'_:updatevalue) (uw_:updatevalue) (uw'_:updatevalue) => (uv_,uw_,uv'_,uw'_)) Z)) K) t_bool t'.
Proof.
  intros tD Z; induction Z as [ | uv uv' uw uw' Z IH ]; intros t5 H1 H2 K t' Hk; simpl in *.
  - exact Hk.
  - inversion H1; subst; inversion H2; subst.
    match goal with Ha : mapentry_ok _ (me_entry uv uv') _ _, Hb : mapentry_ok _ (me_entry uw uw') _ _ |- _ =>
      inversion Ha; subst; inversion Hb; subst end.
    eapply kont_ok_keq; [ eassumption | eassumption
                        | eapply kont_ok_keq; [ eassumption | eassumption | eapply IH; eassumption ] ].
Qed.

Lemma keq2_genmap_kont : forall tD Z t1 t2,
    val_ok_genmap_fold tD t1 t2 (make_list_mapentry (map_list_updatevalue_updatevalue_updatevalue_updatevalue
      (fun (uv_:updatevalue) (uv'_:updatevalue) (uw_:updatevalue) (uw'_:updatevalue) => (me_entry uv_ uv'_)) Z)) ->
    val_ok_genmap_fold tD t1 t2 (make_list_mapentry (map_list_updatevalue_updatevalue_updatevalue_updatevalue
      (fun (uv_:updatevalue) (uv'_:updatevalue) (uw_:updatevalue) (uw'_:updatevalue) => (me_entry uw_ uw'_)) Z)) ->
    forall K t', kont_ok tD K t_bool t' ->
    kont_ok tD (build_keq_list2 (make_list_updatevalue_updatevalue_updatevalue_updatevalue
      (map_list_updatevalue_updatevalue_updatevalue_updatevalue
        (fun (uv_:updatevalue) (uv'_:updatevalue) (uw_:updatevalue) (uw'_:updatevalue) => (uv_,uw_,uv'_,uw'_)) Z)) K) t_bool t'.
Proof.
  intros tD Z; induction Z as [ | uv uv' uw uw' Z IH ]; intros t1 t2 H1 H2 K t' Hk; simpl in *.
  - exact Hk.
  - inversion H1; subst; inversion H2; subst.
    match goal with Ha : mapentry_ok _ (me_entry uv uv') _ _, Hb : mapentry_ok _ (me_entry uw uw') _ _ |- _ =>
      inversion Ha; subst; inversion Hb; subst end.
    eapply kont_ok_keq; [ eassumption | eassumption
                        | eapply kont_ok_keq; [ eassumption | eassumption | eapply IH; eassumption ] ].
Qed.

Lemma eq_pres : forall tD uv1 uv2 K t5 t' st', tD_wf tD -> tD_ok tD ->
    uv_ok tD uv1 t5 -> uv_ok tD uv2 t5 -> kont_ok tD K t_bool t' ->
    step (state_cmp uv1 uv2 K) st' -> state_ok tD st'.
Proof.
  intros tD uv1 uv2 K t5 t' st' Hwf Hsk H1 H2 Hk Hstep.
  inversion Hstep; subst;
    (* failures and constant answers *)
    try solve [ eapply state_ok_throw; [ constructor | eassumption ]
              | eapply state_ok_ret_val; [ constructor | eassumption ] ].
  (* the structural rules: both operands are values; retype them at one
     non-forall type, then read their shapes off val_ok *)
  all: match goal with H1 : uv_ok _ (uval_value ?v1) _, H2 : uv_ok _ (uval_value ?v2) _ |- _ =>
         apply uv_ok_value_inv with (v := v1) in H1; [ | reflexivity ];
         apply uv_ok_value_inv with (v := v2) in H2; [ | reflexivity ];
         destruct (val_ok_common _ _ _ Hsk H1 _ H2) as [t0 [Hnf [Hv1 Hv2]]]; clear H1 H2 end.
  all: inversion Hv1; subst; try solve [ exfalso; eapply Hnf; reflexivity ];
       inversion Hv2; subst; try solve [ exfalso; eapply Hnf; reflexivity ].
  all: first
    [ (* variant: one definition, one constructor type, one parameter row *)
      match goal with Ha : tD_varDef_one _ ?T ?V _ _, Hb : tD_varDef_one _ ?T ?V _ _,
                      Hts : make_list_t _ = make_list_t _ |- _ =>
        destruct (tD_varDef_one_fun _ _ _ _ _ Ha _ _ Hb) as [Hps Hs];
        pose proof (t_nat_k_list_eq _ _ Hts Hps); subst;
        eapply state_ok_eq; eassumption end
    | (* record rows *)
      match goal with Ha : tD_recDef _ ?T (recdef_record _ _), Hb : tD_recDef _ ?T (recdef_record _ _),
                      Hts : make_list_t _ = make_list_t _ |- _ =>
        pose proof (tD_recDef_fun _ _ _ Ha _ Hb) as Hr; injection Hr as Hps HL;
        pose proof (t_nat_k_list_eq _ _ Hts Hps); subst;
        eapply state_ok_ret_val; [ constructor | eapply keq_rec_kont; eassumption ] end
    | (* struct rows *)
      solve [ eapply state_ok_ret_val; [ constructor | eapply keq_struct_kont; eassumption ] ]
    | (* maps *)
      solve [ eapply state_ok_ret_val; [ constructor | eapply keq2_textmap_kont; eassumption ] ]
    | solve [ eapply state_ok_ret_val; [ constructor | eapply keq2_genmap_kont; eassumption ] ]
    | (* cons: two frames *)
      solve [ eapply state_ok_ret_val;
              [ constructor | eapply kont_ok_keq; [ eassumption | eassumption | eapply kont_ok_keq; eassumption ] ] ]
    | (* some / to_interface / to_any / to_any_exception: recurse on the payloads *)
      solve [ eapply state_ok_eq; solve [ eassumption | apply uv_ok_value; eassumption ] ] ].
Qed.

(* ===================================================================== *)
(* PRESERVATION: dispatch on state_ok, then on the step.                  *)
(* ===================================================================== *)
Theorem preservation : forall tD st5 st', tD_wf tD -> tD_ok tD ->
    state_ok tD st5 -> step st5 st' -> state_ok tD st'.
Proof.
  intros tD st5 st' Hwf Hsk Hok Hstep.
  inversion Hok; subst;
    (* asks (and a suspended payload at halt) have no pure step *)
    try solve [ inversion Hstep ].
  - (* eval: per head *) eapply eval_pres; eassumption.
  - (* eq: per operand shape *) eapply eq_pres; [ exact Hwf | exact Hsk | | | | exact Hstep ]; eassumption.
  - (* ret of a value: dispatch on the frame *)
    inversion Hstep; subst;
    match goal with
    | Hk : kont_ok _ (kont_klet _ _ _ _) _ _ |- _ =>
        inversion Hk; subst;
        eapply state_ok_eval with (rG5 := rctx_cons_t _ _ _);
          [ eassumption | simpl; eassumption
          | constructor; [ assumption | assumption | apply uv_ok_value; eapply val_ok_gens; eassumption ]
          | simpl; eassumption ]
    | Hk : kont_ok _ (kont_kbind _ _ _ _) _ _ |- _ =>
        inversion Hk; subst;
        eapply state_ok_eval with (rG5 := rctx_cons_t _ _ _);
          [ eassumption | simpl; eassumption
          | constructor; [ assumption | assumption | apply uv_ok_value; eapply val_ok_gens; eassumption ]
          | simpl; eassumption ]
    | Hk : kont_ok _ (kont_keq _ _ _) _ _ |- state_ok _ (state_cmp _ _ _) =>
        inversion Hk; subst;
        eapply state_ok_eq; eassumption
    | Hk : kont_ok _ (kont_keq _ _ _) _ _ |- state_ok _ (state_ret _ _) =>
        inversion Hk; subst;
        eapply state_ok_ret_val; [ constructor | eassumption ]
    | Hk : kont_ok _ (kont_kapp _ _) _ _ |- _ =>
        solve [ eapply kapp_exact_pres; eassumption
              | eapply kapp_under_absurd; eassumption
              | eapply kapp_over_absurd; eassumption ]
    (* try/catch frames *)
    | Hk : kont_ok _ (kont_ktrycatch _ _ _ _ _) _ _ |- _ =>
        inversion Hk; subst;
        eapply state_ok_eval; [ eassumption | eassumption | eassumption | eapply kont_ok_kcatch1; eassumption ]
    | Hk : kont_ok _ (kont_kcatch1 _ _ _ _) _ _ |- _ =>
        inversion Hk; subst; eapply state_ok_ret_val; eassumption
    | Hk : kont_ok _ (kont_kcatch2 _ _ _ _ _ _) _ _ |- _ =>
        inversion Hk; subst;
        eapply state_ok_eval with (rG5 := rctx_cons_t _ _ t_anyexception);
          [ eassumption | simpl; eassumption
          | constructor; [ eassumption | reflexivity | apply uv_ok_value; simpl; eassumption ]
          | simpl; eapply kont_ok_kcatching; eassumption ]
    | Hk : kont_ok _ (kont_kcatching _ _ _) _ _ |- _ =>
        inversion Hk; subst;
        first [ eapply state_ok_throw; [ constructor; eassumption | eassumption ]
              | match goal with Hv : val_ok _ (val_some _) _ |- _ => inversion Hv; subst end;
                eapply ret_ok; eassumption ]
    end.
  - (* ret of a suspended payload under klet *)
    inversion Hstep; subst.
    match goal with Hk : kont_ok _ (kont_klet _ _ _ _) _ _ |- _ => inversion Hk; subst end.
    eapply state_ok_eval with (rG5 := rctx_cons_t _ _ _);
      [ eassumption | simpl; eassumption
      | constructor; [ assumption | assumption | eapply uv_ok_gens; eassumption ]
      | simpl; eassumption ].
  - (* ret of a suspended payload under kbind *)
    inversion Hstep; subst.
    match goal with Hk : kont_ok _ (kont_kbind _ _ _ _) _ _ |- _ => inversion Hk; subst end.
    eapply state_ok_eval with (rG5 := rctx_cons_t _ _ _);
      [ eassumption | simpl; eassumption
      | constructor; [ assumption | assumption | eapply uv_ok_gens; eassumption ]
      | simpl; eassumption ].
  - (* ret of a suspended payload under krunbind: RUN it (dispatch like bind) *)
    inversion Hstep; subst;
    match goal with Hk : kont_ok _ (kont_krunbind _ _ _ _) _ _ |- _ => inversion Hk; subst end.
    + (* krunbind_pure: unwrap the pure, bind the inner value, run e *)
      match goal with Hu : uv_ok _ (uval_pure _) _ |- _ => inversion Hu; subst end.
      eapply state_ok_eval with (rG5 := rctx_cons_t _ _ _);
        [ eassumption | simpl; eassumption
        | constructor; [ assumption | assumption | eapply uv_ok_gens; eassumption ]
        | simpl; eassumption ].
    + (* krunbind_ask: hand the question to the driver with a kbind frame *)
      eapply state_ok_ask_update; [ eassumption | ].
      eapply kont_ok_kbind;
        [ eassumption | eassumption | eassumption | eassumption | eassumption | eassumption ].
    + (* krunbind_embed: run the inner thunk's body under ITS captured env, keeping
         the frame.  The frame consumes Update t with t a variable, so inverting the
         thunk's uv_ok pins t := [rG2] t2 and the frame hypothesis already types the
         body's realized Update type. *)
      match goal with Hu : uv_ok _ (uval_embed_expr _ _) _ |- _ => inversion Hu; subst end.
      eapply state_ok_eval; [ | | eassumption | ];
        [ eassumption | eassumption | simpl; eassumption ].
  - (* ret of a suspended payload under a catch frame: drop the frame *)
    inversion Hstep; subst.
    match goal with Hk : kont_ok _ (kont_kcatch1 _ _ _ _) _ _ |- _ => inversion Hk; subst end.
    eapply ret_ok; eassumption.
  - (* throw: propagates through every typed frame; at a catch frame an
       exception is handed to the driver with its frame *)
    inversion Hstep; subst;
    match goal with Hk : kont_ok _ _ _ _ |- _ => inversion Hk; subst end;
    first [ eapply state_ok_throw; eassumption
          | match goal with Herr : err_ok _ _ |- _ => inversion Herr; subst end;
            eapply state_ok_ask_catch; eapply kont_ok_kcatch2; eassumption ].
Qed.
