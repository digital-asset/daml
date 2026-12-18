(* Polymorphism support for the pure-CEK safety proof.

   Erasure drops type abstraction and application, so machine typing pairs a
   SOURCE typing derivation with runtime data typed at INSTANCES of the
   derivation's types (mtyping.ott: realized contexts rG, rigid constants sk).
   Everything the safety proof needs about that pairing lives here, so the main
   proof (cek_pure_safety.v) only ever calls a lemma of this file:

   - realized contexts: rctx_ctx / rctx_sub / realize (a closure's context);
   - tsubst algebra: an inert entry, splitting a simultaneous substitution,
     the composition law behind type application;
   - rigid constants: sksubst algebra, regularity (source types mention no
     rigid constant), the substitution lemma over value typing, and its
     corollary INSTANTIATION (a value at forall al. t is a value at [s/al] t).

   Nothing outside this file mentions a rigid constant except through these
   lemmas.  Depends on the generated spec and cek_statements (tD_ok). *)
From CEK Require Import cek_generated cek_statements.
Require Import List String ZArith.
Import ListNotations.

(* Realized contexts (typed.ott rG) everywhere a source derivation meets runtime
   data: the derivation is at the source context rctx_ctx G (the coercion lets
   `typing tD G te t` say that), the runtime types are [G] t. *)
Coercion rctx_ctx : rG >-> Gamma.
Notation "⟦ g ⟧ tt" := (tsubst_t (rctx_sub g) tt) (at level 0, g at level 99, tt at level 0, only parsing).

(* A closure's realized context: the outer instantiations, then the captured
   bindings (closegam).  A captured kind binding re-lists one of the outer
   context (closenv_ok_kind), so it is re-instantiated at the type the outer
   context realizes it as (env_ok_cons_k_again); the substitution therefore
   AGREES with the outer context's (rctx_of_tC_assoc). *)
Definition inst_of (base : rG) (al : nat) : t :=
  match list_assoc cek_generated.eq_nat al (rctx_sub base) with Some u => u | None => t_unit end.
Fixpoint rctx_of_tC (base : rG) (tC5 : tC) : rG :=
  match tC5 with
  | tclos_empty => base
  | tclos_cons tC' x t5 _ => rctx_cons_t (rctx_of_tC base tC') x t5
  | tclos_kind tC' al k5 => rctx_inst (rctx_cons_k (rctx_of_tC base tC') al k5) al (inst_of base al)
  end.
Definition realize (G : rG) (tC5 : tC) : rG := rctx_of_tC (rctx_insts G) tC5.
(* The kind bindings a captured context re-lists. *)
Fixpoint tC_kinds (tC5 : tC) : list nat :=
  match tC5 with
  | tclos_empty => nil
  | tclos_cons tC' _ _ _ => tC_kinds tC'
  | tclos_kind tC' al _ => al :: tC_kinds tC'
  end.
Definition kinds_realized (base : rG) (tC5 : tC) : Prop :=
  forall al, In al (tC_kinds tC5) -> list_assoc cek_generated.eq_nat al (rctx_sub base) <> None.

Lemma rctx_insts_ctx : forall G, rctx_ctx (rctx_insts G) = ctx_empty.
Proof. induction G; simpl; auto. Qed.
Lemma rctx_insts_sub : forall G, rctx_sub (rctx_insts G) = rctx_sub G.
Proof. induction G; simpl; congruence. Qed.
Lemma realize_ctx : forall tC5 G', closegam tC5 G' -> forall G, rctx_ctx (realize G tC5) = G'.
Proof.
  intros tC5 G' H; induction H; intros G0; unfold realize in *; simpl.
  - apply rctx_insts_ctx.
  - rewrite IHclosegam; reflexivity.
  - rewrite IHclosegam; reflexivity.
Qed.
Lemma kinds_realized_insts : forall G tC5, kinds_realized G tC5 <-> kinds_realized (rctx_insts G) tC5.
Proof. intros; unfold kinds_realized; rewrite rctx_insts_sub; reflexivity. Qed.
Lemma rctx_of_tC_assoc : forall tC5 base, kinds_realized base tC5 ->
    forall a, list_assoc cek_generated.eq_nat a (rctx_sub (rctx_of_tC base tC5))
              = list_assoc cek_generated.eq_nat a (rctx_sub base).
Proof.
  induction tC5 as [ | tC' IH x t5 ta5 | tC' IH al k5 ]; simpl; intros base Hk a.
  - reflexivity.
  - apply IH; exact Hk.
  - destruct (cek_generated.eq_nat al a) as [ -> | Hne ].
    + unfold inst_of. destruct (list_assoc cek_generated.eq_nat a (rctx_sub base)) eqn:Ha; [ reflexivity | ].
      exfalso; apply (Hk a); [ left; reflexivity | exact Ha ].
    + apply IH; intros b Hb; apply Hk; right; exact Hb.
Qed.
Lemma inst_of_eq : forall base al, list_assoc cek_generated.eq_nat al (rctx_sub base) <> None ->
    tsubst_t (rctx_sub base) (t_tvar al) = inst_of base al.
Proof.
  intros base al H; simpl; unfold inst_of.
  destruct (list_assoc cek_generated.eq_nat al (rctx_sub base)); [ reflexivity | congruence ].
Qed.
Lemma env_ok_insts : forall tD E (G : rG), env_ok tD E G -> env_ok tD env_empty (rctx_insts G).
Proof.
  intros tD E G H; induction H; simpl; try constructor; auto;
    rewrite rctx_insts_ctx; simpl; intros Hin; exact Hin.
Qed.
(* ===================================================================== *)
(* Type-substitution facts.  Ott's tsubst_t is a simultaneous, name-based  *)
(* substitution that filters bound variables; these are the equations the *)
(* realized-context rules rely on.                                        *)
(* ===================================================================== *)
Scheme t_mut := Induction for t Sort Prop
  with list_t_mut := Induction for list_t Sort Prop
  with list_label_t_mut := Induction for list_label_t Sort Prop.
Combined Scheme t_mutind from t_mut, list_t_mut, list_label_t_mut.

Lemma In_list_minus_single : forall (l : list nat) a b,
    In a l -> a <> b -> In a (list_minus cek_generated.eq_nat l (b :: nil)).
Proof.
  induction l as [ | c l IH ]; intros a b Hin Hne; simpl in *; [ contradiction | ].
  destruct Hin as [ -> | Hin ].
  - destruct (cek_generated.eq_nat b a); [ congruence | left; reflexivity ].
  - destruct (cek_generated.eq_nat b c); [ apply IH; assumption | right; apply IH; assumption ].
Qed.

(* An entry for a variable that does not occur free is inert. *)
Lemma tsubst_cons_notin_mut :
  (forall t5 al s L, ~ In al (ftv_t t5) -> tsubst_t ((al, s) :: L) t5 = tsubst_t L t5) /\
  (forall l al s L, ~ In al (ftv_t_list l) -> tsubst_t_list ((al, s) :: L) l = tsubst_t_list L l) /\
  (forall l al s L, ~ In al (ftv_label_t_list l) ->
     tsubst_label_t_list ((al, s) :: L) l = tsubst_label_t_list L l).
Proof.
  apply t_mutind; intros; simpl in *; try reflexivity;
    try solve [ f_equal; try reflexivity;
                match goal with IH : forall _ _ _, ~ In _ _ -> _ = _ |- _ => apply IH end;
                intro Hin; match goal with Hn : ~ In _ _ |- _ => apply Hn end;
                try apply in_or_app; auto ].
  - (* tvar *)
    match goal with |- context [cek_generated.eq_nat ?a ?b] => destruct (cek_generated.eq_nat a b) end.
    + subst. match goal with Hn : ~ _ |- _ => exfalso; apply Hn; left; reflexivity end.
    + reflexivity.
  - (* forall *)
    match goal with |- context [cek_generated.eq_nat ?a ?b] => destruct (cek_generated.eq_nat a b) as [ Heq | Hne ] end.
    + reflexivity.
    + simpl; f_equal.
      match goal with IH : forall _ _ _, ~ In _ (ftv_t _) -> _ = _, Hn : ~ In _ (list_minus _ _ _) |- _ =>
        apply IH; intro Hin; apply Hn; apply In_list_minus_single; [ exact Hin | congruence ] end.
Qed.
Definition tsubst_cons_notin := proj1 tsubst_cons_notin_mut.

(* Substitution distributes over row append and commutes with field lookup. *)
Lemma tsubst_label_t_list_app : forall sub A B,
    tsubst_label_t_list sub (app_list_label_t A B)
    = app_list_label_t (tsubst_label_t_list sub A) (tsubst_label_t_list sub B).
Proof. intros sub A B; induction A; simpl; congruence. Qed.

(* The generated cons-form lookups carry a [++ nil] on the row tail; strip it,
   then expose clean cons-form constructors. *)
Lemma app_nil_r_lt : forall L, app_list_label_t L Nil_list_label_t = L.
Proof. induction L; cbn; congruence. Qed.

Lemma llt_here : forall l t rest, l_t_list_lookup (Cons_list_label_t l t rest) l t.
Proof.
  intros. replace (Cons_list_label_t l t rest)
    with (app_list_label_t (Cons_list_label_t l t Nil_list_label_t) (app_list_label_t rest Nil_list_label_t))
    by (cbn; rewrite app_nil_r_lt; reflexivity).
  apply l_t_list_lookup_here.
Qed.

Lemma llt_there : forall l l' t t' rest,
    l <> l' -> l_t_list_lookup rest l t -> l_t_list_lookup (Cons_list_label_t l' t' rest) l t.
Proof.
  intros l l' t t' rest Hne Hl. replace (Cons_list_label_t l' t' rest)
    with (app_list_label_t (Cons_list_label_t l' t' Nil_list_label_t) (app_list_label_t rest Nil_list_label_t))
    by (cbn; rewrite app_nil_r_lt; reflexivity).
  apply l_t_list_lookup_there; assumption.
Qed.

Lemma lookup_tsubst : forall L l t5, l_t_list_lookup L l t5 ->
    forall sub, l_t_list_lookup (tsubst_label_t_list sub L) l (tsubst_t sub t5).
Proof.
  intros L l t5 H; induction H; intros sub;
    rewrite !tsubst_label_t_list_app; simpl; rewrite app_nil_r_lt.
  - apply llt_here.
  - apply llt_there; auto.
Qed.

Lemma bind_ftv : forall G x t5, bind G x t5 -> incl (ftv_t t5) (ftv_Gamma G).
Proof.
  intros G x t5 H; induction H; simpl; intros a Ha.
  - apply in_or_app; right; assumption.
  - apply in_or_app; left; auto.
  - auto.
Qed.

(* The realized type of a bound variable is fixed at its binding: later
   instantiation entries are fresh for it (env_ok_inst's premise). *)
Ltac inst_inert :=
  rewrite tsubst_cons_notin;
  [ | match goal with Hf : ~ In _ (ftv_Gamma _), Hb : bind _ _ _ |- _ =>
        intro; apply Hf; eapply bind_ftv; [ exact Hb | assumption ] end ].

Lemma env_ok_inst_sk : forall tD E G al sk, env_ok tD E G ->
    ~ In al (ftv_Gamma G) -> env_ok tD E (rctx_inst G al (t_skolem sk)).
Proof. intros; apply env_ok_inst; [ assumption | reflexivity | assumption ]. Qed.

(* ===================================================================== *)
(* Invariants a realized context carries.                                 *)
(* ===================================================================== *)

(* Instantiation entries have no free type variable (env_ok_inst). *)
Definition range_closed (L : list (nat * t)) : Prop :=
  forall p, In p L -> ftv_t (snd p) = nil.

Lemma range_closed_tail : forall p L, range_closed (p :: L) -> range_closed L.
Proof. intros p L H q Hq; apply H; right; exact Hq. Qed.

Lemma env_ok_range_closed : forall tD E (G : rG), env_ok tD E G -> range_closed (rctx_sub G).
Proof.
  intros tD E G H; induction H; simpl; auto; intros p Hp; simpl in Hp; try contradiction;
    (destruct Hp as [ <- | Hp ]; [ assumption | apply IHenv_ok; exact Hp ]).
Qed.

(* Source types in a realized context mention no rigid constant (env_ok_cons). *)
Lemma env_ok_src_fsk : forall tD E (G : rG), env_ok tD E G -> fsk_Gamma G = nil.
Proof.
  intros tD E G H; induction H; simpl; auto.
  rewrite IHenv_ok; simpl; assumption.
Qed.

(* A top-level value's declared type is closed. *)
Lemma tD_tvalDef_ftv_def : forall tD W d,
    tD_tvalDef tD W d -> ftvD tD = nil -> ftv_tvalDef d = nil.
Proof.
  intros tD W d H; induction H; simpl; intros Hn;
    repeat (match goal with H : app _ _ = nil |- _ => apply app_eq_nil in H; destruct H end);
    auto.
Qed.
Lemma tD_tvalDef_ftv : forall tD W te5 t5,
    tD_tvalDef tD W (tvaldef_val te5 t5) -> ftvD tD = nil -> ftv_t t5 = nil.
Proof.
  intros tD W te5 t5 H Hn; pose proof (tD_tvalDef_ftv_def _ _ _ H Hn) as Hd; simpl in Hd.
  apply app_eq_nil in Hd as [_ Hd]; exact Hd.
Qed.

(* The free-variable / rigid-constant functions distribute over row append. *)
Lemma ftv_t_list_app : forall A B, ftv_t_list (app_list_t A B) = ftv_t_list A ++ ftv_t_list B.
Proof. induction A; simpl; intros; [ reflexivity | rewrite IHA, app_assoc; reflexivity ]. Qed.
Lemma fsk_t_list_app : forall A B, fsk_t_list (app_list_t A B) = fsk_t_list A ++ fsk_t_list B.
Proof. induction A; simpl; intros; [ reflexivity | rewrite IHA, app_assoc; reflexivity ]. Qed.
Lemma ftv_label_t_list_app : forall A B,
    ftv_label_t_list (app_list_label_t A B) = ftv_label_t_list A ++ ftv_label_t_list B.
Proof. induction A; simpl; intros; [ reflexivity | rewrite IHA, app_assoc; reflexivity ]. Qed.
Lemma fsk_label_t_list_app : forall A B,
    fsk_label_t_list (app_list_label_t A B) = fsk_label_t_list A ++ fsk_label_t_list B.
Proof. induction A; simpl; intros; [ reflexivity | rewrite IHA, app_assoc; reflexivity ]. Qed.
Lemma ftv_Varname_t_list_app : forall A B,
    ftv_Varname_t_list (app_list_Varname_t A B) = ftv_Varname_t_list A ++ ftv_Varname_t_list B.
Proof. induction A; simpl; intros; [ reflexivity | rewrite IHA, app_assoc; reflexivity ]. Qed.
Lemma fsk_Varname_t_list_app : forall A B,
    fsk_Varname_t_list (app_list_Varname_t A B) = fsk_Varname_t_list A ++ fsk_Varname_t_list B.
Proof. induction A; simpl; intros; [ reflexivity | rewrite IHA, app_assoc; reflexivity ]. Qed.
Lemma ftv_Choicename_chDef_list_app : forall A B,
    ftv_Choicename_chDef_list (app_list_Choicename_chDef A B)
    = ftv_Choicename_chDef_list A ++ ftv_Choicename_chDef_list B.
Proof. induction A; simpl; intros; [ reflexivity | rewrite IHA, app_assoc; reflexivity ]. Qed.
Lemma fsk_Choicename_chDef_list_app : forall A B,
    fsk_Choicename_chDef_list (app_list_Choicename_chDef A B)
    = fsk_Choicename_chDef_list A ++ fsk_Choicename_chDef_list B.
Proof. induction A; simpl; intros; [ reflexivity | rewrite IHA, app_assoc; reflexivity ]. Qed.
Lemma app_list_t_nil_r : forall l, app_list_t l Nil_list_t = l.
Proof. induction l; simpl; congruence. Qed.

(* Splits every `app _ _ = nil` hypothesis into its two halves. *)
Ltac split_nil :=
  repeat (match goal with H : app _ _ = nil |- _ => apply app_eq_nil in H; destruct H end).

(* A row lookup finds an entry of the row, so a closed row yields a closed entry
   (cons-shaped: rewrite the append -- including the tail's [++ nil] -- and split). *)
Lemma lookup_ftv_nil : forall L l t5, l_t_list_lookup L l t5 -> ftv_label_t_list L = nil -> ftv_t t5 = nil.
Proof.
  intros L l t5 H; induction H; intros Hn; rewrite !ftv_label_t_list_app in Hn; simpl in Hn; split_nil; auto.
Qed.
Lemma lookup_fsk_nil : forall L l t5, l_t_list_lookup L l t5 -> fsk_label_t_list L = nil -> fsk_t t5 = nil.
Proof.
  intros L l t5 H; induction H; intros Hn; rewrite !fsk_label_t_list_app in Hn; simpl in Hn; split_nil; auto.
Qed.
Lemma V_lookup_ftv_nil : forall L V t5, V_t_list_lookup L V t5 -> ftv_Varname_t_list L = nil -> ftv_t t5 = nil.
Proof.
  intros L V t5 H; induction H; intros Hn; rewrite !ftv_Varname_t_list_app in Hn; simpl in Hn; split_nil; auto.
Qed.
Lemma V_lookup_fsk_nil : forall L V t5, V_t_list_lookup L V t5 -> fsk_Varname_t_list L = nil -> fsk_t t5 = nil.
Proof.
  intros L V t5 H; induction H; intros Hn; rewrite !fsk_Varname_t_list_app in Hn; simpl in Hn; split_nil; auto.
Qed.
Lemma ChDef_lookup_ftv_nil : forall L Ch d,
    ChDef_list_lookup L Ch d -> ftv_Choicename_chDef_list L = nil -> ftv_chDef d = nil.
Proof.
  intros L Ch d H; induction H; intros Hn; rewrite !ftv_Choicename_chDef_list_app in Hn; simpl in Hn; split_nil; auto.
Qed.
Lemma ChDef_lookup_fsk_nil : forall L Ch d,
    ChDef_list_lookup L Ch d -> fsk_Choicename_chDef_list L = nil -> fsk_chDef d = nil.
Proof.
  intros L Ch d H; induction H; intros Hn; rewrite !fsk_Choicename_chDef_list_app in Hn; simpl in Hn; split_nil; auto.
Qed.

(* Every declaration a closed table holds is closed (the lookups are
   here/there/cong inductions over the table spine). *)
Ltac tD_def_closed H := induction H; simpl; intros Hn; split_nil; auto.
Lemma tD_ttplDef_ftv_def : forall tD T d, tD_ttplDef tD T d -> ftvD tD = nil -> ftv_ttplDef d = nil.
Proof. intros tD T d H; tD_def_closed H. Qed.
Lemma tD_intDef_ftv_def : forall tD I d, tD_intDef tD I d -> ftvD tD = nil -> ftv_intDef d = nil.
Proof. intros tD I d H; tD_def_closed H. Qed.
Lemma tD_recDef_ftv_def : forall tD T d, tD_recDef tD T d -> ftvD tD = nil -> ftvD_recDef d = nil.
Proof. intros tD T d H; tD_def_closed H. Qed.
Lemma tD_varDef_ftv_def : forall tD T d, tD_varDef tD T d -> ftvD tD = nil -> ftvD_varDef d = nil.
Proof. intros tD T d H; tD_def_closed H. Qed.
Lemma tD_tvalDef_fsk_def : forall tD W d, tD_tvalDef tD W d -> fsk_tDelta tD = nil -> fsk_tvalDef d = nil.
Proof. intros tD W d H; tD_def_closed H. Qed.
Lemma tD_ttplDef_fsk_def : forall tD T d, tD_ttplDef tD T d -> fsk_tDelta tD = nil -> fsk_ttplDef d = nil.
Proof. intros tD T d H; tD_def_closed H. Qed.
Lemma tD_intDef_fsk_def : forall tD I d, tD_intDef tD I d -> fsk_tDelta tD = nil -> fsk_intDef d = nil.
Proof. intros tD I d H; tD_def_closed H. Qed.
Lemma tD_recDef_fsk_def : forall tD T d, tD_recDef tD T d -> fsk_tDelta tD = nil -> fsk_recDef d = nil.
Proof. intros tD T d H; tD_def_closed H. Qed.
Lemma tD_varDef_fsk_def : forall tD T d, tD_varDef tD T d -> fsk_tDelta tD = nil -> fsk_varDef d = nil.
Proof. intros tD T d H; tD_def_closed H. Qed.

(* The types a template or interface declares -- choice argument/result, key,
   view, method -- are closed. *)
Lemma tD_chDef_ftv : forall tD T Ch x ck y z t5 t' te5,
    tD_ttplDef_chDef tD T Ch (chdef_choice x ck y z t5 t' te5) -> ftvD tD = nil ->
    ftv_t t5 = nil /\ ftv_t t' = nil.
Proof.
  intros tD T Ch x ck y z t5 t' te5 H Hn; inversion H; subst.
  match goal with Hd : tD_ttplDef _ _ _, Hl : ChDef_list_lookup _ _ _ |- _ =>
    pose proof (tD_ttplDef_ftv_def _ _ _ Hd Hn) as Hd'; simpl in Hd'; split_nil;
    pose proof (ChDef_lookup_ftv_nil _ _ _ Hl ltac:(assumption)) as Hc; simpl in Hc; split_nil; auto end.
Qed.
Lemma tD_chDef_fsk : forall tD T Ch x ck y z t5 t' te5,
    tD_ttplDef_chDef tD T Ch (chdef_choice x ck y z t5 t' te5) -> fsk_tDelta tD = nil ->
    fsk_t t5 = nil /\ fsk_t t' = nil.
Proof.
  intros tD T Ch x ck y z t5 t' te5 H Hn; inversion H; subst.
  match goal with Hd : tD_ttplDef _ _ _, Hl : ChDef_list_lookup _ _ _ |- _ =>
    pose proof (tD_ttplDef_fsk_def _ _ _ Hd Hn) as Hd'; simpl in Hd'; split_nil;
    pose proof (ChDef_lookup_fsk_nil _ _ _ Hl ltac:(assumption)) as Hc; simpl in Hc; split_nil; auto end.
Qed.
Lemma tD_intchDef_ftv : forall tD Iface Ch x ck y z t5 t' te5,
    tD_intDef_chDef tD Iface Ch (chdef_choice x ck y z t5 t' te5) -> ftvD tD = nil ->
    ftv_t t5 = nil /\ ftv_t t' = nil.
Proof.
  intros tD Iface Ch x ck y z t5 t' te5 H Hn; inversion H; subst.
  match goal with Hd : tD_intDef _ _ _, Hl : ChDef_list_lookup _ _ _ |- _ =>
    pose proof (tD_intDef_ftv_def _ _ _ Hd Hn) as Hd'; simpl in Hd'; split_nil;
    pose proof (ChDef_lookup_ftv_nil _ _ _ Hl ltac:(assumption)) as Hc; simpl in Hc; split_nil; auto end.
Qed.
Lemma tD_intchDef_fsk : forall tD Iface Ch x ck y z t5 t' te5,
    tD_intDef_chDef tD Iface Ch (chdef_choice x ck y z t5 t' te5) -> fsk_tDelta tD = nil ->
    fsk_t t5 = nil /\ fsk_t t' = nil.
Proof.
  intros tD Iface Ch x ck y z t5 t' te5 H Hn; inversion H; subst.
  match goal with Hd : tD_intDef _ _ _, Hl : ChDef_list_lookup _ _ _ |- _ =>
    pose proof (tD_intDef_fsk_def _ _ _ Hd Hn) as Hd'; simpl in Hd'; split_nil;
    pose proof (ChDef_lookup_fsk_nil _ _ _ Hl ltac:(assumption)) as Hc; simpl in Hc; split_nil; auto end.
Qed.
Lemma tD_keytype_ftv : forall tD T t5,
    tD_ttplDef_keytype tD T t5 -> ftvD tD = nil -> ftv_t t5 = nil.
Proof.
  intros tD T t5 H Hn; inversion H; subst.
  match goal with Hd : tD_ttplDef _ _ _ |- _ =>
    pose proof (tD_ttplDef_ftv_def _ _ _ Hd Hn) as Hd'; simpl in Hd'; split_nil; auto end.
Qed.
Lemma tD_keytype_fsk : forall tD T t5,
    tD_ttplDef_keytype tD T t5 -> fsk_tDelta tD = nil -> fsk_t t5 = nil.
Proof.
  intros tD T t5 H Hn; inversion H; subst.
  match goal with Hd : tD_ttplDef _ _ _ |- _ =>
    pose proof (tD_ttplDef_fsk_def _ _ _ Hd Hn) as Hd'; simpl in Hd'; split_nil; auto end.
Qed.
Lemma tD_viewtype_ftv : forall tD Iface t5,
    tD_intDef_viewtype tD Iface t5 -> ftvD tD = nil -> ftv_t t5 = nil.
Proof.
  intros tD Iface t5 H Hn; inversion H; subst.
  match goal with Hd : tD_intDef _ _ _ |- _ =>
    pose proof (tD_intDef_ftv_def _ _ _ Hd Hn) as Hd'; simpl in Hd'; split_nil; auto end.
Qed.
Lemma tD_viewtype_fsk : forall tD Iface t5,
    tD_intDef_viewtype tD Iface t5 -> fsk_tDelta tD = nil -> fsk_t t5 = nil.
Proof.
  intros tD Iface t5 H Hn; inversion H; subst.
  match goal with Hd : tD_intDef _ _ _ |- _ =>
    pose proof (tD_intDef_fsk_def _ _ _ Hd Hn) as Hd'; simpl in Hd'; split_nil; auto end.
Qed.
Lemma tD_hasmethod_ftv : forall tD Iface l t5,
    tD_intDef_hasmethod tD Iface l t5 -> ftvD tD = nil -> ftv_t t5 = nil.
Proof.
  intros tD Iface l t5 H Hn; inversion H; subst.
  match goal with Hd : tD_intDef _ _ _ |- _ =>
    pose proof (tD_intDef_ftv_def _ _ _ Hd Hn) as Hd'; simpl in Hd'; split_nil;
    eapply lookup_ftv_nil; eassumption end.
Qed.
Lemma tD_hasmethod_fsk : forall tD Iface l t5,
    tD_intDef_hasmethod tD Iface l t5 -> fsk_tDelta tD = nil -> fsk_t t5 = nil.
Proof.
  intros tD Iface l t5 H Hn; inversion H; subst.
  match goal with Hd : tD_intDef _ _ _ |- _ =>
    pose proof (tD_intDef_fsk_def _ _ _ Hd Hn) as Hd'; simpl in Hd'; split_nil;
    eapply lookup_fsk_nil; eassumption end.
Qed.

(* Each builtin's type is a literal whose only variables are its own foralls'
   (a binder may coincide with another; every branch of the decision is closed). *)
Ltac closed_lit :=
  simpl;
  repeat (match goal with |- context [cek_generated.eq_nat ?a ?b] => destruct (cek_generated.eq_nat a b); try subst; try congruence end; simpl);
  reflexivity.
Lemma builtintyping_ftv : forall b t5, builtintyping b t5 -> ftv_t t5 = nil.
Proof. intros b t5 H; inversion H; subst; closed_lit. Qed.
Lemma builtintyping_fsk : forall b t5, builtintyping b t5 -> fsk_t t5 = nil.
Proof. intros b t5 H; inversion H; subst; reflexivity. Qed.

(* Association-list bookkeeping behind tsubst_t's tvar and forall cases. *)
Lemma list_assoc_In : forall (L : list (nat * t)) al s,
    list_assoc cek_generated.eq_nat al L = Some s -> In (al, s) L.
Proof.
  induction L as [ | [a b] L IH ]; simpl; intros al s H; [ discriminate | ].
  destruct (cek_generated.eq_nat a al); [ inversion H; subst; left; reflexivity | right; apply IH; exact H ].
Qed.
Lemma In_list_minus2 : forall (L : list (nat * t)) D p,
    In p (list_minus2 cek_generated.eq_nat L D) -> In p L.
Proof.
  induction L as [ | a L IH ]; simpl; intros D p H; [ contradiction | ].
  destruct (list_mem cek_generated.eq_nat (fst a) D); [ right; eapply IH; exact H | ].
  destruct H as [ <- | H ]; [ left; reflexivity | right; eapply IH; exact H ].
Qed.
Lemma list_mem_In : forall (l : list nat) a, list_mem cek_generated.eq_nat a l = true <-> In a l.
Proof.
  induction l as [ | b l IH ]; simpl; intros a; [ split; [ discriminate | contradiction ] | ].
  destruct (cek_generated.eq_nat b a); [ subst; split; auto | ].
  rewrite IH; split; [ auto | intros [ H | H ]; [ congruence | exact H ] ].
Qed.
Lemma list_assoc_minus2_removed : forall (L : list (nat * t)) al D,
    In al D -> list_assoc cek_generated.eq_nat al (list_minus2 cek_generated.eq_nat L D) = None.
Proof.
  induction L as [ | [a b] L IH ]; simpl; intros al D Hin; [ reflexivity | ].
  destruct (list_mem cek_generated.eq_nat a D) eqn:Hm; [ apply IH; exact Hin | ].
  simpl; destruct (cek_generated.eq_nat a al); [ subst; apply list_mem_In in Hin; congruence | apply IH; exact Hin ].
Qed.
Lemma list_assoc_minus2_None : forall (L : list (nat * t)) al D,
    list_assoc cek_generated.eq_nat al L = None -> list_assoc cek_generated.eq_nat al (list_minus2 cek_generated.eq_nat L D) = None.
Proof.
  induction L as [ | [a b] L IH ]; simpl; intros al D H; [ reflexivity | ].
  destruct (cek_generated.eq_nat a al); [ discriminate | ].
  destruct (list_mem cek_generated.eq_nat a D); [ apply IH; exact H | simpl; destruct (cek_generated.eq_nat a al); [ congruence | apply IH; exact H ] ].
Qed.

(* A substitution whose domain misses every free variable of a type is inert. *)
Lemma tsubst_notin_mut :
  (forall t5 L, (forall al, In al (ftv_t t5) -> list_assoc cek_generated.eq_nat al L = None) -> tsubst_t L t5 = t5) /\
  (forall l L, (forall al, In al (ftv_t_list l) -> list_assoc cek_generated.eq_nat al L = None) -> tsubst_t_list L l = l) /\
  (forall l L, (forall al, In al (ftv_label_t_list l) -> list_assoc cek_generated.eq_nat al L = None) ->
     tsubst_label_t_list L l = l).
Proof.
  apply t_mutind; intros; simpl in *; try reflexivity;
    try solve [ f_equal; try reflexivity;
                match goal with IH : forall _, (forall _, In _ _ -> _) -> _ = _ |- _ => apply IH end;
                intros al' Hin; match goal with Hn : forall _, _ -> list_assoc _ _ _ = None |- _ => apply Hn end;
                try apply in_or_app; auto ].
  - (* tvar *)
    match goal with Hn : forall _, _ -> list_assoc _ _ _ = None |- _ => rewrite Hn; [ reflexivity | left; reflexivity ] end.
  - (* forall *)
    match goal with |- t_forall ?al _ _ = _ =>
      f_equal;
      match goal with IH : forall _, (forall _, In _ _ -> _) -> _ = _ |- _ => apply IH end;
      intros al' Hin; destruct (cek_generated.eq_nat al' al) as [ -> | Hne ];
      [ apply list_assoc_minus2_removed; left; reflexivity
      | apply list_assoc_minus2_None;
        match goal with Hn : forall _, _ -> list_assoc _ _ _ = None |- _ => apply Hn end;
        apply In_list_minus_single; [ exact Hin | exact Hne ] ] end.
Qed.
Lemma tsubst_ftv_nil : forall T L, ftv_t T = nil -> tsubst_t L T = T.
Proof. intros T L H; apply (proj1 tsubst_notin_mut); rewrite H; intros al Hin; inversion Hin. Qed.
Lemma tsubst_t_nil : forall T, tsubst_t nil T = T.
Proof. intros T; apply (proj1 tsubst_notin_mut); intros; reflexivity. Qed.

(* A rigid constant fresh for a finite set of them: one past the maximum. *)
Definition fresh_sk (l : list nat) : nat := S (fold_right Nat.max 0 l).
Lemma fresh_sk_notin : forall l, ~ In (fresh_sk l) l.
Proof.
  unfold fresh_sk; intros l.
  assert (Hle : forall x, In x l -> x <= fold_right Nat.max 0 l).
  { induction l as [ | y l IH ]; simpl; intros x Hx; [ contradiction | ].
    destruct Hx as [ -> | Hx ]; [ apply Nat.le_max_l | ].
    eapply Nat.le_trans; [ apply IH; exact Hx | apply Nat.le_max_r ]. }
  intro Hin; specialize (Hle _ Hin). eapply Nat.nle_succ_diag_l; exact Hle.
Qed.

(* ===================================================================== *)
(* tsubst algebra.                                                        *)
(* ===================================================================== *)

(* The generated single substitution [ s / al ] t is tsubst_t over mk_sub of a
   one-element row; this is its list form. *)
Lemma mk_sub1 : forall al s, mk_sub (Cons_list_tsub (tsub_mk s al) Nil_list_tsub) = (al, s) :: nil.
Proof. reflexivity. Qed.

(* ---- Composition of simultaneous substitutions ----
   tsubst_t L (tsubst_t S T) = tsubst_t (mapL L S ++ (L minus dom S)) T, provided
   no binder of T is free in the range of S (capture).  Everything below is
   list bookkeeping for list_assoc / list_minus2 / list_mem, then the law by
   mutual induction on t, then the three corollaries the safety proof uses. *)
Definition mapL (L S : list (nat * t)) : list (nat * t) :=
  map (fun p => (fst p, tsubst_t L (snd p))) S.
Definition dom (S : list (nat * t)) : list nat := map fst S.

Lemma list_mem_app : forall (A B : list nat) a,
    list_mem cek_generated.eq_nat a (A ++ B)
    = orb (list_mem cek_generated.eq_nat a A) (list_mem cek_generated.eq_nat a B).
Proof.
  induction A as [ | b A IH ]; simpl; intros B a; [ reflexivity | ].
  destruct (cek_generated.eq_nat b a); [ reflexivity | apply IH ].
Qed.
Lemma list_mem_ext : forall (A B : list nat), (forall x, In x A <-> In x B) ->
    forall a, list_mem cek_generated.eq_nat a A = list_mem cek_generated.eq_nat a B.
Proof.
  intros A B H a.
  destruct (list_mem cek_generated.eq_nat a A) eqn:HA; destruct (list_mem cek_generated.eq_nat a B) eqn:HB;
    try reflexivity.
  - apply list_mem_In in HA; apply H in HA; apply list_mem_In in HA; congruence.
  - apply list_mem_In in HB; apply H in HB; apply list_mem_In in HB; congruence.
Qed.
Lemma list_minus2_ext : forall (L : list (nat * t)) A B, (forall x, In x A <-> In x B) ->
    list_minus2 cek_generated.eq_nat L A = list_minus2 cek_generated.eq_nat L B.
Proof.
  induction L as [ | p L IH ]; simpl; intros A B H; [ reflexivity | ].
  rewrite (list_mem_ext A B H); destruct (list_mem cek_generated.eq_nat (fst p) B); rewrite (IH A B H); reflexivity.
Qed.
Lemma list_minus2_minus2 : forall (L : list (nat * t)) A B,
    list_minus2 cek_generated.eq_nat (list_minus2 cek_generated.eq_nat L A) B
    = list_minus2 cek_generated.eq_nat L (A ++ B).
Proof.
  induction L as [ | p L IH ]; simpl; intros A B; [ reflexivity | ].
  rewrite list_mem_app; destruct (list_mem cek_generated.eq_nat (fst p) A); simpl; [ apply IH | ].
  destruct (list_mem cek_generated.eq_nat (fst p) B); rewrite IH; reflexivity.
Qed.
Lemma list_minus2_app : forall (A B : list (nat * t)) D,
    list_minus2 cek_generated.eq_nat (A ++ B) D
    = list_minus2 cek_generated.eq_nat A D ++ list_minus2 cek_generated.eq_nat B D.
Proof.
  induction A as [ | p A IH ]; simpl; intros B D; [ reflexivity | ].
  destruct (list_mem cek_generated.eq_nat (fst p) D); rewrite IH; reflexivity.
Qed.
Lemma list_minus2_mapL : forall L S D,
    list_minus2 cek_generated.eq_nat (mapL L S) D = mapL L (list_minus2 cek_generated.eq_nat S D).
Proof.
  induction S as [ | p S IH ]; simpl; intros D; [ reflexivity | ].
  destruct (list_mem cek_generated.eq_nat (fst p) D); simpl; rewrite IH; reflexivity.
Qed.
Lemma mapL_ext : forall L L' S, (forall p, In p S -> tsubst_t L (snd p) = tsubst_t L' (snd p)) ->
    mapL L S = mapL L' S.
Proof.
  induction S as [ | p S IH ]; simpl; intros H; [ reflexivity | ].
  rewrite (H p); [ rewrite IH; [ reflexivity | intros q Hq; apply H; right; exact Hq ] | left; reflexivity ].
Qed.
Lemma dom_minus2 : forall (S : list (nat * t)) D x,
    In x (dom (list_minus2 cek_generated.eq_nat S D)) <-> In x (dom S) /\ ~ In x D.
Proof.
  induction S as [ | p S IH ]; simpl; intros D x; [ tauto | ].
  destruct (list_mem cek_generated.eq_nat (fst p) D) eqn:Hm; simpl.
  - rewrite IH. apply list_mem_In in Hm. split; [ tauto | ].
    intros [ [ <- | Hx ] Hn ]; [ contradiction | tauto ].
  - rewrite IH. split.
    + intros [ <- | [ Hx Hn ] ]; [ | tauto ].
      split; [ left; reflexivity | intro Hin; apply list_mem_In in Hin; congruence ].
    + intros [ [ <- | Hx ] Hn ]; [ left; reflexivity | right; tauto ].
Qed.
Lemma list_assoc_app : forall (A B : list (nat * t)) a,
    list_assoc cek_generated.eq_nat a (A ++ B)
    = match list_assoc cek_generated.eq_nat a A with
      | Some u => Some u | None => list_assoc cek_generated.eq_nat a B end.
Proof.
  induction A as [ | [b u] A IH ]; simpl; intros B a; [ reflexivity | ].
  destruct (cek_generated.eq_nat b a); [ reflexivity | apply IH ].
Qed.
Lemma list_assoc_mapL : forall L S a,
    list_assoc cek_generated.eq_nat a (mapL L S) = option_map (tsubst_t L) (list_assoc cek_generated.eq_nat a S).
Proof.
  induction S as [ | [b u] S IH ]; simpl; intros a; [ reflexivity | ].
  destruct (cek_generated.eq_nat b a); [ reflexivity | apply IH ].
Qed.
Lemma list_assoc_minus2 : forall (L : list (nat * t)) D a,
    list_assoc cek_generated.eq_nat a (list_minus2 cek_generated.eq_nat L D)
    = if list_mem cek_generated.eq_nat a D then None else list_assoc cek_generated.eq_nat a L.
Proof.
  induction L as [ | [b u] L IH ]; simpl; intros D a;
    [ destruct (list_mem cek_generated.eq_nat a D); reflexivity | ].
  destruct (list_mem cek_generated.eq_nat b D) eqn:Hb.
  - rewrite IH. destruct (cek_generated.eq_nat b a); [ subst; rewrite Hb; reflexivity | reflexivity ].
  - simpl. destruct (cek_generated.eq_nat b a); [ subst; rewrite Hb; reflexivity | apply IH ].
Qed.
Lemma list_assoc_None_mem : forall (S : list (nat * t)) a,
    list_assoc cek_generated.eq_nat a S = None -> list_mem cek_generated.eq_nat a (dom S) = false.
Proof.
  induction S as [ | [b u] S IH ]; simpl; intros a H; [ reflexivity | ].
  destruct (cek_generated.eq_nat b a); [ discriminate | apply IH; exact H ].
Qed.

(* A substitution is determined by its action on the free variables. *)
Lemma tsubst_ext_mut :
  (forall t5 L L', (forall a, In a (ftv_t t5) ->
     list_assoc cek_generated.eq_nat a L = list_assoc cek_generated.eq_nat a L') -> tsubst_t L t5 = tsubst_t L' t5) /\
  (forall l L L', (forall a, In a (ftv_t_list l) ->
     list_assoc cek_generated.eq_nat a L = list_assoc cek_generated.eq_nat a L') -> tsubst_t_list L l = tsubst_t_list L' l) /\
  (forall l L L', (forall a, In a (ftv_label_t_list l) ->
     list_assoc cek_generated.eq_nat a L = list_assoc cek_generated.eq_nat a L') ->
     tsubst_label_t_list L l = tsubst_label_t_list L' l).
Proof.
  apply t_mutind; intros; simpl in *; try reflexivity;
    try solve [ f_equal; try reflexivity;
                match goal with IH : forall _ _, (forall _, In _ _ -> _) -> _ = _ |- _ => apply IH end;
                intros a Ha; match goal with Hn : forall _, _ -> list_assoc _ _ _ = list_assoc _ _ _ |- _ => apply Hn end;
                try apply in_or_app; auto ].
  - (* tvar *)
    match goal with Hn : forall _, _ -> list_assoc _ _ _ = list_assoc _ _ _ |- _ =>
      rewrite Hn; [ reflexivity | left; reflexivity ] end.
  - (* forall *)
    match goal with |- t_forall ?al _ _ = _ =>
      f_equal; match goal with IH : forall _ _, (forall _, In _ _ -> _) -> _ = _ |- _ => apply IH end;
      intros a Ha; rewrite !list_assoc_minus2;
      destruct (list_mem cek_generated.eq_nat a (al :: nil)) eqn:Hm; [ reflexivity | ]; simpl;
      match goal with Hn : forall _, _ -> list_assoc _ _ _ = list_assoc _ _ _ |- _ => apply Hn end;
      apply In_list_minus_single; [ exact Ha | ];
      intro Heq; subst; simpl in Hm; destruct (cek_generated.eq_nat al al); [ discriminate | congruence ] end.
Qed.
Definition tsubst_ext := proj1 tsubst_ext_mut.

(* Realizing through a closure's context is realizing through the outer one. *)
Lemma rctx_of_tC_tsubst : forall base tC5, kinds_realized base tC5 ->
    forall T, tsubst_t (rctx_sub (rctx_of_tC base tC5)) T = tsubst_t (rctx_sub base) T.
Proof. intros base tC5 Hk T; apply tsubst_ext; intros a _; apply rctx_of_tC_assoc; exact Hk. Qed.
Lemma realize_tsubst : forall G tC5, kinds_realized G tC5 ->
    forall T, tsubst_t (rctx_sub (realize G tC5)) T = tsubst_t (rctx_sub G) T.
Proof.
  intros G tC5 Hk T; unfold realize.
  rewrite (rctx_of_tC_tsubst _ _ (proj1 (kinds_realized_insts _ _) Hk)), rctx_insts_sub; reflexivity.
Qed.
Lemma inst_of_closed : forall base al, range_closed (rctx_sub base) -> ftv_t (inst_of base al) = nil.
Proof.
  intros base al Hr; unfold inst_of.
  destruct (list_assoc cek_generated.eq_nat al (rctx_sub base)) as [ u | ] eqn:Ha; [ | reflexivity ].
  apply (Hr (al, u)); apply list_assoc_In; exact Ha.
Qed.

(* THE INVARIANT: every kind binding of a realized context is instantiated
   (env_ok_cons_k / env_ok_cons_k_again), so realized kinded types are closed. *)
Lemma env_ok_kdom : forall tD E (G : rG), env_ok tD E G ->
    forall al k5, kbind (rctx_ctx G) al k5 -> list_assoc cek_generated.eq_nat al (rctx_sub G) <> None.
Proof.
  intros tD E G H; induction H; simpl; intros al0 k0 Hk.
  - inversion Hk.
  - inversion Hk; subst; eapply IHenv_ok; eassumption.
  - inversion Hk; subst; simpl;
    match goal with |- context [cek_generated.eq_nat ?a ?b] => destruct (cek_generated.eq_nat a b) end;
    simpl; first [ discriminate | congruence | eapply IHenv_ok; eassumption ].
  - inversion Hk; subst; simpl;
    match goal with |- context [cek_generated.eq_nat ?a ?b] => destruct (cek_generated.eq_nat a b) end;
    simpl; first [ discriminate | congruence | eapply IHenv_ok; eassumption ].
  - match goal with |- context [cek_generated.eq_nat ?a ?b] => destruct (cek_generated.eq_nat a b) end;
    simpl; first [ discriminate | congruence | eapply IHenv_ok; eassumption ].
Qed.
Lemma closenv_ok_kinds : forall tD G tC5, closenv_ok tD G tC5 ->
    forall al, In al (tC_kinds tC5) -> exists k5, kbind G al k5.
Proof.
  intros tD G tC5 H; induction H; simpl; intros al0 Hin; [ contradiction | auto | ].
  destruct Hin as [ <- | Hin ]; [ eexists; eassumption | auto ].
Qed.
Lemma kinds_realized_of : forall tD E (G : rG) tC5, env_ok tD E G -> closenv_ok tD (rctx_ctx G) tC5 ->
    kinds_realized G tC5.
Proof.
  intros tD E G tC5 He Hc al Hin.
  destruct (closenv_ok_kinds _ _ _ Hc _ Hin) as [k5 Hk]; eapply env_ok_kdom; eassumption.
Qed.

(* A re-declared type variable's repeated instantiation is inert. *)
Lemma inst_again_inert : forall L al t5, tsubst_t L (t_tvar al) = t5 -> ftv_t t5 = nil ->
    forall T, tsubst_t ((al, t5) :: L) T = tsubst_t L T.
Proof.
  intros L al t5 Hal Hc T; apply tsubst_ext; intros a _; simpl.
  destruct (cek_generated.eq_nat al a) as [ -> | ]; [ | reflexivity ].
  simpl in Hal. destruct (list_assoc cek_generated.eq_nat a L); [ congruence | ].
  subst t5; simpl in Hc; discriminate.
Qed.

Lemma tsubst_compose_mut :
  (forall t5 L S, (forall ga, In ga (btv_t t5) -> forall p, In p S -> ~ In ga (ftv_t (snd p))) ->
     tsubst_t L (tsubst_t S t5) = tsubst_t (mapL L S ++ list_minus2 cek_generated.eq_nat L (dom S)) t5) /\
  (forall l L S, (forall ga, In ga (btv_t_list l) -> forall p, In p S -> ~ In ga (ftv_t (snd p))) ->
     tsubst_t_list L (tsubst_t_list S l) = tsubst_t_list (mapL L S ++ list_minus2 cek_generated.eq_nat L (dom S)) l) /\
  (forall l L S, (forall ga, In ga (btv_label_t_list l) -> forall p, In p S -> ~ In ga (ftv_t (snd p))) ->
     tsubst_label_t_list L (tsubst_label_t_list S l)
     = tsubst_label_t_list (mapL L S ++ list_minus2 cek_generated.eq_nat L (dom S)) l).
Proof.
  apply t_mutind; intros; simpl in *; try reflexivity;
    try solve [ f_equal; try reflexivity;
                match goal with IH : forall _ _, (forall _, In _ _ -> _) -> _ = _ |- _ => apply IH end;
                intros ga Hga; match goal with Hn : forall _, In _ _ -> _ |- _ => apply Hn end;
                try apply in_or_app; auto ].
  - (* tvar: found in S (then realized by L), or untouched by S and left to L *)
    match goal with |- context [list_assoc cek_generated.eq_nat ?a ?S] =>
      rewrite list_assoc_app, list_assoc_mapL;
      destruct (list_assoc cek_generated.eq_nat a S) eqn:Ha; simpl; [ reflexivity | ];
      rewrite list_assoc_minus2, (list_assoc_None_mem _ _ Ha); reflexivity end.
  - (* forall: the binder is dropped from both substitutions; it captures
       nothing in the range of S, so realizing that range through L or through
       L-minus-binder is the same *)
    f_equal. rewrite H.
    + rewrite list_minus2_app, list_minus2_mapL. f_equal. f_equal.
      * apply mapL_ext; intros p Hp; apply tsubst_ext; intros a Ha.
        rewrite list_assoc_minus2; simpl.
        destruct (cek_generated.eq_nat al a) as [ -> | ]; [ | reflexivity ].
        exfalso; eapply H0; [ left; reflexivity | eapply In_list_minus2; exact Hp | exact Ha ].
      * rewrite !list_minus2_minus2; apply list_minus2_ext; intros x.
        rewrite !in_app_iff, dom_minus2; simpl.
        destruct (cek_generated.eq_nat x al) as [ -> | Hne ].
        -- split; intros _; [ right; left; reflexivity | left; left; reflexivity ].
        -- split; [ intros [ [ Heq | [] ] | [ Hd _ ] ]; [ congruence | left; exact Hd ]
                  | intros [ Hd | [ Heq | [] ] ]; [ right; split; [ exact Hd | intros [ Heq | [] ]; congruence ] | congruence ] ].
    + intros ga Hga p Hp; apply H0; [ right; exact Hga | eapply In_list_minus2; exact Hp ].
Qed.
Definition tsubst_compose := proj1 tsubst_compose_mut.

(* A closed range captures nothing. *)
Lemma range_closed_nocapture : forall L T, range_closed L ->
    forall ga, In ga (btv_t T) -> forall p, In p L -> ~ In ga (ftv_t (snd p)).
Proof. intros L T Hr ga _ p Hp; rewrite (Hr p Hp); intros []. Qed.
Lemma range_closed_minus2 : forall L D, range_closed L -> range_closed (list_minus2 cek_generated.eq_nat L D).
Proof. intros L D Hr p Hp; apply Hr; eapply In_list_minus2; exact Hp. Qed.

(* A simultaneous substitution with a tvar-free range splits off its head:
   substitute the rest (minus the head's variable) first, then the head. *)
Lemma tsubst_cons_split : forall T al s L, range_closed L ->
    tsubst_t ((al, s) :: L) T
    = tsubst_t ((al, s) :: nil) (tsubst_t (list_minus2 cek_generated.eq_nat L (al :: nil)) T).
Proof.
  intros T al s L Hr.
  rewrite (tsubst_compose T ((al, s) :: nil) (list_minus2 cek_generated.eq_nat L (al :: nil)));
    [ | apply range_closed_nocapture; apply range_closed_minus2; exact Hr ].
  apply tsubst_ext; intros a Ha.
  rewrite list_assoc_app, list_assoc_mapL, !list_assoc_minus2; simpl.
  destruct (cek_generated.eq_nat al a) as [ -> | Hne ]; simpl.
  - (* the head's variable: removed from the rest, so found in the head *)
    rewrite list_assoc_None_mem; [ reflexivity | ].
    rewrite list_assoc_minus2; simpl; destruct (cek_generated.eq_nat a a); [ reflexivity | congruence ].
  - destruct (list_assoc cek_generated.eq_nat a L) as [ u | ] eqn:Ha'; simpl.
    + (* found in the rest: its closed value is untouched by the head *)
      rewrite tsubst_ftv_nil; [ reflexivity | apply (Hr (a, u)); apply list_assoc_In; exact Ha' ].
    + destruct (list_mem cek_generated.eq_nat a _); [ reflexivity | simpl ].
      destruct (cek_generated.eq_nat al a); [ congruence | reflexivity ].
Qed.

(* Composition behind type application: realizing [t1/al] t2 is instantiating
   the realized body at the realized argument, provided the substitution
   captures nothing (typ_tapp's `t1 # t2`). *)
Lemma tsubst_tapp_compose : forall L al t1 t2, range_closed L ->
    (forall ga, In ga (btv_t t2) -> ~ In ga (ftv_t t1)) ->
    tsubst_t L (tsubst_t ((al, t1) :: nil) t2)
    = tsubst_t ((al, tsubst_t L t1) :: nil) (tsubst_t (list_minus2 cek_generated.eq_nat L (al :: nil)) t2).
Proof.
  intros L al t1 t2 Hr Hnc.
  rewrite (tsubst_compose t2 L ((al, t1) :: nil));
    [ | intros ga Hga p [ <- | [] ]; simpl; apply Hnc; exact Hga ].
  simpl.
  rewrite (tsubst_cons_split t2 al (tsubst_t L t1) (list_minus2 cek_generated.eq_nat L (al :: nil)));
    [ | apply range_closed_minus2; exact Hr ].
  f_equal; f_equal.
  rewrite list_minus2_minus2; apply list_minus2_ext; intros x; simpl; tauto.
Qed.

(* Realize the type component of each (t, al, k) entry of a merged parameter/
   argument row through L; the parameter name and kind are untouched. *)
Fixpoint realizeTAK (L : list (nat * t)) (TAK : list_t_nat_k) : list_t_nat_k :=
  match TAK with
  | Nil_list_t_nat_k => Nil_list_t_nat_k
  | Cons_list_t_nat_k t_ al_ k_ tl => Cons_list_t_nat_k (tsubst_t L t_) al_ k_ (realizeTAK L tl)
  end.

(* realizeTAK leaves the parameter names/kinds fixed and realizes the arguments. *)
Lemma realizeTAK_params : forall L TAK,
    map_list_t_nat_k (fun t_ al_ k_ => (al_, k_)) (realizeTAK L TAK)
    = map_list_t_nat_k (fun t_ al_ k_ => (al_, k_)) TAK.
Proof. intros L TAK; induction TAK; simpl; congruence. Qed.

Lemma realizeTAK_pnames : forall L TAK,
    map_list_t_nat_k (fun t_ al_ k_ => al_) (realizeTAK L TAK)
    = map_list_t_nat_k (fun t_ al_ k_ => al_) TAK.
Proof. intros L TAK; induction TAK; simpl; congruence. Qed.

Lemma realizeTAK_args : forall L TAK,
    make_list_t (map_list_t_nat_k (fun t_ al_ k_ => t_) (realizeTAK L TAK))
    = tsubst_t_list L (make_list_t (map_list_t_nat_k (fun t_ al_ k_ => t_) TAK)).
Proof. intros L TAK; induction TAK; simpl; [ reflexivity | rewrite IHTAK; reflexivity ]. Qed.

(* make_/unmake_ are mutually inverse, so make_ is injective. *)
Lemma unmake_make_list_t : forall l, unmake_list_t (make_list_t l) = l.
Proof. induction l; simpl; congruence. Qed.
Lemma make_list_t_inj : forall a b, make_list_t a = make_list_t b -> a = b.
Proof. intros a b H; rewrite <- (unmake_make_list_t a), <- (unmake_make_list_t b), H; reflexivity. Qed.
Lemma unmake_make_list_nat_k : forall l, unmake_list_nat_k (make_list_nat_k l) = l.
Proof. induction l as [ | [a b] l IH ]; simpl; congruence. Qed.
Lemma make_list_nat_k_inj : forall a b, make_list_nat_k a = make_list_nat_k b -> a = b.
Proof. intros a b H; rewrite <- (unmake_make_list_nat_k a), <- (unmake_make_list_nat_k b), H; reflexivity. Qed.

(* A key with a distinct-key list determines its value. *)
Lemma In_NoDup_fun : forall (A B : Type) (l : list (A * B)) a b c,
    NoDup (map fst l) -> In (a, b) l -> In (a, c) l -> b = c.
Proof.
  induction l as [ | [a0 b0] l IH ]; simpl; intros a b c Hnd Hb Hc; [ contradiction | ].
  inversion Hnd as [ | ? ? Hnin Hnd' ]; subst.
  destruct Hb as [Hb | Hb]; destruct Hc as [Hc | Hc].
  - inversion Hb; inversion Hc; subst; reflexivity.
  - inversion Hb; subst; exfalso; apply Hnin; apply in_map with (f := fst) in Hc; exact Hc.
  - inversion Hc; subst; exfalso; apply Hnin; apply in_map with (f := fst) in Hb; exact Hb.
  - eapply IH; eassumption.
Qed.

(* An element's bound type variables are among the row's. *)
Lemma btv_In_list : forall l t5, In t5 (unmake_list_t l) -> incl (btv_t t5) (btv_t_list l).
Proof.
  induction l as [ | t_ l IH ]; simpl; intros t5 Hin; [ contradiction | ].
  destruct Hin as [ <- | Hin ]; intros a Ha; apply in_or_app;
    [ left; exact Ha | right; eapply IH; eassumption ].
Qed.

(* A merged parameter/argument row is determined by its (parameter,kind) and
   argument columns. *)
Lemma tak_eq_of_cols : forall A B,
    map_list_t_nat_k (fun t_ al_ k_ => (al_, k_)) A = map_list_t_nat_k (fun t_ al_ k_ => (al_, k_)) B ->
    map_list_t_nat_k (fun t_ al_ k_ => t_) A = map_list_t_nat_k (fun t_ al_ k_ => t_) B ->
    A = B.
Proof.
  induction A as [ | ta al ka A IH ]; destruct B as [ | tb bl kb B ]; simpl;
    intros H1 H2; try discriminate; [ reflexivity | ].
  injection H1 as Hal Hk H1; injection H2 as Ht H2; subst.
  f_equal; apply IH; assumption.
Qed.

(* The row generalisation of tsubst_tapp_compose.  Realizing a whole-row
   instantiation [</ti/ali//i/>] body is instantiating at the realized arguments,
   given the row captures nothing (the spec-level nocapture premise) and the
   body's free type variables are all parameters, so the residual L-substitution
   of the composition law never fires. *)
Lemma mk_sub_TAK_mapL : forall L TAK,
    mapL L (mk_sub (make_list_tsub (map_list_t_nat_k (fun t_ al_ k_ => tsub_mk t_ al_) TAK)))
    = mk_sub (make_list_tsub (map_list_t_nat_k (fun t_ al_ k_ => tsub_mk t_ al_) (realizeTAK L TAK))).
Proof. induction TAK; simpl; [ reflexivity | rewrite IHTAK; reflexivity ]. Qed.
Lemma mk_sub_TAK_dom : forall TAK a,
    In a (map_list_t_nat_k (fun t_ al_ k_ => al_) TAK) ->
    list_assoc cek_generated.eq_nat a (mk_sub (make_list_tsub (map_list_t_nat_k (fun t_ al_ k_ => tsub_mk t_ al_) TAK))) <> None.
Proof.
  induction TAK as [ | t_ al_ k_ TAK IH ]; simpl; intros a Ha; [ contradiction | ].
  destruct (cek_generated.eq_nat al_ a); [ discriminate | apply IH; destruct Ha; [ congruence | assumption ] ].
Qed.
Lemma mk_sub_TAK_ftv : forall TAK p,
    In p (mk_sub (make_list_tsub (map_list_t_nat_k (fun t_ al_ k_ => tsub_mk t_ al_) TAK))) ->
    incl (ftv_t (snd p)) (ftv_t_list (make_list_t (map_list_t_nat_k (fun t_ al_ k_ => t_) TAK))).
Proof.
  induction TAK as [ | t_ al_ k_ TAK IH ]; simpl; intros p Hp; [ contradiction | ].
  intros a Ha; apply in_or_app.
  destruct Hp as [ <- | Hp ]; [ left; exact Ha | right; apply (IH p Hp); exact Ha ].
Qed.
Lemma tsubst_tak_compose : forall L TAK body, range_closed L ->
    (forall ga, In ga (btv_t body) ->
                ~ In ga (ftv_t_list (make_list_t (map_list_t_nat_k (fun t_ al_ k_ => t_) TAK)))) ->
    incl (ftv_t body) (map_list_t_nat_k (fun t_ al_ k_ => al_) TAK) ->
    tsubst_t L (tsubst_t (mk_sub (make_list_tsub (map_list_t_nat_k (fun t_ al_ k_ => tsub_mk t_ al_) TAK))) body)
    = tsubst_t (mk_sub (make_list_tsub (map_list_t_nat_k (fun t_ al_ k_ => tsub_mk t_ al_) (realizeTAK L TAK)))) body.
Proof.
  intros L TAK body Hr Hnc Hdom.
  rewrite tsubst_compose; [ | intros ga Hga p Hp Hin; apply (Hnc ga Hga); apply (mk_sub_TAK_ftv _ _ Hp); exact Hin ].
  rewrite <- mk_sub_TAK_mapL.
  apply tsubst_ext; intros a Ha.
  rewrite list_assoc_app, list_assoc_mapL.
  destruct (list_assoc cek_generated.eq_nat a _) eqn:Hs; [ reflexivity | ].
  exfalso; apply (mk_sub_TAK_dom TAK a (Hdom a Ha)); exact Hs.
Qed.

(* The parameter names of a merged row equal the names read off its typaram list. *)
Lemma pnames_bridge : forall TAK,
    map_list_nat_k (fun al_ k_ => al_)
      (make_list_nat_k (map_list_t_nat_k (fun t_ al_ k_ => (al_, k_)) TAK))
    = map_list_t_nat_k (fun t_ al_ k_ => al_) TAK.
Proof. induction TAK; simpl; congruence. Qed.

(* A closed table's field / arm types mention only the declared parameters. *)
Lemma list_minus_nil_incl : forall (X P : list nat),
    list_minus cek_generated.eq_nat X P = nil -> incl X P.
Proof.
  induction X as [ | a X IH ]; simpl; intros P H x Hx; [ contradiction | ].
  destruct (list_mem cek_generated.eq_nat a P) eqn:Hm; [ | discriminate ].
  destruct Hx as [ <- | Hx ]; [ apply list_mem_In; exact Hm | apply (IH P H); exact Hx ].
Qed.
Lemma lookup_ftv_incl : forall L l t5, l_t_list_lookup L l t5 -> incl (ftv_t t5) (ftv_label_t_list L).
Proof.
  intros L l t5 H; induction H; rewrite !ftv_label_t_list_app; simpl; rewrite ?app_nil_r;
    intros a Ha; apply in_or_app;
    [ left; exact Ha | right; apply IHl_t_list_lookup; exact Ha ].
Qed.
Lemma V_lookup_ftv_incl : forall L V t5, V_t_list_lookup L V t5 -> incl (ftv_t t5) (ftv_Varname_t_list L).
Proof.
  intros L V t5 H; induction H; rewrite !ftv_Varname_t_list_app; simpl; rewrite ?app_nil_r;
    intros a Ha; apply in_or_app;
    [ left; exact Ha | right; apply IHV_t_list_lookup; exact Ha ].
Qed.
Lemma tD_varDef_one_ftv : forall tD T V ps t5,
    tD_varDef_one tD T V ps t5 -> ftvD tD = nil ->
    incl (ftv_t t5) (map_list_nat_k (fun al_ k_ => al_) ps).
Proof.
  intros tD T V ps t5 H Hn; inversion H; subst.
  match goal with Hd : tD_varDef _ _ _, Hl : V_t_list_lookup _ _ _ |- _ =>
    pose proof (tD_varDef_ftv_def _ _ _ Hd Hn) as Hd'; simpl in Hd';
    intros a Ha; apply (list_minus_nil_incl _ _ Hd'); apply (V_lookup_ftv_incl _ _ _ Hl); exact Ha end.
Qed.
Lemma tD_recDef_fields_ftv : forall tD T ps L,
    tD_recDef tD T (recdef_record ps L) -> ftvD tD = nil ->
    incl (ftv_label_t_list L) (map_list_nat_k (fun al_ k_ => al_) ps).
Proof.
  intros tD T ps L H Hn; pose proof (tD_recDef_ftv_def _ _ _ H Hn) as Hd; simpl in Hd.
  apply list_minus_nil_incl; exact Hd.
Qed.
Lemma tD_recDef_field_ftv : forall tD T ps L,
    tD_recDef tD T (recdef_record ps L) -> ftvD tD = nil ->
    forall l t5, l_t_list_lookup L l t5 -> incl (ftv_t t5) (map_list_nat_k (fun al_ k_ => al_) ps).
Proof.
  intros tD T ps L H Hn l t5 Hl a Ha.
  apply (tD_recDef_fields_ftv _ _ _ _ H Hn); apply (lookup_ftv_incl _ _ _ Hl); exact Ha.
Qed.

(* ===================================================================== *)
(* Rigid constants: regularity and substitution.                          *)
(* ===================================================================== *)

(* No rule kinds a rigid constant, so a kinded type mentions none (mutual with
   the four row folds). *)
Scheme kinding_mi := Induction for kinding Sort Prop
  with knd_arr_fold_mi := Induction for knd_arr_fold Sort Prop
  with knd_struct_fold_mi := Induction for knd_struct_fold Sort Prop
  with knd_name_record_fold_mi := Induction for knd_name_record_fold Sort Prop
  with knd_name_variant_fold_mi := Induction for knd_name_variant_fold Sort Prop.
Combined Scheme kinding_mutind from kinding_mi, knd_arr_fold_mi, knd_struct_fold_mi,
  knd_name_record_fold_mi, knd_name_variant_fold_mi.

Lemma kinding_fsk_mut :
  (forall tD G t5 k5, kinding tD G t5 k5 -> fsk_t t5 = nil) /\
  (forall tD G l, knd_arr_fold tD G l -> fsk_t_list l = nil) /\
  (forall tD G l ls, knd_struct_fold tD G l ls -> fsk_label_t_list l = nil) /\
  (forall tD G L l ks, knd_name_record_fold tD G L l ks -> fsk_t_list l = nil) /\
  (forall tD G V l ks, knd_name_variant_fold tD G V l ks -> fsk_t_list l = nil).
Proof.
  apply kinding_mutind; intros; simpl in *; rewrite ?app_list_t_nil_r, ?fsk_t_list_app in *; simpl in *;
    repeat match goal with H : _ = nil |- _ => rewrite H; clear H end; reflexivity.
Qed.
Lemma kinding_fsk : forall tD G t5 k5, kinding tD G t5 k5 -> fsk_t t5 = nil.
Proof. apply kinding_fsk_mut. Qed.

(* Substituting rigid-constant-free types for type variables keeps a
   rigid-constant-free type rigid-constant-free (tsubst touches only tvars). *)
Lemma fsk_tsubst_mut :
  (forall t5 L, fsk_t t5 = nil -> (forall p, In p L -> fsk_t (snd p) = nil) -> fsk_t (tsubst_t L t5) = nil) /\
  (forall l L, fsk_t_list l = nil -> (forall p, In p L -> fsk_t (snd p) = nil) -> fsk_t_list (tsubst_t_list L l) = nil) /\
  (forall l L, fsk_label_t_list l = nil -> (forall p, In p L -> fsk_t (snd p) = nil) ->
     fsk_label_t_list (tsubst_label_t_list L l) = nil).
Proof.
  apply t_mutind; intros; simpl in *; try reflexivity; try discriminate; split_nil;
    try solve [ repeat (match goal with IH : forall _, _ -> _ -> _ = nil |- _ => rewrite IH; clear IH; try assumption end);
                reflexivity ].
  - (* tvar: the entry substituted in is in the range *)
    match goal with Hr : forall p, In p _ -> fsk_t (snd p) = nil |- context [list_assoc cek_generated.eq_nat ?al ?L] =>
      destruct (list_assoc cek_generated.eq_nat al L) eqn:Ha; [ apply (Hr (al, _)); apply list_assoc_In; exact Ha | reflexivity ] end.
  - (* forall: the range of the restricted substitution is a subset *)
    match goal with IH : forall _, _ -> _ -> _ = nil, Hr : forall p, In p _ -> fsk_t (snd p) = nil |- _ =>
      apply IH; [ assumption | intros p Hp; apply Hr; eapply In_list_minus2; exact Hp ] end.
Qed.
Definition fsk_tsubst_t := proj1 fsk_tsubst_mut.

(* Every type a source derivation assigns is built from kinded types, the table,
   and the context's types, none of which mention a rigid constant.  Mutual over
   the whole typing block; the clauses that contribute nothing are True. *)
Lemma bind_fsk : forall G x t5, bind G x t5 -> incl (fsk_t t5) (fsk_Gamma G).
Proof.
  intros G x t5 H; induction H; simpl; intros a Ha.
  - apply in_or_app; right; assumption.
  - apply in_or_app; left; auto.
  - auto.
Qed.
Lemma bind_fsk_nil : forall G x t5, bind G x t5 -> fsk_Gamma G = nil -> fsk_t t5 = nil.
Proof.
  intros G x t5 H Hn; pose proof (bind_fsk _ _ _ H) as Hi; rewrite Hn in Hi.
  destruct (fsk_t t5) as [ | a l ]; [ reflexivity | exfalso; apply (Hi a); left; reflexivity ].
Qed.

(* The context a closure body is typed in: the captured context under the
   parameters; constant-free when both parts are. *)
Lemma fsk_Gamma_fold_left_nil : forall (l : list (nat * t)) G,
    fsk_Gamma G = nil -> (forall p, In p l -> fsk_t (snd p) = nil) ->
    fsk_Gamma (fold_left (fun g p => ctx_cons_t g (fst p) (snd p)) l G) = nil.
Proof.
  induction l as [ | p l IH ]; simpl; intros G HG Hl; [ exact HG | ].
  apply IH; [ simpl; rewrite HG, (Hl p); [ reflexivity | left; reflexivity ]
            | intros q Hq; apply Hl; right; exact Hq ].
Qed.

(* The range of a merged-row instantiation is its argument column. *)
Lemma mk_sub_TAK_range : forall TAK,
    fsk_t_list (make_list_t (map_list_t_nat_k (fun t_ al_ k_ => t_) TAK)) = nil ->
    forall p, In p (mk_sub (make_list_tsub (map_list_t_nat_k (fun t_ al_ k_ => tsub_mk t_ al_) TAK))) ->
    fsk_t (snd p) = nil.
Proof.
  induction TAK as [ | t_ al_ k_ TAK IH ]; simpl; intros Hn p Hp; [ contradiction | ].
  split_nil. destruct Hp as [ <- | Hp ]; [ simpl; assumption | apply IH; assumption ].
Qed.

Scheme closegam_mi := Induction for closegam Sort Prop
  with closenv_ok_mi := Induction for closenv_ok Sort Prop
  with typing_mi := Induction for typing Sort Prop
  with pattern_typing_mi := Induction for pattern_typing Sort Prop
  with genmap_entry_mi := Induction for genmap_entry Sort Prop
  with typ_clos_fold_mi := Induction for typ_clos_fold Sort Prop
  with typ_app_fold_mi := Induction for typ_app_fold Sort Prop
  with typ_struct_mk_fold_mi := Induction for typ_struct_mk_fold Sort Prop
  with typ_rec_mk_fold_mi := Induction for typ_rec_mk_fold Sort Prop
  with typ_variant_fold_mi := Induction for typ_variant_fold Sort Prop
  with typ_textmap_fold_mi := Induction for typ_textmap_fold Sort Prop
  with typ_genmap_fold_mi := Induction for typ_genmap_fold Sort Prop
  with pattyp_variant_fold_mi := Induction for pattyp_variant_fold Sort Prop.
(* builtintyping is left out of the combined scheme: a member with no recursive
   occurrence makes Combined Scheme fail with an anomaly (decompose_prod_n), and
   its clause would be vacuous anyway. *)
Combined Scheme typing_mutind from closegam_mi, closenv_ok_mi, typing_mi, pattern_typing_mi,
  genmap_entry_mi, typ_clos_fold_mi, typ_app_fold_mi, typ_struct_mk_fold_mi,
  typ_rec_mk_fold_mi, typ_variant_fold_mi, typ_textmap_fold_mi, typ_genmap_fold_mi,
  pattyp_variant_fold_mi.

(* Turn every table lookup / kinding / binding / builtin hypothesis into the
   constant-freeness of its type. *)
Ltac fsk_facts :=
  repeat match goal with H : kinding _ _ _ _ |- _ => apply kinding_fsk in H end;
  repeat match goal with
  | H : tD_ttplDef_chDef _ _ _ _, HtD : fsk_tDelta _ = nil |- _ =>
      destruct (tD_chDef_fsk _ _ _ _ _ _ _ _ _ _ H HtD); clear H
  | H : tD_intDef_chDef _ _ _ _, HtD : fsk_tDelta _ = nil |- _ =>
      destruct (tD_intchDef_fsk _ _ _ _ _ _ _ _ _ _ H HtD); clear H
  | H : tD_ttplDef_keytype _ _ _, HtD : fsk_tDelta _ = nil |- _ =>
      pose proof (tD_keytype_fsk _ _ _ H HtD); clear H
  | H : tD_intDef_viewtype _ _ _, HtD : fsk_tDelta _ = nil |- _ =>
      pose proof (tD_viewtype_fsk _ _ _ H HtD); clear H
  | H : tD_intDef_hasmethod _ _ _ _, HtD : fsk_tDelta _ = nil |- _ =>
      pose proof (tD_hasmethod_fsk _ _ _ _ H HtD); clear H
  | H : tD_tvalDef _ _ _, HtD : fsk_tDelta _ = nil |- _ =>
      pose proof (tD_tvalDef_fsk_def _ _ _ H HtD) as Hv; simpl in Hv; clear H
  | H : tD_recDef _ _ _, HtD : fsk_tDelta _ = nil |- _ =>
      pose proof (tD_recDef_fsk_def _ _ _ H HtD) as Hr; simpl in Hr; clear H
  | H : builtintyping _ _ |- _ => apply builtintyping_fsk in H
  | H : bind ?G _ _, Hg : fsk_Gamma ?G = nil |- _ => pose proof (bind_fsk_nil _ _ _ H Hg); clear H
  end.

(* Discharge every IH whose premises follow from the facts at hand. *)
Ltac nil_by_facts := split_nil; repeat match goal with E : _ = nil |- _ => rewrite E end; reflexivity.
Ltac feed_ihs :=
  repeat (split_nil;
          match goal with
          | H : ?A -> ?B, HA : ?A |- _ => specialize (H HA)
          | H : ?A -> ?B |- _ =>
              match A with _ = nil => let HA := fresh in assert (HA : A) by nil_by_facts; specialize (H HA); clear HA end
          end).

Lemma typing_fsk_mut :
  (forall tC5 G', closegam tC5 G' -> True) /\
  (forall tD G tC5, closenv_ok tD G tC5 -> fsk_Gamma G = nil -> tD_ok tD ->
     forall G', closegam tC5 G' -> fsk_Gamma G' = nil) /\
  (forall tD G te5 t5, typing tD G te5 t5 -> fsk_Gamma G = nil -> tD_ok tD -> fsk_t t5 = nil) /\
  (forall tD G t5 ps t', pattern_typing tD G t5 ps t' -> True) /\
  (forall tD G a b t1 t2, genmap_entry tD G a b t1 t2 -> True) /\
  (forall tD G l xl, typ_clos_fold tD G l xl ->
     fsk_t_list l = nil /\ (forall p, In p (unmake_list_nat_t xl) -> fsk_t (snd p) = nil)) /\
  (forall tD G al tl, typ_app_fold tD G al tl -> True) /\
  (forall tD G lta lt ls, typ_struct_mk_fold tD G lta lt ls -> fsk_Gamma G = nil -> tD_ok tD ->
     fsk_label_t_list lt = nil) /\
  (forall tD G l ks ts subs, typ_rec_mk_fold tD G l ks ts subs -> fsk_t_list ts = nil) /\
  (forall tD G ks ts subs, typ_variant_fold tD G ks ts subs -> fsk_t_list ts = nil) /\
  (forall tD G t5 l, typ_textmap_fold tD G t5 l -> True) /\
  (forall tD G t1 t2 l, typ_genmap_fold tD G t1 t2 l -> True) /\
  (forall tD G t5 T TAK arms Vs ts, pattyp_variant_fold tD G t5 T TAK arms Vs ts -> True).
Proof.
  apply typing_mutind; intros; try exact I;
    try match goal with Hok : tD_ok _ |- _ => pose proof (proj1 Hok) as HtD end;
    simpl in *; fsk_facts; feed_ihs;
    repeat match goal with Hc : _ /\ _ |- _ => destruct Hc end;
    try solve [ nil_by_facts ].
  all: try solve
    [ (* closenv_ok: the captured context is the captured types *)
      match goal with Hcg : closegam _ ?G' |- fsk_Gamma ?G' = nil =>
        inversion Hcg; subst; simpl;
        repeat match goal with IH : forall G', closegam ?tC G' -> _, Hc : closegam ?tC _ |- _ => specialize (IH _ Hc) end;
        nil_by_facts end
    | (* typ_clos: body typed under the captured context plus the parameters *)
      match goal with
        Hcg : closegam ?tC ?G', Hcl : forall G', closegam ?tC G' -> fsk_Gamma G' = nil,
        Hb : fsk_Gamma (fold_left _ _ ?G') = nil -> _ |- _ =>
        specialize (Hcl _ Hcg);
        match type of Hb with ?A -> _ =>
          let HA := fresh in assert (HA : A) by (apply fsk_Gamma_fold_left_nil; assumption); specialize (Hb HA) end;
        feed_ihs; nil_by_facts end
    | (* typ_clos_fold *)
      split; [ nil_by_facts | intros p Hp; simpl in Hp;
        first [ contradiction
              | destruct Hp as [ <- | Hp ];
                [ simpl; assumption | match goal with IH : forall p, In p _ -> _ |- _ => apply IH; exact Hp end ] ] ]
    | (* instantiation results: tapp, rec_proj *)
      apply fsk_tsubst_t;
        [ solve [ nil_by_facts | eapply lookup_fsk_nil; [ eassumption | nil_by_facts ] ]
        | solve [ intros p Hp; simpl in Hp; destruct Hp as [ <- | [] ]; simpl; assumption
                | apply mk_sub_TAK_range; nil_by_facts ] ]
    | (* struct projection *) eapply lookup_fsk_nil; [ eassumption | nil_by_facts ] ].
Qed.
Definition typing_fsk : forall tD G te5 t5, typing tD G te5 t5 ->
    fsk_Gamma G = nil -> tD_ok tD -> fsk_t t5 = nil
  := proj1 (proj2 (proj2 typing_fsk_mut)).



(* A variant arm type mentions no rigid constant (the table is a source object). *)
Lemma tD_varDef_one_fsk : forall tD T V ps t5,
    tD_varDef_one tD T V ps t5 -> fsk_tDelta tD = nil -> fsk_t t5 = nil.
Proof.
  intros tD T V ps t5 H Hn; inversion H; subst.
  match goal with Hd : tD_varDef _ _ _ |- _ =>
    pose proof (tD_varDef_fsk_def _ _ _ Hd Hn) as Hd'; simpl in Hd';
    eapply V_lookup_fsk_nil; eassumption end.
Qed.

(* Replacing a rigid constant that does not occur is the identity. *)
Lemma sksubst_notin_mut :
  (forall t5 s sk, ~ In sk (fsk_t t5) -> sksubst_t s sk t5 = t5) /\
  (forall l s sk, ~ In sk (fsk_t_list l) -> sksubst_t_list s sk l = l) /\
  (forall l s sk, ~ In sk (fsk_label_t_list l) -> sksubst_label_t_list s sk l = l).
Proof.
  apply t_mutind; intros; simpl in *; try reflexivity;
    try solve [ f_equal; try reflexivity;
                match goal with IH : forall _ _, ~ In _ _ -> _ = _ |- _ => apply IH end;
                intro Hin; match goal with Hn : ~ In _ _ |- _ => apply Hn end;
                try apply in_or_app; auto ].
  - (* skolem *)
    match goal with |- context [cek_generated.eq_nat ?a ?b] => destruct (cek_generated.eq_nat a b) as [ -> | ] end;
      [ match goal with Hn : ~ _ |- _ => exfalso; apply Hn; left; reflexivity end | reflexivity ].
Qed.
Definition sksubst_notin := proj1 sksubst_notin_mut.

(* Replacing the constant a substitution introduced, when it occurs nowhere
   else, is substituting the replacement. *)
Lemma sksubst_tsub1_mut :
  (forall t5 al sk s, ~ In sk (fsk_t t5) ->
     sksubst_t s sk (tsubst_t ((al, t_skolem sk) :: nil) t5) = tsubst_t ((al, s) :: nil) t5) /\
  (forall l al sk s, ~ In sk (fsk_t_list l) ->
     sksubst_t_list s sk (tsubst_t_list ((al, t_skolem sk) :: nil) l) = tsubst_t_list ((al, s) :: nil) l) /\
  (forall l al sk s, ~ In sk (fsk_label_t_list l) ->
     sksubst_label_t_list s sk (tsubst_label_t_list ((al, t_skolem sk) :: nil) l)
     = tsubst_label_t_list ((al, s) :: nil) l).
Proof.
  apply t_mutind; intros; simpl in *; try reflexivity;
    try solve [ f_equal; try reflexivity;
                match goal with IH : forall _ _ _, ~ In _ _ -> _ = _ |- _ => apply IH end;
                intro Hin; match goal with Hn : ~ In _ _ |- _ => apply Hn end;
                try apply in_or_app; auto ].
  - (* tvar: the substituted variable becomes the constant, which is then replaced *)
    match goal with |- context [cek_generated.eq_nat ?a ?b] => destruct (cek_generated.eq_nat a b) end; simpl; [ | reflexivity ].
    match goal with |- context [cek_generated.eq_nat ?a ?b] => destruct (cek_generated.eq_nat a b) end; [ reflexivity | congruence ].
  - (* skolem: a different constant *)
    match goal with |- context [cek_generated.eq_nat ?a ?b] => destruct (cek_generated.eq_nat a b) as [ -> | ] end;
      [ match goal with Hn : ~ _ |- _ => exfalso; apply Hn; left; reflexivity end | reflexivity ].
  - (* forall: the binder either shadows the substitution or not *)
    match goal with |- context [cek_generated.eq_nat ?a ?b] => destruct (cek_generated.eq_nat a b) end; simpl.
    + rewrite !tsubst_t_nil; f_equal; apply sksubst_notin; assumption.
    + f_equal; match goal with IH : forall _ _ _, ~ In _ _ -> _ = _ |- _ => apply IH end; assumption.
Qed.
Definition sksubst_tsub1 := proj1 sksubst_tsub1_mut.

(* ===================================================================== *)
(* The substitution lemma for rigid constants.                            *)
(*                                                                        *)
(* Replacing a rigid constant by a CLOSED type preserves value typing:     *)
(* constants are opaque, so every rule commutes with the replacement --   *)
(* the closure / thunk rules push it into the realized context's          *)
(* instantiation entries (rG_seq; source types are constant-free), env_ok *)
(* follows mutually, and the gen rule picks a fresh constant.  Two points: *)
(* the gen case needs TWO substitutions on its premise derivation (rename  *)
(* the bound constant, then substitute), so the induction is over a       *)
(* SEQUENCE of (s, sk) pairs; and sksubst_t is not capture-avoiding, so   *)
(* the instantiation types must be closed (env_ok_cons_k's invariant makes *)
(* every realized kinded type closed -- realized_closed below).           *)
(* ===================================================================== *)

(* Sequential substitution: the LAST pair is applied first, so appending a
   pair pre-composes it. *)
Definition sksubst_seq (sg : list (t * nat)) (T : t) : t :=
  fold_right (fun p acc => sksubst_t (fst p) (snd p) acc) T sg.
Definition seq_list (sg : list (t * nat)) (l : list_t) : list_t :=
  fold_right (fun p acc => sksubst_t_list (fst p) (snd p) acc) l sg.
Definition seq_label (sg : list (t * nat)) (l : list_label_t) : list_label_t :=
  fold_right (fun p acc => sksubst_label_t_list (fst p) (snd p) acc) l sg.
Definition seq_closed (sg : list (t * nat)) : Prop := forall p, In p sg -> ftv_t (fst p) = nil.

Lemma seq_closed_tail : forall p sg, seq_closed (p :: sg) -> seq_closed sg.
Proof. intros p sg H q Hq; apply H; right; exact Hq. Qed.
Lemma seq_app_single : forall sg s sk T,
    sksubst_seq (sg ++ (s, sk) :: nil) T = sksubst_seq sg (sksubst_t s sk T).
Proof. intros sg s sk T; unfold sksubst_seq; rewrite fold_right_app; reflexivity. Qed.

(* sksubst_seq distributes over the type constructors. *)
Lemma seq_tapp : forall sg a b, sksubst_seq sg (t_tapp a b) = t_tapp (sksubst_seq sg a) (sksubst_seq sg b).
Proof. induction sg as [ | p sg IH ]; simpl; intros; [ reflexivity | rewrite IH; reflexivity ]. Qed.
Lemma seq_forall : forall sg al k5 T, sksubst_seq sg (t_forall al k5 T) = t_forall al k5 (sksubst_seq sg T).
Proof. induction sg as [ | p sg IH ]; simpl; intros; [ reflexivity | rewrite IH; reflexivity ]. Qed.
Lemma seq_struct : forall sg L, sksubst_seq sg (t_struct L) = t_struct (seq_label sg L).
Proof. induction sg as [ | p sg IH ]; simpl; intros; [ reflexivity | rewrite IH; reflexivity ]. Qed.
Lemma seq_name : forall sg T l, sksubst_seq sg (t_name T l) = t_name T (seq_list sg l).
Proof. induction sg as [ | p sg IH ]; simpl; intros; [ reflexivity | rewrite IH; reflexivity ]. Qed.
Lemma seq_arr : forall sg l T, sksubst_seq sg (t_arr_multi l T) = t_arr_multi (seq_list sg l) (sksubst_seq sg T).
Proof. induction sg as [ | p sg IH ]; simpl; intros; [ reflexivity | rewrite IH; reflexivity ]. Qed.
Lemma seq_list_nil : forall sg, seq_list sg Nil_list_t = Nil_list_t.
Proof. induction sg as [ | p sg IH ]; simpl; [ reflexivity | rewrite IH; reflexivity ]. Qed.
Lemma seq_list_cons : forall sg a l, seq_list sg (Cons_list_t a l) = Cons_list_t (sksubst_seq sg a) (seq_list sg l).
Proof. induction sg as [ | p sg IH ]; simpl; intros; [ reflexivity | rewrite IH; reflexivity ]. Qed.
Lemma seq_label_nil : forall sg, seq_label sg Nil_list_label_t = Nil_list_label_t.
Proof. induction sg as [ | p sg IH ]; simpl; [ reflexivity | rewrite IH; reflexivity ]. Qed.
Lemma seq_label_cons : forall sg l a L,
    seq_label sg (Cons_list_label_t l a L) = Cons_list_label_t l (sksubst_seq sg a) (seq_label sg L).
Proof. induction sg as [ | p sg IH ]; simpl; intros; [ reflexivity | rewrite IH; reflexivity ]. Qed.

(* A constant-free type is fixed. *)
Lemma seq_closed_id : forall sg T, fsk_t T = nil -> sksubst_seq sg T = T.
Proof.
  induction sg as [ | p sg IH ]; simpl; intros T H; [ reflexivity | ].
  rewrite IH; [ apply sksubst_notin; rewrite H; intros [] | exact H ].
Qed.

(* Range-mapped substitution lists (fst preserved). *)
Definition mapR (f : t -> t) (L : list (nat * t)) : list (nat * t) := map (fun p => (fst p, f (snd p))) L.
Lemma list_assoc_mapR : forall f L a,
    list_assoc cek_generated.eq_nat a (mapR f L) = option_map f (list_assoc cek_generated.eq_nat a L).
Proof.
  induction L as [ | [b u] L IH ]; simpl; intros a; [ reflexivity | ].
  destruct (cek_generated.eq_nat b a); [ reflexivity | apply IH ].
Qed.
Lemma list_minus2_mapR : forall f L D,
    list_minus2 cek_generated.eq_nat (mapR f L) D = mapR f (list_minus2 cek_generated.eq_nat L D).
Proof.
  induction L as [ | p L IH ]; simpl; intros D; [ reflexivity | ].
  destruct (list_mem cek_generated.eq_nat (fst p) D); simpl; rewrite IH; reflexivity.
Qed.
Lemma mapR_mapR : forall f g L, mapR f (mapR g L) = mapR (fun x => f (g x)) L.
Proof. induction L as [ | p L IH ]; simpl; [ reflexivity | rewrite IH; reflexivity ]. Qed.
Lemma mapR_id : forall L, mapR (fun x => x) L = L.
Proof. induction L as [ | [a b] L IH ]; simpl; [ reflexivity | rewrite IH; reflexivity ]. Qed.

(* One rigid-constant replacement commutes with a type-variable substitution
   whose range does not mention the constant (the replacement is closed). *)
Lemma sksubst_tsubst_comm_mut :
  (forall T s sk L, ftv_t s = nil -> (forall p, In p L -> ~ In sk (fsk_t (snd p))) ->
     sksubst_t s sk (tsubst_t L T) = tsubst_t L (sksubst_t s sk T)) /\
  (forall l s sk L, ftv_t s = nil -> (forall p, In p L -> ~ In sk (fsk_t (snd p))) ->
     sksubst_t_list s sk (tsubst_t_list L l) = tsubst_t_list L (sksubst_t_list s sk l)) /\
  (forall l s sk L, ftv_t s = nil -> (forall p, In p L -> ~ In sk (fsk_t (snd p))) ->
     sksubst_label_t_list s sk (tsubst_label_t_list L l) = tsubst_label_t_list L (sksubst_label_t_list s sk l)).
Proof.
  apply t_mutind; intros; simpl in *; try reflexivity;
    try solve [ f_equal; match goal with IH : forall _ _ _, _ -> _ -> _ = _ |- _ => apply IH; assumption end ].
  - (* tvar: the entry, if any, mentions no sk *)
    match goal with |- context [list_assoc cek_generated.eq_nat ?a ?L] =>
      destruct (list_assoc cek_generated.eq_nat a L) as [ u | ] eqn:Ha; simpl; [ | reflexivity ];
      apply sksubst_notin; match goal with Hn : forall p, In p _ -> _ |- _ => apply (Hn (a, u)) end;
      apply list_assoc_In; exact Ha end.
  - (* skolem: replaced by the closed s, or untouched *)
    match goal with |- context [cek_generated.eq_nat ?a ?b] => destruct (cek_generated.eq_nat a b) end; simpl;
      [ symmetry; apply tsubst_ftv_nil; assumption | reflexivity ].
  - (* forall: the restricted substitution has a smaller range *)
    f_equal; match goal with IH : forall _ _ _, _ -> _ -> _ = _ |- _ => apply IH end; [ assumption | ].
    intros p Hp; match goal with Hn : forall p, In p _ -> _ |- _ => apply Hn end; eapply In_list_minus2; exact Hp.
Qed.
Definition sksubst_tsubst_comm := proj1 sksubst_tsubst_comm_mut.

(* Pushing one replacement through a realizing substitution of a constant-free
   type realizes through the replaced range instead. *)
Lemma sksubst_tsubst_mut :
  (forall T s sk L, fsk_t T = nil -> sksubst_t s sk (tsubst_t L T) = tsubst_t (mapR (sksubst_t s sk) L) T) /\
  (forall l s sk L, fsk_t_list l = nil -> sksubst_t_list s sk (tsubst_t_list L l) = tsubst_t_list (mapR (sksubst_t s sk) L) l) /\
  (forall l s sk L, fsk_label_t_list l = nil ->
     sksubst_label_t_list s sk (tsubst_label_t_list L l) = tsubst_label_t_list (mapR (sksubst_t s sk) L) l).
Proof.
  apply t_mutind; intros; simpl in *; try reflexivity; try discriminate; split_nil;
    try solve [ f_equal; match goal with IH : forall _ _ _, _ -> _ = _ |- _ => apply IH; assumption end ].
  - (* tvar *)
    match goal with |- context [list_assoc cek_generated.eq_nat ?a ?L] =>
      rewrite list_assoc_mapR; destruct (list_assoc cek_generated.eq_nat a L); reflexivity end.
  - (* forall *)
    f_equal; rewrite list_minus2_mapR; match goal with IH : forall _ _ _, _ -> _ = _ |- _ => apply IH; assumption end.
Qed.
Definition sksubst_tsubst := proj1 sksubst_tsubst_mut.
Lemma seq_tsubst : forall sg L T, fsk_t T = nil ->
    sksubst_seq sg (tsubst_t L T) = tsubst_t (mapR (sksubst_seq sg) L) T.
Proof.
  induction sg as [ | p sg IH ]; simpl; intros L T H.
  - rewrite mapR_id; reflexivity.
  - rewrite IH, sksubst_tsubst, mapR_mapR; [ reflexivity | exact H | exact H ].
Qed.

(* ftv is not increased by a closed replacement. *)
Lemma In_list_minus : forall (l : list nat) D a,
    In a (list_minus cek_generated.eq_nat l D) <-> In a l /\ ~ In a D.
Proof.
  induction l as [ | b l IH ]; simpl; intros D a; [ tauto | ].
  destruct (list_mem cek_generated.eq_nat b D) eqn:Hm; simpl; rewrite IH.
  - apply list_mem_In in Hm. split; [ tauto | intros [ [ <- | Hb ] Hn ]; [ contradiction | tauto ] ].
  - split.
    + intros [ <- | [ Hb Hn ] ]; [ split; [ left; reflexivity | intro Hin; apply list_mem_In in Hin; congruence ] | tauto ].
    + intros [ [ <- | Hb ] Hn ]; [ left; reflexivity | right; tauto ].
Qed.
Lemma ftv_sksubst_mut :
  (forall T s sk, ftv_t s = nil -> incl (ftv_t (sksubst_t s sk T)) (ftv_t T)) /\
  (forall l s sk, ftv_t s = nil -> incl (ftv_t_list (sksubst_t_list s sk l)) (ftv_t_list l)) /\
  (forall l s sk, ftv_t s = nil -> incl (ftv_label_t_list (sksubst_label_t_list s sk l)) (ftv_label_t_list l)).
Proof.
  apply t_mutind; intros; simpl in *; try solve [ apply incl_refl ];
    try solve [ apply incl_app; [ apply incl_appl | apply incl_appr ];
                match goal with IH : forall _ _, _ -> incl _ _ |- _ => apply IH; assumption end ].
  - (* skolem *)
    match goal with |- incl (ftv_t (if ?c then _ else _)) _ => destruct c end;
      [ match goal with H : ftv_t _ = nil |- _ => rewrite H end; apply incl_nil_l | apply incl_refl ].
  - (* forall *)
    intros a Ha; apply In_list_minus in Ha; apply In_list_minus; destruct Ha as [Ha Hn]; split; [ | exact Hn ].
    match goal with IH : forall _ _, _ -> incl _ _, Hc : ftv_t _ = nil |- _ => exact (IH _ _ Hc a Ha) end.
  - (* struct / name: single component *)
    match goal with IH : forall _ _, _ -> incl _ _ |- _ => apply IH; assumption end.
  - match goal with IH : forall _ _, _ -> incl _ _ |- _ => apply IH; assumption end.
Qed.
Lemma ftv_seq_nil : forall sg T, seq_closed sg -> ftv_t T = nil -> ftv_t (sksubst_seq sg T) = nil.
Proof.
  induction sg as [ | p sg IH ]; simpl; intros T Hc H; [ exact H | ].
  pose proof (proj1 ftv_sksubst_mut (sksubst_seq sg T) (fst p) (snd p) (Hc p (or_introl eq_refl))) as Hi.
  rewrite (IH T (seq_closed_tail _ _ Hc) H) in Hi.
  destruct (ftv_t (sksubst_t (fst p) (snd p) (sksubst_seq sg T))) as [ | a l ]; [ reflexivity | ].
  exfalso; apply (Hi a); left; reflexivity.
Qed.

(* A sequence commutes with the instantiation at a constant it never touches. *)
Lemma seq_tsub_skolem : forall sg al sk'' T, seq_closed sg -> ~ In sk'' (map snd sg) ->
    sksubst_seq sg (tsubst_t ((al, t_skolem sk'') :: nil) T)
    = tsubst_t ((al, t_skolem sk'') :: nil) (sksubst_seq sg T).
Proof.
  induction sg as [ | p sg IH ]; simpl; intros al sk'' T Hc Hn; [ reflexivity | ].
  rewrite IH; [ | eapply seq_closed_tail; exact Hc | intro Hin; apply Hn; right; exact Hin ].
  apply sksubst_tsubst_comm; [ apply (Hc p); left; reflexivity | ].
  intros q [ <- | [] ]; simpl; intros [ Heq | [] ]; apply Hn; left; symmetry; exact Heq.
Qed.

(* Realized contexts under a sequence: the instantiation entries are replaced. *)
Fixpoint rG_seq (sg : list (t * nat)) (G : rG) : rG :=
  match G with
  | rctx_empty => rctx_empty
  | rctx_cons_t G' x t5 => rctx_cons_t (rG_seq sg G') x t5
  | rctx_cons_k G' al k5 => rctx_cons_k (rG_seq sg G') al k5
  | rctx_inst G' al t5 => rctx_inst (rG_seq sg G') al (sksubst_seq sg t5)
  end.
Lemma rctx_ctx_seq : forall sg G, rctx_ctx (rG_seq sg G) = rctx_ctx G.
Proof. induction G; simpl; congruence. Qed.
Lemma rctx_sub_seq : forall sg G, rctx_sub (rG_seq sg G) = mapR (sksubst_seq sg) (rctx_sub G).
Proof. induction G; simpl; congruence. Qed.

(* Merged parameter/argument rows under a type function on the argument column. *)
Fixpoint mapTAK (f : t -> t) (TAK : list_t_nat_k) : list_t_nat_k :=
  match TAK with
  | Nil_list_t_nat_k => Nil_list_t_nat_k
  | Cons_list_t_nat_k t_ al_ k_ tl => Cons_list_t_nat_k (f t_) al_ k_ (mapTAK f tl)
  end.
Lemma mapTAK_params : forall f TAK,
    map_list_t_nat_k (fun t_ al_ k_ => (al_, k_)) (mapTAK f TAK) = map_list_t_nat_k (fun t_ al_ k_ => (al_, k_)) TAK.
Proof. induction TAK; simpl; congruence. Qed.
Lemma mk_sub_TAK_mapR : forall f TAK,
    mapR f (mk_sub (make_list_tsub (map_list_t_nat_k (fun t_ al_ k_ => tsub_mk t_ al_) TAK)))
    = mk_sub (make_list_tsub (map_list_t_nat_k (fun t_ al_ k_ => tsub_mk t_ al_) (mapTAK f TAK))).
Proof. induction TAK; simpl; [ reflexivity | rewrite IHTAK; reflexivity ]. Qed.
Lemma seq_list_TAK : forall sg TAK,
    seq_list sg (make_list_t (map_list_t_nat_k (fun t_ al_ k_ => t_) TAK))
    = make_list_t (map_list_t_nat_k (fun t_ al_ k_ => t_) (mapTAK (sksubst_seq sg) TAK)).
Proof.
  induction TAK; simpl; [ apply seq_list_nil | rewrite seq_list_cons, IHTAK; reflexivity ].
Qed.

Scheme val_ok_mi := Induction for val_ok Sort Prop
  with mapentry_ok_mi := Induction for mapentry_ok Sort Prop
  with env_ok_mi := Induction for env_ok Sort Prop
  with gen_mi := Induction for gen Sort Prop
  with kont_ok_mi := Induction for kont_ok Sort Prop
  with uv_ok_mi := Induction for uv_ok Sort Prop
  with err_ok_mi := Induction for err_ok Sort Prop
  with state_ok_mi := Induction for state_ok Sort Prop
  with val_ok_struct_mk_fold_mi := Induction for val_ok_struct_mk_fold Sort Prop
  with val_ok_rec_mk_fold_mi := Induction for val_ok_rec_mk_fold Sort Prop
  with val_ok_textmap_fold_mi := Induction for val_ok_textmap_fold Sort Prop
  with val_ok_genmap_fold_mi := Induction for val_ok_genmap_fold Sort Prop
  with kont_ok_kapp_fold_mi := Induction for kont_ok_kapp_fold Sort Prop.
Combined Scheme val_ok_mutind from val_ok_mi, mapentry_ok_mi, env_ok_mi, gen_mi, kont_ok_mi, uv_ok_mi,
  err_ok_mi, state_ok_mi, val_ok_struct_mk_fold_mi, val_ok_rec_mk_fold_mi, val_ok_textmap_fold_mi,
  val_ok_genmap_fold_mi, kont_ok_kapp_fold_mi.

Lemma val_ok_seq_mut :
  (forall tD v T, val_ok tD v T -> tD_ok tD -> forall sg, seq_closed sg -> val_ok tD v (sksubst_seq sg T)) /\
  (forall tD me t1 t2, mapentry_ok tD me t1 t2 -> tD_ok tD -> forall sg, seq_closed sg ->
     mapentry_ok tD me (sksubst_seq sg t1) (sksubst_seq sg t2)) /\
  (forall tD E G, env_ok tD E G -> tD_ok tD -> forall sg, seq_closed sg -> env_ok tD E (rG_seq sg G)) /\
  (forall t5 s, gen t5 s -> True) /\
  (forall tD K t5 t', kont_ok tD K t5 t' -> True) /\
  (forall tD uv T, uv_ok tD uv T -> tD_ok tD -> forall sg, seq_closed sg -> uv_ok tD uv (sksubst_seq sg T)) /\
  (forall tD e5, err_ok tD e5 -> True) /\
  (forall tD st5, state_ok tD st5 -> True) /\
  (forall tD luv L ls, val_ok_struct_mk_fold tD luv L ls -> tD_ok tD -> forall sg, seq_closed sg ->
     val_ok_struct_mk_fold tD luv (seq_label sg L) ls) /\
  (forall tD TAK luv L, val_ok_rec_mk_fold tD TAK luv L -> tD_ok tD -> fsk_label_t_list L = nil ->
     forall sg, seq_closed sg -> val_ok_rec_mk_fold tD (mapTAK (sksubst_seq sg) TAK) luv L) /\
  (forall tD t5 mes, val_ok_textmap_fold tD t5 mes -> tD_ok tD -> forall sg, seq_closed sg ->
     val_ok_textmap_fold tD (sksubst_seq sg t5) mes) /\
  (forall tD t1 t2 mes, val_ok_genmap_fold tD t1 t2 mes -> tD_ok tD -> forall sg, seq_closed sg ->
     val_ok_genmap_fold tD (sksubst_seq sg t1) (sksubst_seq sg t2) mes) /\
  (forall tD luv ts, kont_ok_kapp_fold tD luv ts -> True).
Proof.
  apply val_ok_mutind; intros; try exact I;
    try match goal with Hok : tD_ok _ |- _ => pose proof (proj1 Hok) as HtD end;
    repeat match goal with IH : tD_ok ?tD -> _, Hok : tD_ok ?tD |- _ => specialize (IH Hok) end.
  all: try solve
    [ (* a constant-free type is fixed; the rule re-applies to its own premises *)
      rewrite seq_closed_id; [ econstructor; eassumption | fsk_facts; simpl; nil_by_facts ] ].
  all: try solve
    [ (* gen: rename the bound constant to a fresh one FIRST, then substitute --
         both on the premise derivation, via the sequence *)
      rewrite seq_forall;
      match goal with
      | [ IH : forall sg, seq_closed sg -> ?R ?tD ?v (sksubst_seq sg _), Hfr : ~ In ?sk' (fsk_t ?t5),
          Hc : seq_closed ?sg |- ?R ?tD ?v (t_forall ?al ?k5 (sksubst_seq ?sg ?t5)) ] =>
          pose proof (fresh_sk_notin (fsk_t (sksubst_seq sg t5) ++ map snd sg)) as Hskf;
          set (skf := fresh_sk (fsk_t (sksubst_seq sg t5) ++ map snd sg)) in *;
          first [ apply val_ok_gen with (sk := skf) | apply uv_ok_gen with (sk := skf) ];
          [ rewrite mk_sub1, <- seq_tsub_skolem;
            [ rewrite <- (sksubst_tsub1 t5 al sk' (t_skolem skf) Hfr), <- seq_app_single;
              apply IH; intros p Hp; apply in_app_or in Hp;
              destruct Hp as [ Hp | [ <- | [] ] ]; [ apply Hc; exact Hp | reflexivity ]
            | exact Hc
            | intro Hin; apply Hskf; apply in_or_app; right; exact Hin ]
          | intro Hin; apply Hskf; apply in_or_app; left; exact Hin ]
      end ].
  all: repeat match goal with IH : forall sg, seq_closed sg -> _, Hc : seq_closed ?sg |- _ => specialize (IH _ Hc) end.
  all: try solve
    [ (* closures / thunks: realize through the replaced instantiation entries *)
      rewrite seq_tsubst;
        [ rewrite <- rctx_sub_seq; econstructor;
          [ eassumption | eassumption | eassumption | rewrite rctx_ctx_seq; eassumption ]
        | assumption ]
    | (* structs *) rewrite seq_struct; eapply val_ok_struct_mk; eassumption
    | rewrite seq_label_nil; constructor
    | rewrite seq_label_cons; constructor; assumption
    | (* records: the fold at the replaced argument column; field types are table-closed *)
      rewrite seq_name, seq_list_TAK;
      match goal with Hd : tD_recDef _ _ _, IHf : fsk_label_t_list _ = nil -> _ |- _ =>
        pose proof (tD_recDef_fsk_def _ _ _ Hd HtD) as Hrf; simpl in Hrf;
        eapply val_ok_rec_mk; [ rewrite mapTAK_params; exact Hd | apply (IHf Hrf); assumption ] end
    | (* variants *)
      rewrite seq_name, seq_list_TAK;
      match goal with Hd : tD_varDef_one _ _ _ _ _ |- _ =>
        eapply val_ok_variant;
          [ rewrite mapTAK_params; exact Hd
          | rewrite <- mk_sub_TAK_mapR, <- seq_tsubst; [ assumption | eapply tD_varDef_one_fsk; eassumption ] ] end
    | (* record fold *) constructor
    | match goal with Hf : fsk_label_t_list (Cons_list_label_t _ _ _) = nil, IHf : fsk_label_t_list _ = nil -> _ |- _ =>
        simpl in Hf; split_nil; constructor;
          [ rewrite <- mk_sub_TAK_mapR, <- seq_tsubst; assumption | apply IHf; assumption ] end
    | (* option / list / update / maps: closed head, IH on the argument *)
      rewrite seq_tapp, (seq_closed_id _ t_option eq_refl) in *; constructor; assumption
    | rewrite seq_tapp, (seq_closed_id _ t_listty eq_refl) in *; constructor; assumption
    | rewrite seq_tapp, (seq_closed_id _ t_update eq_refl) in *; constructor; assumption
    | rewrite seq_tapp, (seq_closed_id _ t_textmap eq_refl) in *; constructor; assumption
    | rewrite !seq_tapp, (seq_closed_id _ t_genmap eq_refl) in *; constructor; assumption
    | rewrite (seq_closed_id _ t_text eq_refl) in *; constructor; assumption
    | constructor; assumption
    | (* env_ok: the entries are re-realized *)
      simpl; constructor; [ assumption | assumption | rewrite rctx_sub_seq, <- seq_tsubst; assumption ]
    | simpl; apply env_ok_cons_k; [ assumption | apply ftv_seq_nil; assumption | rewrite rctx_ctx_seq; assumption ]
    | simpl; apply env_ok_cons_k_again;
        [ assumption | rewrite rctx_sub_seq, <- seq_tsubst; [ f_equal; assumption | reflexivity ] | apply ftv_seq_nil; assumption ]
    | simpl; apply env_ok_inst; [ assumption | apply ftv_seq_nil; assumption | rewrite rctx_ctx_seq; assumption ]
    | simpl; constructor ].
Qed.

(* INSTANTIATION at a closed type: the corollary the safety proof uses. *)
Lemma val_ok_sksubst : forall tD v T, val_ok tD v T -> tD_ok tD ->
    forall s sk, ftv_t s = nil -> val_ok tD v (sksubst_t s sk T).
Proof.
  intros tD v T H Hok s sk Hc.
  apply (proj1 val_ok_seq_mut _ _ _ H Hok ((s, sk) :: nil)); intros p [ <- | [] ]; exact Hc.
Qed.
Lemma uv_ok_sksubst : forall tD uv T, uv_ok tD uv T -> tD_ok tD ->
    forall s sk, ftv_t s = nil -> uv_ok tD uv (sksubst_t s sk T).
Proof.
  intros tD uv T H Hok s sk Hc.
  apply (proj1 (proj2 (proj2 (proj2 (proj2 (proj2 val_ok_seq_mut))))) _ _ _ H Hok ((s, sk) :: nil));
    intros p [ <- | [] ]; exact Hc.
Qed.

(* A kinded type's free variables are kind-bound in the context (mutual with
   the kinding folds). *)
Lemma kinding_ftv_mut :
  (forall tD G t5 k5, kinding tD G t5 k5 -> forall a, In a (ftv_t t5) -> exists k', kbind G a k') /\
  (forall tD G l, knd_arr_fold tD G l -> forall a, In a (ftv_t_list l) -> exists k', kbind G a k') /\
  (forall tD G l ls, knd_struct_fold tD G l ls -> forall a, In a (ftv_label_t_list l) -> exists k', kbind G a k') /\
  (forall tD G L l ks, knd_name_record_fold tD G L l ks -> forall a, In a (ftv_t_list l) -> exists k', kbind G a k') /\
  (forall tD G V l ks, knd_name_variant_fold tD G V l ks -> forall a, In a (ftv_t_list l) -> exists k', kbind G a k').
Proof.
  apply kinding_mutind; intros; simpl in *; rewrite ?app_list_t_nil_r, ?ftv_t_list_app in *; simpl in *;
    try contradiction;
    try solve [ repeat match goal with H : In _ (_ ++ _) |- _ => apply in_app_or in H; destruct H end;
                match goal with IH : forall a, In a _ -> exists _, _ |- _ => apply IH; assumption end ].
  - (* tvar *) match goal with H : _ = _ \/ False |- _ => destruct H as [ <- | [] ] end; eexists; eassumption.
  - (* forall: the bound variable is removed *)
    match goal with IH : forall a, In a _ -> exists _, kbind (ctx_cons_k _ ?al _) a _, Ha : In _ (list_minus _ _ _) |- _ =>
      apply In_list_minus in Ha; destruct Ha as [Ha Hne];
      destruct (IH _ Ha) as [k' Hk]; inversion Hk; subst;
      [ exfalso; apply Hne; left; reflexivity | eexists; eassumption ] end.
Qed.
Definition kinding_ftv := proj1 kinding_ftv_mut.

(* A free variable of a substituted type is either a free variable the
   substitution missed or a free variable of an entry. *)
Lemma ftv_tsubst_mut :
  (forall T L a, In a (ftv_t (tsubst_t L T)) ->
     (In a (ftv_t T) /\ list_assoc cek_generated.eq_nat a L = None) \/ exists p, In p L /\ In a (ftv_t (snd p))) /\
  (forall l L a, In a (ftv_t_list (tsubst_t_list L l)) ->
     (In a (ftv_t_list l) /\ list_assoc cek_generated.eq_nat a L = None) \/ exists p, In p L /\ In a (ftv_t (snd p))) /\
  (forall l L a, In a (ftv_label_t_list (tsubst_label_t_list L l)) ->
     (In a (ftv_label_t_list l) /\ list_assoc cek_generated.eq_nat a L = None) \/ exists p, In p L /\ In a (ftv_t (snd p))).
Proof.
  apply t_mutind; intros; simpl in *; try contradiction;
    try solve [ match goal with H : In _ (_ ++ _) |- _ => apply in_app_or in H; destruct H end;
                match goal with IH : forall L a, In a _ -> _, H : In _ _ |- _ =>
                  destruct (IH _ _ H) as [ [Hi Hn] | Hex ]; [ left; split; [ apply in_or_app; auto | exact Hn ] | right; exact Hex ] end ].
  - (* tvar *)
    match goal with H : context [list_assoc cek_generated.eq_nat ?b ?L] |- _ =>
      destruct (list_assoc cek_generated.eq_nat b L) as [ u | ] eqn:Hb; try rewrite Hb in H; simpl in H end.
    + right; eexists; split; [ apply list_assoc_In; exact Hb | simpl; assumption ].
    + left; match goal with H : _ = _ \/ False |- _ => destruct H as [ <- | [] ] end; split; [ left; reflexivity | exact Hb ].
  - (* forall *)
    match goal with Ha : In _ (list_minus _ _ _) |- _ => apply In_list_minus in Ha; destruct Ha as [Ha Hne] end.
    match goal with IH : forall L a, In a _ -> _, Ha : In _ (ftv_t (tsubst_t _ _)) |- _ =>
      destruct (IH _ _ Ha) as [ [Hi Hn] | [p [Hp Hin]] ] end.
    + left; split; [ apply In_list_minus; split; assumption | ].
      rewrite list_assoc_minus2 in Hn; destruct (list_mem cek_generated.eq_nat _ _) eqn:Hm; [ | exact Hn ].
      apply list_mem_In in Hm; contradiction.
    + right; exists p; split; [ eapply In_list_minus2; exact Hp | exact Hin ].
  - (* struct / name: single component *)
    match goal with IH : forall L a, In a _ -> _, H : In _ _ |- _ => exact (IH _ _ H) end.
  - match goal with IH : forall L a, In a _ -> _, H : In _ _ |- _ => exact (IH _ _ H) end.
Qed.

(* THE PAYOFF: a kinded source type realizes to a CLOSED type -- every free
   variable is kind-bound (kinding_ftv), hence instantiated (env_ok_kdom) by a
   closed type (env_ok_range_closed). *)
Lemma realized_closed : forall tD E (G : rG) t5 k5,
    env_ok tD E G -> kinding tD (rctx_ctx G) t5 k5 -> ftv_t (tsubst_t (rctx_sub G) t5) = nil.
Proof.
  intros tD E G t5 k5 He Hk.
  destruct (ftv_t (tsubst_t (rctx_sub G) t5)) as [ | a l ] eqn:Hf; [ reflexivity | exfalso ].
  assert (Ha : In a (ftv_t (tsubst_t (rctx_sub G) t5))) by (rewrite Hf; left; reflexivity).
  destruct (proj1 ftv_tsubst_mut _ _ _ Ha) as [ [Hi Hn] | [p [Hp Hin]] ].
  - destruct (kinding_ftv _ _ _ _ Hk _ Hi) as [k' Hkb].
    apply (env_ok_kdom _ _ _ He _ _ Hkb); exact Hn.
  - rewrite (env_ok_range_closed _ _ _ He p Hp) in Hin; exact Hin.
Qed.

(* INSTANTIATION: a value at forall al. t is a value at every instance.  The
   only rule at a forall is gen, whose constant is fresh for t. *)
Lemma val_ok_inst : forall tD v al k5 T, tD_ok tD ->
    val_ok tD v (t_forall al k5 T) -> forall s, ftv_t s = nil -> val_ok tD v (tsubst_t ((al, s) :: nil) T).
Proof.
  intros tD v al k5 T Hsk H s Hc; inversion H; subst.
  rewrite <- (sksubst_tsub1 T al sk s); [ | assumption ].
  apply val_ok_sksubst; [ | assumption | assumption ].
  rewrite mk_sub1 in *; assumption.
Qed.

Lemma uv_ok_inst : forall tD uv al k5 T, tD_ok tD ->
    uv_ok tD uv (t_forall al k5 T) -> forall s, ftv_t s = nil -> uv_ok tD uv (tsubst_t ((al, s) :: nil) T).
Proof.
  intros tD uv al k5 T Hsk H s Hc; inversion H; subst.
  - apply uv_ok_value. eapply val_ok_inst; eassumption.
  - rewrite <- (sksubst_tsub1 T al sk s); [ | assumption ].
    apply uv_ok_sksubst; [ | assumption | assumption ].
    rewrite mk_sub1 in *; assumption.
Qed.
