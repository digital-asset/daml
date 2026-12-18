(* Equivalence between the Ott-generated [step] relation and the executable
   [stepf] (cek_step.v).  [step] is deterministic -- atom evaluation is a
   function, the row/pattern lookups are first-match, and the constant/name
   side-conditions are disjoint -- so this is a real biconditional
   [step_iff_stepf] ([step st st' <-> stepf st = Some st']), giving both
   [stepf_complete]/[stepf_sound] and, as the payload of this port,
   [step_deterministic]: the machine step is a function. *)

From CEK Require Import cek_generated.
From CEK Require Import cek_step.
Require Import PeanoNat.
Require Import String.
Require Import List.
Require Import Lia.
Import ListNotations.

(* ===================================================================== *)
(* Bridging lemmas: each executable helper computes its relation.        *)
(* ===================================================================== *)

(* --- environment / atom / closure-env evaluation -------------------------- *)

Lemma ELookup_complete : forall ee x uv, ELookup ee x uv -> envlookupf x ee = Some uv.
Proof.
  induction 1; cbn.
  - rewrite Nat.eqb_refl. reflexivity.
  - destruct (Nat.eqb x2 x1) eqn:Hb.
    + apply Nat.eqb_eq in Hb. congruence.
    + assumption.
Qed.

Scheme aeval_mut := Induction for aeval Sort Prop
  with closeval_mut := Induction for closeval Sort Prop
  with gmev_mut := Induction for genmap_eval_entry Sort Prop.
Combined Scheme aeval_closeval_mut from aeval_mut, closeval_mut, gmev_mut.

Lemma aeval_closeval_complete :
  (forall ee a5 uv, aeval ee a5 uv -> aevalf ee a5 = Some uv) /\
  (forall ee C5 E', closeval ee C5 E' -> closevalf ee C5 = Some E') /\
  (forall ee a5 a' uv uv', genmap_eval_entry ee a5 a' uv uv' ->
     aevalf ee a5 = Some uv /\ aevalf ee a' = Some uv').
Proof.
  apply aeval_closeval_mut; intros; cbn; try reflexivity.
  - (* ae_var *) apply ELookup_complete. assumption.
  - (* ae_clos *) rewrite H. reflexivity.
  - (* closeval_cons *) rewrite H. rewrite H0. reflexivity.
  - (* gmev_mk *) split; assumption.
Qed.

Definition aeval_complete := proj1 aeval_closeval_complete.
Definition closeval_complete := proj1 (proj2 aeval_closeval_complete).

Ltac ae :=
  repeat match goal with
  | H : aeval ?e ?a ?uv |- _ => apply aeval_complete in H
  | H : closeval ?e ?c ?ee |- _ => apply closeval_complete in H
  end.

(* --- the atom-list folds compute -------------------------------------- *)

Lemma app_kapp_fold_complete : forall ee xs l uvs,
    step_app_kapp_fold ee xs l uvs -> aeval_listf ee l = Some uvs.
Proof.
  induction 1; cbn.
  - reflexivity.
  - apply aeval_complete in H. rewrite H. rewrite IHstep_app_kapp_fold. reflexivity.
Qed.

Lemma struct_mk_fold_complete : forall ee l r,
    step_struct_mk_fold ee l r -> struct_foldf ee l = Some r.
Proof.
  induction 1; cbn.
  - reflexivity.
  - apply aeval_complete in H. rewrite H. rewrite IHstep_struct_mk_fold. reflexivity.
Qed.

Lemma rec_mk_fold_complete : forall ee l r,
    step_rec_mk_fold ee l r -> struct_foldf ee l = Some r.
Proof.
  induction 1; cbn.
  - reflexivity.
  - apply aeval_complete in H. rewrite H. rewrite IHstep_rec_mk_fold. reflexivity.
Qed.

Lemma textmap_fold_complete : forall ee l m,
    step_textmap_fold ee l m -> textmap_foldf ee l = Some m.
Proof.
  induction 1; cbn.
  - reflexivity.
  - apply aeval_complete in H. rewrite H. rewrite IHstep_textmap_fold. reflexivity.
Qed.

Lemma genmap_fold_complete : forall ee l m,
    step_genmap_fold ee l m -> genmap_foldf ee l = Some m.
Proof.
  induction 1; cbn.
  - reflexivity.
  - destruct (proj2 (proj2 aeval_closeval_complete) _ _ _ _ _ H) as [Ha Ha'].
    rewrite Ha, Ha'. rewrite IHstep_genmap_fold. reflexivity.
Qed.

(* --- row field lookup (first-match, cons-form) -------------------------- *)
(* The generated cons-form wraps the row tail in [++ nil]; strip it once. *)
Lemma app_nil_r_luv : forall L,
    app_list_label_updatevalue L Nil_list_label_updatevalue = L.
Proof. induction L; cbn; congruence. Qed.

(* Clean cons-form constructors (the generated ones carry the [++ nil]). *)
Lemma llu_here : forall l uv rest,
    l_uv_list_lookup (Cons_list_label_updatevalue l uv rest) l uv.
Proof.
  intros. replace (Cons_list_label_updatevalue l uv rest)
    with (app_list_label_updatevalue (Cons_list_label_updatevalue l uv Nil_list_label_updatevalue)
            (app_list_label_updatevalue rest Nil_list_label_updatevalue))
    by (cbn; rewrite app_nil_r_luv; reflexivity).
  apply l_uv_list_lookup_here.
Qed.

Lemma llu_there : forall l l' uv uv' rest,
    l <> l' -> l_uv_list_lookup rest l uv ->
    l_uv_list_lookup (Cons_list_label_updatevalue l' uv' rest) l uv.
Proof.
  intros l l' uv uv' rest Hne Hl. replace (Cons_list_label_updatevalue l' uv' rest)
    with (app_list_label_updatevalue (Cons_list_label_updatevalue l' uv' Nil_list_label_updatevalue)
            (app_list_label_updatevalue rest Nil_list_label_updatevalue))
    by (cbn; rewrite app_nil_r_luv; reflexivity).
  apply l_uv_list_lookup_there; assumption.
Qed.

Lemma rowlookupf_complete : forall row l uv,
    l_uv_list_lookup row l uv -> rowlookupf row l = Some uv.
Proof.
  induction 1; cbn.
  - destruct (string_dec l l); congruence.
  - destruct (string_dec l' l); [ congruence | rewrite app_nil_r_luv; assumption ].
Qed.

Lemma rowlookupf_sound : forall row l uv,
    rowlookupf row l = Some uv -> l_uv_list_lookup row l uv.
Proof.
  induction row as [| l0 uv0 rest IH]; cbn; intros l uv H; [ discriminate | ].
  destruct (string_dec l0 l) as [ -> | Hne ].
  - injection H as <-. apply llu_here.
  - apply llu_there; [ congruence | apply IH; exact H ].
Qed.

(* --- variant-pattern lookup (first-match, cons-form) -------------------- *)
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

Lemma patlookupf_complete : forall pl T V x e,
    pat_list_lookup pl T V x e -> patlookupf pl T V = Some (x, e).
Proof.
  induction 1; cbn.
  - destruct (string_dec T T); [ | congruence ].
    destruct (string_dec V V); congruence.
  - destruct (string_dec T T); [ | congruence ].
    destruct (string_dec V' V); [ congruence | rewrite app_nil_r_pat; assumption ].
Qed.

Lemma patlookupf_sound : forall pl T V x e,
    patlookupf pl T V = Some (x, e) -> pat_list_lookup pl T V x e.
Proof.
  induction pl as [| p rest IH]; cbn; intros T V x e H; [ discriminate | ].
  destruct p as [ e0 | e0 | e0 | T' V' x' e0 | e0 | x' e0 | e0 | x' y' e0 ]; try discriminate.
  destruct (string_dec T' T) as [ -> | ]; [ | discriminate ].
  destruct (string_dec V' V) as [ -> | Hne ].
  - injection H as <- <-. apply plu_here.
  - apply plu_there; [ congruence | apply IH; exact H ].
Qed.

(* --- multi-argument application ---------------------------------------- *)

Lemma kapp_exact_complete : forall xul E' e5 K5,
    kapp_dispatch (make_list_var (map_list_nat_updatevalue (fun (x_:nat) (uv_:updatevalue) => x_) xul))
                  (make_list_updatevalue (map_list_nat_updatevalue (fun (x_:nat) (uv_:updatevalue) => uv_) xul))
                  E' e5 K5
    = state_eval e5 (fold_left (fun e p => env_cons e (fst p) (snd p)) (unmake_list_nat_updatevalue xul) E') K5.
Proof.
  induction xul; intros; cbn.
  - reflexivity.
  - rewrite IHxul. reflexivity.
Qed.

(* [under] and [over] with the leftover params/args as OPAQUE variables so [cbn]
   in the induction leaves them alone (matching the IH); the concrete leftover
   [app_list_var (Cons x Nil) ..] converts to this [Cons] head at the use site. *)
Lemma kapp_under_gen : forall xul ex exs E' e5 K5,
    kapp_dispatch (app_list_var (make_list_var (map_list_nat_updatevalue (fun (x_:nat) (uv_:updatevalue) => x_) xul))
                    (Cons_list_nat ex exs))
                  (make_list_updatevalue (map_list_nat_updatevalue (fun (x_:nat) (uv_:updatevalue) => uv_) xul))
                  E' e5 K5
    = state_ret (uval_value (val_clo (Cons_list_nat ex exs) e5
                  (fold_left (fun e p => env_cons e (fst p) (snd p)) (unmake_list_nat_updatevalue xul) E'))) K5.
Proof.
  induction xul; intros; cbn.
  - reflexivity.
  - rewrite IHxul. reflexivity.
Qed.

Lemma kapp_over_gen : forall xul euv euvs E' e5 K5,
    kapp_dispatch (make_list_var (map_list_nat_updatevalue (fun (x_:nat) (uv_:updatevalue) => x_) xul))
                  (app_list_updatevalue (make_list_updatevalue (map_list_nat_updatevalue (fun (x_:nat) (uv_:updatevalue) => uv_) xul))
                    (Cons_list_updatevalue euv euvs))
                  E' e5 K5
    = state_eval e5 (fold_left (fun e p => env_cons e (fst p) (snd p)) (unmake_list_nat_updatevalue xul) E')
                 (kont_kapp (Cons_list_updatevalue euv euvs) K5).
Proof.
  induction xul; intros; cbn.
  - reflexivity.
  - rewrite IHxul. reflexivity.
Qed.

(* --- struct/record/map equality zips ---------------------------------- *)

Lemma zip_rowf_complete : forall luvuw,
    zip_rowf (make_list_label_updatevalue (map_list_label_updatevalue_updatevalue (fun (l_:label) (uv_:updatevalue) (uw_:updatevalue) => (l_,uv_)) luvuw))
             (make_list_label_updatevalue (map_list_label_updatevalue_updatevalue (fun (l_:label) (uv_:updatevalue) (uw_:updatevalue) => (l_,uw_)) luvuw))
    = Some (make_list_updatevalue_updatevalue (map_list_label_updatevalue_updatevalue (fun (l_:label) (uv_:updatevalue) (uw_:updatevalue) => (uv_,uw_)) luvuw)).
Proof.
  induction luvuw; cbn.
  - reflexivity.
  - destruct (string_dec l l); [ | congruence ]. rewrite IHluvuw. reflexivity.
Qed.

Lemma map_len_cons : forall me t, map_len (Cons_list_mapentry me t) = S (map_len t).
Proof. intros. unfold map_len. cbn. reflexivity. Qed.

Lemma zip_mapf_none : forall m1 m2, map_len m1 <> map_len m2 -> zip_mapf m1 m2 = None.
Proof.
  induction m1 as [| me1 t1 IHt1]; intros [| me2 t2] Hne; cbn.
  - exfalso. apply Hne. reflexivity.
  - destruct me2; reflexivity.
  - destruct me1; reflexivity.
  - destruct me1 as [k1 v1]. destruct me2 as [k2 v2].
    rewrite IHt1; [ reflexivity | rewrite !map_len_cons in Hne; congruence ].
Qed.

Lemma zip_mapf_complete : forall q,
    zip_mapf (make_list_mapentry (map_list_updatevalue_updatevalue_updatevalue_updatevalue (fun (uv_ uv'_ uw_ uw'_:updatevalue) => (me_entry uv_ uv'_)) q))
             (make_list_mapentry (map_list_updatevalue_updatevalue_updatevalue_updatevalue (fun (uv_ uv'_ uw_ uw'_:updatevalue) => (me_entry uw_ uw'_)) q))
    = Some (make_list_updatevalue_updatevalue_updatevalue_updatevalue (map_list_updatevalue_updatevalue_updatevalue_updatevalue (fun (uv_ uv'_ uw_ uw'_:updatevalue) => (uv_,uw_,uv'_,uw'_)) q)).
Proof.
  induction q; cbn.
  - reflexivity.
  - rewrite IHq. reflexivity.
Qed.

(* ===================================================================== *)
(* Completeness: every [step] is reproduced by [stepf].                  *)
(* ===================================================================== *)

(* Discharge every name/constant decision in the goal; [congruence] closes both
   the reflexive branches and the impossible ones (using the rule's [<>] premise,
   modulo symmetry). *)
Ltac decideq :=
  repeat match goal with
  | |- context[string_dec ?x ?y] => destruct (string_dec x y)
  | |- context[const_eq_dec ?x ?y] => destruct (const_eq_dec x y)
  end; try congruence.

(* Normalise every relation premise of a step rule into its executable form. *)
Ltac norm :=
  repeat match goal with
  | H : aeval _ _ _ |- _ => apply aeval_complete in H
  | H : closeval _ _ _ |- _ => apply closeval_complete in H
  | H : step_app_kapp_fold _ _ _ _ |- _ => apply app_kapp_fold_complete in H
  | H : step_struct_mk_fold _ _ _ |- _ => apply struct_mk_fold_complete in H
  | H : step_rec_mk_fold _ _ _ |- _ => apply rec_mk_fold_complete in H
  | H : step_textmap_fold _ _ _ |- _ => apply textmap_fold_complete in H
  | H : step_genmap_fold _ _ _ |- _ => apply genmap_fold_complete in H
  | H : l_uv_list_lookup _ _ _ |- _ => apply rowlookupf_complete in H
  | H : pat_list_lookup _ _ _ _ _ |- _ => apply patlookupf_complete in H
  end.

Theorem stepf_complete : forall st st', step st st' -> stepf st = Some st'.
Proof.
  intros st st' H.
  destruct H; norm; subst;
    (* iterate: reduce the dispatch, then substitute the exposed executable premise *)
    do 4 (cbn [stepf step_lexpf step_retf step_throwf step_uexprf step_iexprf step_casef cmp_valf obind];
          repeat match goal with H : _ = Some _ |- _ => rewrite H end);
    try reflexivity.
  (* eq-cascade name/constant decisions *)
  all: try (decideq).
  (* multi-arg application: exact / under / over arity split.  [cbn] first turns
     the concrete leftover [app_list_var (Cons ..) ..] into a [Cons] head. *)
  all: try (cbn; rewrite kapp_exact_complete; reflexivity).
  all: try (cbn; rewrite kapp_under_gen; reflexivity).
  all: try (cbn; rewrite kapp_over_gen; reflexivity).
  (* struct/record structural equality: zip matching-label rows *)
  all: try (rewrite zip_rowf_complete; reflexivity).
  all: try (decideq; rewrite zip_rowf_complete; reflexivity).
  (* map equality: equal length zips, unequal length is false *)
  all: try (rewrite zip_mapf_complete; reflexivity).
  all: try (rewrite zip_mapf_none by assumption; reflexivity).
Qed.

(* ===================================================================== *)
(* The payload of this port: [step] is a function.                        *)
(* ===================================================================== *)

Corollary step_deterministic : forall st st1 st2,
    step st st1 -> step st st2 -> st1 = st2.
Proof.
  intros st st1 st2 H1 H2.
  apply stepf_complete in H1. apply stepf_complete in H2.
  rewrite H1 in H2. injection H2. auto.
Qed.

(* A step, when one exists, is exactly the one [stepf] computes. *)
Corollary stepf_of_step : forall st st', step st st' -> stepf st = Some st'.
Proof. exact stepf_complete. Qed.

(* ===================================================================== *)
(* Soundness: every result [stepf] produces is a real [step].            *)
(* ===================================================================== *)

Lemma envlookupf_sound : forall ee x uv, envlookupf x ee = Some uv -> ELookup ee x uv.
Proof.
  induction ee as [ | ee' IH y uw ]; cbn; intros x uv H; [ discriminate | ].
  destruct (Nat.eqb x y) eqn:E.
  - apply Nat.eqb_eq in E; subst. injection H as <-. apply ELookup_here.
  - apply Nat.eqb_neq in E. apply ELookup_there; [ congruence | apply IH; exact H ].
Qed.

Fixpoint aevalf_sound (a5 : a) {struct a5} :
  forall ee uv, aevalf ee a5 = Some uv -> aeval ee a5 uv
with closevalf_sound (C5 : C) {struct C5} :
  forall ee E', closevalf ee C5 = Some E' -> closeval ee C5 E'.
Proof.
  - intros ee uv H. destruct a5; cbn in H.
    + injection H as <-. apply ae_const.
    + apply ae_var. apply envlookupf_sound. exact H.
    + injection H as <-. apply ae_cid.
    + destruct (closevalf ee C5) eqn:Hc; cbn in H; [ | discriminate ].
      injection H as <-. apply ae_clos. apply closevalf_sound. exact Hc.
    + injection H as <-. apply ae_none.
    + injection H as <-. apply ae_nil.
  - intros ee E' H. destruct C5; cbn in H.
    + injection H as <-. apply closeval_nil.
    + destruct (aevalf ee a5) eqn:Ha; cbn in H; [ | discriminate ].
      destruct (closevalf ee C5) eqn:Hc; cbn in H; [ | discriminate ].
      injection H as <-. apply closeval_cons;
        [ apply aevalf_sound; exact Ha | apply closevalf_sound; exact Hc ].
Qed.

Lemma genmap_entry_sound : forall ee a5 a' uv uv',
    aevalf ee a5 = Some uv -> aevalf ee a' = Some uv' -> genmap_eval_entry ee a5 a' uv uv'.
Proof. intros. apply gmev_mk; apply aevalf_sound; assumption. Qed.

Lemma aeval_listf_sound : forall ee l uvs,
    aeval_listf ee l = Some uvs -> forall xs, step_app_kapp_fold ee xs l uvs.
Proof.
  induction l as [ | a5 l IH ]; intros uvs H xs; cbn in H.
  - injection H as <-. apply step_app_kapp_fold_nil.
  - destruct (aevalf ee a5) eqn:Ha; [ | discriminate ].
    destruct (aeval_listf ee l) eqn:Hl; [ | discriminate ].
    injection H as <-. apply step_app_kapp_fold_cons;
      [ apply aevalf_sound; exact Ha | exact (IH _ eq_refl xs) ].
Qed.

Lemma struct_foldf_sound_struct : forall ee l r,
    struct_foldf ee l = Some r -> step_struct_mk_fold ee l r.
Proof.
  induction l as [ | lb a5 l IH ]; intros r H; cbn in H.
  - injection H as <-. apply step_struct_mk_fold_nil.
  - destruct (aevalf ee a5) eqn:Ha; [ | discriminate ].
    destruct (struct_foldf ee l) eqn:Hl; [ | discriminate ].
    injection H as <-. apply step_struct_mk_fold_cons;
      [ apply aevalf_sound; exact Ha | exact (IH _ eq_refl) ].
Qed.

Lemma struct_foldf_sound_rec : forall ee l r,
    struct_foldf ee l = Some r -> step_rec_mk_fold ee l r.
Proof.
  induction l as [ | lb a5 l IH ]; intros r H; cbn in H.
  - injection H as <-. apply step_rec_mk_fold_nil.
  - destruct (aevalf ee a5) eqn:Ha; [ | discriminate ].
    destruct (struct_foldf ee l) eqn:Hl; [ | discriminate ].
    injection H as <-. apply step_rec_mk_fold_cons;
      [ apply aevalf_sound; exact Ha | exact (IH _ eq_refl) ].
Qed.

Lemma textmap_foldf_sound : forall ee l m,
    textmap_foldf ee l = Some m -> step_textmap_fold ee l m.
Proof.
  induction l as [ | tl a5 l IH ]; intros m H; cbn in H.
  - injection H as <-. apply step_textmap_fold_nil.
  - destruct (aevalf ee a5) eqn:Ha; [ | discriminate ].
    destruct (textmap_foldf ee l) eqn:Hl; [ | discriminate ].
    injection H as <-. apply step_textmap_fold_cons;
      [ apply aevalf_sound; exact Ha | exact (IH _ eq_refl) ].
Qed.

Lemma genmap_foldf_sound : forall ee l m,
    genmap_foldf ee l = Some m -> step_genmap_fold ee l m.
Proof.
  induction l as [ | a5 a' l IH ]; intros m H; cbn in H.
  - injection H as <-. apply step_genmap_fold_nil.
  - destruct (aevalf ee a5) eqn:Ha; [ | discriminate ].
    destruct (aevalf ee a') eqn:Ha'; [ | discriminate ].
    destruct (genmap_foldf ee l) eqn:Hl; [ | discriminate ].
    injection H as <-. apply step_genmap_fold_cons;
      [ apply genmap_entry_sound; assumption | exact (IH _ eq_refl) ].
Qed.

(* --- kapp arity reconstruction -----------------------------------------
   A returned closure applied to args steps by exact / under / over depending on
   how the param count compares to the arg count.  Recover the consumed prefix as
   a zip [xul] whose [make/map] forms are exactly the shapes the step rules use. *)

Fixpoint lenv (l : list_nat) : nat :=
  match l with Nil_list_nat => 0 | Cons_list_nat _ t => S (lenv t) end.
Fixpoint lenu (l : list_updatevalue) : nat :=
  match l with Nil_list_updatevalue => 0 | Cons_list_updatevalue _ t => S (lenu t) end.

Lemma app_nil_r_var : forall l, app_list_var l Nil_list_nat = l.
Proof. unfold app_list_var; induction l; cbn; congruence. Qed.
Lemma app_nil_r_uv : forall l, app_list_updatevalue l Nil_list_updatevalue = l.
Proof. induction l; cbn; congruence. Qed.

Lemma zip_exact : forall xs uvs, lenv xs = lenu uvs ->
  exists xul, make_list_var (map_list_nat_updatevalue (fun (x_:nat) (uv_:updatevalue) => x_) xul) = xs
           /\ make_list_updatevalue (map_list_nat_updatevalue (fun (x_:nat) (uv_:updatevalue) => uv_) xul) = uvs.
Proof.
  induction xs as [ | x xs' IH ]; intros [ | u us ] Hlen; cbn in Hlen; try discriminate.
  - exists Nil_list_nat_updatevalue. cbn. split; reflexivity.
  - destruct (IH us ltac:(congruence)) as [xul' [Hx Hu]].
    exists (Cons_list_nat_updatevalue x u xul'). cbn.
    split; [ f_equal; exact Hx | f_equal; exact Hu ].
Qed.

Lemma zip_under : forall xs uvs, lenu uvs < lenv xs ->
  exists xul x0 xl,
    xs = app_list_var (make_list_var (map_list_nat_updatevalue (fun (x_:nat) (uv_:updatevalue) => x_) xul))
                      (app_list_var (Cons_list_nat x0 Nil_list_nat) (app_list_var xl Nil_list_nat))
    /\ make_list_updatevalue (map_list_nat_updatevalue (fun (x_:nat) (uv_:updatevalue) => uv_) xul) = uvs.
Proof.
  induction xs as [ | x xs' IH ]; intros [ | u us ] Hlen; cbn in Hlen; try (exfalso; lia).
  - exists Nil_list_nat_updatevalue, x, xs'. cbn.
    split; [ f_equal; symmetry; apply app_nil_r_var | reflexivity ].
  - destruct (IH us ltac:(lia)) as [xul' [x0 [xl [Hx Hu]]]].
    exists (Cons_list_nat_updatevalue x u xul'), x0, xl. cbn.
    split; [ f_equal; exact Hx | f_equal; exact Hu ].
Qed.

Lemma zip_over : forall xs uvs, lenv xs < lenu uvs ->
  exists xul uv0 ul,
    make_list_var (map_list_nat_updatevalue (fun (x_:nat) (uv_:updatevalue) => x_) xul) = xs
    /\ uvs = app_list_updatevalue (make_list_updatevalue (map_list_nat_updatevalue (fun (x_:nat) (uv_:updatevalue) => uv_) xul))
                      (app_list_updatevalue (Cons_list_updatevalue uv0 Nil_list_updatevalue) (app_list_updatevalue ul Nil_list_updatevalue)).
Proof.
  induction xs as [ | x xs' IH ]; intros [ | u us ] Hlen; cbn in Hlen; try (exfalso; lia).
  - exists Nil_list_nat_updatevalue, u, us. cbn.
    split; [ reflexivity | f_equal; symmetry; apply app_nil_r_uv ].
  - destruct (IH us ltac:(lia)) as [xul' [uv0 [ul [Hx Hu]]]].
    exists (Cons_list_nat_updatevalue x u xul'), uv0, ul. cbn.
    split; [ f_equal; exact Hx | f_equal; exact Hu ].
Qed.

Lemma kapp_dispatch_sound : forall xs uvs E' e5 K5,
  step (state_ret (uval_value (val_clo xs e5 E')) (kont_kapp uvs K5)) (kapp_dispatch xs uvs E' e5 K5).
Proof.
  intros xs uvs E' e5 K5.
  destruct (Nat.compare (lenv xs) (lenu uvs)) eqn:Hc.
  - (* exact *) apply Nat.compare_eq in Hc.
    destruct (zip_exact xs uvs Hc) as [xul [Hx Hu]]. subst.
    rewrite kapp_exact_complete. apply step_kapp_exact.
  - (* over: lenv < lenu *) apply Nat.compare_lt_iff in Hc.
    destruct (zip_over xs uvs Hc) as [xul [uv0 [ul [Hx Hu]]]]. subst.
    cbn [app_list_updatevalue]. rewrite kapp_over_gen. apply step_kapp_over.
  - (* under: lenv > lenu *) apply Nat.compare_gt_iff in Hc.
    destruct (zip_under xs uvs Hc) as [xul [x0 [xl [Hx Hu]]]]. subst.
    cbn [app_list_var app_list_nat]. rewrite kapp_under_gen. apply step_kapp_under.
Qed.

(* --- struct/record and map equality reconstruction ----------------------- *)
Lemma zip_rowf_sound : forall r1 r2 ps, zip_rowf r1 r2 = Some ps ->
  exists luvuw,
    r1 = make_list_label_updatevalue (map_list_label_updatevalue_updatevalue (fun (l_:label) (uv_:updatevalue) (uw_:updatevalue) => (l_,uv_)) luvuw)
    /\ r2 = make_list_label_updatevalue (map_list_label_updatevalue_updatevalue (fun (l_:label) (uv_:updatevalue) (uw_:updatevalue) => (l_,uw_)) luvuw)
    /\ ps = make_list_updatevalue_updatevalue (map_list_label_updatevalue_updatevalue (fun (l_:label) (uv_:updatevalue) (uw_:updatevalue) => (uv_,uw_)) luvuw).
Proof.
  induction r1 as [ | l1 uv1 t1 IH ]; intros [ | l2 uv2 t2 ] ps H; cbn in H; try discriminate.
  - injection H as <-. exists Nil_list_label_updatevalue_updatevalue. cbn. repeat split.
  - destruct (string_dec l1 l2) as [ -> | ]; [ | discriminate ].
    destruct (zip_rowf t1 t2) eqn:Hz; cbn in H; [ | discriminate ].
    injection H as <-. destruct (IH _ _ Hz) as [luvuw' [H1 [H2 H3]]].
    exists (Cons_list_label_updatevalue_updatevalue l2 uv1 uv2 luvuw'). cbn.
    rewrite <- H1, <- H2, <- H3. repeat split.
Qed.

Lemma zip_mapf_sound : forall m1 m2 q, zip_mapf m1 m2 = Some q ->
  exists Q,
    m1 = make_list_mapentry (map_list_updatevalue_updatevalue_updatevalue_updatevalue (fun (uv_ uv'_ uw_ uw'_:updatevalue) => me_entry uv_ uv'_) Q)
    /\ m2 = make_list_mapentry (map_list_updatevalue_updatevalue_updatevalue_updatevalue (fun (uv_ uv'_ uw_ uw'_:updatevalue) => me_entry uw_ uw'_) Q)
    /\ q = make_list_updatevalue_updatevalue_updatevalue_updatevalue (map_list_updatevalue_updatevalue_updatevalue_updatevalue (fun (uv_ uv'_ uw_ uw'_:updatevalue) => (uv_,uw_,uv'_,uw'_)) Q).
Proof.
  induction m1 as [ | me1 t1 IH ]; intros [ | me2 t2 ] q H.
  - cbn in H. injection H as <-. exists Nil_list_updatevalue_updatevalue_updatevalue_updatevalue. cbn. repeat split.
  - destruct me2; cbn in H; discriminate.
  - destruct me1; cbn in H; discriminate.
  - destruct me1 as [k1 v1]. destruct me2 as [k2 v2]. cbn in H.
    destruct (zip_mapf t1 t2) eqn:Hz; cbn in H; [ | discriminate ].
    injection H as <-. destruct (IH _ _ Hz) as [Q' [H1 [H2 H3]]].
    exists (Cons_list_updatevalue_updatevalue_updatevalue_updatevalue k1 v1 k2 v2 Q'). cbn.
    rewrite <- H1, <- H2, <- H3. repeat split.
Qed.

Lemma zip_mapf_none_inv : forall m1 m2, zip_mapf m1 m2 = None -> map_len m1 <> map_len m2.
Proof.
  induction m1 as [ | me1 t1 IH ]; intros [ | me2 t2 ] H.
  - cbn in H. discriminate.
  - cbn. congruence.
  - cbn. congruence.
  - destruct me1 as [k1 v1]. destruct me2 as [k2 v2]. cbn in H.
    destruct (zip_mapf t1 t2) eqn:Hz; [ discriminate | ].
    rewrite !map_len_cons. specialize (IH _ Hz). congruence.
Qed.

(* Break [stepf]'s option computation apart and pick the matching step rule.
   [unfold] (not [cbn], which re-folds a stuck match) exposes a dispatcher as a
   match/if tree -- but NOT kapp_dispatch / make_ / the row builders, which the
   step rules mention verbatim -- then each scrutinee is case-split with its
   equation kept (it is the executable-helper call a step premise needs).  A
   reconstructed zip equation is CLEARED: after [subst] both its sides are
   make/map terms, so the rule would fire on it forever. *)
Ltac inv_opt :=
  repeat match goal with
  | H : None = Some _ |- _ => discriminate
  | H : Some _ = Some _ |- _ => injection H as <-
  | H : step_uexprf _ _ _ = _ |- _ => unfold step_uexprf in H
  | H : step_iexprf _ _ _ = _ |- _ => unfold step_iexprf in H
  | H : step_casef _ _ _ _ = _ |- _ => unfold step_casef in H
  | H : obind _ _ = _ |- _ => unfold obind in H
  | H : zip_rowf _ _ = Some _ |- _ =>
      destruct (zip_rowf_sound _ _ _ H) as [? [? [? ?]]]; clear H; subst
  | H : zip_mapf _ _ = Some _ |- _ =>
      destruct (zip_mapf_sound _ _ _ H) as [? [? [? ?]]]; clear H; subst
  | H : (if ?b then _ else _) = Some _ |- _ => destruct b eqn:?
  | H : (match ?x with _ => _ end) = Some _ |- _ => destruct x eqn:?
  end.

(* Discharge one step-rule premise deterministically (no search).  [eassumption]
   rather than [assumption]: a premise may carry an evar the conclusion does not
   pin (the projected row, an interface's T/v), instantiated from the hypothesis. *)
Ltac prem :=
  solve [ eassumption
        | apply aevalf_sound; eassumption
        | apply aeval_listf_sound; eassumption
        | apply struct_foldf_sound_struct; eassumption
        | apply struct_foldf_sound_rec; eassumption
        | apply textmap_foldf_sound; eassumption
        | apply genmap_foldf_sound; eassumption
        | apply rowlookupf_sound; eassumption
        | apply patlookupf_sound; eassumption
        | apply zip_mapf_none_inv; eassumption
        | reflexivity | congruence ].

Ltac close_step :=
  subst; first [ apply kapp_dispatch_sound | solve [ econstructor; repeat prem ] ].

(* The value/value comparison, isolated (destruct the two values BEFORE
   unfolding cmp_valf, so each of the 17x17 arms stays small). *)
Lemma cmp_sound : forall v1 v2 K st',
    cmp_valf v1 v2 K = Some st' -> step (state_cmp (uval_value v1) (uval_value v2) K) st'.
Proof.
  intros v1 v2 K st' H; destruct v1; destruct v2; unfold cmp_valf in H; inv_opt; close_step.
Qed.

Theorem stepf_sound : forall st st', stepf st = Some st' -> step st st'.
Proof.
  intros st st' H;
    destruct st as [ e5 E5 K5 | uv1 uv2 K5 | uv K5 | q K5 | err5 K5 ];
    unfold stepf in H.
  - destruct e5 as [ le | x le e5 ].
    + unfold step_lexpf in H; destruct le; inv_opt; close_step.
    + injection H as <-; apply step_let.
  - inv_opt; first [ apply cmp_sound; assumption | close_step ].
  - unfold step_retf in H; destruct K5; inv_opt; close_step.
  - discriminate.
  - unfold step_throwf in H; destruct K5; inv_opt; close_step.
Qed.

(* ===================================================================== *)
(* The biconditional and its corollaries.                                 *)
(* ===================================================================== *)

Theorem step_iff_stepf : forall st st', step st st' <-> stepf st = Some st'.
Proof. intros; split; [ apply stepf_complete | apply stepf_sound ]. Qed.

Corollary stepf_deterministic : forall st st1 st2,
    stepf st = Some st1 -> stepf st = Some st2 -> st1 = st2.
Proof. intros st st1 st2 H1 H2. rewrite H1 in H2. injection H2. auto. Qed.

(* A normal form of [stepf] is a normal form of [step], and vice versa. *)
Theorem nf_iff : forall st, (forall st', ~ step st st') <-> stepf st = None.
Proof.
  intros st. split.
  - intros Hnf. destruct (stepf st) as [ st' | ] eqn:E; [ | reflexivity ].
    exfalso. apply (Hnf st'). apply stepf_sound. exact E.
  - intros Hn st' Hs. apply stepf_complete in Hs. rewrite Hs in Hn. discriminate.
Qed.
