(* Executable CEK interpreter: [stepf : st -> option st], the extractable
   function form of the Ott-generated [step] relation (cek_generated.v).  Every
   [step] rule has a match arm here; [cek_equiv.v] proves the two agree
   ([step_iff_stepf]), from which [step] is a function ([step_deterministic]).

   The pure machine's non-value normal forms are [state_ask] (resolved by the
   outer ledger loop, which is NOT part of [step] nor of this artifact) and a [state_throw]
   / [state_ret] at [kont_halt]; [stepf] returns [None] on exactly those, and on
   every ill-typed stuck configuration.

   Evaluation of an atom is a function ([aevalf], mutual with [closevalf] over the
   closure environment).  The row/pattern lookups mirror the generated relations
   [l_uv_list_lookup] / [pat_list_lookup], which peel the FRONT element and so
   pick the FIRST match; environment lookup [ELookup] peels the FRONT too (most
   recent binding wins). *)

From CEK Require Import cek_generated.
Require Import PeanoNat.
Require Import String.
Require Import ZArith.

(* --- Decidable equality --------------------------------------------------- *)
(* [const] bottoms out in Z / string / bool / nat, all inductive with decidable
   equality, so [repeat decide equality] discharges it. *)
Definition const_eq_dec (x y : const) : {x = y} + {x <> y}.
Proof. repeat decide equality. Defined.

(* --- option plumbing ------------------------------------------------------ *)
Definition obind {A B} (o : option A) (f : A -> option B) : option B :=
  match o with Some a => f a | None => None end.

(* --- environment lookup (front-first, mirrors ELookup) -------------------- *)
Fixpoint envlookupf (x : nat) (ee : E) : option updatevalue :=
  match ee with
  | env_empty => None
  | env_cons ee' y uv => if Nat.eqb x y then Some uv else envlookupf x ee'
  end.

(* --- atom / closure-environment evaluation -------------------------------- *)
Fixpoint aevalf (ee : E) (a5 : a) {struct a5} : option updatevalue :=
  match a5 with
  | atom_const c => Some (uval_value (val_const c))
  | atom_var x => envlookupf x ee
  | atom_cid c => Some (uval_value (val_cid c))
  | atom_clos xs e5 C5 =>
      obind (closevalf ee C5) (fun E' => Some (uval_value (val_clo xs e5 E')))
  | atom_none => Some (uval_value val_none)
  | atom_nil => Some (uval_value val_nil)
  end
with closevalf (ee : E) (C5 : C) {struct C5} : option E :=
  match C5 with
  | clos_empty => Some env_empty
  | clos_cons C' x a5 =>
      obind (aevalf ee a5) (fun uv =>
        obind (closevalf ee C') (fun E' => Some (env_cons E' x uv)))
  end.

(* --- pointwise atom evaluation over the various row shapes ---------------- *)
Fixpoint aeval_listf (ee : E) (l : list_a) : option list_updatevalue :=
  match l with
  | Nil_list_a => Some Nil_list_updatevalue
  | Cons_list_a a5 l' =>
      obind (aevalf ee a5) (fun uv =>
        obind (aeval_listf ee l') (fun uvs => Some (Cons_list_updatevalue uv uvs)))
  end.

(* struct and record construction share this (both are label rows). *)
Fixpoint struct_foldf (ee : E) (l : list_label_a) : option list_label_updatevalue :=
  match l with
  | Nil_list_label_a => Some Nil_list_label_updatevalue
  | Cons_list_label_a lb a5 l' =>
      obind (aevalf ee a5) (fun uv =>
        obind (struct_foldf ee l') (fun r => Some (Cons_list_label_updatevalue lb uv r)))
  end.

Fixpoint textmap_foldf (ee : E) (l : list_textlit_a) : option list_mapentry :=
  match l with
  | Nil_list_textlit_a => Some Nil_list_mapentry
  | Cons_list_textlit_a tl a5 l' =>
      obind (aevalf ee a5) (fun uv =>
        obind (textmap_foldf ee l') (fun m =>
          Some (Cons_list_mapentry (me_entry (uval_value (val_const (consttext tl))) uv) m)))
  end.

Fixpoint genmap_foldf (ee : E) (l : list_a_a) : option list_mapentry :=
  match l with
  | Nil_list_a_a => Some Nil_list_mapentry
  | Cons_list_a_a a5 a' l' =>
      obind (aevalf ee a5) (fun uv =>
        obind (aevalf ee a') (fun uv' =>
          obind (genmap_foldf ee l') (fun m =>
            Some (Cons_list_mapentry (me_entry uv uv') m))))
  end.

(* --- row field lookup (first-match, mirrors l_uv_list_lookup) -------------- *)
Fixpoint rowlookupf (row : list_label_updatevalue) (l : label) : option updatevalue :=
  match row with
  | Nil_list_label_updatevalue => None
  | Cons_list_label_updatevalue l0 uv0 rest =>
      if string_dec l0 l then Some uv0 else rowlookupf rest l
  end.

(* --- variant-pattern lookup (first-match, mirrors pat_list_lookup) ---------
   The relation peels the FRONT pattern and requires it to be [pat_record T ..];
   a leading non-matching-T pattern makes it stuck. *)
Fixpoint patlookupf (pl : list_pat) (T : Tname) (V : Varname) : option (nat * e) :=
  match pl with
  | Nil_list_pat => None
  | Cons_list_pat p rest =>
      match p with
      | pat_record T' V' x e5 =>
          if string_dec T' T
          then if string_dec V' V then Some (x, e5) else patlookupf rest T V
          else None
      | _ => None
      end
  end.

(* --- multi-argument application: bind the common prefix, split on arity ----
   mirrors step_kapp_exact / step_kapp_under / step_kapp_over. *)
Fixpoint kapp_dispatch (xs : list_nat) (uvs : list_updatevalue) (E' : E) (e5 : e) (K5 : K)
  {struct xs} : st :=
  match xs with
  | Nil_list_nat =>
      match uvs with
      | Nil_list_updatevalue => state_eval e5 E' K5                        (* exact *)
      | _ => state_eval e5 E' (kont_kapp uvs K5)                           (* over  *)
      end
  | Cons_list_nat x xs' =>
      match uvs with
      | Nil_list_updatevalue => state_ret (uval_value (val_clo xs e5 E')) K5 (* under *)
      | Cons_list_updatevalue uv uvs' => kapp_dispatch xs' uvs' (env_cons E' x uv) e5 K5
      end
  end.

(* --- struct/record equality: zip two rows with matching labels ------------ *)
Fixpoint zip_rowf (r1 r2 : list_label_updatevalue) : option list_updatevalue_updatevalue :=
  match r1, r2 with
  | Nil_list_label_updatevalue, Nil_list_label_updatevalue =>
      Some Nil_list_updatevalue_updatevalue
  | Cons_list_label_updatevalue l1 uv1 t1, Cons_list_label_updatevalue l2 uv2 t2 =>
      if string_dec l1 l2
      then obind (zip_rowf t1 t2)
             (fun ps => Some (Cons_list_updatevalue_updatevalue uv1 uv2 ps))
      else None
  | _, _ => None
  end.

(* --- map equality: zip two equal-length entry lists into (k1,k2,v1,v2) quads *)
Fixpoint zip_mapf (m1 m2 : list_mapentry)
  : option list_updatevalue_updatevalue_updatevalue_updatevalue :=
  match m1, m2 with
  | Nil_list_mapentry, Nil_list_mapentry =>
      Some Nil_list_updatevalue_updatevalue_updatevalue_updatevalue
  | Cons_list_mapentry (me_entry k1 v1) t1, Cons_list_mapentry (me_entry k2 v2) t2 =>
      obind (zip_mapf t1 t2)
        (fun q => Some (Cons_list_updatevalue_updatevalue_updatevalue_updatevalue k1 k2 v1 v2 q))
  | _, _ => None
  end.

(* --- value/value comparison (the eq cascade over two plain values) -------- *)
Definition cmp_valf (v1 v2 : value) (K5 : K) : option st :=
  let rtrue := Some (state_ret (uval_value (val_const (constbool boollit_true))) K5) in
  let rfalse := Some (state_ret (uval_value (val_const (constbool boollit_false))) K5) in
  match v1, v2 with
  | val_const c1, val_const c2 => if const_eq_dec c1 c2 then rtrue else rfalse
  | val_cid c1, val_cid c2 => if string_dec c1 c2 then rtrue else rfalse
  | val_clo _ _ _, val_clo _ _ _ =>
      Some (state_throw (errfailurestatus failurestatuseq_fun) K5)
  | val_struct r1, val_struct r2 =>
      match zip_rowf r1 r2 with
      | Some ps => Some (state_ret (uval_value (val_const (constbool boollit_true))) (build_keq_list ps K5))
      | None => None
      end
  | val_rec T1 r1, val_rec T2 r2 =>
      if string_dec T1 T2
      then match zip_rowf r1 r2 with
           | Some ps => Some (state_ret (uval_value (val_const (constbool boollit_true))) (build_keq_list ps K5))
           | None => None
           end
      else None
  | val_variant T1 V1 uv1, val_variant T2 V2 uv2 =>
      if string_dec T1 T2
      then if string_dec V1 V2 then Some (state_cmp uv1 uv2 K5) else rfalse
      else None
  | val_enum T1 e1, val_enum T2 e2 =>
      if string_dec T1 T2
      then if string_dec e1 e2 then rtrue else rfalse
      else None
  | val_none, val_none => rtrue
  | val_none, val_some _ => rfalse
  | val_some _, val_none => rfalse
  | val_some uv1, val_some uv2 => Some (state_cmp uv1 uv2 K5)
  | val_nil, val_nil => rtrue
  | val_nil, val_cons _ _ => rfalse
  | val_cons _ _, val_nil => rfalse
  | val_cons uv1 uw1, val_cons uv2 uw2 =>
      Some (state_ret (uval_value (val_const (constbool boollit_true)))
                      (kont_keq uv1 uv2 (kont_keq uw1 uw2 K5)))
  | val_textmap m1, val_textmap m2 =>
      match zip_mapf m1 m2 with
      | Some q => Some (state_ret (uval_value (val_const (constbool boollit_true))) (build_keq_list2 q K5))
      | None => rfalse
      end
  | val_genmap m1, val_genmap m2 =>
      match zip_mapf m1 m2 with
      | Some q => Some (state_ret (uval_value (val_const (constbool boollit_true))) (build_keq_list2 q K5))
      | None => rfalse
      end
  | val_typerep T1, val_typerep T2 => if string_dec T1 T2 then rtrue else rfalse
  | val_to_interface I1 T1 w1, val_to_interface I2 T2 w2 =>
      if string_dec I1 I2
      then if string_dec T1 T2 then Some (state_cmp (uval_value w1) (uval_value w2) K5) else rfalse
      else None
  | val_to_any T1 w1, val_to_any T2 w2 =>
      if string_dec T1 T2 then Some (state_cmp (uval_value w1) (uval_value w2) K5) else rfalse
  | val_to_any_exception T1 w1, val_to_any_exception T2 w2 =>
      if string_dec T1 T2 then Some (state_cmp (uval_value w1) (uval_value w2) K5) else rfalse
  | _, _ => None
  end.

(* --- evaluation of the update-monad expressions --------------------------- *)
Definition step_uexprf (u : uexpr) (E5 : E) (K5 : K) : option st :=
  match u with
  | update_pure a5 => obind (aevalf E5 a5) (fun uv => Some (state_ret (uval_pure uv) K5))
  | update_bind x a5 e5 =>
      obind (aevalf E5 a5) (fun uv =>
        match uv with
        | uval_pure w => Some (state_eval e5 (env_cons E5 x w) K5)
        | uval_embed_expr e2 E2 => Some (state_eval e2 E2 (kont_krunbind x e5 E5 K5))
        | uval_updatequestion uq => Some (state_ask (ques_updatequestion uq) (kont_kbind x e5 E5 K5))
        | uval_value _ => None
        end)
  | update_create T a5 =>
      obind (aevalf E5 a5) (fun uv => Some (state_ret (uval_updatequestion (uques_create T uv)) K5))
  | update_create_interface Iface a5 =>
      obind (aevalf E5 a5) (fun uv => Some (state_ret (uval_updatequestion (uques_create_interface Iface uv)) K5))
  | update_fetch T a5 =>
      match aevalf E5 a5 with
      | Some (uval_value (val_cid c)) => Some (state_ret (uval_updatequestion (uques_fetch T c)) K5)
      | _ => None
      end
  | update_fetch_interface Iface a5 =>
      match aevalf E5 a5 with
      | Some (uval_value (val_cid c)) => Some (state_ret (uval_updatequestion (uques_fetch_interface Iface c)) K5)
      | _ => None
      end
  | update_exercise T Ch a1 a2 =>
      match aevalf E5 a1 with
      | Some (uval_value (val_cid c)) =>
          obind (aevalf E5 a2) (fun uv => Some (state_ret (uval_updatequestion (uques_exercise T Ch c uv)) K5))
      | _ => None
      end
  | update_exercise_interface Iface Ch a1 a2 a3 =>
      match aevalf E5 a1 with
      | Some (uval_value (val_cid c)) =>
          obind (aevalf E5 a2) (fun uv1 =>
            obind (aevalf E5 a3) (fun uv2 =>
              Some (state_ret (uval_updatequestion (uques_exercise_interface Iface Ch c uv1 uv2)) K5)))
      | _ => None
      end
  | update_exercise_by_key T Ch a1 a2 =>
      obind (aevalf E5 a1) (fun uv1 =>
        obind (aevalf E5 a2) (fun uv2 =>
          Some (state_ret (uval_updatequestion (uques_exercise_by_key T Ch uv1 uv2)) K5)))
  | update_fetch_by_key T a5 =>
      obind (aevalf E5 a5) (fun uv => Some (state_ret (uval_updatequestion (uques_fetch_by_key T uv)) K5))
  | update_lookup_n_by_key T n5 a5 =>
      obind (aevalf E5 a5) (fun uv => Some (state_ret (uval_updatequestion (uques_lookup_n_by_key T n5 uv)) K5))
  | update_embed_expr e5 => Some (state_ret (uval_embed_expr e5 E5) K5)
  | update_get_time => Some (state_ret (uval_updatequestion uques_get_time) K5)
  | update_try_catch e1 x e2 =>
      Some (state_ask (ques_updatequestion uques_try) (kont_ktrycatch e1 x e2 E5 K5))
  end.

(* --- evaluation of the interface expressions ------------------------------ *)
Definition step_iexprf (ie : iexpr) (E5 : E) (K5 : K) : option st :=
  match ie with
  | iexpr_to_interface Iface T a5 =>
      match aevalf E5 a5 with
      | Some (uval_value v) => Some (state_ret (uval_value (val_to_interface Iface T v)) K5)
      | _ => None
      end
  | iexpr_to_required_interface Iface1 Iface2 a5 =>
      match aevalf E5 a5 with
      | Some (uval_value (val_to_interface Iface2' T v)) =>
          if string_dec Iface2' Iface2
          then Some (state_ret (uval_value (val_to_interface Iface1 T v)) K5)
          else None
      | _ => None
      end
  | iexpr_from_interface Iface T a5 =>
      match aevalf E5 a5 with
      | Some (uval_value (val_to_interface Iface' T2 v)) =>
          if string_dec Iface' Iface
          then if string_dec T2 T
               then Some (state_ret (uval_value (val_some (uval_value v))) K5)
               else Some (state_ret (uval_value val_none) K5)
          else None
      | _ => None
      end
  | iexpr_unsafe_from_interface Iface T a1 a2 =>
      match aevalf E5 a2 with
      | Some (uval_value (val_to_interface Iface' T2 v)) =>
          if string_dec Iface' Iface
          then if string_dec T2 T
               then Some (state_ret (uval_value v) K5)
               else match aevalf E5 a1 with
                    | Some (uval_value (val_cid c)) =>
                        Some (state_throw (errfailurestatus (failurestatusunsafe_from_interface Iface T T2 c)) K5)
                    | _ => None
                    end
          else None
      | _ => None
      end
  | iexpr_from_required_interface Iface1 Iface2 a5 =>
      match aevalf E5 a5 with
      | Some (uval_value (val_to_interface Iface1' T v)) =>
          if string_dec Iface1' Iface1
          then Some (state_ask (ques_deltaquestion (dques_from_required_interface Iface1 Iface2 T v)) K5)
          else None
      | _ => None
      end
  | iexpr_unsafe_from_required_interface Iface1 Iface2 a1 a2 =>
      match aevalf E5 a2 with
      | Some (uval_value (val_to_interface Iface1' T v)) =>
          if string_dec Iface1' Iface1
          then match aevalf E5 a1 with
               | Some (uval_value (val_cid c)) =>
                   Some (state_ask (ques_deltaquestion (dques_unsafe_from_required_interface Iface1 Iface2 T c v)) K5)
               | _ => None
               end
          else None
      | _ => None
      end
  | iexpr_view_interface Iface a5 =>
      match aevalf E5 a5 with
      | Some (uval_value (val_to_interface Iface' T v)) =>
          if string_dec Iface' Iface
          then Some (state_ask (ques_deltaquestion (dques_view_interface Iface T v)) K5)
          else None
      | _ => None
      end
  | iexpr_call_interface Iface l a5 =>
      match aevalf E5 a5 with
      | Some (uval_value (val_to_interface Iface' T v)) =>
          if string_dec Iface' Iface
          then Some (state_ask (ques_deltaquestion (dques_call_interface Iface l T v)) K5)
          else None
      | _ => None
      end
  | iexpr_interface_signatory Iface a5 =>
      match aevalf E5 a5 with
      | Some (uval_value (val_to_interface Iface' T v)) =>
          if string_dec Iface' Iface
          then Some (state_ask (ques_deltaquestion (dques_interface_signatory Iface T v)) K5)
          else None
      | _ => None
      end
  | iexpr_interface_observer Iface a5 =>
      match aevalf E5 a5 with
      | Some (uval_value (val_to_interface Iface' T v)) =>
          if string_dec Iface' Iface
          then Some (state_ask (ques_deltaquestion (dques_interface_observer Iface T v)) K5)
          else None
      | _ => None
      end
  | iexpr_interface_typerep Iface a5 =>
      match aevalf E5 a5 with
      | Some (uval_value (val_to_interface Iface' T v)) =>
          if string_dec Iface' Iface
          then Some (state_ret (uval_value (val_typerep T)) K5)
          else None
      | _ => None
      end
  end.

(* --- evaluation of a case scrutinee against its alternatives --------------- *)
Definition step_casef (v : value) (pl : list_pat) (E5 : E) (K5 : K) : option st :=
  match v with
  | val_const constunit =>
      match pl with
      | Cons_list_pat (pat_unit e5) Nil_list_pat => Some (state_eval e5 E5 K5)
      | _ => None
      end
  | val_const (constbool boollit_true) =>
      match pl with
      | Cons_list_pat (pat_true e1) (Cons_list_pat (pat_false e2) Nil_list_pat) => Some (state_eval e1 E5 K5)
      | _ => None
      end
  | val_const (constbool boollit_false) =>
      match pl with
      | Cons_list_pat (pat_true e1) (Cons_list_pat (pat_false e2) Nil_list_pat) => Some (state_eval e2 E5 K5)
      | _ => None
      end
  | val_none =>
      match pl with
      | Cons_list_pat (pat_none e1) (Cons_list_pat (pat_some x e2) Nil_list_pat) => Some (state_eval e1 E5 K5)
      | _ => None
      end
  | val_some uv =>
      match pl with
      | Cons_list_pat (pat_none e1) (Cons_list_pat (pat_some x e2) Nil_list_pat) => Some (state_eval e2 (env_cons E5 x uv) K5)
      | _ => None
      end
  | val_nil =>
      match pl with
      | Cons_list_pat (pat_nil e1) (Cons_list_pat (pat_cons x y e2) Nil_list_pat) => Some (state_eval e1 E5 K5)
      | _ => None
      end
  | val_cons uv1 uv2 =>
      match pl with
      | Cons_list_pat (pat_nil e1) (Cons_list_pat (pat_cons x y e2) Nil_list_pat) =>
          Some (state_eval e2 (env_cons (env_cons E5 x uv1) y uv2) K5)
      | _ => None
      end
  | val_variant T V uv =>
      match patlookupf pl T V with
      | Some (x, e5) => Some (state_eval e5 (env_cons E5 x uv) K5)
      | None => None
      end
  | _ => None
  end.

(* --- evaluation of a tail computation [lexp] ------------------------------ *)
Definition step_lexpf (le : lexp) (E5 : E) (K5 : K) : option st :=
  match le with
  | lexp_atom a5 => obind (aevalf E5 a5) (fun uv => Some (state_ret uv K5))
  | lexp_app a_5 a_list =>
      match aevalf E5 a_5 with
      | Some (uval_value (val_clo xs e5 E')) =>
          obind (aeval_listf E5 a_list)
            (fun uvs => Some (state_ret (uval_value (val_clo xs e5 E')) (kont_kapp uvs K5)))
      | _ => None
      end
  | lexp_toplevel W => Some (state_ask (ques_deltaquestion (dques_toplevel W)) K5)
  | lexp_builtin b => Some (state_ask (ques_deltaquestion (dques_builtin b)) K5)
  | lexp_struct_mk row =>
      obind (struct_foldf E5 row) (fun r => Some (state_ret (uval_value (val_struct r)) K5))
  | lexp_struct_proj a5 l =>
      match aevalf E5 a5 with
      | Some (uval_value (val_struct r)) =>
          obind (rowlookupf r l) (fun uv => Some (state_ret uv K5))
      | _ => None
      end
  | lexp_struct_update a5 l a' =>
      match aevalf E5 a5 with
      | Some (uval_value (val_struct r)) =>
          obind (aevalf E5 a')
            (fun uv' => Some (state_ret (uval_value (val_struct (l_uv_row_update l uv' r))) K5))
      | _ => None
      end
  | lexp_rec_mk T row =>
      obind (struct_foldf E5 row) (fun r => Some (state_ret (uval_value (val_rec T r)) K5))
  | lexp_rec_proj a5 l T =>
      match aevalf E5 a5 with
      | Some (uval_value (val_rec T' r)) =>
          if string_dec T' T
          then obind (rowlookupf r l) (fun uv => Some (state_ret uv K5))
          else None
      | _ => None
      end
  | lexp_rec_update T a5 l a' =>
      match aevalf E5 a5 with
      | Some (uval_value (val_rec T' r)) =>
          if string_dec T' T
          then obind (aevalf E5 a')
                 (fun uv' => Some (state_ret (uval_value (val_rec T (l_uv_row_update l uv' r))) K5))
          else None
      | _ => None
      end
  | lexp_variant T V a5 =>
      obind (aevalf E5 a5) (fun uv => Some (state_ret (uval_value (val_variant T V uv)) K5))
  | lexp_enum T En => Some (state_ret (uval_value (val_enum T En)) K5)
  | lexp_equality a1 a2 =>
      obind (aevalf E5 a1) (fun uv1 =>
        obind (aevalf E5 a2) (fun uv2 => Some (state_cmp uv1 uv2 K5)))
  | lexp_case a5 pl =>
      match aevalf E5 a5 with
      | Some (uval_value v) => step_casef v pl E5 K5
      | _ => None
      end
  | lexp_some a5 =>
      obind (aevalf E5 a5) (fun uv => Some (state_ret (uval_value (val_some uv)) K5))
  | lexp_cons a1 a2 =>
      obind (aevalf E5 a1) (fun uv1 =>
        obind (aevalf E5 a2) (fun uv2 => Some (state_ret (uval_value (val_cons uv1 uv2)) K5)))
  | lexp_textmap row =>
      obind (textmap_foldf E5 row) (fun m => Some (state_ret (uval_value (val_textmap m)) K5))
  | lexp_genmap row =>
      obind (genmap_foldf E5 row) (fun m => Some (state_ret (uval_value (val_genmap m)) K5))
  | lexp_throw T a5 =>
      match aevalf E5 a5 with
      | Some (uval_value v) => Some (state_throw (errexception T v) K5)
      | _ => None
      end
  | lexp_typerep T => Some (state_ret (uval_value (val_typerep T)) K5)
  | lexp_to_any T a5 =>
      match aevalf E5 a5 with
      | Some (uval_value v) => Some (state_ret (uval_value (val_to_any T v)) K5)
      | _ => None
      end
  | lexp_from_any T a5 =>
      match aevalf E5 a5 with
      | Some (uval_value (val_to_any T' v)) =>
          if string_dec T' T
          then Some (state_ret (uval_value (val_some (uval_value v))) K5)
          else Some (state_ret (uval_value val_none) K5)
      | _ => None
      end
  | lexp_to_any_exception T a5 =>
      match aevalf E5 a5 with
      | Some (uval_value v) => Some (state_ret (uval_value (val_to_any_exception T v)) K5)
      | _ => None
      end
  | lexp_from_any_exception T a5 =>
      match aevalf E5 a5 with
      | Some (uval_value (val_to_any_exception T' v)) =>
          if string_dec T' T
          then Some (state_ret (uval_value (val_some (uval_value v))) K5)
          else Some (state_ret (uval_value val_none) K5)
      | _ => None
      end
  | lexp_update_expr u => step_uexprf u E5 K5
  | lexp_interface_expr ie => step_iexprf ie E5 K5
  end.

(* --- dispatch a returned value into its waiting frame --------------------- *)
Definition step_retf (uv : updatevalue) (K5 : K) : option st :=
  match K5 with
  | kont_halt => None
  | kont_klet x e5 E5 K' => Some (state_eval e5 (env_cons E5 x uv) K')
  | kont_kbind x e5 E5 K' => Some (state_eval e5 (env_cons E5 x uv) K')
  | kont_kapp uvs K' =>
      match uv with
      | uval_value (val_clo xs e5 E') => Some (kapp_dispatch xs uvs E' e5 K')
      | _ => None
      end
  | kont_krunbind x e5 E5 K' =>
      match uv with
      | uval_pure w => Some (state_eval e5 (env_cons E5 x w) K')
      | uval_updatequestion uq => Some (state_ask (ques_updatequestion uq) (kont_kbind x e5 E5 K'))
      | uval_embed_expr e2 E2 => Some (state_eval e2 E2 (kont_krunbind x e5 E5 K'))
      | uval_value _ => None
      end
  | kont_ktrycatch e1 x e2 E5 K' =>
      match uv with
      | uval_value (val_const constunit) => Some (state_eval e1 E5 (kont_kcatch1 x e2 E5 K'))
      | _ => None
      end
  | kont_kcatch1 x e2 E5 K' => Some (state_ret uv K')
  | kont_kcatch2 T v x e2 E5 K' =>
      match uv with
      | uval_value (val_const constunit) =>
          Some (state_eval e2 (env_cons E5 x (uval_value (val_to_any_exception T v))) (kont_kcatching T v K'))
      | _ => None
      end
  | kont_kcatching T v K' =>
      match uv with
      | uval_value val_none => Some (state_throw (errexception T v) K')
      | uval_value (val_some uw) => Some (state_ret uw K')
      | _ => None
      end
  | kont_keq uv1 uv2 K' =>
      match uv with
      | uval_value (val_const (constbool boollit_true)) => Some (state_cmp uv1 uv2 K')
      | uval_value (val_const (constbool boollit_false)) =>
          Some (state_ret (uval_value (val_const (constbool boollit_false))) K')
      | _ => None
      end
  end.

(* --- propagate a thrown error up through the frame ------------------------ *)
Definition step_throwf (err5 : err) (K5 : K) : option st :=
  match K5 with
  | kont_halt => None
  | kont_klet _ _ _ K' => Some (state_throw err5 K')
  | kont_kapp _ K' => Some (state_throw err5 K')
  | kont_kbind _ _ _ K' => Some (state_throw err5 K')
  | kont_krunbind _ _ _ K' => Some (state_throw err5 K')
  | kont_ktrycatch _ _ _ _ K' => Some (state_throw err5 K')
  | kont_kcatch1 x e5 E5 K' =>
      match err5 with
      | errexception T v =>
          Some (state_ask (ques_updatequestion uques_catch) (kont_kcatch2 T v x e5 E5 K'))
      | errfailurestatus fs => Some (state_throw (errfailurestatus fs) K')
      end
  | kont_kcatch2 _ _ _ _ _ K' => Some (state_throw err5 K')
  | kont_kcatching _ _ K' => Some (state_throw err5 K')
  | kont_keq _ _ K' => Some (state_throw err5 K')
  end.

(* --- one machine step ----------------------------------------------------- *)
Definition stepf (st5 : st) : option st :=
  match st5 with
  | state_eval (exp_comp le) E5 K5 => step_lexpf le E5 K5
  | state_eval (exp_let x le e5) E5 K5 =>
      Some (state_eval (exp_comp le) E5 (kont_klet x e5 E5 K5))
  | state_ret uv K5 => step_retf uv K5
  | state_cmp uv1 uv2 K5 =>
      match uv1 with
      | uval_value v1 =>
          match uv2 with
          | uval_value v2 => cmp_valf v1 v2 K5
          | _ => Some (state_throw (errfailurestatus failurestatuseq_update) K5)
          end
      | _ => Some (state_throw (errfailurestatus failurestatuseq_update) K5)
      end
  | state_ask _ _ => None    (* impure normal form: resolved by the ledger loop *)
  | state_throw err5 K5 => step_throwf err5 K5
  end.

(* Iterate [stepf] up to [fuel] times; [Some st] at a normal form, [None] on
   fuel exhaustion. *)
Fixpoint run (fuel : nat) (st5 : st) : option st :=
  match fuel with
  | O => None
  | S fuel' =>
      match stepf st5 with
      | None => Some st5
      | Some st' => run fuel' st'
      end
  end.
