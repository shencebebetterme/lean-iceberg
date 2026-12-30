import Iceberg.Positions

/-!
Projection-aware acceptance of independent readers of a frozen Iceberg snapshot.

Positions are zero-based indices in unfiltered physical files. File identifiers are
ordinals in the full URI inventory. A partition consists of a spec ID and its
ordered values. The adapter maps string fields into order-preserving dictionaries
shared by the query, source and all engines. No user-supplied row number is needed.
-/

namespace Iceberg.Upgrade

abbrev Cell := Option Int
abbrev Row := List Cell

inductive Op
  | eq | lt | le | gt | ge | isNull | notNull
  deriving DecidableEq

structure Predicate where
  column : Nat
  op : Op
  value : Cell
  deriving DecidableEq

structure Query where
  project : List Nat
  predicates : List Predicate
  deriving DecidableEq

structure Partition where
  spec : Nat
  values : Row
  deriving DecidableEq

structure File where
  id : Nat
  seq : Nat
  partition : Partition
  rows : List Row
  deriving DecidableEq

structure Delete where
  target : Nat
  pos : Nat
  seq : Nat
  partition : Partition
  deriving DecidableEq

structure Snapshot where
  query : Query
  files : List File
  deletes : List Delete
  deriving DecidableEq

/-- SQL WHERE accepts only TRUE. Comparisons with null fail. An absent
    column is different from a present column with a null value. -/
def Predicate.test (p : Predicate) (r : Row) : Bool :=
  match r[p.column]?, p.op, p.value with
  | some none, .isNull, none => true
  | some (some _), .notNull, none => true
  | some (some x), .eq, some y => x == y
  | some (some x), .lt, some y => decide (x < y)
  | some (some x), .le, some y => decide (x ≤ y)
  | some (some x), .gt, some y => decide (x > y)
  | some (some x), .ge, some y => decide (x ≥ y)
  | _, _, _ => false

def Query.accepts (q : Query) (r : Row) := q.predicates.all (·.test r)

def Query.view (q : Query) (r : Row) : Row := q.project.map (fun j => r[j]?.join)

/-- Position deletes apply even when both files were added in the same commit. -/
def Delete.applies (d : Delete) (f : File) (i : Nat) : Prop :=
  d.target = f.id ∧ d.pos = i ∧ d.partition = f.partition ∧ f.seq ≤ d.seq

/-- Hoist scope tests out of the physical row loop. -/
def masks (ds : List Delete) (f : File) : List Nat :=
  ds.filterMap fun d =>
    if d.target = f.id ∧ d.partition = f.partition ∧ f.seq ≤ d.seq then some d.pos else none

theorem mem_masks {ds : List Delete} {f : File} {i : Nat} :
    i ∈ masks ds f ↔ ∃ d ∈ ds, d.applies f i := by
  simp only [masks, List.mem_filterMap, Delete.applies]
  constructor
  · rintro ⟨d, mem, h⟩
    split at h
    · rename_i scope
      exact ⟨d, mem, scope.1, Option.some.inj h, scope.2⟩
    · contradiction
  · rintro ⟨d, mem, h, rfl, same, seq⟩
    exact ⟨d, mem, by simp [h, same, seq]⟩

def selected (q : Query) (hidden : List Nat) (x : Row × Nat) : Option Row :=
  if q.accepts x.1 && !hidden.contains x.2 then some (q.view x.1) else none

def readFile (q : Query) (ds : List Delete) (f : File) : List Row :=
  f.rows.zipIdx.filterMap (selected q (masks ds f))

def Snapshot.answer (s : Snapshot) : List Row := s.files.flatMap (readFile s.query s.deletes)

/-- Single pass over each file and its ordered eligible positions. -/
def Snapshot.scan (s : Snapshot) : List Row :=
  s.files.flatMap fun f => Positions.scan
    (fun gone r _ => if s.query.accepts r && !gone then some (s.query.view r) else none)
    (masks s.deletes f) f.rows

theorem scan_eq (s : Snapshot) : s.scan = s.answer := by
  simp only [Snapshot.scan, Positions.scan_eq, Positions.reference, Snapshot.answer]
  rfl

/-- Every physical position contributes independently, including exact duplicates. -/
def Contributes (s : Snapshot) (y : Row) (f : File) (x : Row × Nat) : Bool :=
  s.query.accepts x.1 && !(masks s.deletes f).contains x.2 && s.query.view x.1 == y

def multiplicity (s : Snapshot) (y : Row) :=
  (s.files.map fun f => f.rows.zipIdx.countP (Contributes s y f)).sum

private theorem file_count (s : Snapshot) (y : Row) (f : File) (xs : List (Row × Nat)) :
    (xs.filterMap (selected s.query (masks s.deletes f))).count y
    = xs.countP (Contributes s y f) := by
  induction xs with
  | nil => rfl
  | cons x xs ih =>
    rw [List.filterMap_cons, List.countP_cons]
    rw [selected]
    by_cases visible : (s.query.accepts x.1 && !(masks s.deletes f).contains x.2) = true
    · rw [ite_eq_left visible]
      simp only [List.count_cons, ih, Contributes, visible, Bool.true_and]
    · rw [ite_eq_right visible]
      simp only [ih, Contributes, Bool.eq_false_iff.mpr visible, Bool.false_and, Bool.false_eq_true,
        ite_false, Nat.add_zero]

theorem answer_count (s : Snapshot) (y : Row) :
    s.answer.count y = multiplicity s y := by
  rw [Snapshot.answer, List.count_flatMap]
  unfold multiplicity
  apply congrArg List.sum
  apply List.map_congr_left
  intro f _
  exact file_count s y f _

def Valid (s : Snapshot) (observed : List Row) : Prop := observed.Perm s.answer

def compareRows (x y : Row) := (compare x y).isLE

/-- Fuel is independent of correctness. Exhaustion merely concatenates
    the remaining elements. Structural recursion keeps kernel replay reducible. -/
def merge : Nat → List Row → List Row → List Row
  | 0, xs, ys => xs ++ ys
  | _+1, [], ys => ys
  | _+1, xs, [] => xs
  | n+1, x :: xs, y :: ys =>
    if compareRows x y then x :: merge n xs (y :: ys) else y :: merge n (x :: xs) ys

theorem merge_perm (k : Nat) (xs ys : List Row) : (merge k xs ys).Perm (xs ++ ys) := by
  induction k generalizing xs ys with
  | zero => exact List.Perm.refl _
  | succ k ih =>
    cases xs with
    | nil => exact List.Perm.refl _
    | cons x xs =>
      cases ys with
      | nil => simp [merge]
      | cons y ys =>
        rw [merge]
        split
        · exact List.Perm.cons x (ih _ _)
        · exact List.perm_cons_append_cons y (ih _ _)

def order : Nat → List Row → List Row
  | 0, xs => xs
  | _+1, [] => []
  | _+1, [x] => [x]
  | n+1, x :: y :: rest =>
    let xs := x :: y :: rest
    let half := xs.length / 2
    merge xs.length (order n (xs.take half)) (order n (xs.drop half))

theorem order_perm (k : Nat) (xs : List Row) : (order k xs).Perm xs := by
  induction k generalizing xs with
  | zero => exact List.Perm.refl _
  | succ k ih =>
    rcases xs with _ | ⟨x, _ | ⟨y, rest⟩⟩
    · exact List.Perm.refl _
    · exact List.Perm.refl _
    · rw [order]
      refine (merge_perm _ _ _).trans ?_
      refine ((ih _).append (ih _)).trans ?_
      rw [List.take_append_drop]

def check (s : Snapshot) (observed : List Row) : Bool :=
  let answer := s.scan
  observed == answer || order 20 observed == order 20 answer || observed.isPerm answer

theorem sound {s : Snapshot} {observed : List Row} (h : check s observed = true) :
    Valid s observed := by
  simp only [check, scan_eq, Bool.or_eq_true, beq_iff_eq, List.isPerm_iff] at h
  rcases h with (e | e) | perm
  · exact e ▸ List.Perm.refl _
  · exact (order_perm 20 observed).symm.trans
      (e ▸ order_perm 20 s.answer)
  · exact perm

theorem complete {s : Snapshot} {observed : List Row} (h : Valid s observed) :
    check s observed = true := by
  simp [check, scan_eq, List.isPerm_iff, show observed.Perm s.answer from h]

theorem Valid.frequency {s : Snapshot} {observed : List Row} (h : Valid s observed) (y : Row) :
    observed.count y = multiplicity s y :=
  (List.Perm.count_eq h y).trans (answer_count s y)

theorem Valid.identify {s : Snapshot} {observed : List Row} (h : Valid s observed) (y : Row) :
    y ∈ observed ↔ ∃ f ∈ s.files, ∃ i r, f.rows[i]? = some r ∧
      (∀ p ∈ s.query.predicates, p.test r = true) ∧
      (¬ ∃ d ∈ s.deletes, d.applies f i) ∧ s.query.view r = y := by
  rw [List.Perm.mem_iff h, Snapshot.answer, List.mem_flatMap]
  constructor
  · rintro ⟨f, hf, member⟩
    obtain ⟨⟨r, i⟩, mem, visible⟩ := List.mem_filterMap.mp member
    unfold selected at visible
    split at visible
    · rename_i hit
      simp [Query.accepts, mem_masks] at hit
      exact ⟨f, hf, i, r, List.mem_zipIdx_iff_getElem?.mp mem, hit.1, by simpa using hit.2,
        Option.some.inj visible⟩
    · contradiction
  · rintro ⟨f, hf, i, r, mem, wanted, live, rfl⟩
    refine ⟨f, hf, List.mem_filterMap.mpr ⟨(r, i), List.mem_zipIdx_iff_getElem?.mpr mem, ?_⟩⟩
    simp [selected, Query.accepts, mem_masks, live]
    exact wanted

theorem Valid.compare {s : Snapshot} {a b : List Row} (ha : Valid s a) (hb : Valid s b) :
    a.Perm b := List.Perm.trans ha (List.Perm.symm hb)

theorem mismatch {s : Snapshot} {observed : List Row} {y : Row}
    (h : observed.count y ≠ s.answer.count y) : ¬ Valid s observed :=
  fun ok => h (List.Perm.count_eq ok y)

def omitted (q : Query) (hidden : List Nat) (y : Row) (id : Nat) (x : Row × Nat) :
    Option (Nat × Nat) :=
  if q.accepts x.1 && hidden.contains x.2 && q.view x.1 == y then some (id, x.2) else none

/-- Positions suppressed before projection that share a divergent projected value.
    They are evidence of possible causes. Projection can discard row identity. -/
def suppressed (s : Snapshot) (y : Row) : List (Nat × Nat) :=
  s.files.flatMap fun f => f.rows.zipIdx.filterMap (omitted s.query (masks s.deletes f) y f.id)

def hiddenKeys (s : Snapshot) (y : Row) : List (Nat × Nat) :=
  s.files.flatMap fun f => Positions.scan
    (fun gone r i => if s.query.accepts r && gone && s.query.view r == y then some (f.id, i) else none)
    (masks s.deletes f) f.rows

theorem hiddenKeys_eq (s : Snapshot) (y : Row) : hiddenKeys s y = suppressed s y := by
  simp only [hiddenKeys, Positions.scan_eq, Positions.reference, suppressed]
  rfl

theorem suppressed_sound {s : Snapshot} {y : Row} {id i : Nat} (h : (id, i) ∈ suppressed s y) :
    ∃ f ∈ s.files, ∃ r, f.id = id ∧ f.rows[i]? = some r ∧
      s.query.accepts r = true ∧ (∃ d ∈ s.deletes, d.applies f i) ∧ s.query.view r = y := by
  obtain ⟨f, hf, key⟩ := List.mem_flatMap.mp h
  obtain ⟨⟨r, p⟩, mem, he⟩ := List.mem_filterMap.mp key
  unfold omitted at he
  split at he
  · rename_i hit
    simp only [Option.some.injEq, Prod.mk.injEq] at he
    obtain ⟨rfl, rfl⟩ := he
    simp [mem_masks] at hit
    exact ⟨f, hf, r, rfl, List.mem_zipIdx_iff_getElem?.mp mem, hit.1.1, hit.1.2, hit.2⟩
  · contradiction

private theorem file_conservation (q : Query) (hidden : List Nat) (y : Row) (id : Nat)
    (xs : List (Row × Nat)) :
    (xs.filterMap (selected q [])).count y =
    (xs.filterMap (selected q hidden)).count y +
      (xs.filterMap (omitted q hidden y id)).length := by
  induction xs with
  | nil => rfl
  | cons x xs ih =>
    simp only [List.filterMap_cons]
    rw [selected, selected, omitted]
    cases h : q.accepts x.1 <;> cases seen : hidden.contains x.2 <;> cases e : q.view x.1 == y <;>
      simp [List.count_cons, ih, e] <;> omega

/-- Exact multiset deficit, including repeated rows and overlapping deletes.
    Every removed physical position contributes once to its projected value. -/
theorem conservation (s : Snapshot) (y : Row) :
    ({s with deletes := []} : Snapshot).answer.count y =
      s.answer.count y + (suppressed s y).length := by
  obtain ⟨q, files, ds⟩ := s
  induction files with
  | nil => rfl
  | cons f fs ih =>
    simp only [Snapshot.answer, suppressed, List.flatMap_cons, List.count_append,
      List.length_append] at ih ⊢
    have head : (readFile q [] f).count y = (readFile q ds f).count y +
        (f.rows.zipIdx.filterMap (omitted q (masks ds f) y f.id)).length :=
      file_conservation q (masks ds f) y f.id f.rows.zipIdx
    omega

theorem missed_deletes {s : Snapshot} {observed : List Row} {y : Row}
    (raw : Valid {s with deletes := []} observed) (gone : suppressed s y ≠ []) :
    ¬ Valid s observed := by
  intro ok
  have eq := (List.Perm.count_eq raw y).symm.trans (List.Perm.count_eq ok y)
  rw [conservation] at eq
  have pos := List.length_pos_iff.mpr gone
  omega

/-! ## Compact literal format

Each block is one natural number containing a fixed number of base-b digits,
least significant first. Zero preserves null and the remaining digits encode
signed integers. The generator chooses a power-of-two base large enough for
all cells. Kernel evaluation restores rows before checking any predicates.
-/

def encodeCell : Cell → Nat
  | none => 0
  | some (.ofNat n) => n * 2 + 1
  | some (.negSucc n) => n * 2 + 2

def decodeCell (n : Nat) : Cell :=
  if n = 0 then none
  else if n % 2 = 1 then some (.ofNat (n / 2)) else some (.negSucc (n / 2 - 1))

theorem decodeCell_encode (c : Cell) : decodeCell (encodeCell c) = c := by
  rcases c with _ | (n | n)
  · rfl
  · have odd : (n * 2 + 1) % 2 = 1 := by omega
    simp [encodeCell, decodeCell, odd, show (n*2+1)/2 = n by omega]
  · simp [encodeCell, decodeCell]

def pack (base : Nat) : List Nat → Nat
  | [] => 0
  | x :: xs => x + base * pack base xs

def digits (base : Nat) : Nat → Nat → List Nat
  | 0, _ => []
  | n+1, word => word % base :: digits base n (word / base)

theorem digits_pack (base : Nat) (xs : List Nat) (bound : ∀ i ∈ xs, i < base) :
    digits base xs.length (pack base xs) = xs := by
  induction xs with
  | nil => rfl
  | cons x xs ih =>
    obtain ⟨lt, rest⟩ := List.forall_mem_cons.mp bound
    rw [List.length_cons, pack, digits, Nat.add_mul_mod_self_left, Nat.mod_eq_of_lt lt,
      Nat.add_mul_div_left x (pack base xs) (show 0 < base by omega), Nat.div_eq_of_lt lt, Nat.zero_add, ih rest]

def unpack (base width : Nat) (blocks : List (Nat × Nat)) : List Row :=
  blocks.flatMap fun block =>
    (digits (base ^ width) block.1 block.2).map fun word =>
      (digits base width word).map decodeCell

theorem pack_bound (base : Nat) (xs : List Nat) (bound : ∀ x ∈ xs, x < base) :
    pack base xs < base ^ xs.length := by
  induction xs with
  | nil => simp [pack]
  | cons x xs ih =>
    obtain ⟨first, rest⟩ := List.forall_mem_cons.mp bound
    rw [pack, List.length_cons, Nat.pow_succ, Nat.mul_comm _ base]
    calc
      _ < base * (pack base xs + 1) := by rw [Nat.mul_succ]; omega
      _ ≤ _ := Nat.mul_le_mul_left _ (ih rest)

def rowCode (base : Nat) (r : Row) := pack base (r.map encodeCell)

def blockCode (base width : Nat) (rows : List Row) :=
  (rows.length, pack (base ^ width) (rows.map (rowCode base)))

/-- Each bounded rectangular block round-trips, including nulls, negative
    values, and leading/trailing cells with a zero digit. -/
theorem unpack_block {base width : Nat} {rows : List Row}
    (shape : ∀ r ∈ rows, r.length = width)
    (bound : ∀ r ∈ rows, ∀ c ∈ r, encodeCell c < base) :
    unpack base width [blockCode base width rows] = rows := by
  have rowBound (r : Row) (hr : r ∈ rows) : ∀ x ∈ r.map encodeCell, x < base := by
    intro x hx
    obtain ⟨c, hc, rfl⟩ := List.mem_map.mp hx
    exact bound r hr c hc
  have blockBound : ∀ x ∈ rows.map (rowCode base), x < base ^ width := by
    intro x hx
    obtain ⟨r, hr, rfl⟩ := List.mem_map.mp hx
    simpa [rowCode, shape r hr] using pack_bound base _ (rowBound r hr)
  have block := digits_pack _ _ blockBound
  rw [List.length_map] at block
  simp only [unpack, blockCode, List.flatMap_cons, List.flatMap_nil, List.append_nil, block,
    List.map_map]
  refine Eq.trans ?_ (List.map_id rows)
  apply List.map_congr_left
  intro r hr
  have row := digits_pack _ _ (rowBound r hr)
  rw [List.length_map, shape r hr] at row
  simp [Function.comp_def, rowCode, row, decodeCell_encode]

end Iceberg.Upgrade
