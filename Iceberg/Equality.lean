import Iceberg.Upgrade

/-!
V2 equality deletes and position deletes in the same snapshot.

Delete keys carry Iceberg field IDs. A column lookup returns an outer option
for presence and an inner option for nullability. The compiler walks physical
files, producing at most one position mask per physical row, even when several
kinds of deletes overlap. Its correctness statement compares whole bags
against an independent per-row specification.
-/

namespace Iceberg.Upgrade

structure EqualityDelete where
  seq : Nat
  partition : Partition
  ids : List Nat
  keys : List Row

/-- Compare all key components by field ID. Missing is different from null. -/
def keyTest (schema : List Nat) (r : Row) : List Nat → Row → Bool
  | [], [] => true
  | id :: ids, x :: xs =>
    ((schema.zip r).lookup id == some x) && keyTest schema r ids xs
  | _, _ => false

def KeyMatch (schema : List Nat) (r : Row) (ids : List Nat) (key : Row) : Prop :=
  ids.length = key.length ∧
    ∀ id x, (id, x) ∈ ids.zip key → (schema.zip r).lookup id = some x

theorem keyTest_iff (schema : List Nat) (r : Row) (ids : List Nat) (key : Row) :
    keyTest schema r ids key = true ↔ KeyMatch schema r ids key := by
  induction ids generalizing key with
  | nil => cases key <;> simp [keyTest, KeyMatch]
  | cons id ids ih =>
    cases key with
    | nil => simp [keyTest, KeyMatch]
    | cons x xs =>
      rw [keyTest, Bool.and_eq_true, beq_iff_eq, ih]
      simp only [KeyMatch, List.length_cons, Nat.succ.injEq, List.zip_cons_cons]
      constructor
      · rintro ⟨first, size, other⟩
        refine ⟨size, ?_⟩
        intro j value h
        rcases List.mem_cons.mp h with eq | later
        · cases eq
          exact first
        · exact other j value later
      · rintro ⟨size, all⟩
        exact ⟨all id x (by simp), size, fun j value h => all j value (List.mem_cons_of_mem _ h)⟩

theorem null_matches (schema : List Nat) (r : Row) (id : Nat) :
    keyTest schema r [id] [none] = true ↔ (schema.zip r).lookup id = some none := by
  simp [keyTest]

/-- An empty partition vector denotes an unpartitioned spec. The adapter
    checks its arity against the actual partition spec in every manifest. -/
def EqualityDelete.applies (d : EqualityDelete) (schema : List Nat) (f : File) (r : Row) : Prop :=
  f.seq < d.seq ∧ (d.partition.values = [] ∨ d.partition = f.partition) ∧
    ∃ k ∈ d.keys, KeyMatch schema r d.ids k

def EqualityDelete.test (d : EqualityDelete) (schema : List Nat) (f : File) (r : Row) : Bool :=
  decide (f.seq < d.seq) && (d.partition.values.isEmpty || decide (d.partition = f.partition)) &&
    d.keys.any (keyTest schema r d.ids)

theorem EqualityDelete.test_iff (d : EqualityDelete) (schema : List Nat) (f : File) (r : Row) :
    d.test schema f r = true ↔ d.applies schema f r := by
  simp [test, applies, keyTest_iff, and_assoc]

theorem EqualityDelete.protects_newer {d : EqualityDelete} {f : File} (h : d.seq ≤ f.seq)
    (schema : List Nat) (r : Row) : ¬ d.applies schema f r :=
  fun hit => Nat.not_lt_of_le h hit.1

theorem EqualityDelete.protects_other_partition {d : EqualityDelete} {f : File}
    (localKey : d.partition.values ≠ []) (other : d.partition ≠ f.partition)
    (schema : List Nat) (r : Row) : ¬ d.applies schema f r :=
  fun hit => hit.2.1.elim localKey other

structure Mixed where
  base : Snapshot
  fields : List Nat
  equality : List EqualityDelete

namespace Mixed

/-- Prevent a missing or ambiguous field from being interpreted as a null key. -/
def Layout (m : Mixed) : Prop :=
  (m.base.files.map File.id).Nodup ∧ m.fields.Nodup ∧
    (∀ f ∈ m.base.files, ∀ r ∈ f.rows, r.length = m.fields.length) ∧
    ∀ d ∈ m.equality, d.ids ≠ [] ∧ d.ids.Nodup ∧
      (∀ id ∈ d.ids, id ∈ m.fields) ∧ ∀ k ∈ d.keys, k.length = d.ids.length

instance (m : Mixed) : Decidable m.Layout := by
  unfold Layout
  infer_instance

def Hidden (m : Mixed) (f : File) (r : Row) (i : Nat) : Prop :=
  (∃ d ∈ m.base.deletes, d.applies f i) ∨ (∃ d ∈ m.equality, d.applies m.fields f r)

def emit (m : Mixed) (f : File) (positional : Bool) (r : Row) (i : Nat) : Option Delete :=
  if positional || m.equality.any (fun d => d.test m.fields f r)
  then some ⟨f.id, i, f.seq, f.partition⟩ else none

def compileFile (m : Mixed) (f : File) : List Delete :=
  Positions.scan (m.emit f) (masks m.base.deletes f) f.rows

def snapshot (m : Mixed) : Snapshot :=
  {m.base with deletes := m.base.files.flatMap m.compileFile}

theorem mem_compileFile {m : Mixed} {f : File} {d : Delete} :
    d ∈ m.compileFile f ↔ ∃ i r, f.rows[i]? = some r ∧ m.Hidden f r i ∧
      d = ⟨f.id, i, f.seq, f.partition⟩ := by
  rw [compileFile, Positions.scan_eq, Positions.reference]
  constructor
  · intro h
    obtain ⟨⟨r, i⟩, row, eq⟩ := List.mem_filterMap.mp h
    unfold emit at eq
    split at eq
    · rename_i hit
      simp [mem_masks, EqualityDelete.test_iff] at hit
      exact ⟨i, r, List.mem_zipIdx_iff_getElem?.mp row, hit, (Option.some.inj eq).symm⟩
    · contradiction
  · rintro ⟨i, r, row, hit, rfl⟩
    refine List.mem_filterMap.mpr ⟨(r, i), List.mem_zipIdx_iff_getElem?.mpr row, ?_⟩
    unfold emit
    apply ite_eq_left
    simp only [Bool.or_eq_true, List.contains_iff_mem, mem_masks, List.any_eq_true,
      EqualityDelete.test_iff]
    exact hit

private theorem same_file {fs : List File} {f g : File} (distinct : (fs.map File.id).Nodup)
    (hf : f ∈ fs) (hg : g ∈ fs) (same : f.id = g.id) : f = g := by
  induction fs with
  | nil => contradiction
  | cons first rest ih =>
    obtain ⟨head, tail⟩ := List.nodup_cons.mp distinct
    rcases List.mem_cons.mp hf with rfl | f'
    · rcases List.mem_cons.mp hg with rfl | g'
      · rfl
      · exact False.elim (head (List.mem_map.mpr ⟨g, g', same.symm⟩))
    · rcases List.mem_cons.mp hg with rfl | g'
      · exact False.elim (head (List.mem_map.mpr ⟨f, f', same⟩))
      · exact ih tail f' g'

/-- Both directions matter: no dropped deletes, and no manufactured ones. -/
theorem masked_iff {m : Mixed} (distinct : (m.base.files.map File.id).Nodup)
    {f : File} (file : f ∈ m.base.files) {i : Nat} {r : Row} (row : f.rows[i]? = some r) :
    i ∈ masks m.snapshot.deletes f ↔ m.Hidden f r i := by
  rw [mem_masks]
  constructor
  · rintro ⟨d, mem, applied⟩
    obtain ⟨g, hg, gd⟩ := List.mem_flatMap.mp mem
    obtain ⟨j, u, gu, hit, rfl⟩ := mem_compileFile.mp gd
    have eq := same_file distinct hg file applied.1
    have idx : j = i := applied.2.1
    subst g j
    have value := Option.some.inj (gu.symm.trans row)
    exact value ▸ hit
  · intro hit
    refine ⟨⟨f.id, i, f.seq, f.partition⟩, List.mem_flatMap.mpr ⟨f, file, ?_⟩, ?_⟩
    · exact mem_compileFile.mpr ⟨i, r, row, hit, rfl⟩
    · exact ⟨rfl, rfl, rfl, Nat.le_refl _⟩

private theorem filterMap_congr {α β : Type} {xs : List α} {p q : α → Option β}
    (same : ∀ x ∈ xs, p x = q x) : xs.filterMap p = xs.filterMap q := by
  induction xs with
  | nil => rfl
  | cons x xs ih =>
    rw [List.filterMap_cons, List.filterMap_cons, same x (by simp),
      ih (fun a h => same a (List.mem_cons_of_mem _ h))]

/-- Direct execution avoids constructing a generated delete file for every hit. -/
def run {β : Type} (m : Mixed) (output : File → Bool → Row → Nat → Option β) :=
  m.base.files.flatMap fun f =>
    Positions.scan (fun gone r i =>
      output f (gone || m.equality.any (fun d => d.test m.fields f r)) r i)
      (masks m.base.deletes f) f.rows

theorem run_eq {β : Type} {m : Mixed} (distinct : (m.base.files.map File.id).Nodup)
    (output : File → Bool → Row → Nat → Option β) :
    m.run output = m.base.files.flatMap fun f =>
      Positions.scan (output f) (masks m.snapshot.deletes f) f.rows := by
  simp only [run, Positions.scan_eq, Positions.reference, List.flatMap_def]
  apply congrArg List.flatten
  apply List.map_congr_left
  intro f hf
  apply filterMap_congr
  rintro ⟨r, i⟩ row
  have eq : ((masks m.base.deletes f).contains i ||
      m.equality.any (fun d => d.test m.fields f r)) = (masks m.snapshot.deletes f).contains i := by
    rw [Bool.eq_iff_iff, List.contains_iff_mem,
        masked_iff distinct hf (List.mem_zipIdx_iff_getElem?.mp row)]
    simp only [Bool.or_eq_true, List.contains_iff_mem, mem_masks, List.any_eq_true,
      EqualityDelete.test_iff, Hidden]
  exact congrArg (fun b => output f b r i) eq

def scan (m : Mixed) : List Row :=
  m.run fun _ gone r _ => if m.base.query.accepts r && !gone then some (m.base.query.view r) else none

theorem scan_eq {m : Mixed} (distinct : (m.base.files.map File.id).Nodup) :
    m.scan = m.snapshot.answer := by
  rw [scan, run_eq distinct]
  exact Upgrade.scan_eq _

def hiddenKeys (m : Mixed) (y : Row) : List (Nat × Nat) :=
  m.run fun f gone r i =>
    if m.base.query.accepts r && gone && m.base.query.view r == y then some (f.id, i) else none

theorem hiddenKeys_eq {m : Mixed} (distinct : (m.base.files.map File.id).Nodup) (y : Row) :
    m.hiddenKeys y = suppressed m.snapshot y := by
  rw [hiddenKeys, run_eq distinct]
  exact Upgrade.hiddenKeys_eq _ _

/-- Independent specification at each original physical offset. -/
def retained (m : Mixed) (f : File) (y : Row) (x : Row × Nat) : Bool :=
  m.base.query.accepts x.1 && !(masks m.base.deletes f).contains x.2 &&
    !m.equality.any (fun d => d.test m.fields f x.1) && m.base.query.view x.1 == y

def origins (m : Mixed) (y : Row) : List (Nat × Nat) :=
  m.base.files.flatMap fun f =>
    (f.rows.zipIdx.filter (m.retained f y)).map (fun x => (f.id, x.2))

theorem retained_iff (m : Mixed) (f : File) (y r : Row) (i : Nat) :
    m.retained f y (r, i) = true ↔
    m.base.query.accepts r = true ∧ ¬ m.Hidden f r i ∧ m.base.query.view r = y := by
  simp only [retained, Bool.and_eq_true, Bool.not_eq_true', beq_iff_eq]
  simp only [Bool.eq_false_iff, ne_eq, List.contains_iff_mem, mem_masks, List.any_eq_true]
  simp only [EqualityDelete.test_iff, Hidden, not_or, and_assoc]

theorem origins_sound {m : Mixed} {id i : Nat} {y : Row} (h : (id, i) ∈ m.origins y) :
    ∃ f ∈ m.base.files, ∃ r, f.id = id ∧ f.rows[i]? = some r ∧
      m.base.query.accepts r = true ∧ ¬ m.Hidden f r i ∧ m.base.query.view r = y := by
  obtain ⟨f, hf, mem⟩ := List.mem_flatMap.mp h
  obtain ⟨⟨r, j⟩, kept, pair⟩ := List.mem_map.mp mem
  obtain ⟨row, hit⟩ := List.mem_filter.mp kept
  cases pair
  exact ⟨f, hf, r, rfl, List.mem_zipIdx_iff_getElem?.mp row, (retained_iff _ _ _ _ _).mp hit⟩

theorem suppressed_sound {m : Mixed} (distinct : (m.base.files.map File.id).Nodup)
    {id i : Nat} {y : Row} (h : (id, i) ∈ suppressed m.snapshot y) :
    ∃ f ∈ m.base.files, ∃ r, f.id = id ∧ f.rows[i]? = some r ∧
      m.base.query.accepts r = true ∧ m.Hidden f r i ∧ m.base.query.view r = y := by
  obtain ⟨f, hf, r, eq, row, hit, del, output⟩ := Upgrade.suppressed_sound h
  exact ⟨f, hf, r, eq, row, hit, (masked_iff distinct hf row).mp (mem_masks.mpr del), output⟩

theorem counts {m : Mixed} (distinct : (m.base.files.map File.id).Nodup) (y : Row) :
    m.snapshot.answer.count y = (m.origins y).length := by
  rw [answer_count, origins, List.length_flatMap, multiplicity]
  apply congrArg List.sum
  apply List.map_congr_left
  intro f hf
  rw [List.length_map, ← List.countP_eq_length_filter]
  apply List.countP_congr
  rintro ⟨r, i⟩ row
  rw [retained_iff]
  simp only [Contributes, Bool.and_eq_true, Bool.not_eq_true', beq_iff_eq]
  simp only [Bool.eq_false_iff, ne_eq, List.contains_iff_mem,
      masked_iff distinct hf (List.mem_zipIdx_iff_getElem?.mp row)]
  exact and_assoc

/-- The old permutation checker decides the complete per-value specification
    on the unmodified source rows, including duplicates and null keys. -/
theorem criterion {m : Mixed} (distinct : (m.base.files.map File.id).Nodup) (observed : List Row) :
    check m.snapshot observed = true ↔ ∀ y, observed.count y = (m.origins y).length := by
  have spec : check m.snapshot observed = true ↔ Valid m.snapshot observed := ⟨sound, complete⟩
  rw [spec, Valid, List.perm_iff_count]
  simp only [counts distinct]

end Mixed

end Iceberg.Upgrade
