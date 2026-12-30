import Std

/-!
Check an unpartitioned Iceberg v2 scan with Parquet position deletes.
The capture resolves each live data and delete URI to its respective zero-based
index. No version-specific planner rule is assumed. The same semantics apply
whether or not the reader pushes the file predicate into its planner.
-/
namespace Iceberg

abbrev Key := Nat × Nat

structure DataFile where
  seq : Nat
  values : List (Option Int)
  deriving DecidableEq

structure DeleteFile where
  seq : Nat
  targets : List Key
  deriving DecidableEq

structure Task where
  file : Nat
  deletes : List Nat
  deriving DecidableEq

structure Row where
  file : Nat
  pos : Nat
  amount : Int
  deriving DecidableEq

def Row.key (r : Row) : Key := (r.file, r.pos)

/-- The ordered page has a deterministic tie-breaker even for equal amounts. -/
def Earlier (x y : Row) : Prop :=
  x.file < y.file ∨ (x.file = y.file ∧ x.pos < y.pos)

structure Trace where
  sequence : Nat
  minimum : Int
  fromFile : Nat
  limit : Nat
  pushdown : Bool
  files : List DataFile
  deletes : List DeleteFile
  tasks : List Task
  loaded : List Key
  scan : List Row
  page : List Row
  duck : List Row
  duckPage : List Row
  deriving DecidableEq

/-- Number every physical row before dropping nulls. WHERE amount >= n
    excludes nulls, but positions in a delete file still count them. -/
def dataRows (id : Nat) (f : DataFile) : List Row :=
  f.values.zipIdx.filterMap fun x => x.1.map fun a => ⟨id, x.2, a⟩

theorem mem_dataRows {id : Nat} {f : DataFile} {r : Row} :
    r ∈ dataRows id f ↔ r.file = id ∧ f.values[r.pos]? = some (some r.amount) := by
  rw [dataRows, List.mem_filterMap]
  constructor
  · rintro ⟨⟨_ | a, p⟩, h, e⟩
    · contradiction
    · cases e
      exact ⟨rfl, List.mem_zipIdx_iff_getElem?.mp h⟩
  · rintro ⟨rfl, h⟩
    exact ⟨(some r.amount, r.pos), List.mem_zipIdx_iff_getElem?.mpr h, rfl⟩

def Trace.rows (t : Trace) := t.files.zipIdx.flatMap fun x => dataRows x.2 x.1

theorem mem_rows {t : Trace} {r : Row} :
    r ∈ t.rows ↔ ∃ f, t.files[r.file]? = some f ∧
      f.values[r.pos]? = some (some r.amount) := by
  rw [Trace.rows, List.mem_flatMap]
  constructor
  · rintro ⟨⟨f, i⟩, h, hr⟩
    obtain ⟨e, val⟩ := mem_dataRows.mp hr
    exact ⟨f, e.symm ▸ List.mem_zipIdx_iff_getElem?.mp h, val⟩
  · rintro ⟨f, h, val⟩
    exact ⟨(f, r.file), List.mem_zipIdx_iff_getElem?.mpr h, mem_dataRows.mpr ⟨rfl, val⟩⟩

private theorem index_order {α : Type} (xs : List α) :
    xs.zipIdx.Pairwise (fun a b => a.2 < b.2) := by
  rw [List.pairwise_iff_getElem]
  intro i j hi hj h
  simpa [List.getElem_zipIdx] using h

/-- File positions are strictly increasing within a file, and every row in
    one file precedes all rows in the next. Repeated values do not tie. -/
theorem rows_order (t : Trace) : t.rows.Pairwise Earlier := by
  apply List.pairwise_flatMap.mpr
  constructor
  · rintro ⟨f, i⟩ _
    apply List.pairwise_filterMap.mpr
    refine (index_order f.values).imp ?_
    rintro ⟨_ | a, p⟩ ⟨_ | b, q⟩ lt x hx y hy <;> try contradiction
    cases hx
    cases hy
    exact Or.inr ⟨rfl, lt⟩
  · refine (index_order t.files).imp ?_
    intro a b lt x hx y hy
    exact Or.inl (by rw [(mem_dataRows.mp hx).1, (mem_dataRows.mp hy).1]; exact lt)

/-- All position deletes committed at the same data sequence number or later
    are applicable. This is deliberately not the rule for equality deletes. -/
def Trace.masked (t : Trace) (r : Row) : Bool :=
  match t.files[r.file]? with
  | none => false
  | some f => t.deletes.any fun d => decide (f.seq ≤ d.seq) && d.targets.contains r.key

theorem masked_iff {t : Trace} {r : Row} {f : DataFile} (hf : t.files[r.file]? = some f) :
    t.masked r = true ↔ ∃ d ∈ t.deletes, f.seq ≤ d.seq ∧ r.key ∈ d.targets := by
  simp only [Trace.masked, hf, List.any_eq_true, Bool.and_eq_true, decide_eq_true_eq,
    List.contains_iff_mem]

def Trace.suffix (t : Trace) (r : Row) := decide (t.fromFile ≤ r.file)

def Trace.predicate (t : Trace) (r : Row) :=
  decide (t.minimum ≤ r.amount) && (!t.pushdown || t.suffix r)

def Trace.required (t : Trace) (r : Row) := t.predicate r && !t.masked r

/-- Full Parquet scan, including data files the planner never scheduled. -/
def Trace.reference (t : Trace) := t.rows.filter t.required

/-- Logical SQL result, ordered by (file, position). Independent of the
    predicate placement, task list, loaded mask and both observed outputs. -/
def Trace.answer (t : Trace) := t.rows.filter fun r =>
  t.suffix r && decide (t.minimum ≤ r.amount) && !t.masked r

theorem pushdown (t : Trace) : t.reference.filter t.suffix = t.answer := by
  rw [Trace.reference, List.filter_filter, Trace.answer]
  apply List.filter_congr
  intro r _
  unfold Trace.required Trace.predicate
  cases t.suffix r <;> cases t.pushdown <;> simp

/-- A mixed delete file need only be opened once by the observed Arrow
    reader. Its mask is shared across tasks in this scan. -/
def Trace.attached (t : Trace) : List Key :=
  t.deletes.zipIdx.flatMap fun x =>
    if t.tasks.any (fun task => task.deletes.contains x.2) then x.1.targets else []

theorem mem_attached {t : Trace} {k : Key} :
    k ∈ t.attached ↔
      ∃ i d, t.deletes[i]? = some d ∧ k ∈ d.targets ∧
        ∃ task ∈ t.tasks, i ∈ task.deletes := by
  rw [Trace.attached, List.mem_flatMap]
  constructor
  · rintro ⟨⟨d, i⟩, hd, h⟩
    split at h
    · rename_i opened
      exact ⟨i, d, List.mem_zipIdx_iff_getElem?.mp hd, h,
        by simpa only [List.any_eq_true, List.contains_iff_mem] using opened⟩
    · contradiction
  · rintro ⟨i, d, hd, k, opened⟩
    refine ⟨(d, i), List.mem_zipIdx_iff_getElem?.mpr hd, ?_⟩
    simpa only [List.any_eq_true, List.contains_iff_mem, opened, ite_true] using k

def Trace.emitted (t : Trace) (r : Row) :=
  t.predicate r && (t.tasks.any fun task => task.file == r.file) && !t.loaded.contains r.key

/-- Reconstruct the scan from tasks and the observed mask, in canonical order. -/
def Trace.planned (t : Trace) := t.rows.filter t.emitted

/-- The file predicate has to be evaluated downstream when not pushed.
    Re-applying it to already filtered rows is a no-op. -/
def Trace.outcome (t : Trace) := t.scan.filter t.suffix

def check (t : Trace) : Bool :=
  t.files.all (fun f => decide (f.seq ≤ t.sequence)) &&
  t.deletes.all (fun d => decide (d.seq ≤ t.sequence)) &&
  t.loaded.isPerm t.attached &&
  t.scan.isPerm t.planned &&
  t.rows.all (fun r => t.emitted r == t.required r) &&
  t.page == (t.planned.filter t.suffix).take t.limit &&
  t.duck.isPerm t.answer &&
  t.duckPage == t.answer.take t.limit

/-- Observations must agree with both the recorded task execution and the
    snapshot semantics. Unordered scans are compared as bags, preserving
    multiplicity. The ordered page must agree at every slot. -/
structure Valid (t : Trace) : Prop where
  dataAge : ∀ f ∈ t.files, f.seq ≤ t.sequence
  deleteAge : ∀ d ∈ t.deletes, d.seq ≤ t.sequence
  mask : t.loaded.Perm t.attached
  ran : t.scan.Perm t.planned
  full : t.scan.Perm t.reference
  page : t.page = t.answer.take t.limit
  second : t.duck.Perm t.answer
  secondPage : t.duckPage = t.answer.take t.limit

/-- Two filters applied to the same list give equal lists if the results
    have equal membership. No distinctness assumption on payloads is needed. -/
private theorem on_source {α : Type} {xs : List α} {p q : α → Bool}
    (h : (xs.filter p).Perm (xs.filter q)) (x : α) (hx : x ∈ xs) : p x = q x := by
  have same := h.mem_iff (a := x)
  simpa [List.mem_filter, hx] using same

theorem sound {t : Trace} (h : check t = true) : Valid t := by
  simp only [check, Bool.and_eq_true, List.all_eq_true, decide_eq_true_eq,
    List.isPerm_iff, beq_iff_eq] at h
  obtain ⟨⟨⟨⟨⟨⟨⟨data, deletes⟩, mask⟩, run⟩, localEq⟩, page⟩, second⟩, secondPage⟩ := h
  have eq : t.planned = t.reference := List.filter_congr localEq
  rw [eq, pushdown] at page
  exact ⟨data, deletes, mask, run, eq ▸ run, page, second, secondPage⟩

theorem complete {t : Trace} (h : Valid t) : check t = true := by
  have agrees := on_source (p := t.emitted) (q := t.required) (h.ran.symm.trans h.full)
  have eq : t.planned = t.reference := List.filter_congr agrees
  simp only [check, Bool.and_eq_true, List.all_eq_true, decide_eq_true_eq,
    List.isPerm_iff, beq_iff_eq]
  exact ⟨⟨⟨⟨⟨⟨⟨h.dataAge, h.deleteAge⟩, h.mask⟩, h.ran⟩, agrees⟩,
    by rw [eq, pushdown]; exact h.page⟩, h.second⟩, h.secondPage⟩

theorem Valid.permutation {t : Trace} (h : Valid t) : t.outcome.Perm t.answer := by
  rw [← pushdown]
  exact h.full.filter t.suffix

theorem Valid.agree {t : Trace} (h : Valid t) :
    t.outcome.Perm t.duck ∧ t.page = t.duckPage :=
  ⟨h.permutation.trans h.second.symm, h.page.trans h.secondPage.symm⟩

theorem Valid.page_order {t : Trace} (h : Valid t) : t.page.Pairwise Earlier := by
  rw [h.page]
  exact ((rows_order t).filter _).take

/-- End-to-end row identity, in physical rather than post-filter coordinates.
    Both missing values and tombstones elsewhere in the file preserve offsets. -/
theorem Valid.identify {t : Trace} (h : Valid t) (r : Row) :
    r ∈ t.outcome ↔ ∃ f, t.files[r.file]? = some f ∧
      f.values[r.pos]? = some (some r.amount) ∧ t.fromFile ≤ r.file ∧ t.minimum ≤ r.amount ∧
      ¬∃ d ∈ t.deletes, f.seq ≤ d.seq ∧ r.key ∈ d.targets := by
  rw [h.permutation.mem_iff, Trace.answer, List.mem_filter, mem_rows]
  simp only [Bool.and_eq_true, Trace.suffix, decide_eq_true_eq, Bool.not_eq_true']
  constructor
  · rintro ⟨⟨f, hf, val⟩, ⟨ge, amt⟩, keep⟩
    exact ⟨f, hf, val, ge, amt, fun d => absurd ((masked_iff hf).mpr d) (by simp [keep])⟩
  · rintro ⟨f, hf, val, ge, amt, live⟩
    exact ⟨⟨f, hf, val⟩, ⟨ge, amt⟩, Bool.eq_false_iff.mpr (mt (masked_iff hf).mp live)⟩

theorem Valid.same_commit {t : Trace} (h : Valid t) {r : Row} {f : DataFile} {d : DeleteFile}
    (hf : t.files[r.file]? = some f) (hd : d ∈ t.deletes)
    (same : f.seq = d.seq) (hit : r.key ∈ d.targets) : r ∉ t.outcome := by
  intro seen
  obtain ⟨other, hother, _, _, _, live⟩ := (h.identify r).mp seen
  have eq := Option.some.inj (hf.symm.trans hother)
  exact live ⟨d, hd, eq ▸ Nat.le_of_eq same, hit⟩

/-- A scheduled row has an applicable deletion, yet no task on its own
    file opens a delete file. Only a different task can provide its mask. -/
def Trace.borrows (t : Trace) (r : Row) :=
  t.predicate r && t.masked r && t.tasks.any (fun task => task.file == r.file) &&
    t.tasks.all (fun task => task.file != r.file || task.deletes.isEmpty)

def Trace.providers (t : Trace) (r : Row) :=
  (t.tasks.filter fun task => task.file != r.file && task.deletes.any fun id =>
    match t.deletes[id]? with
    | none => false
    | some d => d.targets.contains r.key).map Task.file

def Trace.handoffs (t : Trace) :=
  (t.rows.filter t.borrows).map fun r => (r.key, t.providers r)

/-- A different task *must* supply each borrowed mask entry. This can
    refute a plan even before considering its reported scan or page. -/
theorem Valid.needs_provider {t : Trace} (h : Valid t) {r : Row} (row : r ∈ t.rows)
    (borrow : t.borrows r = true) : t.providers r ≠ [] := by
  simp only [Trace.borrows, Bool.and_eq_true, List.all_eq_true] at borrow
  obtain ⟨⟨⟨passes, deleted⟩, scheduled⟩, empty⟩ := borrow
  have localEq := on_source (p := t.emitted) (q := t.required)
    (h.ran.symm.trans h.full) r row
  have loaded : r.key ∈ t.loaded := by
    simpa [Trace.emitted, Trace.required, passes, deleted, scheduled] using localEq
  obtain ⟨i, d, hd, target, task, ht, opened⟩ :=
    mem_attached.mp (h.mask.mem_iff.mp loaded)
  have other : task.file ≠ r.file := by
    intro eq
    have no := empty task ht
    simp [eq] at no
    simp [no] at opened
  have member : task.file ∈ t.providers r := by
    apply List.mem_map_of_mem
    refine List.mem_filter.mpr ⟨ht, Bool.and_eq_true_iff.mpr ⟨by simpa using other, ?_⟩⟩
    exact List.any_eq_true.mpr ⟨i, opened, by simp [hd, target]⟩
  intro none
  rw [none] at member
  contradiction

/-- A witness can refute validity without running the checker. -/
theorem leak_invalid {t : Trace} {r : Row} (seen : r ∈ t.outcome)
    (deleted : t.masked r = true) : ¬ Valid t := by
  intro h
  have got := h.permutation.mem_iff.mp seen
  have keep := (List.mem_filter.mp got).2
  simp [deleted] at keep

/-- No two surviving rows share a physical key, even when their values agree. -/
theorem Valid.unique_keys {t : Trace} (h : Valid t) : (t.outcome.map Row.key).Nodup := by
  apply (h.permutation.map Row.key).nodup_iff.mpr
  rw [List.nodup_iff_pairwise_ne, List.pairwise_map]
  refine ((rows_order t).filter _).imp ?_
  intro x y hxy eq
  have a : x.file = y.file := congrArg Prod.fst eq
  have b : x.pos = y.pos := congrArg Prod.snd eq
  unfold Earlier at hxy
  omega

/-- Inputs to a logical query. The optimizer choice and both readers' results
    are intentionally absent. Paths are indexed by a common external dictionary. -/
def Trace.inputs (t : Trace) :=
  (t.sequence, t.minimum, t.fromFile, t.limit, t.files, t.deletes)

theorem same_answer {a b : Trace} (same : a.inputs = b.inputs) :
    a.answer = b.answer ∧ a.limit = b.limit := by
  cases a
  cases b
  simp only [Trace.inputs, Prod.mk.injEq] at same
  rcases same with ⟨rfl, rfl, rfl, rfl, rfl, rfl⟩
  exact ⟨rfl, rfl⟩

/-- A change of planner or predicate placement may reorder a scan. It
    cannot change the bag of matches or the ordered page for a valid pair. -/
theorem Valid.compare {a b : Trace} (ha : Valid a) (hb : Valid b)
    (same : a.inputs = b.inputs) : a.outcome.Perm b.outcome ∧ a.page = b.page := by
  obtain ⟨answer, size⟩ := same_answer same
  exact ⟨ha.permutation.trans (answer.symm ▸ hb.permutation.symm),
    by rw [ha.page, hb.page, answer, size]⟩

/-- Gate outcomes behind the CLI's ordered list of failures. These use
    external specifications, not the local comparisons in `check`. -/
def Trace.tests (t : Trace) : List Bool :=
  [t.files.all (fun f => decide (f.seq ≤ t.sequence)) &&
    t.deletes.all (fun d => decide (d.seq ≤ t.sequence)),
   t.loaded.isPerm t.attached, t.scan.isPerm t.planned, t.scan.isPerm t.reference,
   t.page == t.answer.take t.limit, t.duck.isPerm t.answer, t.duckPage == t.answer.take t.limit]

theorem tests_exact {t : Trace} : t.tests.all id = true ↔ check t = true := by
  simp only [Trace.tests, List.all_cons, List.all_nil, id_eq, Bool.and_eq_true,
    List.all_eq_true, decide_eq_true_eq, List.isPerm_iff, beq_iff_eq, and_true]
  constructor
  · rintro ⟨⟨age, del⟩, mask, ran, full, page, second, other⟩
    exact complete ⟨age, del, mask, ran, full, page, second, other⟩
  · intro h
    have v := sound h
    exact ⟨⟨v.dataAge, v.deleteAge⟩, v.mask, v.ran, v.full, v.page, v.second, v.secondPage⟩

end Iceberg
