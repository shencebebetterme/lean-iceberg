import Std

/-!
Advance a cursor through a sorted, possibly repeated stream of physical
positions. The fast path has the same output as an independent membership
test on the entire list at every row. It works for rows of any type.
-/
namespace Iceberg.Positions

def ordered (lo : Nat) : List Nat → Bool
  | [] => true
  | x :: xs => decide (lo ≤ x) && ordered x xs

theorem lower {lo i : Nat} {xs : List Nat} (h : ordered lo xs = true) (mem : i ∈ xs) :
    lo ≤ i := by
  induction xs generalizing lo with
  | nil => contradiction
  | cons x xs ih =>
    simp only [ordered, Bool.and_eq_true, decide_eq_true_eq] at h
    rcases List.mem_cons.mp mem with rfl | m
    · exact h.1
    · exact Nat.le_trans h.1 (ih h.2 m)

def seek (i : Nat) : List Nat → List Nat
  | [] => []
  | x :: xs => if x < i then seek i xs else x :: xs

theorem seek_order {lo : Nat} {xs : List Nat} (h : ordered lo xs = true) (i : Nat) :
    ordered i (seek i xs) = true := by
  induction xs generalizing lo with
  | nil => rfl
  | cons x xs ih =>
    obtain ⟨_, tail⟩ := Bool.and_eq_true_iff.mp h
    rw [seek]
    split
    · exact ih tail
    · rename_i ge
      simp [ordered, Nat.le_of_not_gt ge, tail]

theorem future {i j : Nat} (le : i ≤ j) (xs : List Nat) :
    (seek i xs).contains j = xs.contains j := by
  induction xs with
  | nil => rfl
  | cons x xs ih =>
    rw [seek]
    split
    · rename_i old
      have ne : j ≠ x := by omega
      rw [ih]
      simp [ne]
    · rfl

theorem current {lo i : Nat} {xs : List Nat} (h : ordered lo xs = true) :
    ((seek i xs).head? == some i) = xs.contains i := by
  rw [← future (Nat.le_refl i) xs]
  have next := seek_order h i
  cases he : seek i xs with
  | nil => rfl
  | cons x rest =>
    rw [he] at next
    simp only [ordered, Bool.and_eq_true, decide_eq_true_eq] at next
    by_cases hxi : x = i
    · simp [hxi]
    · have gone : i ∉ rest := fun m => hxi (Nat.le_antisymm (lower next.2 m) next.1)
      simp [hxi, Ne.symm hxi, gone]

variable {α β : Type}

def walk (emit : Bool → α → Nat → Option β) (ds : List Nat) (i : Nat) : List α → List β
  | [] => []
  | r :: rs =>
    let rest := seek i ds
    match emit (rest.head? == some i) r i with
    | none => walk emit rest (i+1) rs
    | some y => y :: walk emit rest (i+1) rs

def reference (emit : Bool → α → Nat → Option β) (ds : List Nat) (i : Nat) (rows : List α) :=
  (rows.zipIdx i).filterMap fun x => emit (ds.contains x.2) x.1 x.2

private theorem advance {i j : Nat} (le : i ≤ j) (ds : List Nat) (rs : List α)
    (emit : Bool → α → Nat → Option β) :
    reference emit (seek i ds) j rs = reference emit ds j rs := by
  induction rs generalizing j with
  | nil => rfl
  | cons r rs ih =>
    have tail := ih (j := j+1) (by omega)
    simp only [reference, List.zipIdx_cons, List.filterMap_cons, future le] at tail ⊢
    rw [tail]

theorem walk_eq {emit : Bool → α → Nat → Option β} {ds : List Nat} {lo i : Nat}
    {rows : List α} (sorted : ordered lo ds = true) :
    walk emit ds i rows = reference emit ds i rows := by
  induction rows generalizing ds lo i with
  | nil => rfl
  | cons r rs ih =>
    have tail : walk emit (seek i ds) (i + 1) rs = reference emit ds (i + 1) rs :=
      (ih (seek_order sorted i)).trans (advance (by omega) ds rs emit)
    rw [walk, current sorted]
    simp only [tail, reference, List.zipIdx_cons, List.filterMap_cons]
    cases emit (ds.contains i) r i <;> rfl

def scan (emit : Bool → α → Nat → Option β) (ds : List Nat) (rows : List α) :=
  if ordered 0 ds then walk emit ds 0 rows else reference emit ds 0 rows

theorem scan_eq (emit : Bool → α → Nat → Option β) (ds : List Nat) (rows : List α) :
    scan emit ds rows = reference emit ds 0 rows := by
  unfold scan
  split
  · exact walk_eq ‹_›
  · rfl

end Iceberg.Positions
