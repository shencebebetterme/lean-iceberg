import Lean
import Iceberg

#print axioms Iceberg.sound
#print axioms Iceberg.complete
#print axioms Iceberg.Valid.identify
#print axioms Iceberg.Valid.compare
#print axioms Iceberg.Valid.needs_provider
#print axioms Iceberg.leak_invalid

open Lean in
run_cmd do
  let header := (← getEnv).header
  let mut count : Nat := 0
  for mod in header.moduleNames, data in header.moduleData do
    if mod.getRoot == `Iceberg then
      for info in data.constants do
        if info.isAxiom then throwError "unproved declaration {info.name}"
        if info.isTheorem then
          count := count + 1
          for ax in ← collectAxioms info.name do
            unless [``propext, ``Classical.choice, ``Quot.sound].contains ax do
              throwError "unexpected dependency {ax} in {info.name}"
  if count == 0 then throwError "no project theorems found"
  logInfo m!"Inspected {count} declarations, including generated theorem declarations."
