import Lean
import Iceberg
import Iceberg.Upgrade
import Iceberg.Equality

#print axioms Iceberg.Upgrade.keyTest_iff
#print axioms Iceberg.Upgrade.null_matches
#print axioms Iceberg.Upgrade.EqualityDelete.test_iff
#print axioms Iceberg.Upgrade.EqualityDelete.protects_newer
#print axioms Iceberg.Upgrade.EqualityDelete.protects_other_partition
#print axioms Iceberg.Upgrade.Mixed.masked_iff
#print axioms Iceberg.Upgrade.Mixed.scan_eq
#print axioms Iceberg.Upgrade.Mixed.hiddenKeys_eq
#print axioms Iceberg.Upgrade.Mixed.origins_sound
#print axioms Iceberg.Upgrade.Mixed.suppressed_sound
#print axioms Iceberg.Upgrade.Mixed.criterion

#print axioms Iceberg.Positions.walk_eq
#print axioms Iceberg.Upgrade.sound
#print axioms Iceberg.Upgrade.complete
#print axioms Iceberg.Upgrade.Valid.identify
#print axioms Iceberg.Upgrade.Valid.frequency
#print axioms Iceberg.Upgrade.Valid.compare
#print axioms Iceberg.Upgrade.mismatch
#print axioms Iceberg.Upgrade.suppressed_sound
#print axioms Iceberg.Upgrade.conservation
#print axioms Iceberg.Upgrade.missed_deletes
#print axioms Iceberg.Upgrade.digits_pack
#print axioms Iceberg.Upgrade.unpack_block
#print axioms Iceberg.Upgrade.decodeCell_encode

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
