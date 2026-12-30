"""Reproduce the archives, then vary the filter and LIMIT on a fresh table."""
from contextlib import closing
import json
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory
import unittest

import duckdb

from capture import LEGACY, QUERY, load_extensions, observe
from fixture import build
from inventory import current
from verify import ROOT, replay


class Scans(unittest.TestCase):
    def test_archives(self):
        with TemporaryDirectory() as d:
            out = Path(d) / "new"
            subprocess.run([sys.executable, str(ROOT / "scripts/capture.py"), str(out)],
                           cwd=d, capture_output=True, check=True, timeout=240)
            names = {"good.json", "bad.json", "alternate.json", "baseline.json"}
            self.assertEqual({f.name for f in out.iterdir()}, names)
            for name in names:
                self.assertEqual((out / name).read_bytes(), (ROOT / "examples" / name).read_bytes())

    def test_thresholds(self):
        with TemporaryDirectory() as d, closing(duckdb.connect(config={
                "threads": 1, "autoinstall_known_extensions": "false",
                "autoload_known_extensions": "false"})) as con:
            load_extensions(con)
            meta = build(Path(d).resolve() / "t", same_commit=True)
            snap, data, deletes, _, _ = current(meta)
            self.assertEqual([f["seq"] for f in data], [1, 2])
            self.assertEqual(deletes[0]["seq"], snap["sequence"])
            self.assertEqual(deletes[0]["targets"], [[0, 1], [1, 2]])
            for python, minimum, file, limit, failed in [
                (LEGACY, 8, 1, 0, ["fullScan"]),
                (LEGACY, 7, 0, 6, []),
                (LEGACY, 9, 1, 2, []),
                (sys.executable, 8, 1, 4, []),
                (sys.executable, 0, 0, 8, []),
            ]:
                with self.subTest(python=python, minimum=minimum, file=file, limit=limit):
                    q = dict(QUERY, minimum=minimum, fromFile=file, limit=limit)
                    t = observe(con, meta, python, q)
                    report, _ = replay(json.dumps(t).encode())
                    self.assertEqual(report["failed"], failed)

    def test_custom_query(self):
        with TemporaryDirectory() as d:
            work = Path(d).resolve()
            table = work / "table"
            subprocess.run([sys.executable, str(ROOT / "scripts/fixture.py"), str(table)],
                           cwd=work, capture_output=True, check=True, timeout=120)
            out = work / "observations"
            subprocess.run([sys.executable, str(ROOT / "scripts/capture.py"), str(out),
                            "--metadata", str(table / "metadata/v1.metadata.json"),
                            "--reader", str(LEGACY), "--from-file", "1", "--minimum", "7",
                            "--limit", "2", "--post-filter"], cwd=work,
                           capture_output=True, check=True, timeout=120)
            self.assertEqual((out / "scan.json").read_bytes(), (ROOT / "examples/good.json").read_bytes())


if __name__ == "__main__":
    unittest.main()
