# SPDX-License-Identifier: MIT
"""Exercise the actual matrix shell with disposable fixtures and a route recorder."""
import os
from pathlib import Path
import shutil
import subprocess
import tempfile
import unittest


SCRIPTS = Path(__file__).resolve().parent
RECORDER = """
import os, sys, time
from pathlib import Path

args = sys.argv
pg = args[args.index("--target") + 1]
kind = "resume" if "--scenario" in args else "clean"
assert os.environ["PGGQL_TARGET_DSN"] == pg
name = kind + "-" + pg
peer = kind + ("-pg19" if pg == "pg18" else "-pg18")
Path(name + ".start").touch()
if "--parallel-targets" in args:
    # A serial runner that only labels the pair as parallel would time out here.
    deadline = time.monotonic() + 3
    while not Path(peer + ".start").exists():
        if time.monotonic() >= deadline:
            sys.exit("peer did not start")
        time.sleep(.01)
    Path(name + ".parallel").touch()
elif pg == "pg19":
    assert Path(peer + ".end").exists()
if kind == "resume":
    assert all(Path("clean-" + v + ".end").exists() for v in ("pg18", "pg19"))
if os.getenv("FAIL_ROUTE") == name:
    sys.exit(1)
Path(name + ".end").touch()
"""


class TargetScheduleTest(unittest.TestCase):
    def matrix(self, wave, scale, *options, fail=""):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            for script in ("common.sh", "run-pod-matrix.sh"):
                shutil.copyfile(SCRIPTS / script, root / script)
            (root / "route.py").write_text(RECORDER)
            (root / scale).mkdir()
            (root / scale / "manifest.json").touch()
            env = dict(os.environ, RESULTS_ROOT=tmp, PRODSIM_RUN_ID="trial", FORCE_REBUILD="false",
                       PGGQL_TOOLS_BIN=shutil.which("true"), PGGQL_SIM_BIN=shutil.which("true"),
                       FAIL_ROUTE=fail)
            result = subprocess.run(["bash", "run-pod-matrix.sh", "--pod", "pod-a", "--wave", wave,
                                     "--sources", "csv", "--fixture-root", tmp, "--scale", scale,
                                     "--pg18-dsn", "pg18", "--pg19-dsn", "pg19", *options],
                                    env=env, cwd=root, capture_output=True, text=True, timeout=15)
            self.assertEqual(result.returncode != 0, bool(fail), result.stderr)
            return {suffix: {p.stem for p in root.glob("*." + suffix)}
                    for suffix in ("start", "end", "parallel")}

    def test_default_exclusive_until_route_finishes(self):
        for wave, scale in (("wave1", "tiny"), ("wave1", "p0"), ("wave2", "p1"),
                            ("wave3", "p2"), ("wave4", "p3")):
            with self.subTest(scale=scale):
                marks = self.matrix(wave, scale)
                self.assertFalse(marks["parallel"])
                expected = {"clean-pg18", "clean-pg19"}
                if scale != "tiny":
                    expected.update(("resume-pg18", "resume-pg19"))
                self.assertEqual(marks["end"], expected)

    def test_failure_stops_before_next_target(self):
        marks = self.matrix("wave2", "p1", fail="clean-pg18")
        self.assertEqual(marks["start"], {"clean-pg18"})

    def test_parallel_diagnostic_still_isolates_disruptive_recovery(self):
        for wave, scale in (("wave2", "p1"), ("wave3", "p2"), ("wave4", "p3")):
            with self.subTest(scale=scale):
                marks = self.matrix(wave, scale, "--parallel-targets")
                self.assertEqual(len(marks["end"]), 4)
                self.assertEqual(marks["parallel"], marks["end"] if scale == "p1" else {"clean-pg18", "clean-pg19"})
