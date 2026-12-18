# SPDX-License-Identifier: MIT
import copy
import csv
import json
import os
from pathlib import Path
import shutil
import statistics
import subprocess
import tempfile
import unittest
from unittest.mock import patch

import evidence as ev
import ownership
import target_stats


class EvidenceTest(unittest.TestCase):
    def test_p1_full_wave_comparison(self):
        root = Path(__file__).resolve().parents[1] / "results" / "azure-p1-solo-20261218"

        def rows(name):
            with (root / name).open(newline="") as f:
                return list(csv.DictReader(f))

        trials = rows("current-trials.csv") + rows("historical.csv")
        cases = set(ev.matrix("wave2"))
        self.assertEqual(len(trials), 4 * len(cases))
        for label in ("solo1", "solo2", "parallel", "historical"):
            group = [r for r in trials if r["trial"] == label]
            self.assertCountEqual([r["routeId"] for r in group], cases)
            # Infer the schedule from actual intervals, independently of the labels.
            routes = [dict(r, startNs=int(r["startNs"]), endNs=int(r["endNs"]), targetExecution=None)
                      for r in group]
            ev.classify_execution(routes)
            mode = "solo" if label.startswith("solo") else "parallel"
            for r, observed in zip(group, routes):
                self.assertEqual((r["targetExecution"], observed["targetExecution"]), (mode, mode))
                self.assertEqual(r["status"], "PASS")
                self.assertEqual(int(r["committed"]) + int(r["written"]), 5_600_000)
                digest = "gremlin" if r["source"] == "gremlin" else "range"
                self.assertEqual(r["rangeRoot"], ev.ROOTS["p1"][digest])

        for stat in rows("aggregates.csv"):
            if stat["baseline"] not in ("parallel", "historical"):
                continue
            subset = [r for r in trials if stat["source"] in ("all", r["source"])
                      and stat["target"] in ("both", r["target"])
                      and stat["scenario"] in ("all", r["scenario"])]
            before = [r for r in subset if r["trial"] == stat["baseline"]]
            solo = [r for r in subset if r["trial"].startswith("solo")]
            self.assertEqual(len(before), int(stat["cases"]))
            self.assertEqual(len(solo), 2 * len(before))
            for key in ("loadOrResume_s", "writeTotal_s", "verify_s", "loadPSI_pct", "verifyPSI_pct"):
                if stat["baseline"] == "historical" and key.endswith("PSI_pct"):
                    self.assertEqual(stat["before_" + key], "")
                    self.assertEqual(stat["reduction_" + key], "")
                    continue
                a = statistics.mean(float(r[key]) for r in before)
                b = statistics.mean(float(r[key]) for r in solo)
                self.assertAlmostEqual(float(stat["before_" + key]), a, delta=1e-6)
                self.assertAlmostEqual(float(stat["solo_" + key]), b, delta=1e-6)
                self.assertAlmostEqual(float(stat["reduction_" + key]), a - b, delta=1e-6)
                if key.endswith("_s"):
                    self.assertAlmostEqual(float(stat["gain_" + key[:-2] + "_pct"]), 100 * (a - b) / a, delta=1e-6)

    def test_neo4j_zstd_trial_groups(self):
        root = Path(__file__).resolve().parents[1] / "results" / "azure-neo4j526-zstd-20261218"

        def rows(name):
            with (root / name).open(newline="") as f:
                return list(csv.DictReader(f))

        normal = rows("normal.csv")
        self.assertEqual(len(normal), 12)
        # Reconstruct the schedule using only the original receipt timestamps.
        routes = [dict(routeId=r["round"] + r["target"], pod="pod-a", targetExecution=None,
                       startNs=int(r["startNs"]), endNs=int(r["endNs"])) for r in normal]
        ev.classify_execution(routes)
        for route, raw in zip(routes, normal):
            self.assertEqual(route["targetExecution"], raw["mode"])
            self.assertEqual((raw["codec"], raw["status"], raw["root"]), ("zstd", "PASS", ev.ROOTS["p1"]["range"]))

        controls = [r for r in rows("control.csv") if r["mode"] != "warm"]
        self.assertEqual(len(controls), 16)
        for row in controls:
            self.assertEqual(int(row["cpDone"]), int(row["mode"] == "cp"))
        trials = {(r["target"], r["round"]): r for r in normal + controls}
        self.assertEqual(len(trials), 28)
        for stat in rows("statistics.csv"):
            key = stat["measure"]
            values = [float(r[key]) for r in trials.values()
                      if all(r[k] == stat[k] for k in ("target", "mode", "codec")) and r.get(key)]
            self.assertEqual(len(values), int(stat["n"]))
            self.assertAlmostEqual(statistics.mean(values), float(stat["mean"]), delta=1e-6)
            self.assertAlmostEqual(statistics.median(values), float(stat["median"]), delta=1e-6)

        for pair in rows("contrasts.csv"):
            base, change = (trials[pair["target"], pair[k]] for k in ("baseline", "comparison"))
            for key in ("wall_s", "pre_s", "pre_psi_pct", "vacuum.edges_s"):
                self.assertAlmostEqual(float(change[key]) - float(base[key]), float(pair[key]), delta=1e-6)

    def test_neo4j_load_statistics_include_zero_differences(self):
        root = Path(__file__).resolve().parents[1] / "results" / "azure-neo4j526-load-20261218"

        def rows(name):
            with (root / name).open(newline="") as f:
                return list(csv.DictReader(f))

        trials = {(r["target"], r["round"]): r for r in rows("trials.csv")}
        pairs = rows("differences.csv")
        for row in rows("summary.csv"):
            target, metric = row["target"], row["metric"]
            with self.subTest(target=target, metric=metric, factor=row["contrast"]):
                values = []
                for pair in pairs:
                    if (pair["target"], pair["factor"]) != (target, row["contrast"]):
                        continue
                    a, b = (trials[target, pair[k]] for k in ("base", "change"))
                    diff = float(b[metric]) - float(a[metric])
                    self.assertAlmostEqual(float(pair[metric]), diff, delta=2e-6)
                    values.append(diff)
                self.assertEqual(len(values), 4)
                self.assertEqual(int(row["n"]), len(values))
                for key, fn in (("low", min), ("high", max), ("mean", statistics.mean),
                                ("median", statistics.median), ("sampleSD", statistics.stdev)):
                    self.assertAlmostEqual(float(row[key]), fn(values), delta=2e-6)

    def test_phase_totals_and_skips(self):
        names = ("prepare", "edges", *ev.FINAL_PHASES)
        phases = dict.fromkeys(names, 1_500_001)
        r = dict(phaseNs=phases, nodeRows=0, durationMs=16, finalizeMs=13)
        self.assertEqual(ev.phase_times("resume", r)["edges"], 1.500001)
        for stage in ("load", "replay"):
            with self.assertRaisesRegex(ValueError, "phases"):
                ev.phase_times(stage, r)
        for changes in (dict(finalizeMs=12), dict(durationMs=15), dict(nodeRows=1),
                        dict(phaseNs=dict(phases, edges=True))):
            with self.assertRaises(ValueError):
                ev.phase_times("resume", dict(r, **changes))
        self.assertEqual(ev.phase_times("replay", dict(phaseNs={"prepare": 501},
                                                      durationMs=0, finalizeMs=0)), {"prepare": .000501})

    def test_counter_reset_and_restart(self):
        before = dict(databaseOid=4, serverStart="first", settings=dict.fromkeys(target_stats.TRACKING, "on"))
        for group, fields in target_stats.COUNTERS.items():
            before[group] = dict.fromkeys(fields, 2)
            before[group]["stats_reset"] = None
        after = copy.deepcopy(before)
        after["database"]["temp_bytes"] += 1024
        after["checkpointer"]["stats_reset"] = "reset"
        after["wal"]["wal_bytes"] -= 1
        diff = target_stats.deltas(before, after)
        self.assertEqual(diff["database"]["temp_bytes"], 1024)
        self.assertIsNone(diff["checkpointer"])
        self.assertIsNone(diff["wal"])
        after["settings"]["track_io_timing"] = "off"
        diff = target_stats.deltas(before, after)
        self.assertIsNone(diff["relationIO"]["read_time"])
        self.assertIsNone(diff["database"]["blk_write_time"])
        self.assertEqual(diff["walIO"]["write_time"], 0)
        self.assertEqual(diff["relationIO"]["write_bytes"], 0)
        after["serverStart"] = "restarted"
        self.assertTrue(all(x is None for x in target_stats.deltas(before, after).values()))
        with self.assertRaisesRegex(ValueError, "database changed"):
            target_stats.deltas(before, dict(after, databaseOid=5))

    def test_target_execution_uses_whole_routes_within_each_pod(self):
        def row(name, start, end, pod="pod-a", mode=None):
            return dict(routeId=name, pod=pod, startNs=start, endNs=end, targetExecution=mode)

        rows = [row("pg19", 10, 20), row("pg18", 0, 10), row("independent", 0, 40, "pod-b"),
                row("recovery", 19, 30, mode="solo"), row("delayed", 30, 40, mode="parallel")]
        ev.classify_execution(rows)
        self.assertEqual([r["targetExecution"] for r in rows],
                         ["parallel", "solo", "solo", "parallel", "parallel"])
        self.assertEqual([r["overlappingRoutes"] for r in rows],
                         [["recovery"], [], [], ["pg19"], []])

    def test_trial_summary(self):
        a = dict(routeId="test", format=4, targetExecution="solo", revision="rev", platform="local", binaries={},
                 workers=2, batchRows=10, stageMs={"resume": 60},
                 phaseMs={"resume": {"edges": 20, "nodes": 30}},
                 activity={"resume": dict(startNs=0, endNs=500000000, sourceCPU=dict(busyPct=32, pressurePct=6))},
                 postgres={"resume": dict(settings=dict(dict.fromkeys(target_stats.TRACKING, "on"),
                                                         wal_compression="zstd"), settingsChanged=False,
                                          delta={"database": {}})})
        b = copy.deepcopy(a)
        b["phaseMs"]["resume"] = {"edges": 10}
        result = ev.trial_summary([a, b], True)["phaseMs"]["resume"]
        self.assertEqual(result["edges"], dict(count=2, median=15, min=10, max=20))
        self.assertEqual(result["nodes"]["count"], 1)
        parallel = dict(a, targetExecution="parallel")
        self.assertEqual(ev.trial_summary([parallel, parallel], False)["targetExecution"], "parallel")
        with self.assertRaisesRegex(ValueError, "require solo targets"):
            ev.trial_summary([parallel, parallel], True)
        for performance in (True, False):
            with self.assertRaisesRegex(ValueError, "mixed solo and parallel"):
                ev.trial_summary([a, parallel], performance)
        with self.assertRaisesRegex(ValueError, "formats"):
            ev.trial_summary([a, dict(b, format=2)], False)
        for old in (2, 3):
            with self.assertRaisesRegex(ValueError, "v4"):
                ev.trial_summary([dict(a, format=old)] * 2, True)
        with patch.dict(b["activity"]["resume"]["sourceCPU"], pressurePct=None):
            with self.assertRaisesRegex(ValueError, "missing source CPU"):
                ev.trial_summary([a, b], True)
        pg = b["postgres"]["resume"]
        with patch.dict(pg["settings"], wal_compression="pglz"):
            with self.assertRaisesRegex(ValueError, "wal_compression=zstd"):
                ev.trial_summary([a, b], True)
        pg["settings"]["track_wal_io_timing"] = "off"
        with self.assertRaisesRegex(ValueError, "disabled PostgreSQL tracking"):
            ev.trial_summary([b, b], True)
        pg["settings"]["track_wal_io_timing"] = "on"
        pg["settings"]["work_mem"] = "8MB"
        with self.assertRaisesRegex(ValueError, "different PostgreSQL settings"):
            ev.trial_summary([a, b], True)
        pg["delta"]["database"] = None
        with self.assertRaisesRegex(ValueError, "counters reset"):
            ev.trial_summary([b, b], True)

    def test_matrix(self):
        self.assertEqual([len(set(ev.matrix(w))) for w in ev.SCALES], [9, 42, 28, 28, 28])
        self.assertEqual(sum("-fault-" in x for w in list(ev.SCALES)[1:] for x in ev.matrix(w)), 56)
        self.assertEqual(sum("+" in x for x in ev.matrix("wave4")), 14)
        for scale in ev.ROOTS.values():
            self.assertNotEqual(scale["range"], scale["gremlin"])

    def test_one_invalid_receipt_cannot_pass(self):
        with tempfile.TemporaryDirectory() as d:
            name = next(ev.matrix("wave4"))
            ev.save(Path(d) / (name + "-receipt.json"),
                    dict(status="PASS", targetNodes=0, targetEdges=0, actualRoot="0"*64))
            with self.assertRaisesRegex(ValueError, "matrix missing"):
                ev.collect(Path(d), "wave4", "trial")

    def test_reject_stale_reboot_and_missing_driver(self):
        import route
        with tempfile.TemporaryDirectory() as tmp, patch("route.boot", return_value="boot"):
            d = Path(tmp)
            ev.save(d / "pending.json", {"receipt": {"jobId": "job"}, "proof": {"beforeBoot": "boot"}})
            with self.assertRaisesRegex(ValueError, "no reboot"):
                route.finish_reboot(d, "job")
            with patch.dict(os.environ, {}, clear=True):
                for event in ("F2", "F3", "F4"):
                    with self.assertRaisesRegex(ValueError, "driver required"):
                        route.interrupt(d, dict(jobId="job", scale="p2", planHash="hash"), "load", [],
                                        event, 0, {})

    def test_reboot_samples_target_after_recovery(self):
        import route
        with tempfile.TemporaryDirectory() as tmp, patch("route.boot", return_value="new"), \
                patch("route.checkpoint", return_value=[160, 260]), \
                patch("route.snapshot", return_value=dict(point="after")) as sample:
            d = Path(tmp)
            ev.save(d / "pending.json", dict(receipt=dict(jobId="job", stages=[]),
                                            proof=dict(beforeBoot="old"), startNs=1, partial={}))
            rec = route.finish_reboot(d, "job")
            sample.assert_called_once_with(route.sql, rec, "F4", "after")
            self.assertEqual(ev.read(d / "F4-pg-after.json"), dict(point="after"))
            self.assertEqual(rec["stages"][0]["stage"], "F4")
            self.assertEqual(ev.read(d / "F4.json")["afterBoot"], "new")

    @patch("ownership.az")
    def test_unowned_group_stops_all_deletions(self, az):
        tags = dict(project="pggql-tools", purpose="production-simulation", autoDelete="true",
                    ownerId="owner", runId="trial")
        def doc(name):
            return dict(name=name, id="/subscriptions/s/resourceGroups/" + name, subscription="s", tags=tags)
        a, b = doc("a"), doc("b")
        az.side_effect = [True, a, True, dict(b, tags=dict(tags, runId="someone-else"))]
        with self.assertRaisesRegex(ValueError, "tag mismatch"):
            ownership.teardown([a, b], "trial", "s", 0, 1)
        self.assertFalse(any(c.args[:2] == ("group", "delete") for c in az.call_args_list))

    @patch("ownership.az")
    def test_group_disappears_between_exists_and_show(self, az):
        # ARM finished deleting the group during the final inventory poll.
        doc = dict(name="a")
        missing = subprocess.CalledProcessError(3, "az group show")
        az.side_effect = [True, missing, False]
        self.assertFalse(ownership.existing(doc, "run", "s"))
        self.assertEqual(az.call_args_list[-1], az.call_args_list[0])
        for status, responses in [(3, [True]), (3, [None]), (1, [False])]:
            az.side_effect = [True, subprocess.CalledProcessError(status, "az group show"), *responses]
            with self.assertRaises(subprocess.CalledProcessError):
                ownership.existing(doc, "run", "s")

    @patch("ownership.az")
    def test_inventory_errors_never_mean_zero(self, az):
        az.side_effect = [False, False, False, subprocess.CalledProcessError(1, "az")]
        with self.assertRaises(subprocess.CalledProcessError):
            ownership.teardown([dict(name="a")], "run", "s", 0, 1)


@unittest.skipUnless(os.getenv("PRODSIM_TEST_WAVE"), "requires fresh local evidence")
class ArtifactTest(unittest.TestCase):
    def test_corruption(self):
        folder = Path(os.environ["PRODSIM_TEST_WAVE"])
        run, wave = folder.parent.name, folder.name
        paths = sorted(folder.glob("*-receipt.json"))
        self.assertTrue(paths)
        for path in paths:
            rec = ev.read(path)
            self.assertEqual(rec.pop("receiptSHA256"), ev.checksum(rec))
            name = rec["routeId"]
            with self.subTest(route=name), tempfile.TemporaryDirectory() as tmp:
                d = Path(tmp) / name
                shutil.copytree(folder / name, d)
                row = ev.validate(d, run, wave, rec)
                self.assertGreater(row["phaseMs"]["verify"]["targetEdges"], 0)
                self.assertIn("edge_map", row["postgres"]["verify"]["tables"])
                if rec["format"] == 4:
                    self.assertEqual(set(row["activity"]), set(row["postgres"]))
                    for stage in row["activity"]:
                        self.assertEqual(row["postgres"][stage]["settings"]["wal_compression"], "zstd")
                    f = d / "verify-activity.jsonl"
                    original = f.read_bytes()
                    f.write_bytes(b"".join(original.splitlines(keepends=True)[:-1]))
                    with self.assertRaisesRegex(ValueError, "file hash"):
                        ev.validate(d, run, wave, rec)
                    forged = copy.deepcopy(rec)
                    forged["files"][f.name] = ev.file_sha(f)
                    with self.assertRaisesRegex(ValueError, "incomplete activity"):
                        ev.validate(d, run, wave, forged)
                    f.write_bytes(original)
                with self.assertRaises(ValueError):
                    ev.validate(d, "another-run", wave, rec)
                bad = copy.deepcopy(rec)
                bad["stages"][1]["startNs"] = rec["endNs"]
                with self.assertRaises(ValueError):
                    ev.validate(d, run, wave, bad)
                cases = [("verify", "tier1", "targetNodes", 0), ("verify", "tier1", "duplicateEdges", None),
                         ("verify", "phaseNs", "targetEdges", None),
                         ("verify-pg-before", "wal", "wal_bytes", -1),
                         ("verify-pg-before", "settings", "server_version_num", "170000"),
                         ("verify-pg-after", "tables", "edge_map", None),
                         ("verify-pg-after", None, "sampleNs", rec["endNs"] + 1),
                         ("verify", None, "storageSchema", "foreign"),
                         ("rangedigest", None, "actualRoot", "0"*64), ("publish", None, "jobId", "wrong"),
                         ("plan", None, "createdAt", "2020-01-01T00:00:00Z")]
                if rec["format"] == 4:
                    cases += [("verify-pg-after", "settings", "wal_compression", "pglz")]
                if rec["scenario"] == "F1":
                    cases += [("F1", None, "exit", 0), ("F1", None, "committed", [160,400]),
                              ("F1-pg-before", None, "sampleNs", 0),
                              ("resume-pg-after", None, "stage", "load"),
                              ("resume", "phaseNs", "analyzeEdgeMap", 0),
                              ("resume", None, "command", "load"), ("resume", None, "edgeRows", 0)]
                elif not rec["scenario"]:
                    cases += [("load", None, "nodeRows", 0), ("load", None, "durationMs", 99999999),
                              ("load", "phaseNs", "analyzeEdgeMap", 999999999999999),
                              ("load-pg-after", None, "jobId", "wrong"),
                              ("replay", "phaseNs", "edges", 1)]
                for stage, tier, field, value in cases:
                    f = d / (stage + ".json")
                    original = f.read_bytes()
                    doc = json.loads(original)
                    obj = doc[tier] if tier else doc
                    if value is None:
                        del obj[field]
                    else:
                        obj[field] = value
                    f.write_text(json.dumps(doc))
                    with self.assertRaisesRegex(ValueError, "file hash"):
                        ev.validate(d, run, wave, rec)
                    forged = copy.deepcopy(rec)
                    forged["files"][f.name] = ev.sha(f.read_bytes())
                    with self.assertRaises((KeyError, ValueError), msg=field):
                        ev.validate(d, run, wave, forged)
                    f.write_bytes(original)
                (d / "status.json").unlink()
                with self.assertRaisesRegex(ValueError, "artifact list mismatch"):
                    ev.validate(d, run, wave, rec)


if __name__ == "__main__":
    unittest.main()
