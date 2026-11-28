"""Exercise release-gate boundaries with synthetic paired data."""

import hashlib
import itertools
import json
import pathlib
import tempfile
import unittest

import score


class GateTest(unittest.TestCase):
    def run_case(self, change=None, invalid=False, diagnostic=False):
        with tempfile.TemporaryDirectory() as tmp:
            directory = pathlib.Path(tmp)
            scenarios = [
                {
                    "family": family,
                    "connections": connections,
                    "workset": workset,
                    "offered_rate": 5.0,
                    "minimum_requests": 5,
                }
                for family, connections, workset in itertools.product(
                    score.FAMILIES, (1, 2, 4, 8, 16), ("resident", "large")
                )
            ]
            environment = {
                "platform": "test-platform",
                "kernel": "test-kernel",
                "cpu": "test-cpu",
                "filesystem": "test-filesystem",
                "sqlite": "synthetic",
                "turso": "synthetic",
                "revision": "test-revision",
                "worktree_state": "",
                "build_revision": "test-revision",
                "build_tree_state": "clean",
                "build_profile": "release",
                "build_configuration": "synthetic-configuration",
                "binary_sha256": "7" * 64,
                "registered_manifest": True,
            }
            platform_fields = [environment[name] for name in ("platform", "kernel", "cpu", "filesystem", "build_configuration", "sqlite", "turso")]
            fingerprint = hashlib.sha256(json.dumps(platform_fields, separators=(",", ":"), ensure_ascii=False).encode()).hexdigest()
            manifest = {
                "storage_engine": "mmdb",
                "purpose": "diagnostic" if diagnostic else "release",
                "seed": 20261127,
                "rounds": 2,
                "measure_seconds": 1.0,
                "warmup_seconds": 0.0,
                "scenarios": scenarios,
                "calibration": {
                    "template_sha256": "0" * 64,
                    "throughput_manifest_sha256": "1" * 64,
                    "throughput_samples_sha256": "2" * 64,
                    "latency_samples_sha256": "3" * 64,
                    "registered_config_sha256": "4" * 64,
                    "environment_sha256": "5" * 64,
                    "platform_fingerprint": fingerprint,
                    "accepted_latency_manifests": ["6" * 64] * len(scenarios),
                    "source_revision": "calibration-revision",
                    "latency_attempts": len(scenarios),
                },
            }
            content = json.dumps(manifest).encode()
            (directory / "manifest.json").write_bytes(content)
            digest = hashlib.sha256(content).hexdigest()
            (directory / "environment.json").write_text(json.dumps(environment))

            def counts(n, latency):
                return {
                    "requests": n,
                    "successes": n,
                    "failed": 0,
                    "late": 0,
                    "unknown": 0,
                    "omitted": 0,
                    "attempts": n,
                    "retries": 0,
                    "latency_ns": latency,
                }

            with (directory / "samples.jsonl").open("w") as writer:
                for rnd, i, mode, engine in itertools.product(
                    range(2), range(len(scenarios)), score.MODES, score.ENGINES
                ):
                    if mode == "throughput":
                        n = 120 if engine == "mqlite" else 100
                        wall = 1_000_000_000
                        latency = []
                    else:
                        n = 5
                        wall = 1_000_000_000
                        latency = [100 if engine == "mqlite" else 120] * n
                    record = {
                        "manifest_sha256": digest,
                        "dataset_sha256": "synthetic-dataset",
                        "round": rnd,
                        "seed": (((20261127 + rnd) * 0x9E3779B97F4A7C15) & ((1 << 64) - 1)) ^ i,
                        "scenario": scenarios[i],
                        "engine": engine,
                        "measurement": mode,
                        "baseline_configuration": {
                            "mqlite": "MMDB WalSync; serializable validation and grouped commits",
                            "sqlite": "WAL, synchronous FULL, BEGIN IMMEDIATE",
                            "turso": "local WAL, synchronous FULL, BEGIN IMMEDIATE",
                        }[engine],
                        "file_peak_bytes": 4096,
                        "final_file_bytes": 4096,
                        "error": None,
                        "sample": {
                            "verified": True,
                            "oracle_sha256": "0" * 64,
                            "wall_ns": wall,
                            "writer_metrics": {
                                "admitted":0,"rejected":0,"cancelled":0,
                                "admitted_wait_histogram":[],"rejected_wait_histogram":[],"cancelled_wait_histogram":[],"hold_histogram":[],"commit_histogram":[],
                            },
                            "maintenance_at_end": {},
                            "maintenance_after_checkpoint": {},
                            "maintenance_after_drain": {},
                            "worker_disconnect_ns": 0,
                            "warmup": counts(0, []),
                            "measured": counts(n, latency),
                        },
                    }
                    if change:
                        change(i, record)
                    if invalid and (rnd, i, mode, engine) == (1, 59, "latency", "sqlite"):
                        continue
                    writer.write(json.dumps(record) + "\n")
            return score.score(directory)

    def test_wins_both_complete_baselines(self):
        self.assertTrue(self.run_case()["pass"])

    def test_win_only_one_baseline_fails(self):
        def change(_, record):
            if record["engine"] == "turso" and record["measurement"] == "latency":
                record["sample"]["measured"]["latency_ns"] = [90] * 5
        self.assertFalse(self.run_case(change)["pass"])

    def test_small_regression_allowed_but_large_regression_fails(self):
        def change(i, record):
            if record["engine"] == "mqlite" and record["measurement"] == "latency" and i == 0:
                record["sample"]["measured"]["latency_ns"] = [123] * 5
        self.assertTrue(self.run_case(change)["pass"])

        def large(i, record):
            if record["engine"] == "mqlite" and record["measurement"] == "latency" and i == 0:
                record["sample"]["measured"]["latency_ns"] = [130] * 5
        self.assertFalse(self.run_case(large)["pass"])

    def test_too_many_small_regressions_fail(self):
        def change(i, record):
            if record["engine"] == "mqlite" and record["measurement"] == "latency" and i < 13:
                record["sample"]["measured"]["latency_ns"] = [123] * 5
        self.assertFalse(self.run_case(change)["pass"])

    def test_missing_sample_fails(self):
        with self.assertRaisesRegex(ValueError, "incomplete"):
            self.run_case(invalid=True)

    def test_late_results_cannot_be_dropped(self):
        def change(i, record):
            if i == 0 and record["engine"] == "mqlite":
                record["sample"]["measured"]["late"] = 1
        with self.assertRaisesRegex(ValueError, "unsuccessful"):
            self.run_case(change)

    def test_exact_histogram_produces_nearest_rank(self):
        def change(_, record):
            if record["measurement"] == "latency":
                measured = record["sample"]["measured"]
                latency = measured.pop("latency_ns")[0]
                measured["latency_histogram"] = [[latency - 1, 4], [latency, 1]]
        report = self.run_case(change)
        self.assertTrue(report["pass"])
        cell = next(c for c in report["baselines"]["sqlite"]["cells"] if c["metric"] == "latency")
        self.assertAlmostEqual(cell["absolute_geometric_means"]["mqlite"], 100)
        self.assertAlmostEqual(cell["absolute_geometric_means"]["sqlite"], 120)

    def test_histogram_and_open_loop_oracle_must_reconcile(self):
        def incomplete(_, record):
            if record["measurement"] == "latency":
                record["sample"]["measured"]["latency_histogram"] = [[100, 4]]
        with self.assertRaisesRegex(ValueError, "observations missing"):
            self.run_case(incomplete)

        def different(_, record):
            if record["measurement"] == "latency" and record["engine"] == "sqlite":
                record["sample"]["oracle_sha256"] = "1" * 64
        with self.assertRaisesRegex(ValueError, "different data"):
            self.run_case(different)

    def test_diagnostics_are_not_formal_acceptance(self):
        with self.assertRaisesRegex(ValueError, "release"):
            self.run_case(diagnostic=True)

    def test_seed_cannot_be_changed_for_all_engines_in_a_pair(self):
        def change(i, record):
            if i == 0:
                record["seed"] ^= 1
        with self.assertRaisesRegex(ValueError, "registered round seed"):
            self.run_case(change)

    def test_copy_and_sync_time_is_reported_separately_from_prewarm(self):
        def set_durations(_, record):
            record["seed_copy_ns"] = 110 + 2 * record["round"]
            record["prewarm_ns"] = 4
        report = self.run_case(set_durations)
        for cell in report["resource_diagnostics"]:
            self.assertEqual(cell["resources"]["seed_copy_ns"], {"max": 112, "median": 111, "observations": 2})
            self.assertEqual(cell["resources"]["prewarm_ns"], {"max": 4, "median": 4, "observations": 2})

    def test_writer_histogram_counts_and_quantile_bounds_are_reported(self):
        def change(_, record):
            if record["engine"] == "mqlite":
                writer = record["sample"]["writer_metrics"]
                writer.update(admitted=10, rejected=1, admitted_wait_histogram=[[7,9],[31,1]], rejected_wait_histogram=[[63,1]], hold_histogram=[[127,10]], commit_histogram=[[63,10]])
        report=self.run_case(change)
        cell=next(c for c in report["resource_diagnostics"] if c["engine"]=="mqlite")
        timing=cell["writer_duration_upper_bounds_ns"]["admitted_wait_histogram"]
        self.assertEqual(timing,{"count":20,"p50":7,"p95":31,"p99":31})
        def invalid(_, record):
            if record["engine"]=="mqlite":record["sample"]["writer_metrics"]["admitted"]=1
        with self.assertRaisesRegex(ValueError,"timing count mismatch"):
            self.run_case(invalid)


if __name__ == "__main__":
    unittest.main()
