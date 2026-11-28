"""Audit real calibration artifacts and reject changed evidence."""

import json
import pathlib
import shutil
import tempfile
import unittest

from verify_calibration import audit, classify, engine_configuration
from summarize_calibration import summarize

FIXTURE = pathlib.Path(__file__).resolve().parent.parent / "docs" / "research" / "results" / "calibration-smoke"


class CalibrationTest(unittest.TestCase):
    def test_native_candidate_configuration_is_part_of_the_pair_identity(self):
        manifest={"mmdb_candidate":True,"baseline_fair_writes":True,"sst_index_bytes":12*1024*1024,"sst_block_bytes":2048,"sst_mapping_bytes":64*1024*1024}
        self.assertEqual(engine_configuration(manifest,"mqlite"),"experimental MMDB WalSync; serializable validation and grouped commits; bounded native SST mapping allowance 67108864 bytes; retained SST index budget 12582912 bytes (inside common engine-cache budget); block size 2048 bytes")
        self.assertEqual(engine_configuration(manifest,"sqlite"),"WAL, synchronous FULL, BEGIN IMMEDIATE, FIFO client writer admission; verified mmap_size=67108864 bytes per connection")
        self.assertEqual(engine_configuration(manifest,"turso"),"local WAL, synchronous FULL, BEGIN IMMEDIATE, FIFO client writer admission; no configurable file-mapping option in pinned SDK")
    def test_capacity_pressure_must_reconcile_the_known_outcomes(self):
        stage = json.loads((FIXTURE / "latency-00-0.json").read_text())
        with (FIXTURE / "latency-samples.jsonl").open() as records:
            record = json.loads(next(records))
        sample = record["sample"]
        def classify_attempt():
            return classify(record, stage, 0, "latency", record["dataset_sha256"])
        sample["measured"]["late"] = 1
        self.assertEqual(classify_attempt(), (0.0, sample["oracle_sha256"], True))
        sample["verified"] = False
        with self.assertRaisesRegex(ValueError, "verified final-state"):
            classify_attempt()
        sample["verified"] = True
        sample["measured"]["failed"] = 1
        sample["measured"]["capacity_failures"] = 1
        sample["measured"]["successes"] -= 1
        sample["measured"]["delta"] -= 1
        sample["actual_sum"] -= 1
        with self.assertRaisesRegex(ValueError, "ordinal witness"):
            classify_attempt()
        sample["noncommits"] = [{"worker": 0, "warmup": [], "measured": [
            {"reason": "failed", "start": 1, "end": 2}]}]
        self.assertEqual(classify_attempt(), (0.0, None, True))
        sample["noncommits"][0]["measured"].append({"reason": "omitted", "start": 1, "end": 3})
        with self.assertRaisesRegex(ValueError, "ordinal span"):
            classify_attempt()
        sample["noncommits"][0]["measured"].pop()
        sample["actual_sum"] += 1
        with self.assertRaisesRegex(ValueError, "acknowledged effect totals"):
            classify_attempt()

    def test_real_recorded_calibration(self):
        report = audit(FIXTURE / "calibrated-subset.json", FIXTURE)
        self.assertTrue(report["verified"])
        self.assertEqual(report["offered_rates"], [1410])

    def test_real_fifo_calibration(self):
        fixture = FIXTURE.parent / "calibration-fair-smoke"
        report = audit(fixture / "calibrated-subset.json", fixture)
        self.assertTrue(report["verified"])
        self.assertEqual(report["offered_rates"], [1185])

    def test_calibration_summary_keeps_all_trials_and_stage_identity(self):
        for fixture in (FIXTURE, FIXTURE.parent / "calibration-fair-smoke"):
            report = summarize(fixture / "calibrated-subset.json", fixture)
            self.assertTrue(report["audit"]["verified"])
            self.assertEqual(report["trial_count"], 6)
            self.assertEqual(report["valid_trials"], 6)
            self.assertNotIn("pass", report)
            stage, = report["latency_stages"]
            self.assertTrue(stage["stage_accepted"])
            self.assertEqual(stage["attempt"], 0)
            self.assertEqual(stage["offered_rate"], report["audit"]["offered_rates"][0])
            for trial in report["trials"]:
                self.assertTrue(trial["stage_accepted"])
                self.assertEqual(trial["scenario_index"], 0)
                if trial["measurement"] == "latency":
                    self.assertEqual(trial["manifest_sha256"], stage["manifest_sha256"])
                    self.assertGreater(trial["p99_ns_of_observed_successes"], 0)

    def test_modified_stage_manifest_is_rejected(self):
        with tempfile.TemporaryDirectory() as temp:
            root = pathlib.Path(temp) / "calibration"
            shutil.copytree(FIXTURE, root)
            stage = root / "latency-00-0.json"
            stage.write_text(stage.read_text() + "\n")
            with self.assertRaisesRegex(ValueError, "unpaired latency"):
                audit(root / "calibrated-subset.json", root)

    def test_modified_registered_rate_is_rejected(self):
        with tempfile.TemporaryDirectory() as temp:
            changed = pathlib.Path(temp) / "changed.json"
            manifest = json.loads((FIXTURE / "calibrated-subset.json").read_text())
            manifest["scenarios"][0]["offered_rate"] = 700.0
            changed.write_text(json.dumps(manifest))
            with self.assertRaisesRegex(ValueError, "configuration digest"):
                audit(changed, FIXTURE)


if __name__ == "__main__":
    unittest.main()
