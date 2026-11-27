"""Audit real calibration artifacts and reject changed evidence."""

import json
import pathlib
import shutil
import tempfile
import unittest

from verify_calibration import audit

FIXTURE = pathlib.Path(__file__).resolve().parent.parent / "docs" / "research" / "results" / "calibration-smoke"


class CalibrationTest(unittest.TestCase):
    def test_real_recorded_calibration(self):
        report = audit(FIXTURE / "calibrated-subset.json", FIXTURE)
        self.assertTrue(report["verified"])
        self.assertEqual(report["offered_rates"], [1410])

    def test_real_fifo_calibration(self):
        fixture = FIXTURE.parent / "calibration-fair-smoke"
        report = audit(fixture / "calibrated-subset.json", fixture)
        self.assertTrue(report["verified"])
        self.assertEqual(report["offered_rates"], [1185])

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
