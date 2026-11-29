import tempfile
import unittest
from pathlib import Path

from audit_trial_set import verify_recovery_input
from vm_trials import dump, fresh_recovery_image, sha


class RecoveryImages(unittest.TestCase):
    def test_each_boot_starts_from_the_preserved_cut(self):
        with tempfile.TemporaryDirectory() as temp:
            case = Path(temp) / "prepared-1"
            case.mkdir()
            cut = case / "disk.raw"
            cut.write_bytes(b"durable at cut")
            result = {"cut_image_sha256": sha(cut), "recovery_mode": "independent-cut-copies-v1"}
            first = None
            for attempt in (1, 2):
                opening = case / f"open{attempt}"
                opening.mkdir()
                image = fresh_recovery_image(cut, opening, result["cut_image_sha256"])
                self.assertEqual(image.read_bytes(), b"durable at cut")
                args = opening / "export.argv.json"
                dump(args, ["qemu-system-x86_64", "-drive", f"file={image},format=raw"])
                verify_recovery_input(result, opening)
                image.write_bytes(b"modified by the recovery boot")
                if first is None:
                    first = image
                else:
                    args.unlink()
                    dump(args, ["qemu-system-x86_64", "-drive", f"file={first},format=raw"])
                    with self.assertRaises(ValueError):
                        verify_recovery_input(result, opening)
            self.assertEqual(cut.read_bytes(), b"durable at cut")
