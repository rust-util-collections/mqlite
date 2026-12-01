import json
import shutil
import subprocess
import tempfile
import unittest
from pathlib import Path
from unittest import mock

from audit_trial_set import verify_recovery_input
import profile_reopens
from vm_trials import copy_image, dump, fresh_recovery_image, sha


class TimingGuest:
    """Stand-in for a booted timing guest; it reports the export header."""

    def __init__(self, stack, root, out, mode, run, rev, disk):
        self.case = out.parent

    def read(self):
        header = json.loads(
            (self.case / "open1/export.jsonl").read_text().splitlines()[0]
        )
        record = {
            key: header[key]
            for key in ("run", "revision", "tables", "rows", "indexes", "unique")
        }
        record.update(kind="timing", open_ns=1000, integrity_ns=2000)
        return json.dumps(record)

    def expect(self, line):
        pass

    def wait(self):
        pass


def prepare_profiling_cases(root):
    revision = "a" * 40
    for number in (1, 2, 3):
        for phase in ("prepared", "preflush", "withheld", "confirmed"):
            case = root / f"{phase}-{number}"
            case.mkdir()
            disk = case / "disk.raw"
            disk.write_bytes(f"{phase}-{number} cut image".encode())
            run = f"run-{phase}-{number}"
            dump(
                case / "result.json",
                {
                    "run": run,
                    "revision": revision,
                    "phase": phase,
                    "round": number,
                    "cut_image_sha256": sha(disk),
                },
            )
            opening = case / "open1"
            opening.mkdir()
            header = {
                "kind": "export",
                "run": run,
                "revision": revision,
                "tables": 2,
                "rows": 12,
                "indexes": 1,
                "unique": [0, 0],
            }
            (opening / "export.jsonl").write_text(json.dumps(header) + "\n")


class RecoveryImages(unittest.TestCase):
    def test_image_copy_falls_back_when_sparse_copy_is_unavailable(self):
        with tempfile.TemporaryDirectory() as temp:
            source = Path(temp) / "source.raw"
            target = Path(temp) / "target.raw"
            source.write_bytes(b"image bytes")
            with mock.patch(
                "vm_trials.subprocess.run",
                return_value=subprocess.CompletedProcess([], 1),
            ):
                copy_image(source, target)
            self.assertEqual(target.read_bytes(), b"image bytes")
            target.unlink()
            with mock.patch("vm_trials.subprocess.run", side_effect=FileNotFoundError):
                copy_image(source, target)
            self.assertEqual(target.read_bytes(), b"image bytes")
            self.assertEqual(source.read_bytes(), b"image bytes")

    def test_failed_portable_copy_removes_the_partial_destination(self):
        with tempfile.TemporaryDirectory() as temp:
            source = Path(temp) / "source.raw"
            target = Path(temp) / "target.raw"
            source.write_bytes(b"durable image bytes")

            def copy_then_fail(src, dst):
                Path(dst).write_bytes(b"partial image")
                raise OSError(28, "No space left on device")

            with (
                mock.patch(
                    "vm_trials.subprocess.run",
                    return_value=subprocess.CompletedProcess([], 1),
                ),
                mock.patch("vm_trials.shutil.copyfile", side_effect=copy_then_fail),
            ):
                with self.assertRaises(OSError) as raised:
                    copy_image(source, target)
            self.assertEqual(raised.exception.errno, 28)
            self.assertFalse(target.exists())
            self.assertEqual(source.read_bytes(), b"durable image bytes")

            copy_image(source, target)
            self.assertEqual(target.read_bytes(), b"durable image bytes")
            self.assertEqual(source.read_bytes(), b"durable image bytes")

    def test_interrupted_sparse_copy_removes_partial_destination_and_propagates(self):
        with tempfile.TemporaryDirectory() as temp:
            source = Path(temp) / "source.raw"
            target = Path(temp) / "target.raw"
            source.write_bytes(b"durable image bytes")

            def interrupt(command, **kwargs):
                Path(command[-1]).write_bytes(b"partial sparse image")
                raise KeyboardInterrupt

            with mock.patch("vm_trials.subprocess.run", side_effect=interrupt):
                with self.assertRaises(KeyboardInterrupt):
                    copy_image(source, target)
            self.assertFalse(target.exists())
            self.assertEqual(source.read_bytes(), b"durable image bytes")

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


class ProfilingEntryPoint(unittest.TestCase):
    def test_profiling_resumes_after_portable_copy_failure(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            prepare_profiling_cases(root)
            real_copyfile = shutil.copyfile

            def copy_then_fail(source, target):
                target = Path(target)
                if target.parent.name != "preflush-1":
                    real_copyfile(source, target)
                    return
                target.write_bytes(b"partial image")
                raise OSError(28, "No space left on device")

            with (
                mock.patch("profile_reopens.Guest", TimingGuest),
                mock.patch(
                    "vm_trials.subprocess.run",
                    return_value=subprocess.CompletedProcess([], 1),
                ),
                mock.patch("vm_trials.shutil.copyfile", side_effect=copy_then_fail),
            ):
                with self.assertRaises(OSError) as raised:
                    profile_reopens.profile(root)
            self.assertEqual(raised.exception.errno, 28)

            prepared = root / "prepared-1"
            self.assertTrue((prepared / "profile/timing.json").is_file())
            self.assertFalse((root / "preflush-1/profile.raw").exists())
            self.assertFalse((root / "preflush-1/profile").exists())
            preserved = {
                path: path.read_bytes()
                for path in (
                    prepared / "disk.raw",
                    prepared / "profile.raw",
                    prepared / "profile/timing.json",
                    root / "preflush-1/disk.raw",
                )
            }

            with mock.patch("profile_reopens.Guest", TimingGuest):
                profile_reopens.profile(root)
            for path, data in preserved.items():
                self.assertEqual(path.read_bytes(), data, path)
            timing = json.loads((root / "preflush-1/profile/timing.json").read_text())
            self.assertEqual((timing["phase"], timing["round"]), ("preflush", 1))
            self.assertEqual(timing["run"], "run-preflush-1")
            self.assertTrue((root / "confirmed-3/profile/timing.json").is_file())

    def test_profiling_resumes_after_interrupted_sparse_copy(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            prepare_profiling_cases(root)

            def interrupt(command, **kwargs):
                target = Path(command[-1])
                if target.parent.name == "preflush-1":
                    target.write_bytes(b"partial")
                    raise KeyboardInterrupt
                return subprocess.CompletedProcess(command, 1)

            with mock.patch("profile_reopens.Guest", TimingGuest):
                with mock.patch("vm_trials.subprocess.run", side_effect=interrupt):
                    with self.assertRaises(KeyboardInterrupt):
                        profile_reopens.profile(root)
                self.assertFalse((root / "preflush-1/profile.raw").exists())
                profile_reopens.profile(root)
            self.assertTrue((root / "preflush-1/profile/timing.json").is_file())
            self.assertTrue((root / "confirmed-3/profile/timing.json").is_file())

    def test_profiling_rejects_dangling_symlink_without_replacing_it(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            prepare_profiling_cases(root)
            case = root / "prepared-1"
            artifact = case / "profile.raw"
            artifact.symlink_to("missing-profile.raw")
            with (
                mock.patch("profile_reopens.Guest", TimingGuest),
                mock.patch(
                    "vm_trials.subprocess.run",
                    return_value=subprocess.CompletedProcess([], 1),
                ),
            ):
                with self.assertRaises(ValueError):
                    profile_reopens.profile(root)
            self.assertTrue(artifact.is_symlink())
            self.assertEqual(artifact.readlink(), Path("missing-profile.raw"))
            self.assertFalse((case / "profile").exists())
