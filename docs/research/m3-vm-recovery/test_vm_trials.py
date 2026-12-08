import gzip
import hashlib
import io
import json
import os
import shutil
import stat
import subprocess
import tarfile
import tempfile
import unittest
from collections import Counter
from pathlib import Path
from unittest import mock

import audit_trial_set
from audit_trial_set import verify_recovery_input
import m3_receipts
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


def write_trial_archive(results, receipt_revision, metadata_revision):
    archive_src = results / "_src"
    archive_src.mkdir()
    summary_cases = []
    timing_records = []
    totals = Counter()
    run_index = 0
    for phase in audit_trial_set.PHASES:
        for number in (1, 2, 3):
            run_index += 1
            run = f"{run_index:032x}"
            case = archive_src / f"{phase}-{number}"
            case.mkdir()
            n_confirmed = 8 + number
            last = 10 + number
            commands = []
            for rid in range(1, n_confirmed + 1):
                commands.append(f"attempt {run} {rid}")
                commands.append(f"confirmed {run} {rid}")
            commands.append(f"attempt {run} {n_confirmed + 1}")
            commands.append(f"rejected {run} {n_confirmed + 1}")
            commands.append(f"attempt {run} {last}")
            if phase == "confirmed":
                commands.append(f"confirmed {run} {last}")
            else:
                commands.append(f"unknown {run} {last}")
            commands.append(f"seal {run}")
            journal = case / "controller.jsonl"
            m3_receipts.capture(journal, receipt_revision, commands, io.StringIO(), run=run)

            present_ids = list(range(1, n_confirmed + 1))
            if phase in ("withheld", "confirmed"):
                present_ids.append(last)
            count = len(present_ids)
            header = {
                "kind": "snapshot",
                "version": 1,
                "run": run,
                "revision": receipt_revision,
                "tables": 3,
                "rows": 1 + count * 2,
                "indexes": count * 2,
                "unique": count,
            }
            export_lines = [header]
            for rid in present_ids:
                export_lines.append({"kind": "task", "key": rid * 2, "state": f"task-{run}-{rid}"})
            for rid in present_ids:
                export_lines.append({"kind": "claim", "key": rid * 2 + 1, "task": rid * 2})
            export_lines.append({"kind": "end"})
            export_bytes = b"".join(m3_receipts.encode(obj) for obj in export_lines)

            cut_sha = f"{run_index:064x}"
            nbd = {
                "state": "disconnected",
                "counters": {"fsyncs": 4, "invalid": 0, "rejected_full": 0},
                "dropped_dirty_sectors": 2 if phase == "preflush" else 0,
                "samples": (
                    [{"volatile_sha256": "1" * 64, "backing_sha256": "2" * 64}]
                    if phase == "preflush"
                    else []
                ),
            }
            dump(case / "nbd.json", nbd)
            if phase == "preflush":
                dump(case / "barrier.json", {"state": "barrier", "dirty_sectors": 2})
            (case / "events.jsonl").write_text(
                "\n".join(
                    json.dumps(event)
                    for event in (
                        {"kind": "cut_begin", "run": run, "phase": phase},
                        {"kind": "guest_stopped", "signal": 9},
                        {"kind": "recovered", "reopen": 1},
                        {"kind": "recovered", "reopen": 2},
                    )
                )
                + "\n"
            )
            reports = []
            for attempt in (1, 2):
                opening = case / f"open{attempt}"
                opening.mkdir()
                export_path = opening / "export.jsonl"
                export_path.write_bytes(export_bytes)
                report = m3_receipts.verify(journal, export_path)
                dump(opening / "verification.json", report)
                reports.append(report)
            dump(
                case / "result.json",
                {
                    "run": run,
                    "revision": metadata_revision,
                    "phase": phase,
                    "round": number,
                    "host_power_removed": False,
                    "cut_image_sha256": cut_sha,
                    "verification": reports[0],
                    "nbd": nbd,
                },
            )
            summary_cases.append(
                {
                    "run": run,
                    "phase": phase,
                    "round": number,
                    "cut_image_sha256": cut_sha,
                    "journal_sha256": reports[0]["journal_sha256"],
                    "export_sha256": reports[0]["snapshot_sha256"],
                }
            )
            timing_records.append(
                {
                    "run": run,
                    "revision": metadata_revision,
                    "cut_image_sha256": cut_sha,
                    "open_ns": 1000,
                    "integrity_ns": 2000,
                    "tables": header["tables"],
                    "rows": header["rows"],
                    "indexes": header["indexes"],
                    "unique": header["unique"],
                }
            )
            totals.update(
                {
                    k: reports[0][k]
                    for k in ("attempts", "confirmed", "rejected", "unknown_present", "unknown_absent")
                }
            )
            totals.update(
                guest_cuts=1, reopens=2, discarded_sectors=nbd["dropped_dirty_sectors"]
            )
    archive = results / "records.tar.gz"
    with tarfile.open(archive, "w:gz") as tar:
        for path in sorted(archive_src.rglob("*")):
            if path.is_file():
                tar.add(path, arcname=path.relative_to(archive_src))
    dump(results / "reopen-timing.json", {"records": timing_records})
    dump(
        results / "summary.json",
        {
            "source_revision": metadata_revision,
            "archive_sha256": audit_trial_set.digest(archive),
            "physical_power_cut": False,
            "cases": summary_cases,
            "totals": dict(totals),
        },
    )


class ArchiveAudit(unittest.TestCase):
    @unittest.skipUnless(
        hasattr(hashlib, "file_digest"), "audit_trial_set requires Python 3.11+"
    )
    def test_audit_rejects_receipts_from_a_different_revision(self):
        rev_a = "a" * 40
        rev_b = "b" * 40
        with tempfile.TemporaryDirectory() as temp:
            matching = Path(temp) / "matching"
            matching.mkdir()
            write_trial_archive(matching, rev_a, rev_a)
            report = audit_trial_set.audit(matching)
            self.assertTrue(report["verified"])

            mismatched = Path(temp) / "mismatched"
            mismatched.mkdir()
            write_trial_archive(mismatched, rev_a, rev_b)
            with self.assertRaises(ValueError):
                audit_trial_set.audit(mismatched)


class InitrdBuild(unittest.TestCase):
    def _prepare_fixture(self, workdir, cpio_script):
        script = Path(__file__).resolve().parent / "build-initrd.sh"
        shutil.copyfile(script, workdir / "build-initrd.sh")
        (workdir / "kernel").write_bytes(b"kernel")
        (workdir / "busybox").write_bytes(b"busybox")
        (workdir / "init").write_bytes(b"#!/bin/sh\n")
        (workdir / "probe").write_bytes(b"probe")
        (workdir / "lib64").mkdir()
        (workdir / "lib64/libc.so").write_bytes(b"libc")
        (workdir / "guest.cpio.gz").write_bytes(gzip.compress(b"previous-archive"))
        (workdir / "guest-assets.sha256").write_text("previous-hashes\n")

        stub_bin = workdir / "bin"
        stub_bin.mkdir()
        cpio_path = stub_bin / "cpio"
        cpio_path.write_text(cpio_script)
        cpio_path.chmod(cpio_path.stat().st_mode | stat.S_IXUSR)

        sha_path = stub_bin / "sha256sum"
        sha_path.write_text(
            "#!/bin/sh\n"
            "for f in \"$@\"; do\n"
            "  printf 'stubhash  %s\\n' \"$f\"\n"
            "done\n"
        )
        sha_path.chmod(sha_path.stat().st_mode | stat.S_IXUSR)
        env = os.environ.copy()
        env["PATH"] = f"{stub_bin}:{env.get('PATH', '')}"
        return env

    def test_failed_cpio_preserves_previous_image_and_hashes(self):
        with tempfile.TemporaryDirectory() as temp:
            workdir = Path(temp)
            env = self._prepare_fixture(workdir, "#!/bin/sh\nexit 1\n")
            prev_image = (workdir / "guest.cpio.gz").read_bytes()
            prev_hashes = (workdir / "guest-assets.sha256").read_text()

            proc = subprocess.run(
                ["sh", "build-initrd.sh"],
                cwd=workdir,
                env=env,
                capture_output=True,
                text=True,
            )
            self.assertNotEqual(proc.returncode, 0)
            self.assertEqual((workdir / "guest.cpio.gz").read_bytes(), prev_image)
            self.assertEqual((workdir / "guest-assets.sha256").read_text(), prev_hashes)
            self.assertEqual(list(workdir.glob("*.tmp")), [])

    def test_successful_cpio_replaces_image_and_hashes(self):
        with tempfile.TemporaryDirectory() as temp:
            workdir = Path(temp)
            env = self._prepare_fixture(
                workdir, "#!/bin/sh\nprintf 'fresh-cpio-archive'\n"
            )
            proc = subprocess.run(
                ["sh", "build-initrd.sh"],
                cwd=workdir,
                env=env,
                capture_output=True,
                text=True,
            )
            self.assertEqual(proc.returncode, 0, proc.stderr)
            self.assertEqual(
                gzip.decompress((workdir / "guest.cpio.gz").read_bytes()),
                b"fresh-cpio-archive",
            )
            self.assertIn("guest.cpio.gz", (workdir / "guest-assets.sha256").read_text())
            self.assertEqual(list(workdir.glob("*.tmp")), [])
