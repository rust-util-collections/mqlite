import io
import json
import os
import subprocess
from pathlib import Path
import tempfile
import unittest

from m3_receipts import capture, encode, read_journal, verify

RUN = "12" * 16
REV = "ab" * 20


class Reconciliation(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.journal = Path(temp.name, "journal")
        self.snapshot = Path(temp.name, "snapshot")
        commands = [("attempt", 1), ("attempt", 2), ("unknown", 2), ("confirmed", 1),
                    ("attempt", 3), ("rejected", 3), ("attempt", 4), ("unknown", 4)]
        lines = [f"{event} {RUN} {rid}\n" for event, rid in commands] + [f"seal {RUN}\n"]
        capture(self.journal, REV, lines, io.StringIO(), RUN)

    def write_snapshot(self, present=(1, 2)):
        expected = [{"kind": "snapshot", "run": RUN, "revision": REV, "version": 1, "rows": len(present)*2+1,
                     "tables": 3, "indexes": len(present)*2, "unique": len(present)}]
        expected += [{"kind": "task", "key": i*2, "state": f"task-{RUN}-{i}"} for i in present]
        expected += [{"kind": "claim", "key": i*2+1, "task": i*2} for i in present]
        expected.append({"kind": "end"})
        self.snapshot.write_bytes(b"".join(map(encode, expected)))
        return expected

    def test_complete(self):
        self.write_snapshot()
        report = verify(self.journal, self.snapshot)
        self.assertEqual([report[k] for k in ("confirmed", "rejected", "unknown_present", "unknown_absent")], [1]*4)
        self.assertEqual(report["physical_power_loss"], "requires_independent_evidence")
        self.assertNotIn("pass", report)

    def test_cutpoint_unknown_expectations_validate_the_specific_request(self):
        self.write_snapshot()
        report = verify(self.journal, self.snapshot, [2], [4])
        self.assertEqual(report["cutpoint_unknown_absent"], [4])
        for present, absent in [([4], []), ([], [2]), ([2], [2]), ([1], []), ([], [42])]:
            with self.subTest(present=present, absent=absent), self.assertRaises(ValueError):
                verify(self.journal, self.snapshot, present, absent)

    def test_missing_rejected_and_unattempted(self):
        for ids in [(), (2,), (1, 3), (1, 5)]:
            with self.subTest(present=ids), self.assertRaises(ValueError):
                self.write_snapshot(ids)
                verify(self.journal, self.snapshot)

    def test_corrupt_or_incomplete_snapshot(self):
        for change in (
            lambda doc: doc[0].update(run="0"*32),
            lambda doc: doc[0].update(revision="0"*40),
            lambda doc: doc[0].update(unique=0),
            lambda doc: doc[1].update(state="wrong"),
            lambda doc: doc[3].update(task=4),
            lambda doc: doc.pop(1),
            lambda doc: doc.pop(-2),
            lambda doc: doc.insert(2, dict(doc[1])),
            lambda doc: doc.insert(4, dict(doc[3])),
            lambda doc: doc.reverse(),
            lambda doc: doc.pop(),
            lambda doc: doc.append({"kind": "end"}),
        ):
            data = self.write_snapshot()
            change(data)
            self.snapshot.write_bytes(b"".join(map(encode, data)))
            with self.subTest(data=data), self.assertRaises(ValueError):
                verify(self.journal, self.snapshot)

    def test_sealed_events_cannot_be_truncated_reordered_or_changed(self):
        original = self.journal.read_bytes().splitlines(keepends=True)
        for edit in (
            original[:-1], original + [original[1]], [*original[:1], *original[2:]],
            [original[0], original[2], original[1], *original[3:]],
            [*original[:2], original[2].replace(b'"id":2', b'"id":1'), *original[3:]],
            [*original[:3], original[3].replace(b'"unknown"', b'"rejected"'), *original[4:]],
            [*original[:-1], original[-1][:-1]],
            [original[0].replace(b'"kind":', b'"kind":"fake","kind":'), *original[1:]],
        ):
            self.journal.write_bytes(b"".join(edit))
            with self.subTest(edit=edit), self.assertRaises(ValueError):
                read_journal(self.journal)

    def test_capture_rejects_duplicate_gap_and_unclassified_ledger(self):
        for i, cmd in enumerate([["attempt 2"], ["confirmed 1"], ["attempt 1", "attempt 1"],
                                 ["attempt 1", "confirmed 1", "unknown 1"],
                                 ["attempt 1", "confirmed 1", "attempt 2", "seal"],
                                 ["attempt 1", "confirmed 1"]]):
            path = self.journal.with_name(f"invalid{i}")
            commands = [item.replace(" ", f" {RUN} ", 1) if " " in item else f"seal {RUN}" for item in cmd]
            with self.subTest(commands=commands), self.assertRaises(ValueError):
                capture(path, REV, commands, io.StringIO(), RUN)
            with self.assertRaises(ValueError):
                read_journal(path)


@unittest.skipUnless(os.environ.get("MQLITE_M3_PROBE"), "set MQLITE_M3_PROBE to test the target CLI")
class TargetProbe(unittest.TestCase):
    def test_public_commit_cutpoints_and_two_reopens(self):
        probe = os.environ["MQLITE_M3_PROBE"]
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            db = root / "target"
            ledger = root / "journal"
            events = []
            with subprocess.Popen([probe, "serve", db, RUN, REV], stdin=subprocess.PIPE,
                                  stdout=subprocess.PIPE, text=True) as worker:
                self.assertEqual(worker.stdout.readline().split(), ["ready", RUN])
                for op, rid, reply, terminal in [
                    ("write", 1, "confirmed", "confirmed"),
                    ("prepare", 2, "prepared", None), ("commit", 2, "confirmed", "confirmed"),
                    ("withhold", 3, "reply-withheld", "unknown"),
                    ("prepare", 4, "prepared", None), ("rollback", 4, "rejected", "rejected"),
                    ("prepare", 5, "prepared", "unknown"),
                ]:
                    if op in ("write", "prepare", "withhold"):
                        events.append(f"attempt {RUN} {rid}")
                    worker.stdin.write(f"{op} {RUN} {rid}\n")
                    worker.stdin.flush()
                    self.assertEqual(worker.stdout.readline().split(), [reply, RUN, str(rid)])
                    if terminal:
                        events.append(f"{terminal} {RUN} {rid}")
                worker.stdin.close()
                self.assertEqual(worker.wait(timeout=10), 0)
            capture(ledger, REV, events + [f"seal {RUN}"], io.StringIO(), RUN)
            prev = None
            for n in range(2):
                target = root / f"reopen{n}.jsonl"
                with target.open("xb") as output:
                    subprocess.run([probe, "export", db], stdout=output, check=True, timeout=10)
                result = verify(ledger, target, [3], [5])
                self.assertEqual([result[k] for k in ("confirmed", "rejected", "unknown_present", "unknown_absent")],
                                 [2, 1, 1, 1])
                if prev is not None:
                    self.assertEqual(result["snapshot_sha256"], prev)
                prev = result["snapshot_sha256"]


if __name__ == "__main__":
    unittest.main()
