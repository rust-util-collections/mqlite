"""Exercise retained round and reset-image evidence without running benchmarks."""

import json
import pathlib
import tempfile
import unittest

from verify_rounds import audit, sha


def write(path, value):
    path.write_text(json.dumps(value) + "\n")


def make_bundle(root):
    scenario = {"family": "point", "connections": 1, "workset": "resident", "offered_rate": 10.0, "minimum_requests": 1}
    write(root / "manifest.json", {"rounds": 1, "seed": 5, "warmup_seconds":0.1,"measure_seconds":0.1,"scenarios": [scenario]})
    manifest_hash = sha(root / "manifest.json")
    dataset = "d" * 64
    seeds = root / "seed-images"
    seed_files = []
    for engine in ("mqlite", "sqlite", "turso"):
        path = seeds / engine / "db"
        path.parent.mkdir(parents=True)
        path.write_bytes(engine.encode())
        seed_files.append({"name": str(path.relative_to(seeds)), "bytes": path.stat().st_size, "sha256": sha(path)})
    write(seeds / "index.json", {"manifest_sha256": manifest_hash, "dataset_sha256": dataset, "files": seed_files})
    round_dir = root / "rounds" / "0000"
    round_dir.mkdir(parents=True)
    counts = {"requests": 1, "successes": 1, "attempts": 1, "retries": 0, "failed": 0, "late": 0, "omitted": 0, "unknown": 0}
    record = {"manifest_sha256": manifest_hash, "dataset_sha256": dataset, "round": 0, "seed": (5 * 0x9E3779B97F4A7C15) & ((1 << 64) - 1), "scenario": scenario, "engine": "mqlite", "measurement": "throughput", "error": None, "sample": {"verified": True,"wall_ns":100_000_000,"oracle_sha256":"a"*64,"warmup": counts, "measured": counts}}
    partial = round_dir / "attempt-0000.jsonl"
    partial.write_bytes(json.dumps(record).encode() + b"\n{\"sample\":")
    write(round_dir / "interrupted-0000.json", {"reason": "external process interruption", "sha256": sha(partial), "progress": {"complete_records": 1, "torn_tail": True}})
    accepted_path = round_dir / "attempt-0001.jsonl"
    accepted_path.write_bytes(b"".join((json.dumps(dict(record, engine=engine, measurement=mode)) + "\n").encode() for mode in ("throughput", "latency") for engine in ("mqlite", "sqlite", "turso")))
    accepted = {"round": 0, "attempt": 1, "records": 6, "sha256": sha(accepted_path)}
    write(round_dir / "accepted.json", accepted)
    (root / "samples.jsonl").write_bytes(accepted_path.read_bytes())
    write(root / "release-complete.json", {"manifest_sha256": manifest_hash, "dataset_sha256": dataset, "samples_sha256": sha(root / "samples.jsonl"), "rounds": [accepted]})
    return partial, round_dir, record


class RoundJournalTest(unittest.TestCase):
    def test_complete_attempt_and_original_interruption_are_auditable(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = pathlib.Path(tmp)
            make_bundle(root)
            result = audit(root)
            self.assertTrue(result["verified"])
            self.assertEqual(result["interrupted_attempts"], 1)
            (root / "seed-images/sqlite/db").write_bytes(b"changed")
            with self.assertRaisesRegex(ValueError, "seed image"):
                audit(root)

    def test_a_failed_engine_cannot_be_hidden_as_external_interruption(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = pathlib.Path(tmp)
            partial, round_dir, record = make_bundle(root)
            record["error"] = "engine failure"
            write(partial, record)
            marker = round_dir / "interrupted-0000.json"
            value = json.loads(marker.read_text())
            value["sha256"] = sha(partial)
            value["progress"] = {"complete_records": 1, "torn_tail": False}
            write(marker, value)
            with self.assertRaisesRegex(ValueError, "engine failure"):
                audit(root)

    def test_final_sample_stream_must_match_the_sealed_rounds(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = pathlib.Path(tmp)
            make_bundle(root)
            (root / "samples.jsonl").write_bytes(b"other stream")
            with self.assertRaisesRegex(ValueError, "sample stream"):
                audit(root)


if __name__ == "__main__":
    unittest.main()
