import hashlib
import json
from pathlib import Path
import tempfile
import unittest

from run_round import ENGINES, MODES, p99, report


class ReportTests(unittest.TestCase):
    def test_nearest_rank_checks_all_buckets(self):
        self.assertEqual(p99([[10, 99], [50, 1]], 100), 10)
        with self.assertRaises(ValueError):
            p99([[10, 99]], 100)
        with self.assertRaises(ValueError):
            p99([[50, 99], [10, 1]], 100)

    def test_incomplete_engine_does_not_erase_other_pair(self):
        with tempfile.TemporaryDirectory() as tmp:
            out = Path(tmp)
            raw = out / "raw"
            raw.mkdir()
            scenario = dict(family="point", workset="large", connections=2, minimum_requests=1, offered_rate=10)
            manifest = dict(scenarios=[scenario], rows=100, seed=7, cache_bytes=1 << 30, warmup_seconds=1, measure_seconds=1,
                            request_timeout_ms=2000, prewarm_files=True)
            content = json.dumps(manifest).encode()
            (out / "input.json").write_bytes(content)
            (out / "host.json").write_text(json.dumps(dict(started="test", cores=2, threads=2, online="0-1", cpu_quota=None, memory_limit=None,
                                                        total=3 << 30, budget=1 << 30, available=2 << 30)))
            (raw / "environment.json").write_text(json.dumps(dict(cpu_affinity="0-1")))
            counts = dict(requests=10, successes=10, attempts=10, retries=0, failed=0, late=0, omitted=0,
                          unknown=0, latency_histogram=[[25, 10]])
            sample = dict(measured=counts, warmup=counts, wall_ns=10**9, verified=True, oracle_sha256="state",
                          peak_rss_kib=64, resident_memory={"pss_kib": 32})
            records = [dict(round=0, seed=1, scenario=scenario, manifest_sha256=hashlib.sha256(content).hexdigest(),
                            dataset_sha256="dataset", engine=e, measurement=m, error=None, sample=sample)
                       for e in ENGINES for m in MODES if (e, m) != ("sqlite", "latency")]
            records.append(dict(records[0], engine="sqlite", measurement="latency", sample={"verified": True, "measured": {"successes": 7}}))
            (raw / "samples.jsonl").write_text("".join(json.dumps(r) + "\n" for r in records))
            self.assertFalse(report(out, 1))
            text = (out / "report.md").read_text()
            self.assertIn("turso: met parity", text)
            self.assertIn("sqlite: inconclusive", text)
            self.assertIn("Missing sqlite latency window", text)
