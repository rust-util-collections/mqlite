#!/usr/bin/env python3
"""Summarize every diagnostic trial without treating it as release evidence."""

import hashlib
import json
import math
import pathlib
import sys


def digest(path):
    with path.open("rb") as source:
        return hashlib.file_digest(source, "sha256").hexdigest()


def tail(counts):
    histogram = counts.get("latency_histogram")
    if histogram is None:
        values = sorted(counts.get("latency_ns", []))
        return values[math.ceil(0.99 * len(values)) - 1] if values else None
    total = sum(count for _, count in histogram)
    if not total:
        return None
    rank = math.ceil(0.99 * total)
    for ns, count in histogram:
        rank -= count
        if rank <= 0:
            return ns
    raise ValueError("histogram ended before the requested rank")


def summarize(directory):
    manifest_path = directory / "manifest.json"
    samples_path = directory / "samples.jsonl"
    environment_path = directory / "environment.json"
    manifest = json.loads(manifest_path.read_text())
    if manifest.get("purpose") == "release":
        raise ValueError("use score.py for registered release measurements")
    trials = []
    with samples_path.open() as source:
        for line in source:
            record = json.loads(line)
            sample = record.get("sample") or {}
            measured = sample.get("measured") or {}
            warmup = sample.get("warmup") or {}
            valid = record.get("error") is None and bool(sample.get("verified"))
            valid &= all(
                counts.get("requests") == counts.get("successes")
                and all(counts.get(field, 0) == 0 for field in ("failed", "late", "unknown", "omitted"))
                for counts in (measured, warmup)
            )
            trial = {
                "round": record["round"],
                "engine": record["engine"],
                "scenario": record["scenario"],
                "measurement": record["measurement"],
                "valid": valid,
                "error": record.get("error"),
                "warmup_requests": warmup.get("requests"),
                "warmup_failed": warmup.get("failed"),
                "warmup_omitted": warmup.get("omitted"),
                "warmup_late": warmup.get("late"),
                "measured_requests": measured.get("requests"),
                "measured_successes": measured.get("successes"),
                "measured_failed": measured.get("failed"),
                "measured_omitted": measured.get("omitted"),
                "measured_late": measured.get("late"),
                "measured_unknown": measured.get("unknown"),
                "retries": measured.get("retries"),
                "successful_requests_per_s": (
                    measured.get("successes", 0) * 1e9 / sample["wall_ns"]
                    if sample.get("wall_ns") else None
                ),
                "p99_ns_of_observed_successes": (
                    tail(measured) if record["measurement"] == "latency" else None
                ),
                "peak_rss_kib": sample.get("peak_rss_kib"),
                "resident_memory": sample.get("resident_memory"),
                "file_peak_bytes": record.get("file_peak_bytes"),
                "final_file_bytes": record.get("final_file_bytes"),
                "checkpoint_ns": sample.get("checkpoint_ns"),
                "worker_disconnect_ns": sample.get("worker_disconnect_ns"),
                "maintenance_at_end": sample.get("maintenance_at_end"),
                "maintenance_after_checkpoint": sample.get("maintenance_after_checkpoint"),
                "forced_compaction_ns": sample.get("forced_compaction_ns"),
                "maintenance_after_drain": sample.get("maintenance_after_drain"),
                "prewarm_ns": record.get("prewarm_ns"),
            }
            trials.append(trial)
    return {
        "scope": "diagnostic only; invalid trials are retained and no release pass is computed",
        "manifest": manifest,
        "manifest_sha256": digest(manifest_path),
        "environment": json.loads(environment_path.read_text()),
        "environment_sha256": digest(environment_path),
        "raw_samples_sha256": digest(samples_path),
        "raw_samples_bytes": samples_path.stat().st_size,
        "trial_count": len(trials),
        "valid_trials": sum(trial["valid"] for trial in trials),
        "trials": trials,
    }


if __name__ == "__main__":
    if len(sys.argv) != 2:
        sys.exit("usage: summarize_diagnostic.py RESULT_DIRECTORY")
    print(json.dumps(summarize(pathlib.Path(sys.argv[1])), indent=2))
