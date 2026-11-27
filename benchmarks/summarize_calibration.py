#!/usr/bin/env python3
"""Retain every calibration attempt in a descriptive, audited report."""

import json
import pathlib
import sys

from summarize_diagnostic import summarize_trial
from verify_calibration import audit, read, require, sha


def identity(scenario):
    return tuple(scenario[field] for field in ("family", "connections", "workset"))


def summarize(release_path, directory):
    # The independent audit checks source provenance, manifest hashes, all
    # three-engine pairings, capacity classification and rate progression.
    verified = audit(release_path, directory)
    release = read(release_path)
    evidence = release["calibration"]
    scenario_indices = {identity(s): i for i, s in enumerate(release["scenarios"])}
    require(len(scenario_indices) == len(release["scenarios"]), "duplicate scenario identity")
    stages = {}
    for path in sorted(directory.glob("latency-*-*.json")):
        _, index, attempt = path.stem.split("-")
        index, attempt = int(index), int(attempt)
        digest = sha(path)
        stages[digest] = {
            "filename": path.name,
            "manifest_sha256": digest,
            "scenario_index": index,
            "attempt": attempt,
            "offered_rate": read(path)["scenarios"][index]["offered_rate"],
            "stage_accepted": digest == evidence["accepted_latency_manifests"][index],
        }

    paths = {"throughput": directory / "samples.jsonl", "latency": directory / "latency-samples.jsonl"}
    trials = []
    for mode, path in paths.items():
        with path.open() as source:
            for line in source:
                record = json.loads(line)
                trial = summarize_trial(record)
                index = scenario_indices[identity(record["scenario"])]
                digest = record["manifest_sha256"]
                stage = stages[digest] if mode == "latency" else None
                require(stage is None or stage["scenario_index"] == index, "stage identity mismatch")
                if stage and stage["stage_accepted"]:
                    counts = record["sample"]["measured"]
                    histogram = counts.get("latency_histogram")
                    if histogram is not None:
                        require(
                            sum(count for _, count in histogram) == counts["successes"]
                            and all(ns > 0 and count > 0 for ns, count in histogram)
                            and all(a[0] < b[0] for a, b in zip(histogram, histogram[1:])),
                            "accepted stage has an invalid latency histogram",
                        )
                    require(trial["p99_ns_of_observed_successes"] is not None, "accepted stage has no tail observations")
                trials.append({
                    "scenario_index": index,
                    "manifest_sha256": digest,
                    "latency_attempt": stage["attempt"] if stage else None,
                    "stage_accepted": stage["stage_accepted"] if stage else True,
                    **trial,
                })

    return {
        "scope": "independent calibration only; no release score or pass is computed",
        "calibrated_manifest": release,
        "calibrated_manifest_sha256": sha(release_path),
        "environment": read(directory / "environment.json"),
        "audit": verified,
        "raw_samples": {mode: {"sha256": sha(path), "bytes": path.stat().st_size} for mode, path in paths.items()},
        "latency_stages": list(stages.values()),
        "trial_count": len(trials),
        "valid_trials": sum(trial["valid"] for trial in trials),
        "trials": trials,
    }


if __name__ == "__main__":
    try:
        if len(sys.argv) != 3:
            raise ValueError("usage: summarize_calibration.py CALIBRATED_MANIFEST CALIBRATION_DIRECTORY")
        print(json.dumps(summarize(pathlib.Path(sys.argv[1]), pathlib.Path(sys.argv[2])), indent=2))
    except (OSError, KeyError, TypeError, ValueError) as error:
        print(json.dumps({"error": str(error)}, indent=2))
        sys.exit(1)
