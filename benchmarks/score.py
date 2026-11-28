#!/usr/bin/env python3
"""Validate a paired three-engine release report and evaluate both baselines."""

import collections
import hashlib
import json
import math
import pathlib
import random
import statistics
import sys

from verify_calibration import engine_configuration
from resources import Resources

FAMILIES = (
    "point",
    "range",
    "single_write",
    "batch_write",
    "read_heavy",
    "transfer_mix",
)
ENGINES = ("mqlite", "sqlite", "turso")
MODES = ("throughput", "latency")


def fail(message):
    raise ValueError(message)


def positive(value, label):
    if not isinstance(value, (float, int)) or not math.isfinite(value) or value <= 0:
        fail(f"invalid {label}: {value!r}")
    return value


def score(directory):
    path = directory / "manifest.json"
    contents = path.read_bytes()
    manifest_hash = hashlib.sha256(contents).hexdigest()
    manifest = json.loads(contents)
    environment = json.loads((directory / "environment.json").read_text())
    if manifest.get("purpose") != "release":
        fail("only a calibrated release manifest can establish a release pass")
    if not environment.get("platform") or not environment.get("sqlite") or not environment.get("turso"):
        fail("missing platform or baseline identity")
    if environment.get("worktree_state") != "":
        fail("release measurements need a clean, identified code revision")
    if environment.get("revision") in ("", "unavailable", None):
        fail("missing code revision")
    if environment.get("build_revision") != environment["revision"] or environment.get("build_tree_state") != "clean":
        fail("release benchmark binary does not match the identified clean revision")
    if environment.get("build_profile") != "release" or not environment.get("build_configuration"):
        fail("release build configuration is missing")
    if "native_experiment_revision" in environment:
        revision = environment["native_experiment_revision"]
        if environment.get("native_experiment_state") != "clean" or len(revision) != 40 or any(c not in "0123456789abcdef" for c in revision) or f"NATIVE_EXPERIMENT_REVISION={revision}" not in environment["build_configuration"]:
            fail("native experiment build is not identified and clean")
    if environment.get("registered_manifest") is not True:
        fail("release manifest was not committed before measurement")
    calibration = manifest.get("calibration") or {}
    def is_digest(digest):
        return isinstance(digest, str) and len(digest) == 64 and all(c in "0123456789abcdef" for c in digest)
    if not is_digest(environment.get("binary_sha256")):
        fail("release executable fingerprint is missing")
    for field in ("template_sha256", "throughput_manifest_sha256", "throughput_samples_sha256", "latency_samples_sha256", "registered_config_sha256", "environment_sha256", "platform_fingerprint"):
        digest = calibration.get(field)
        if not is_digest(digest):
            fail("missing independent throughput and latency calibration evidence")
    if not calibration.get("source_revision") or calibration.get("latency_attempts", 0) < len(manifest["scenarios"]):
        fail("incomplete independent calibration evidence")
    accepted = calibration.get("accepted_latency_manifests") or []
    if len(accepted) != len(manifest["scenarios"]) or not all(is_digest(digest) for digest in accepted):
        fail("missing accepted open-loop calibration manifests")
    platform_fields = [environment[name] for name in ("platform", "kernel", "cpu", "filesystem", "build_configuration", "sqlite", "turso")]
    if "cpu_affinity" in environment:
        platform_fields.extend(environment[name] for name in ("cpu_affinity","memory_affinity","memory_total"))
    fingerprint = hashlib.sha256(json.dumps(platform_fields, separators=(",", ":"), ensure_ascii=False).encode()).hexdigest()
    if fingerprint != calibration["platform_fingerprint"]:
        fail("measurement environment differs from calibration")
    rounds = manifest["rounds"]
    if rounds < 2:
        fail("paired confidence analysis needs at least two complete rounds")

    def scenario_key(scenario):
        return scenario["family"], scenario["connections"], scenario["workset"]

    scenarios = {scenario_key(s): s for s in manifest["scenarios"]}
    scenario_order = {scenario_key(s): index for index, s in enumerate(manifest["scenarios"])}
    matrix = {
        (family, connections, workset)
        for family in FAMILIES
        for connections in (1, 2, 4, 8, 16)
        for workset in ("resident", "large")
    }
    if scenarios.keys() != matrix or len(scenarios) != len(manifest["scenarios"]):
        fail("release manifest must cover the 60 distinct registered scenarios")
    expected = {
        (round_number, *scenario, mode, engine)
        for round_number in range(rounds)
        for scenario in scenarios
        for mode in MODES
        for engine in ENGINES
    }
    observed = {}
    dataset_hash = None
    pair_seeds = {}
    paired_oracles = {}
    resources = Resources()
    with (directory / "samples.jsonl").open() as source:
        for line in source:
            record = json.loads(line)
            scenario = scenario_key(record["scenario"])
            key = (record["round"], *scenario, record["measurement"], record["engine"])
            if key not in expected or key in observed:
                fail(f"unexpected or duplicate trial {key}")
            if record["manifest_sha256"] != manifest_hash:
                fail(f"manifest mismatch in {key}")
            if record["scenario"] != scenarios[scenario]:
                fail(f"scenario mismatch in {key}")
            if record.get("baseline_configuration") != engine_configuration(manifest, record["engine"]):
                fail(f"effective engine configuration mismatch in {key}")
            if dataset_hash is None:
                dataset_hash = record.get("dataset_sha256")
            if not dataset_hash or record.get("dataset_sha256") != dataset_hash:
                fail(f"dataset mismatch in {key}")
            pair_key = key[:-1]
            expected_seed = (((manifest["seed"] + record["round"]) * 0x9E3779B97F4A7C15) & ((1 << 64) - 1)) ^ scenario_order[scenario]
            if record["seed"] != expected_seed:
                fail(f"request seed is not the registered round seed in {key}")
            seed = pair_seeds.setdefault(pair_key, record["seed"])
            if record["seed"] != seed:
                fail(f"request seed mismatch in {key}")

            sample = record.get("sample")
            if record.get("error") is not None or sample is None or not sample.get("verified"):
                fail(f"invalid or unreconciled trial {key}")
            if environment["platform"].startswith("linux") and not sample.get("peak_rss_kib"):
                fail(f"missing peak process RSS in {key}")
            if record["engine"] == "mqlite" and sample.get("writer_metrics") is None:
                fail(f"missing mqlite writer counters in {key}")
            for field in ("maintenance_at_end", "maintenance_after_checkpoint", "maintenance_after_drain"):
                if not isinstance(sample.get(field), dict):
                    fail(f"missing maintenance resource snapshot {field} in {key}")
            if not isinstance(sample.get("worker_disconnect_ns"), int) or sample["worker_disconnect_ns"] < 0:
                fail(f"missing worker disconnect duration in {key}")
            file_peak = record.get("file_peak_bytes")
            final_size = record.get("final_file_bytes")
            if not isinstance(file_peak, int) or not isinstance(final_size, int) or not 0 < final_size <= file_peak:
                fail(f"missing or inconsistent file resource measurements in {key}")
            resources.add(record)
            for phase in ("warmup", "measured"):
                counts = sample[phase]
                if counts["requests"] != counts["successes"] or any(
                    counts[field] != 0 for field in ("failed", "late", "unknown", "omitted")
                ) or counts.get("capacity_failures", 0) != 0:
                    fail(f"unsuccessful or omitted business requests in {key}/{phase}")
                if counts["attempts"] != counts["requests"] + counts["retries"]:
                    fail(f"inconsistent attempt count in {key}/{phase}")
            warmup_expected = math.ceil(
                scenarios[scenario]["offered_rate"] * manifest["warmup_seconds"]
            )
            if sample["warmup"]["requests"] != warmup_expected:
                fail(f"warmup schedule incomplete in {key}")
            oracle = sample.get("oracle_sha256")
            if not isinstance(oracle, str) or len(oracle) != 64 or any(c not in "0123456789abcdef" for c in oracle):
                fail(f"missing exact dataset oracle in {key}")
            if record["measurement"] == "latency":
                if paired_oracles.setdefault(pair_key, oracle) != oracle:
                    fail(f"identical request schedules yielded different data in {key}")
            counts = sample["measured"]
            if counts["successes"] < scenarios[scenario]["minimum_requests"]:
                fail(f"insufficient business requests in {key}")
            wall = positive(sample["wall_ns"], "elapsed wall time")
            if record["measurement"] == "throughput":
                value = counts["successes"] * 1e9 / wall
            else:
                expected_count = math.ceil(
                    scenarios[scenario]["offered_rate"] * manifest["measure_seconds"]
                )
                if counts["requests"] != expected_count:
                    fail(f"open-loop schedule incomplete in {key}")
                if "latency_histogram" in counts:
                    histogram = counts["latency_histogram"]
                    if any(
                        len(bucket) != 2
                        or not all(isinstance(v, int) and v > 0 for v in bucket)
                        for bucket in histogram
                    ):
                        fail(f"invalid latency histogram in {key}")
                    if any(a[0] >= b[0] for a, b in zip(histogram, histogram[1:])):
                        fail(f"latency histogram is not strictly ordered in {key}")
                    if sum(bucket[1] for bucket in histogram) != expected_count:
                        fail(f"latency observations missing in {key}")
                    rank = math.ceil(0.99 * expected_count)
                    for ns, count in histogram:
                        rank -= count
                        if rank <= 0:
                            value = ns
                            break
                else:
                    samples = counts["latency_ns"]
                    if len(samples) != expected_count or any(x <= 0 for x in samples):
                        fail(f"invalid latency observations in {key}")
                    samples.sort()
                    value = samples[math.ceil(0.99 * len(samples)) - 1]
            observed[key] = positive(value, "metric")
    if observed.keys() != expected:
        counts = len(expected - observed.keys())
        fail(f"incomplete paired matrix, missing {counts} trials")

    # The registered matrix has the same ten scenarios for each of six
    # workload families, and equally weights throughput and p99.
    cells = [(family, connections, workset, mode) for family, connections, workset in sorted(matrix) for mode in MODES]
    rng = random.Random(20261127)
    bootstrap = [rng.choices(range(rounds), k=rounds) for _ in range(10_000)]
    results = {}
    for baseline in ("sqlite", "turso"):
        log_by_round = []
        log_by_cell = collections.defaultdict(list)
        detail = []
        for round_number in range(rounds):
            logs = []
            for cell in cells:
                mq = observed[(round_number, *cell, "mqlite")]
                other = observed[(round_number, *cell, baseline)]
                gain = mq / other if cell[-1] == "throughput" else other / mq
                logged = math.log(gain)
                log_by_cell[cell].append(logged)
                logs.append(logged)
            log_by_round.append(statistics.fmean(logs))
        samples = sorted(
            math.exp(statistics.fmean(log_by_round[i] for i in indices))
            for indices in bootstrap
        )
        lower = samples[math.ceil(0.05 * len(samples)) - 1]
        regressions = 0
        violations = []
        for cell, logs in log_by_cell.items():
            gain = math.exp(statistics.fmean(logs))
            regressions += gain < 1.0
            threshold = 0.95 if cell[-1] == "throughput" else 1.0 / 1.05
            absolute = {
                engine: math.exp(
                    statistics.fmean(
                        math.log(observed[(i, *cell, engine)]) for i in range(rounds)
                    )
                )
                for engine in ("mqlite", baseline)
            }
            item = {
                "family": cell[0],
                "connections": cell[1],
                "workset": cell[2],
                "metric": cell[3],
                "absolute_geometric_means": absolute,
                "gain": gain,
                "within_limit": gain >= threshold,
            }
            detail.append(item)
            if gain < threshold:
                violations.append(item)
        results[baseline] = {
            "overall_gain": math.exp(statistics.fmean(log_by_round)),
            "lower_95_one_sided": lower,
            "regressions": regressions,
            "allowed_regressions": len(cells) // 10,
            "violations": violations,
            "cells": detail,
            "pass": lower > 1.0 and regressions <= len(cells) // 10 and not violations,
        }
    return {
        "platform": environment["platform"],
        "backend": "mmdb_candidate" if manifest.get("mmdb_candidate") else "redb",
        "native_experiment_revision": environment.get("native_experiment_revision"),
        "production_release": False if environment.get("native_experiment_revision") else None,
        "manifest_sha256": manifest_hash,
        "dataset_sha256": dataset_hash,
        "baselines": results,
        "resource_diagnostics": resources.report(),
        "pass": all(result["pass"] for result in results.values()),
        "scope": "throughput and tail latency, separate correctness and release resource gates also apply",
    }


if __name__ == "__main__":
    try:
        if len(sys.argv) not in (2, 3):
            fail("usage: score.py RESULT_DIRECTORY [CALIBRATION_DIRECTORY]")
        directory = pathlib.Path(sys.argv[1])
        calibration_directory = pathlib.Path(sys.argv[2]) if len(sys.argv) == 3 else directory / "calibration"
        from verify_calibration import audit
        from verify_rounds import audit as audit_rounds
        calibration_report = audit(directory / "manifest.json", calibration_directory)
        round_report = audit_rounds(directory)
        report = score(directory)
        report["calibration_audit"] = calibration_report
        report["round_journal_audit"] = round_report
    except (OSError, ValueError, KeyError, TypeError) as error:
        print(json.dumps({"pass": False, "error": str(error)}, indent=2))
        sys.exit(1)
    print(json.dumps(report, indent=2))
    sys.exit(0 if report["pass"] else 1)
