#!/usr/bin/env python3
"""Independently audit the retained data used to register common arrival rates."""

import collections
import hashlib
import json
import math
import pathlib
import sys

ENGINES = {"mqlite", "sqlite", "turso"}
MASK = (1 << 64) - 1


def require(condition, message):
    if not condition:
        raise ValueError(message)


def sha(path):
    with path.open("rb") as source:
        return hashlib.file_digest(source, "sha256").hexdigest()


def compact_digest(value):
    return hashlib.sha256(json.dumps(value, separators=(",", ":"), ensure_ascii=False).encode()).hexdigest()


def read(path):
    return json.loads(path.read_text())


def records(path):
    with path.open() as source:
        result = []
        for line in source:
            record = json.loads(line)
            if record.get("sample"):
                for phase in ("warmup", "measured"):
                    record["sample"][phase].pop("latency_histogram", None)
                    record["sample"][phase].pop("latency_ns", None)
            result.append(record)
        return result


def valid_counts(counts):
    return counts["requests"] == counts["successes"] and all(
        counts.get(field, 0) == 0 for field in ("late", "failed", "omitted", "unknown", "capacity_failures")
    )


def capacity_only(counts):
    return (
        counts["unknown"] == 0
        and counts["failed"] == counts.get("capacity_failures", 0)
        and counts["requests"] == counts["successes"] + counts["failed"] + counts["omitted"]
        and counts["late"] <= counts["successes"]
    )


def engine_configuration(manifest, engine):
    # Archived, hash-sealed calibration runs record this earlier MMDB label.
    archived = "storage_engine" not in manifest and manifest.get("mmdb_candidate") is True
    require(archived or manifest.get("storage_engine") == "mmdb", "expected MMDB manifest")
    configurations = {
        "mqlite": ("experimental " if archived else "") + "MMDB WalSync; serializable validation and grouped commits",
        "sqlite": "WAL, synchronous FULL, BEGIN IMMEDIATE",
        "turso": "local WAL, synchronous FULL, BEGIN IMMEDIATE",
    }
    if manifest.get("baseline_fair_writes"):
        for baseline in ("sqlite", "turso"):
            configurations[baseline] += ", FIFO client writer admission"
    result = configurations[engine]
    mapping = manifest.get("sst_mapping_bytes", 0)
    if mapping:
        detail = {
            "mqlite": f"bounded native SST mapping allowance {mapping} bytes",
            "sqlite": f"verified mmap_size={mapping} bytes per connection",
            "turso": "no configurable file-mapping option in pinned SDK",
        }[engine]
        result += "; " + detail
    index = manifest.get("sst_index_bytes", 0)
    block = manifest.get("sst_block_bytes", 8192)
    if engine == "mqlite" and (index or block != 8192):
        result += f"; retained SST index budget {index} bytes (inside common engine-cache budget); block size {block} bytes"
    return result


def verify_capacity_state(sample, manifest, scenario):
    """Check the replay witness retained for a known-capacity latency attempt."""
    digest = sample.get("oracle_sha256")
    require(sample.get("verified") and sample.get("oracle_error") is None
            and isinstance(digest, str) and len(digest) == 64
            and all(c in "0123456789abcdef" for c in digest),
            "capacity observation lacks a verified final-state oracle")
    connections = scenario["connections"]
    workers = sample.get("workers")
    require(isinstance(workers, list) and len(workers) == connections,
            "capacity observation lacks per-worker schedules")
    phases = ("warmup", "measured")
    for worker, counts in enumerate(workers):
        require(isinstance(counts, list) and len(counts) == 2, "invalid worker schedule")
        for i, phase in enumerate(phases):
            total = sample[phase]["requests"]
            require(counts[i] == (total + connections - 1 - worker) // connections,
                    "capacity worker schedule differs from registered arrivals")
    by_reason = {phase: {"failed": 0, "omitted": 0} for phase in phases}
    seen = set()
    for entry in sample.get("noncommits", []):
        worker = entry["worker"]
        require(type(worker) is int and 0 <= worker < connections and worker not in seen,
                "invalid or duplicate noncommit worker")
        seen.add(worker)
        for i, phase in enumerate(phases):
            previous_end = 0
            for span in entry[phase]:
                start, end, reason = span["start"], span["end"], span["reason"]
                require(type(start) is int and type(end) is int and
                        previous_end <= start < end <= workers[worker][i] and
                        reason in by_reason[phase], "invalid noncommit ordinal span")
                by_reason[phase][reason] += end - start
                previous_end = end
    for phase in phases:
        counts = sample[phase]
        require(all(counts[reason] == count for reason, count in by_reason[phase].items()),
                "noncommit ordinal witness disagrees with rejected or omitted counts")
        require(counts["attempts"] == counts["requests"] - counts["omitted"] + counts["retries"],
                "capacity retry accounting mismatch")
    warm, measured = sample["warmup"], sample["measured"]
    require(sample["actual_row_count"] == manifest["rows"]
            and sample["actual_sum"] == 100_000 * manifest["rows"] + warm["delta"] + measured["delta"]
            and sample["actual_ledger_count"] == warm["ledger"] + measured["ledger"],
            "capacity oracle disagrees with acknowledged effect totals")


def classify(record, manifest, index, mode, dataset):
    scenario = manifest["scenarios"][index]
    seed = ((manifest["seed"] * 0x9E3779B97F4A7C15) & MASK) ^ index
    require(record["round"] == 0 and record["seed"] == seed, "calibration request seed mismatch")
    require(record["engine"] in ENGINES and record["measurement"] == mode and record["scenario"] == scenario, "calibration scenario mismatch")
    require(record.get("baseline_configuration") == engine_configuration(manifest, record["engine"]), "calibration engine configuration mismatch")
    require(record["dataset_sha256"] == dataset, "calibration dataset hash mismatch")
    sample = record.get("sample")
    require(record.get("error") is None and sample is not None, "calibration includes an engine or oracle error")
    warm, measured = sample["warmup"], sample["measured"]
    offered = scenario["offered_rate"]
    require(warm["requests"] == math.ceil(offered * manifest["warmup_seconds"]), "incomplete calibration warmup schedule")
    if mode == "latency":
        require(measured["requests"] == math.ceil(offered * manifest["measure_seconds"]), "incomplete calibration latency schedule")
    if valid_counts(warm) and valid_counts(measured):
        for counts in (warm, measured):
            require(counts["attempts"] == counts["requests"] + counts["retries"], "calibration retry accounting mismatch")
        require(sample.get("verified") and sample.get("oracle_sha256"), "calibration exact oracle missing")
        require(measured["successes"] >= scenario["minimum_requests"] and sample["wall_ns"] > 0, "calibration has insufficient successful requests")
        rate = measured["successes"] * 1e9 / sample["wall_ns"]
        return rate, sample["oracle_sha256"], False
    require(capacity_only(warm) and capacity_only(measured), "calibration attempted to hide a non-capacity failure")
    require(mode == "latency", "saturated calibration has a capacity failure")
    verify_capacity_state(sample, manifest, scenario)
    complete = all(counts["requests"] == counts["successes"] for counts in (warm, measured))
    return 0.0, sample["oracle_sha256"] if complete else None, True


def audit(release_path, directory):
    release = read(release_path)
    require(release.get("purpose") == "release", "expected a calibrated manifest")
    evidence = release["calibration"]
    for field, filename in (
        ("template_sha256", "template.json"),
        ("throughput_manifest_sha256", "manifest.json"),
        ("throughput_samples_sha256", "samples.jsonl"),
        ("latency_samples_sha256", "latency-samples.jsonl"),
        ("environment_sha256", "environment.json"),
    ):
        require(sha(directory / filename) == evidence[field], f"calibration artifact digest mismatch: {filename}")
    configuration = dict(release)
    del configuration["calibration"]
    require(compact_digest(configuration) == evidence["registered_config_sha256"], "registered configuration digest mismatch")
    template, cal = read(directory / "template.json"), read(directory / "manifest.json")
    require(template["purpose"] == "uncalibrated" and cal["purpose"] == "calibration", "incorrect calibration purpose")
    require(template["seed"] == release["seed"] and cal["seed"] == (release["seed"] ^ 0xE9B1A531D74FC8A3), "calibration data seed is not independent")
    require(cal["warmup_seconds"] == 5.0 and cal["measure_seconds"] == 10.0 and cal["rounds"] == 1, "unexpected calibration durations")
    env = read(directory / "environment.json")
    require(env["revision"] == env["build_revision"] == evidence["source_revision"] and env["worktree_state"] == "" and env["build_tree_state"] == "clean" and env["build_profile"] == "release", "calibration source was not a clean release build")
    if "native_experiment_revision" in env:
        revision = env["native_experiment_revision"]
        require(env.get("native_experiment_state") == "clean" and len(revision) == 40 and all(c in "0123456789abcdef" for c in revision) and f"NATIVE_EXPERIMENT_REVISION={revision}" in env["build_configuration"], "native calibration source is not identified and clean")
    platform = [env[name] for name in ("platform", "kernel", "cpu", "filesystem", "build_configuration", "sqlite", "turso")]
    if "cpu_affinity" in env:
        platform.extend(env[name] for name in ("cpu_affinity","memory_affinity","memory_total"))
    require(compact_digest(platform) == evidence["platform_fingerprint"], "calibration platform fingerprint mismatch")
    scenarios = release["scenarios"]
    require(len(template["scenarios"]) == len(cal["scenarios"]) == len(scenarios) == len(evidence["accepted_latency_manifests"]), "calibration matrix mismatch")
    for name, value in template.items():
        if name not in ("purpose", "scenarios", "calibration"):
            require(release.get(name) == value, f"release changed a template field: {name}")
            if name not in ("seed", "warmup_seconds", "measure_seconds", "rounds"):
                require(cal.get(name) == value, f"calibration changed a template field: {name}")
    throughput, latency = records(directory / "samples.jsonl"), records(directory / "latency-samples.jsonl")
    require(len(throughput) == len(scenarios) * 3, "incomplete throughput calibration matrix")
    require(throughput and len(latency) == evidence["latency_attempts"] * 3, "incomplete latency calibration matrix")
    require(len(list(directory.glob("latency-*-*.json"))) == evidence["latency_attempts"], "unexpected number of retained latency stage manifests")
    dataset = throughput[0]["dataset_sha256"]
    by_stage = collections.defaultdict(list)
    for record in latency:
        by_stage[record["manifest_sha256"]].append(record)
    offers = []
    for index, scenario in enumerate(scenarios):
        identity = {k: scenario[k] for k in ("family", "connections", "workset")}
        for original in (template["scenarios"][index], cal["scenarios"][index]):
            require(all(original[k] == v for k, v in identity.items()), "calibration scenario order changed")
        require(cal["scenarios"][index]["offered_rate"] == 100.0 and cal["scenarios"][index]["minimum_requests"] == 1, "unexpected initial warmup calibration rate")
        group = throughput[index * 3:index * 3 + 3]
        require({r["engine"] for r in group} == ENGINES, "unpaired throughput calibration")
        rates = []
        for record in group:
            require(record["manifest_sha256"] == evidence["throughput_manifest_sha256"], "throughput calibration manifest mismatch")
            rate, _, pressure = classify(record, cal, index, "throughput", dataset)
            require(not pressure and rate >= 1.0, "invalid saturated calibration")
            rates.append(rate)
        offered = max(1.0, math.floor(min(rates) * 0.7))
        for attempt in range(6):
            stage_path = directory / f"latency-{index:02}-{attempt}.json"
            stage_hash = sha(stage_path)
            stage = read(stage_path)
            expected = dict(cal)
            expected["purpose"] = "calibration_latency"
            expected["scenarios"] = [dict(s) for s in cal["scenarios"]]
            expected["scenarios"][index]["offered_rate"] = offered
            require(stage == expected, "open-loop stage differs from registered rate progression")
            group = by_stage.pop(stage_hash, [])
            require(len(group) == 3 and {r["engine"] for r in group} == ENGINES, "unpaired latency calibration")
            pressure, oracles = False, set()
            for record in group:
                rate, oracle, limited = classify(record, stage, index, "latency", dataset)
                pressure |= limited or rate < offered * 0.98
                if oracle is not None:
                    oracles.add(oracle)
            require(len(oracles) <= 1, "paired calibration schedules produced different data")
            if not pressure:
                require(stage_hash == evidence["accepted_latency_manifests"][index], "accepted latency stage digest mismatch")
                break
            offered = max(1.0, math.floor(offered * 0.5))
        else:
            raise ValueError("no sustainable common calibration schedule")
        scheduled = math.ceil(offered * release["measure_seconds"])
        require(scheduled >= 100 and scenario["offered_rate"] == offered and scenario["minimum_requests"] == max(100, math.floor(scheduled * 0.9)), "release rate or tail sample floor differs from calibration")
        offers.append(offered)
    require(not by_stage, "unexpected or unused latency calibration records")
    return {"verified": True, "scenarios": len(scenarios), "attempts": evidence["latency_attempts"], "offered_rates": offers, "scope": "calibration audit only, not release performance"}


if __name__ == "__main__":
    try:
        if len(sys.argv) != 3:
            raise ValueError("usage: verify_calibration.py CALIBRATED_MANIFEST CALIBRATION_DIRECTORY")
        print(json.dumps(audit(pathlib.Path(sys.argv[1]), pathlib.Path(sys.argv[2])), indent=2))
    except (OSError, KeyError, TypeError, ValueError) as error:
        print(json.dumps({"verified": False, "error": str(error)}, indent=2))
        sys.exit(1)
