#!/usr/bin/env python3
"""Audit sealed release rounds, interrupted attempts and immutable seed images."""

import hashlib
import json
import math
import pathlib
import sys


def require(condition, message):
    if not condition:
        raise ValueError(message)


def sha(path):
    with path.open("rb") as source:
        return hashlib.file_digest(source, "sha256").hexdigest()


def read(path):
    return json.loads(path.read_text())


def inspect_interrupted(path, manifest, round_number, manifest_hash, dataset_hash):
    engines = ["mqlite", "sqlite", "turso"]
    rotation = (round_number // 2) % 3
    engines = engines[rotation:] + engines[:rotation]
    if round_number % 2:
        engines.reverse()
    count, torn = 0, False
    oracle = None
    with path.open("rb") as source:
        for line in source:
            terminated = line.endswith(b"\n")
            try:
                record = json.loads(line)
            except ValueError:
                require(not terminated, "malformed complete observation in interrupted round")
                torn = True
                break
            index, offset = divmod(count, 6)
            require(index < len(manifest["scenarios"]), "extra interrupted observation")
            seed = (((manifest["seed"] + round_number) * 0x9E3779B97F4A7C15) & ((1 << 64) - 1)) ^ index
            require(
                record["round"] == round_number
                and record["manifest_sha256"] == manifest_hash
                and record["dataset_sha256"] == dataset_hash
                and record["seed"] == seed
                and record["scenario"] == manifest["scenarios"][index]
                and record["engine"] == engines[offset % 3]
                and record["measurement"] == ("throughput" if offset < 3 else "latency"),
                "interrupted round contains an observation with different registered inputs",
            )
            sample = record.get("sample")
            require(record.get("error") is None and sample and sample.get("verified"), "recorded engine failure cannot qualify as an interruption")
            for phase in ("warmup", "measured"):
                counts = sample[phase]
                require(
                    counts["requests"] == counts["successes"]
                    and counts["attempts"] == counts["requests"] + counts["retries"]
                    and all(counts.get(field, 0) == 0 for field in ("failed", "late", "omitted", "unknown", "capacity_failures")),
                    "invalid requests cannot qualify as an interruption",
                )
            scenario = manifest["scenarios"][index]
            require(sample["wall_ns"] > 0 and sample["measured"]["successes"] >= scenario["minimum_requests"], "insufficient interrupted observations")
            require(sample["warmup"]["requests"] == math.ceil(scenario["offered_rate"] * manifest["warmup_seconds"]), "interrupted warmup schedule is incomplete")
            digest = sample.get("oracle_sha256")
            require(isinstance(digest,str) and len(digest)==64 and all(c in "0123456789abcdef" for c in digest), "missing interrupted oracle")
            if offset >= 3:
                require(sample["measured"]["requests"] == math.ceil(scenario["offered_rate"] * manifest["measure_seconds"]), "interrupted latency schedule is incomplete")
                if offset == 3:
                    oracle = digest
                else:
                    require(oracle == digest, "interrupted paired latency oracle mismatch")
            if not terminated:
                torn = True
                break
            count += 1
    require(count < len(manifest["scenarios"]) * 6, "a complete round cannot be excluded as interrupted")
    return {"complete_records": count, "torn_tail": torn}


def audit(directory):
    manifest_path = directory / "manifest.json"
    manifest = read(manifest_path)
    manifest_hash = sha(manifest_path)
    completion = read(directory / "release-complete.json")
    require(completion["manifest_sha256"] == manifest_hash, "completion manifest mismatch")
    dataset = completion["dataset_sha256"]
    seed_root = directory / "seed-images"
    seed = read(seed_root / "index.json")
    require(seed["manifest_sha256"] == manifest_hash and seed["dataset_sha256"] == dataset, "seed index belongs to different inputs")
    actual_names = []
    for engine in ("mqlite", "sqlite", "turso"):
        database = seed_root / engine / "db"
        if database.is_dir():
            actual_names.extend(str(path.relative_to(seed_root)) for path in database.iterdir())
        else:
            actual_names.append(str(database.relative_to(seed_root)))
            for suffix in ("-wal", "-journal"):
                path = pathlib.Path(str(database) + suffix)
                if path.exists():
                    actual_names.append(str(path.relative_to(seed_root)))
    require(sorted(actual_names) == sorted(file["name"] for file in seed["files"]), "seed file set changed")
    for file in seed["files"]:
        path = seed_root / file["name"]
        require(path.is_file() and not path.is_symlink() and path.stat().st_size == file["bytes"] and sha(path) == file["sha256"], "seed image digest or size changed")
    require(len(completion["rounds"]) == manifest["rounds"], "release completion lacks paired rounds")
    combined = hashlib.sha256()
    excluded = 0
    expected_count = len(manifest["scenarios"]) * 6
    for number, accepted in enumerate(completion["rounds"]):
        root = directory / "rounds" / f"{number:04}"
        require(accepted == read(root / "accepted.json") and accepted["round"] == number and accepted["records"] == expected_count, "accepted round marker mismatch")
        attempt = accepted["attempt"]
        require(isinstance(attempt, int) and attempt >= 0, "invalid accepted attempt")
        require(len(list(root.glob("attempt-*.jsonl"))) == attempt + 1, "unexpected round attempts")
        for previous in range(attempt):
            path = root / f"attempt-{previous:04}.jsonl"
            marker = read(root / f"interrupted-{previous:04}.json")
            require(marker["reason"].strip() and marker["sha256"] == sha(path), "interruption evidence changed")
            require(marker["progress"] == inspect_interrupted(path, manifest, number, manifest_hash, dataset), "interrupted observation count changed")
            excluded += 1
        path = root / f"attempt-{attempt:04}.jsonl"
        require(accepted["sha256"] == sha(path) and not (root / f"interrupted-{attempt:04}.json").exists(), "sealed observation digest changed")
        with path.open("rb") as source:
            for chunk in iter(lambda: source.read(1024 * 1024), b""):
                combined.update(chunk)
    require(completion["samples_sha256"] == combined.hexdigest() == sha(directory / "samples.jsonl"), "final sample stream differs from the sealed rounds")
    return {"verified": True, "rounds": manifest["rounds"], "interrupted_attempts": excluded, "samples_sha256": completion["samples_sha256"]}


if __name__ == "__main__":
    try:
        if len(sys.argv) != 2:
            raise ValueError("usage: verify_rounds.py RELEASE_DIRECTORY")
        print(json.dumps(audit(pathlib.Path(sys.argv[1])), indent=2))
    except (OSError, KeyError, TypeError, ValueError) as error:
        print(json.dumps({"verified": False, "error": str(error)}, indent=2))
        sys.exit(1)
