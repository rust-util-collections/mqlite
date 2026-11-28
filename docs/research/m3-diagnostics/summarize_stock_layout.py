#!/usr/bin/env python3
"""Audit runtime, binary and physical SST evidence, then summarize complete pairs."""

import csv
import json
import math
from pathlib import Path
import statistics
import sys

from prepare_stock_layout import VERSION, expected_geometry, sha_file
from run_stock_layout import (
    COLUMNS,
    different_executables,
    digest_json,
    distinct_sst_layouts,
    load_design,
    read_json,
    require,
    seed_index,
)


def validate_proofs(work, design, arms, verify_seed):
    variants = design["variants"]
    require(set(arms) == set(variants), "missing or unexpected variant identity")
    different_executables({v: arms[v]["executable_sha256"] for v in variants})
    for variant in variants:
        arm = arms[variant]
        geo = expected_geometry(variant)
        require(
            arm["geometry"] == arm["creation_geometry"] == geo,
            f"{variant}: native/cache geometry proof differs",
        )
        require(
            arm["source_sha256"] == design["source_sha256"][variant], f"{variant}: source differs"
        )
        exe = work / (variant + "-bin")
        require(
            exe.is_file() and not exe.is_symlink() and sha_file(exe) == arm["executable_sha256"],
            f"{variant}: frozen executable changed or missing",
        )
        artifact = (work / arm["cargo_artifact"]).resolve(strict=True)
        require(
            artifact.is_relative_to(work / "targets" / variant)
            and sha_file(artifact) == arm["executable_sha256"],
            f"{variant}: Cargo build identity differs from frozen executable",
        )
        path = work / (variant + "-seed")
        require(
            seed_index(path) == arm["seed_files"]
            and digest_json(arm["seed_files"]) == arm["seed_sha256"],
            f"{variant}: seed hashes disagree",
        )
        physical = verify_seed(path, geo["block_bytes"], geo["restart_interval"])
        require(
            bool(physical) and physical == arm["physical"],
            f"{variant}: native SST evidence differs",
        )
    distinct_sst_layouts(arms)


def audited_records(work, design, arms):
    observed = {}
    with (work / "samples.csv").open(newline="") as source:
        reader = csv.DictReader(source)
        require(reader.fieldnames == COLUMNS, "missing required per-observation provenance")
        for row in reader:
            variant = row["variant"]
            require(variant in arms, f"unknown sample variant {variant}")
            arm = arms[variant]
            require(
                row["executable_sha256"] == arm["executable_sha256"]
                and row["geometry_sha256"] == digest_json(arm["geometry"])
                and row["seed_sha256"] == arm["seed_sha256"],
                f"{variant}: sample provenance mismatch",
            )
            key = row["case"], int(row["workers"]), int(row["round"]), variant
            require(key not in observed, f"duplicate sample {key}")
            rate = float(row["requests_per_s"])
            require(
                int(row["seed"]) == design["dataset_seed"]
                and int(row["requests"]) > 0
                and int(row["warm_requests"]) > 0
                and math.isfinite(rate)
                and rate > 0
                and row["compaction_pending"] == "false"
                and 0 < int(row["sampled_p50_ns"]) <= int(row["sampled_p99_ns"]),
                f"{key}: invalid sample",
            )
            observed[key] = row
    expected = {
        (case, n, r, v)
        for case, n in design["cells"]
        for v in design["variants"]
        for r in range(1, design["rounds"] + 1)
    }
    require(
        set(observed) == expected,
        f"unexpected matrix: {len(observed)} records, expected {len(expected)}",
    )
    return observed


def summarize(work):
    work = work.resolve()
    design = load_design(work)
    complete = read_json(work / "complete.json")
    proofs = read_json(work / "proofs.json")
    require(
        complete["version"] == proofs["version"] == VERSION
        and sha_file(work / "design.json") == complete["design_sha256"] == proofs["design_sha256"]
        and sha_file(work / "proofs.json") == complete["proofs_sha256"]
        and sha_file(work / "samples.csv") == complete["samples_sha256"],
        "run completion evidence differs",
    )
    from verify_stock_sst import verify_seed

    arms = proofs["arms"]
    validate_proofs(work, design, arms, verify_seed)
    g = audited_records(work, design, arms)
    require(complete["records"] == len(g), "completion count differs")

    output = []
    for case, workers in design["cells"]:
        for variant in design["variants"][1:]:
            rows = [
                (g[case, workers, i, "stock"], g[case, workers, i, variant])
                for i in range(1, design["rounds"] + 1)
            ]
            ratios = {
                m: statistics.median(float(b[m]) / float(a[m]) for a, b in rows)
                for m in ("requests_per_s", "sampled_p99_ns")
            }
            builds = list(zip(*rows))
            misses = [
                statistics.median(
                    int(r["warm_and_measure_native_misses"])
                    / (int(r["requests"]) + int(r["warm_requests"]))
                    for r in rs
                )
                for rs in builds
            ]
            output.append(
                {
                    "case": case,
                    "connections": workers,
                    "candidate": variant,
                    "paired_ratio": ratios,
                    "native_misses_per_request_stock_candidate": misses,
                    "median_requests_s_stock_candidate": [
                        statistics.median(float(r["requests_per_s"]) for r in rs) for rs in builds
                    ],
                    "median_sampled_service_p99_ns_stock_candidate": [
                        statistics.median(int(r["sampled_p99_ns"]) for r in rs) for rs in builds
                    ],
                    "max_weighted_caches_bytes_stock_candidate": [
                        max(
                            int(r["native_weighted_bytes"]) + int(r["logical_charged_bytes"])
                            for r in rs
                        )
                        for rs in builds
                    ],
                    "max_process_hwm_kib_stock_candidate": [
                        max(int(r["process_hwm_kib"]) for r in rs) for rs in builds
                    ],
                }
            )
    return {
        "scope": "screening canary only; no release score",
        "verified": True,
        "proofs_sha256": complete["proofs_sha256"],
        "samples_sha256": complete["samples_sha256"],
        "arm_executables": {v: arms[v]["executable_sha256"] for v in design["variants"]},
        "cases": output,
    }


if __name__ == "__main__":
    if len(sys.argv) != 2:
        sys.exit("usage: summarize_stock_layout.py RUN_DIRECTORY")
    try:
        print(json.dumps(summarize(Path(sys.argv[1])), indent=2))
    except (ImportError, KeyError, OSError, TypeError, ValueError) as error:
        sys.exit(f"invalid diagnostic: {error}")
