#!/usr/bin/env python3
"""Attest each executable and closed seed before running the stock-layout screen."""

import argparse
import csv
import hashlib
import json
import os
from pathlib import Path
import shutil
import stat
import subprocess
import tempfile

from prepare_stock_layout import (
    BASE,
    CACHE_BUDGET,
    CELLS,
    GEOMETRY_FIELDS,
    VERSION,
    expected_geometry,
    sha_file,
    source_digest,
    write_json,
)

METRICS = (
    "seed case workers round requests requests_per_s sampled_p50_ns sampled_p99_ns "
    "warm_and_measure_native_hits warm_and_measure_native_misses native_weighted_bytes "
    "logical_charged_bytes data_dir_bytes warm_requests process_hwm_kib post_worker_pss_kib "
    "compaction_pending"
).split()
COLUMNS = ["variant", "executable_sha256", "seed_sha256", "geometry_sha256", *METRICS]


def require(condition, message):
    if not condition:
        raise ValueError(message)


def digest_json(value):
    return hashlib.sha256(
        json.dumps(value, separators=(",", ":"), sort_keys=True).encode()
    ).hexdigest()


def read_json(path):
    return json.loads(path.read_bytes())


def load_design(work):
    design = read_json(work / "design.json")
    require(
        design.get("version") == VERSION and design.get("source_revision") == BASE,
        "legacy or unknown diagnostic design; regenerate scratch sources",
    )
    variants = design["variants"]
    require(
        variants in (["stock", "layout4k"], ["stock", "layout4k", "budget8k"]),
        "missing or unexpected variants",
    )
    require(
        design["cache_budget_bytes"] == CACHE_BUDGET
        and design["cells"] == CELLS
        and design["rounds"] == 4
        and design["warmup_seconds"] == design["measure_seconds"] == 3
        and design["latency_sampling_stride"] == 16
        and design["dataset_seed"] == 0x51639A7E93CBD215,
        "study differs from the declared stock-layout matrix",
    )
    require(
        set(design["source_sha256"]) == set(variants)
        and len(set(design["source_sha256"].values())) == len(variants),
        "variant source identities overlap",
    )
    for variant in variants:
        root = work / variant
        require(
            source_digest(root) == design["source_sha256"][variant], f"{variant}: source changed"
        )
        require(
            sha_file(root / "examples/stock_point_canary.rs") == design["example_sha256"],
            f"{variant}: diagnostic driver changed",
        )
    return design


def sync_path(path):
    fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def seed_index(path, *, synchronize=False):
    require(path.is_dir() and not path.is_symlink(), f"invalid seed directory {path}")
    files = {}
    for entry in sorted(path.iterdir()):
        st = entry.lstat()
        require(stat.S_ISREG(st.st_mode), f"unexpected seed member {entry}")
        if synchronize:
            sync_path(entry)
        files[entry.name] = {"bytes": st.st_size, "sha256": sha_file(entry)}
    require(
        "CURRENT" in files and any(n.endswith(".sst") for n in files), f"incomplete seed {path}"
    )
    if synchronize:
        sync_path(path)
        sync_path(path.parent)
    return files


def geometry_arg(point):
    return ",".join(str(point[k]) for k in GEOMETRY_FIELDS)


def observation(stdout, variant, identity, *, measured):
    lines = stdout.splitlines()
    require(len(lines) == (2 if measured else 1), f"{variant}: missing executable attestation")
    proof = lines[0].split()
    require(
        len(proof) == 3 and proof[:2] == ["PROOF", identity],
        f"{variant}: executed object differs from the frozen binary",
    )
    values = list(map(int, proof[2].split(",")))
    require(len(values) == len(GEOMETRY_FIELDS), f"{variant}: incomplete runtime geometry")
    actual = dict(zip(GEOMETRY_FIELDS, values, strict=True))
    require(actual == expected_geometry(variant), f"{variant}: observed geometry differs: {actual}")
    return actual, (lines[1].split() if measured else None)


def different_executables(identities):
    require(len(set(identities.values())) == len(identities), "variants have identical executables")


def distinct_sst_layouts(arms):
    def sst_bytes(arm):
        return sorted(v["sha256"] for k, v in arm["seed_files"].items() if k.endswith(".sst"))

    for name, arm in arms.items():
        if arm["geometry"]["block_bytes"] != arms["stock"]["geometry"]["block_bytes"]:
            require(
                sst_bytes(arm) != sst_bytes(arms["stock"]), f"{name}: physical SSTs alias stock"
            )


def run(work, cpus):
    # Missing independent decoding support must stop before an expensive run.
    from verify_stock_sst import verify_seed

    design = load_design(work)
    variants = design["variants"]
    seed = str(design["dataset_seed"])
    targets = work / "targets"
    targets.mkdir()  # A fresh target and intermediate tree for every build.

    def proc(command, **kwargs):
        return subprocess.run(["taskset", "-c", cpus, *map(str, command)], check=True, **kwargs)

    arms = {}
    with (work / "run.log").open("x") as log:
        for variant in variants:
            target = targets / variant
            target.mkdir()
            env = os.environ | {
                "CARGO_TARGET_DIR": str(target),
                "CARGO_BUILD_BUILD_DIR": str(target / "intermediates"),
            }
            build = proc(
                [
                    "cargo",
                    "build",
                    "--release",
                    "--locked",
                    "--offline",
                    "--message-format=json-render-diagnostics",
                    "--manifest-path",
                    work / variant / "Cargo.toml",
                    "--example",
                    "stock_point_canary",
                ],
                env=env,
                text=True,
                stdout=subprocess.PIPE,
                stderr=log,
            )
            artifacts = []
            for line in build.stdout.splitlines():
                item = json.loads(line)
                if (
                    item.get("reason") == "compiler-artifact"
                    and item.get("executable")
                    and item["target"]["kind"] == ["example"]
                    and item["target"]["name"] == "stock_point_canary"
                ):
                    artifacts.append(Path(item["executable"]).resolve(strict=True))
            require(
                len(artifacts) == 1 and artifacts[0].is_relative_to(target),
                f"{variant}: Cargo did not emit a unique arm-local example",
            )
            frozen = work / (variant + "-bin")
            require(
                not frozen.exists() and not frozen.is_symlink(),
                f"existing frozen executable {frozen}",
            )
            shutil.copy2(artifacts[0], frozen)
            arms[variant] = {
                "executable_sha256": sha_file(frozen),
                "cargo_artifact": str(artifacts[0].relative_to(work)),
                "source_sha256": design["source_sha256"][variant],
            }
        different_executables({name: arm["executable_sha256"] for name, arm in arms.items()})

        def invoke(variant, command):
            exe = work / (variant + "-bin")
            identity = arms[variant]["executable_sha256"]
            result = proc(
                [exe, *command, identity, geometry_arg(expected_geometry(variant))],
                timeout=1800 if command[0] == "seed" else 180,
                stdout=subprocess.PIPE,
                stderr=log,
                text=True,
            )
            return observation(result.stdout, variant, identity, measured=command[0] == "measure")

        # Probe all binaries, then certify all physical seeds before any timing.
        for variant in variants:
            arms[variant]["geometry"], _ = invoke(variant, ["probe"])
        for variant, arm in arms.items():
            directory = work / (variant + "-seed")
            arm["creation_geometry"], _ = invoke(variant, ["seed", directory, seed])
            arm["seed_files"] = seed_index(directory, synchronize=True)
            arm["seed_sha256"] = digest_json(arm["seed_files"])
            geo = arm["geometry"]
            arm["physical"] = verify_seed(directory, geo["block_bytes"], geo["restart_interval"])
            print(f"verified {variant} {arm['executable_sha256']} {geo}", file=log, flush=True)
        distinct_sst_layouts(arms)
        write_json(
            work / "proofs.json",
            {
                "version": VERSION,
                "design_sha256": sha_file(work / "design.json"),
                "cpu_affinity": cpus,
                "arms": arms,
            },
        )

        with (work / "samples.csv").open("x", newline="") as out:
            writer = csv.writer(out, lineterminator="\n")
            writer.writerow(COLUMNS)
            count = 0
            for r in range(design["rounds"]):
                order = variants[r % len(variants) :] + variants[: r % len(variants)]
                for case, workers in design["cells"]:
                    for variant in order:
                        arm = arms[variant]
                        with tempfile.TemporaryDirectory(dir=work, prefix="copy-") as tmp:
                            duplicate = Path(tmp) / "db"
                            proc(
                                [
                                    "cp",
                                    "-a",
                                    "--reflink=auto",
                                    work / (variant + "-seed"),
                                    duplicate,
                                ],
                                stdout=log,
                                stderr=log,
                            )
                            require(
                                seed_index(duplicate, synchronize=True) == arm["seed_files"],
                                f"{variant}: copied trial seed mismatch",
                            )
                            sync_path(work)  # Include the new temp directory entry before prewarm.
                            actual, row = invoke(
                                variant,
                                [
                                    "measure",
                                    duplicate,
                                    seed,
                                    case,
                                    workers,
                                    design["warmup_seconds"],
                                    design["measure_seconds"],
                                    r + 1,
                                ],
                            )
                            require(
                                len(row) == len(METRICS)
                                and row[:4] == [seed, case, str(workers), str(r + 1)],
                                f"{variant}: measured record identity mismatch",
                            )
                            writer.writerow(
                                [
                                    variant,
                                    arm["executable_sha256"],
                                    arm["seed_sha256"],
                                    digest_json(actual),
                                    *row,
                                ]
                            )
                            count += 1
                            out.flush()
                            print(r + 1, case, workers, variant, row[5], file=log, flush=True)
        for variant, arm in arms.items():
            require(
                sha_file(work / (variant + "-bin")) == arm["executable_sha256"],
                "frozen binary changed",
            )
            require(
                seed_index(work / (variant + "-seed")) == arm["seed_files"], "original seed changed"
            )
        write_json(
            work / "complete.json",
            {
                "version": VERSION,
                "records": count,
                "design_sha256": sha_file(work / "design.json"),
                "proofs_sha256": sha_file(work / "proofs.json"),
                "samples_sha256": sha_file(work / "samples.csv"),
            },
        )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("work", type=Path)
    parser.add_argument("--cpus", required=True)
    args = parser.parse_args()
    run(args.work.resolve(), args.cpus)


if __name__ == "__main__":
    main()
