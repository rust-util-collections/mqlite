#!/usr/bin/env python3
"""Materialize private stock-MMDB diagnostic sources without building or timing them."""

import argparse
import hashlib
import io
import json
from pathlib import Path
import subprocess
import tarfile

BASE = "ff4d2b77652050e27ed0173b5a41455ed0383aad"
MIB = 1 << 20
CACHE_BUDGET = 16 * MIB
VERSION = 2
CELLS = [
    ["large-hit", 1],
    ["large-hit", 2],
    ["large-hit", 4],
    ["resident-hit", 1],
    ["resident-hit", 4],
    ["large-miss", 1],
    ["large-miss", 4],
    ["resident-range", 1],
    ["resident-range", 4],
    ["large-range", 1],
    ["large-range", 4],
]
GEOMETRY_FIELDS = (
    "cache_budget_bytes",
    "block_bytes",
    "restart_interval",
    "write_buffer_bytes",
    "requested_native_capacity",
    "segmented_capacity",
    "overflow_capacity",
    "point_shards_capacity",
    "range_shards_capacity",
    "point_hint_bytes",
    "seen_bytes",
)


def expected_geometry(name):
    if name not in ("stock", "layout4k", "budget8k"):
        raise ValueError(f"unknown variant {name}")
    native = (4 if name == "stock" else 6) * MIB
    values = (
        CACHE_BUDGET,
        4096 if name == "layout4k" else 8192,
        4,
        4 * MIB,
        native,
        native,
        native,
        2 * MIB - 32768 * 8,
        (5 if name == "stock" else 1) * MIB,
        32768 * 8,
        2 * 8192 * 8,
    )
    return dict(zip(GEOMETRY_FIELDS, values, strict=True))


def sha_file(path):
    with path.open("rb") as source:
        return hashlib.file_digest(source, "sha256").hexdigest()


def source_digest(root):
    paths = [root / "Cargo.toml", root / "Cargo.lock", root / "tests/borrow_contracts.md"]
    paths.extend((root / "src").rglob("*.rs"))
    paths.append(root / "examples/stock_point_canary.rs")
    digest = hashlib.sha256()
    for path in sorted(paths):
        digest.update(str(path.relative_to(root)).encode() + b"\0" + bytes.fromhex(sha_file(path)))
    return digest.hexdigest()


def write_json(path, value):
    with path.open("x") as output:
        json.dump(value, output, sort_keys=True, indent=2)
        output.write("\n")


def replace_once(path, old, new):
    text = path.read_text()
    if text.count(old) != 1:
        raise ValueError(f"source anchor did not match exactly once: {path}, {old}")
    path.write_text(text.replace(old, new))


# Capture the DbOptions used at the native DB::open call, including creation.
# The diagnostic opens one handle per process, and reads on the opening thread.
STORE_ADDITION = """
thread_local! {
    static OPENED_LAYOUT: RefCell<Option<(PathBuf, [u64; 4])>> = const { RefCell::new(None) };
}

fn diagnostic_open(native: DbOptions, path: &Path) -> mmdb::Result<DB> {
    let actual = [native.block_size as u64, native.block_restart_interval as u64,
                  native.write_buffer_size as u64, native.block_cache_capacity];
    let db = DB::open(native, path)?;
    OPENED_LAYOUT.with(|slot| *slot.borrow_mut() = Some((path.to_owned(), actual)));
    Ok(db)
}

impl Store {
    pub(crate) fn diagnostic_layout(&self, budget: usize) -> Result<[u64; 11]> {
        let [block, restart, buffer, native] = OPENED_LAYOUT.with(|slot| {
            slot.borrow().as_ref().filter(|(path, _)| path == &self.path).map(|(_, v)| *v)
        }).ok_or_else(|| Error::application("no matching native open for layout probe"))?;
        let guard = self.opened.read().unwrap();
        let core = &guard.as_ref().ok_or_else(closed)?.core;
        let pool = core.db.block_cache_pool().usage();
        let [points, ranges, hints, seen] = core.cache.diagnostic_capacities();
        Ok([budget as u64, block, restart, buffer, native, pool.segmented_capacity_bytes,
            pool.overflow_capacity_bytes, points, ranges, hints, seen])
    }
}
"""
CACHE_ADDITION = """
impl ReadCache {
    pub(super) fn diagnostic_capacities(&self) -> [u64; 4] {
        [(self.points.shard_limit * self.points.shards.len()) as u64,
         (self.ranges.shard_limit * self.ranges.shards.len()) as u64,
         std::mem::size_of_val(&*self.point_hints) as u64,
         (std::mem::size_of_val(&*self.seen) + std::mem::size_of_val(&*self.seen_ranges)) as u64]
    }
}
"""
DB_ADDITION = """
impl Database {
    #[doc(hidden)]
    pub fn diagnostic_stock_layout(&self) -> Result<[u64; 11]> {
        self.0.store.diagnostic_layout(self.0.options.cache_size)
    }
}
"""


def instrument(root, variant):
    store = root / "src/storage/mmdb_store.rs"
    cache = root / "src/storage/mmdb_cache.rs"
    if variant != "stock":
        replace_once(
            store,
            "(options.cache_size / 4).max(1024 * 1024) as u64;",
            "(options.cache_size / 8 * 3).max(1024 * 1024) as u64;",
        )
        replace_once(
            cache, "ranges: Cache::new(budget / 16 * 5),", "ranges: Cache::new(budget / 16),"
        )
    if variant == "layout4k":
        replace_once(store, "native.block_size = 8192;", "native.block_size = 4096;")
    for expr in (
        "native, &path",
        "Self::options(options, false)?, path",
        "Self::options(options, false)?, &self.path",
    ):
        replace_once(store, f"DB::open({expr})", f"diagnostic_open({expr})")
    for path, addition in (
        (store, STORE_ADDITION),
        (cache, CACHE_ADDITION),
        (root / "src/database.rs", DB_ADDITION),
    ):
        with path.open("a") as out:
            out.write(addition)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("source", type=Path)
    parser.add_argument("work", type=Path)
    parser.add_argument(
        "--ablate", action="store_true", help="include the 8-KiB rebudget-only control"
    )
    args = parser.parse_args()
    if (
        subprocess.check_output(["git", "-C", args.source, "rev-parse", "HEAD"], text=True).strip()
        != BASE
    ):
        parser.error("expected calibration revision " + BASE)
    args.work.mkdir(mode=0o700)
    archive = subprocess.check_output(
        [
            "git",
            "-C",
            args.source,
            "archive",
            BASE,
            "Cargo.toml",
            "Cargo.lock",
            "src",
            "tests/borrow_contracts.md",
        ]
    )
    example = Path(__file__).with_name("stock_point_canary.rs")
    variants = ["stock", "layout4k"] + (["budget8k"] if args.ablate else [])
    source_ids = {}
    for variant in variants:
        root = args.work / variant
        root.mkdir()
        with tarfile.open(fileobj=io.BytesIO(archive)) as tar:
            tar.extractall(root, filter="data")
        (root / "examples").mkdir()
        (root / "examples/stock_point_canary.rs").write_bytes(example.read_bytes())
        instrument(root, variant)
        source_ids[variant] = source_digest(root)
    write_json(
        args.work / "design.json",
        {
            "version": VERSION,
            "source_revision": BASE,
            "example_sha256": sha_file(example),
            "variants": variants,
            "source_sha256": source_ids,
            "cache_budget_bytes": CACHE_BUDGET,
            "dataset_seed": 0x51639A7E93CBD215,
            "cells": CELLS,
            "rounds": 4,
            "warmup_seconds": 3,
            "measure_seconds": 3,
            "latency_sampling_stride": 16,
        },
    )
    print(args.work)


if __name__ == "__main__":
    main()
