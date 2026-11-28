"""Regression tests for aliased builds, mislabeled seeds and unattested samples."""

import csv
from pathlib import Path
import tempfile
import unittest

from prepare_stock_layout import expected_geometry, sha_file
from run_stock_layout import (
    COLUMNS,
    different_executables,
    digest_json,
    geometry_arg,
    observation,
    seed_index,
)
from summarize_stock_layout import audited_records, validate_proofs


class LayoutIdentity(unittest.TestCase):
    variants = ["stock", "layout4k"]

    def bundle(self, root):
        design = {"variants": self.variants, "source_sha256": {}}
        arms = {}
        for variant in self.variants:
            source_id = f"source-{variant}"
            design["source_sha256"][variant] = source_id
            artifact = root / "targets" / variant / "release/examples/stock_point_canary"
            artifact.parent.mkdir(parents=True)
            frozen = root / f"{variant}-bin"
            artifact.write_bytes(variant.encode())
            frozen.write_bytes(artifact.read_bytes())
            path = root / f"{variant}-seed"
            path.mkdir()
            (path / "CURRENT").write_bytes(b"MANIFEST-000001")
            (path / "000004.sst").write_bytes(variant.encode())
            files = seed_index(path)
            geo = expected_geometry(variant)
            arms[variant] = {
                "geometry": geo,
                "creation_geometry": geo.copy(),
                "source_sha256": source_id,
                "executable_sha256": sha_file(frozen),
                "cargo_artifact": str(artifact.relative_to(root)),
                "seed_files": files,
                "seed_sha256": digest_json(files),
                "physical": self.physical(path, geo["block_bytes"], geo["restart_interval"]),
            }
        return design, arms

    @staticmethod
    def physical(path, block_size, restart):
        # Independent decoder has its own structural tests; keep these fixtures tiny.
        data = (path / "000004.sst").read_bytes()
        if data != (b"stock" if block_size == 8192 else b"layout4k") or restart != 4:
            raise ValueError("wrong physical SST layout")
        return {"sample_digest": sha_file(path / "000004.sst")}

    def test_alias_is_rejected_even_with_different_labels_and_sources(self):
        with self.assertRaisesRegex(ValueError, "identical executables"):
            different_executables({"stock": "a" * 64, "layout4k": "a" * 64})
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            design, arms = self.bundle(root)
            validate_proofs(root, design, arms, self.physical)
            # Reproduce the shared-target failure: both copied release binaries are stock.
            stock = (root / "stock-bin").read_bytes()
            (root / "layout4k-bin").write_bytes(stock)
            (root / arms["layout4k"]["cargo_artifact"]).write_bytes(stock)
            arms["layout4k"]["executable_sha256"] = arms["stock"]["executable_sha256"]
            with self.assertRaisesRegex(ValueError, "identical executables"):
                validate_proofs(root, design, arms, self.physical)

    def test_runtime_geometry_and_executed_binary_must_both_match(self):
        identity = "a" * 64
        geo = expected_geometry("layout4k")
        valid = f"PROOF {identity} {geometry_arg(geo)}\n"
        self.assertEqual(observation(valid, "layout4k", identity, measured=False), (geo, None))
        for field in (
            "block_bytes",
            "restart_interval",
            "requested_native_capacity",
            "segmented_capacity",
            "overflow_capacity",
            "point_shards_capacity",
            "range_shards_capacity",
            "point_hint_bytes",
            "seen_bytes",
        ):
            with self.subTest(field=field), self.assertRaisesRegex(ValueError, "observed geometry"):
                bad = dict(geo)
                bad[field] += 1
                observation(
                    f"PROOF {identity} {geometry_arg(bad)}", "layout4k", identity, measured=False
                )
        with self.assertRaisesRegex(ValueError, "executed object"):
            observation(valid, "layout4k", "b" * 64, measured=False)
        with self.assertRaisesRegex(ValueError, "missing executable attestation"):
            observation("12345 large-hit 1 1", "layout4k", identity, measured=True)

    def test_source_or_seed_substitution_and_physical_mismatch_are_rejected(self):
        for mode in ("source", "seed", "physical", "build_path"):
            with self.subTest(mode=mode), tempfile.TemporaryDirectory() as tmp:
                root = Path(tmp)
                design, arms = self.bundle(root)
                arm = arms["layout4k"]
                if mode == "source":
                    arm["source_sha256"] = "wrong-source"
                elif mode == "build_path":
                    arm["cargo_artifact"] = arms["stock"]["cargo_artifact"]
                else:
                    path = root / "layout4k-seed"
                    (path / "000004.sst").write_bytes(b"stock")
                    if mode == "physical":
                        # Forging the hash index cannot make the geometry right.
                        arm["seed_files"] = seed_index(path)
                        arm["seed_sha256"] = digest_json(arm["seed_files"])
                with self.assertRaises(ValueError):
                    validate_proofs(root, design, arms, self.physical)

    def test_legacy_or_mislabeled_samples_are_never_summarized(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            design, arms = self.bundle(root)
            design.update(cells=[["large-hit", 1]], dataset_seed=123, rounds=1)
            samples = root / "samples.csv"
            samples.write_text("variant,seed,case,workers,round\nstock,123,large-hit,1,1\n")
            with self.assertRaisesRegex(ValueError, "per-observation provenance"):
                audited_records(root, design, arms)
            rows = []
            for variant, arm in arms.items():
                rows.append(
                    dict.fromkeys(COLUMNS, "1")
                    | {
                        "variant": variant,
                        "compaction_pending": "false",
                        "executable_sha256": arm["executable_sha256"],
                        "seed_sha256": arm["seed_sha256"],
                        "geometry_sha256": digest_json(arm["geometry"]),
                        "seed": "123",
                        "case": "large-hit",
                    }
                )

            def emit():
                with samples.open("w", newline="") as out:
                    wr = csv.DictWriter(out, COLUMNS)
                    wr.writeheader()
                    wr.writerows(rows)

            emit()
            self.assertEqual(len(audited_records(root, design, arms)), 2)
            rows[1]["compaction_pending"] = "true"
            emit()
            with self.assertRaisesRegex(ValueError, "invalid sample"):
                audited_records(root, design, arms)
            rows[1]["compaction_pending"] = "false"
            rows[1]["executable_sha256"] = rows[0]["executable_sha256"]
            emit()
            with self.assertRaisesRegex(ValueError, "sample provenance mismatch"):
                audited_records(root, design, arms)


if __name__ == "__main__":
    unittest.main()
