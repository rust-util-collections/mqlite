"""Independent tiny v2 tables and checked-in closed physical fixture."""

import hashlib
import os
from pathlib import Path
import struct
import tempfile
import unittest
import zlib

from verify_stock_sst import MAGIC, study, validate_study, verify_seed


def vint(n):
    b = bytearray()
    while n >= 128:
        b.append(128 | n & 127)
        n >>= 7
    return bytes(b) + bytes([n])


def pack(entries, restart):
    content = bytearray()
    points = []
    prev = b""
    for i, (key, val) in enumerate(entries):
        common = 0
        if i % restart == 0:
            points.append(len(content))
        else:
            while common < min(len(prev), len(key)) and prev[common] == key[common]:
                common += 1
        tail = key[common:]
        content += vint(common) + vint(len(tail)) + vint(len(val)) + tail + val
        prev = key
    if not points:
        points = [0]
    return (
        bytes(content)
        + b"".join(struct.pack("<I", p) for p in points)
        + struct.pack("<I", len(points))
    )


def native_file(path, role, threshold, restart, crossing=False, bad_first=False, dup_handle=False):
    buf = bytearray()

    def emit(data):
        h = struct.pack("<QQ", len(buf), len(data))
        buf.extend(data + b"\0" + struct.pack("<I", zlib.crc32(data + b"\0") & 0xFFFFFFFF))
        return h

    chunks = []
    entries = []
    estimate = 8
    last = b""
    # Construct only enough blocks to differentiate the two native builder thresholds.
    idx = 0
    while len(chunks) < 3:
        idx += 1
        u = bytes([role]) + struct.pack(">Q", 1) + bytes([0]) + struct.pack(">I", 0x80000000 + idx)
        k = u + ((2**64 - 1) ^ ((idx << 8) | 1)).to_bytes(8, "big")
        v = b"x" * 276 if role == 2 else b""
        common = 0
        if len(entries) % restart:
            while common < min(len(last), len(k)) and last[common] == k[common]:
                common += 1
        elif entries:
            estimate += 4
        suffix = len(k) - common
        estimate += len(vint(common)) + len(vint(suffix)) + len(vint(len(v))) + suffix + len(v)
        entries.append((k, v))
        last = k
        if estimate >= threshold:
            chunks.append(entries)
            entries = []
            estimate = 8
            last = b""
    chunks.append([(k[:-8] + b"z" + k[-8:], v)])
    data = []
    for j, chunk in enumerate(chunks):
        h = emit(pack(chunk, restart))
        if dup_handle and j == 1:
            h = data[0][0]
        data.append((h, chunk[0][0], chunk[-1][0]))
    m = emit(pack([], 1))
    roots = []
    for spans in [data[:2], data[2:]]:
        leaf = []
        for h, low, sep in spans:
            if crossing:
                # Make the data handle point into the meta block, with a valid leaf CRC.
                h = m
            first = (bytes([1]) + low[1:]) if bad_first else low
            leaf.append((sep, h + struct.pack("<I", len(first)) + first + b"\0\0"))
        lh = emit(pack(leaf, 1))
        roots.append((leaf[-1][0], lh))
    # Two backward-linked directory pages. Footer points to the most recent.
    root = bytes(16)
    for entry in roots:
        root = emit(pack([entry], 999) + root)
    buf.extend(m + root + bytes(8) + struct.pack("<Q", MAGIC))
    path.write_bytes(buf)


class Tests(unittest.TestCase):
    def setUp(self):
        t = tempfile.TemporaryDirectory()
        self.addCleanup(t.cleanup)
        self.d = Path(t.name)

    def samples(self, n=4096, ri=4):
        native_file(self.d / "000004.sst", 2, n, ri)
        native_file(self.d / "000005.sst", 3, n, ri)

    def test_both_layouts_and_both_physical_roles(self):
        for n in (4096, 8192):
            self.samples(n)
            r = verify_seed(self.d, n, 4)
            self.assertEqual(len(r["files"]), 2)
            self.assertEqual(set(r["role_evidence"]), {"rows", "indexes"})
            self.assertTrue(
                all(
                    x["verified_full_blocks"] >= 2
                    and x["target_interval"][0] <= n <= x["target_interval"][1]
                    for x in r["role_evidence"].values()
                )
            )
            self.assertLessEqual(r["read_bytes"], r["max_read_bytes"])
            for f in r["files"]:
                self.assertEqual(f["index_partitions"], 2)
                self.assertEqual(
                    f["file_sha256"], hashlib.sha256((self.d / f["file"]).read_bytes()).hexdigest()
                )
            with self.assertRaisesRegex(ValueError, "expected target"):
                verify_seed(self.d, 12288 - n, 4)
            with self.assertRaisesRegex(ValueError, "restart interval"):
                verify_seed(self.d, n, 16)

    def test_inconsistent_reported_threshold_is_rejected(self):
        native_file(self.d / "000001.sst", 2, 8192, 4)
        native_file(self.d / "000002.sst", 3, 8192, 4)
        report = study(self.d)
        sample = next(b for b in report["files"][0]["sampled"] if not b["terminal"])
        sample["threshold_upper"] = 6000
        with self.assertRaisesRegex(ValueError, "inconsistent reported block size"):
            validate_study(report, 8192, 4)

    def test_layout_mismatch_only_in_index_file(self):
        self.samples(8192)
        native_file(self.d / "000005.sst", 3, 4096, 4)
        with self.assertRaisesRegex(ValueError, "000005.sst.*expected target"):
            verify_seed(self.d, 8192, 4)

    def test_data_metadata_overlap_and_crc_and_first_key(self):
        f = self.d / "000001.sst"
        for opt in ["crossing", "bad_first", "dup_handle"]:
            native_file(f, 2, 4096, 4, **{opt: True})
            with self.subTest(opt=opt), self.assertRaises(ValueError):
                study(f)
        native_file(f, 2, 4096, 4)
        with f.open("r+b") as t:
            t.seek(100)
            t.write(b"!")
        with self.assertRaisesRegex(ValueError, "CRC mismatch"):
            study(f)

    def test_real_fixture(self):
        fixture = Path(__file__).resolve().parents[3] / "tests/fixtures/mmdb-v1"
        path = Path(os.environ.get("MQLITE_SST_FIXTURE", fixture)) / "000004.sst"
        if not path.is_file():
            self.skipTest("unavailable closed fixture")
        r = study(path)
        f = r["files"][0]
        self.assertEqual(
            f["file_sha256"], "2dfdf908e49b65941e603c31d14e51824c6107ed635d9b7757eae5f6cf1813d6"
        )
        self.assertEqual(
            f["sampled"][0]["roles"],
            {"meta": 5, "catalog": 9, "rows": 4, "indexes": 9, "unique": 1},
        )
        self.assertEqual(f["sampled"][0]["logical_bytes"], 1345)
        with self.assertRaisesRegex(ValueError, "insufficient nonterminal"):
            verify_seed(path, 8192, 4)


if __name__ == "__main__":
    unittest.main()
