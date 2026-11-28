#!/usr/bin/env python3
"""Offline, bounded geometry checks for CLOSED MMDB 6.0.5 uncompressed point-key seeds."""

from collections import Counter, defaultdict
import hashlib
import json
import os
from pathlib import Path
import stat
import struct
import sys
import zlib

MAGIC = 0x4D4D444253535402
MAX_READ = 32 * 1024**2  # across all candidate SSTs in one closed seed
MAX_BLOCK = 1024**2
MAX_FILES = 512
ROLES = ("meta", "catalog", "rows", "indexes", "unique")


def need(condition, message):
    if not condition:
        raise ValueError(message)


def varint(buf, at, end):
    value = 0
    for n in range(5):
        need(at < end, "truncated varint")
        byte = buf[at]
        at += 1
        need(n < 4 or byte <= 15, "varint32 overflow")
        value |= (byte & 127) << (7 * n)
        if byte < 128:
            return value, at
    raise ValueError("varint32 overflow")


def unpack_block(data):
    need(len(data) >= 8, "short prefix block")
    count = int.from_bytes(data[-4:], "little")
    end = len(data) - 4 * (count + 1)
    need(count > 0 and end >= 0, "invalid restart count")
    offsets = list(struct.unpack_from(f"<{count}I", data, end))
    need(
        offsets[0] == 0 and all(a < b for a, b in zip(offsets, offsets[1:])),
        "invalid restart offset",
    )
    need((end == 0 and count == 1) or offsets[-1] < end, "restart outside entries")
    entries, segments = [], []
    for start, stop in zip(offsets, offsets[1:] + [end]):
        at = start
        first = len(entries)
        key = b""
        while at < stop:
            pos = at
            shared, at = varint(data, at, stop)
            suffix, at = varint(data, at, stop)
            size, at = varint(data, at, stop)
            need(
                shared <= len(key) and at + suffix + size <= stop,
                "bad shared prefix or entry length",
            )
            key = key[:shared] + data[at : at + suffix]
            at += suffix
            entries.append((key, data[at : at + size], pos))
            at += size
        segments.append(len(entries) - first)
    return entries, segments


def ikey(key, point=False):
    need(
        len(key) >= 8 and (255 ^ key[-1]) in ((0, 1) if point else (0, 1, 2)),
        "bad native internal key",
    )
    return key[:-8], key[-8:]


def handle(buf):
    need(len(buf) == 16, "bad handle size")
    return struct.unpack("<QQ", buf)


def extent(h):
    return h[0] + h[1] + 5


def index_entry(val):
    need(len(val) >= 22, "short leaf value")
    h = handle(val[:16])
    size = struct.unpack_from("<I", val, 16)[0]
    need(22 + size <= len(val), "truncated first-key bounds")
    first = val[20 : 20 + size]
    pos = 20 + size
    props = struct.unpack_from("<H", val, pos)[0]
    pos += 2
    for _ in range(2 * props):
        need(pos + 2 <= len(val), "truncated property")
        size = struct.unpack_from("<H", val, pos)[0]
        pos += 2 + size
    need(pos == len(val), "invalid leaf property framing")
    return h, first


class Reader:
    def __init__(self, fd, size, budget):
        self.fd, self.size, self.budget = fd, size, budget
        self.read_bytes = 0
        self.hash = hashlib.sha256()

    def read(self, at, length):
        need(
            0 <= at <= self.size and length <= MAX_BLOCK and at + length <= self.size,
            "out-of-bounds or oversized read",
        )
        need(self.budget[0] + length <= MAX_READ, "whole-seed sampled I/O budget exhausted")
        data = os.pread(self.fd, length, at)
        need(len(data) == length, "short read")
        self.budget[0] += length
        self.read_bytes += length
        self.hash.update(struct.pack("<QQ", at, length))
        self.hash.update(data)
        return data

    def block(self, h):
        need(h[1] > 0 and extent(h) <= self.size - 48, "bad block extent")
        raw = self.read(h[0], h[1] + 5)
        need(
            (zlib.crc32(raw[:-4]) & 0xFFFFFFFF) == int.from_bytes(raw[-4:], "little"),
            "native block CRC mismatch",
        )
        need(raw[-5] == 0, f"compression {raw[-5]} outside stock uncompressed geometry study")
        return raw[:-5]


def pick(indices):
    n = len(indices)
    return [indices[i] for i in sorted({0, (n - 1) // 3, 2 * (n - 1) // 3, n - 1})]


def stat_id(st):
    return st.st_dev, st.st_ino, st.st_size, st.st_mtime_ns, st.st_ctime_ns


def inspect_file(path, budget):
    fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    try:
        s = os.fstat(fd)
        need(stat.S_ISREG(s.st_mode) and s.st_size >= 48, "expected a closed, regular SST v2")
        r = Reader(fd, s.st_size, budget)
        foot = r.read(s.st_size - 48, 48)
        need(int.from_bytes(foot[40:], "little") == MAGIC, "wrong MMDB footer magic")
        meta, head = handle(foot[:16]), handle(foot[16:32])
        need(extent(head) == s.st_size - 48, "directory head/footer mismatch")
        md, _ = unpack_block(r.block(meta))
        meta_floor = meta[0]
        reserved = [(meta[0], extent(meta), "metaindex")]
        for k, v, _ in md:
            if k in (b"filter.bloom", b"filter.prefix"):
                h = handle(v)
                need(h[1] and extent(h) <= meta[0], "invalid filter handle")
                reserved.append((h[0], extent(h), "filter"))
                meta_floor = min(meta_floor, h[0])
            elif k == b"rangedelblock":
                raise ValueError("range deletion SST outside closed point-seed workload")
        pages = []
        while True:
            raw = r.block(head)
            need(len(raw) >= 24, "truncated directory")
            refs, _ = unpack_block(raw[:-16])
            reserved.append((head[0], extent(head), "directory"))
            page = []
            for sep, v, _ in refs:
                leaf = handle(v)
                need(
                    leaf[1] and extent(leaf) <= head[0], "index leaf overlaps or follows directory"
                )
                page.append((sep, leaf))
            pages.append(page)
            prev = handle(raw[-16:])
            if prev == (0, 0):
                break
            need(prev[1] and extent(prev) <= head[0], "unordered directory predecessor")
            head = prev
        partitions = [p for page in reversed(pages) for p in page]
        indexed = []
        prev_sep = prev_leaf = prev_data = None
        for sep, leaf in partitions:
            need(prev_leaf is None or extent(prev_leaf) <= leaf[0], "unordered index leaf handles")
            prev_leaf = leaf
            reserved.append((leaf[0], extent(leaf), "index leaf"))
            rows, segs = unpack_block(r.block(leaf))
            need(
                rows and all(n == 1 for n in segs) and rows[-1][0] == sep,
                "invalid leaf restart/partition high bound",
            )
            for high, val, _ in rows:
                h, low = index_entry(val)
                ilow, ihigh = ikey(low, True), ikey(high)
                need(ilow[0] and ilow[0][0] < len(ROLES), "unrecognized mqlite first user key")
                need(
                    ilow <= ihigh and (prev_sep is None or prev_sep < ilow),
                    "unordered indexed keys",
                )
                need(
                    h[1]
                    and extent(h) <= min(leaf[0], meta_floor)
                    and (prev_data is None or extent(prev_data) <= h[0]),
                    "unordered/out-of-bounds data handles",
                )
                indexed.append((h, low, high))
                prev_sep, prev_data = ihigh, h
        # Leaves/directory pages may be interleaved with data. All roles must be disjoint.
        spans = sorted(reserved + [(h[0], extent(h), "data") for h, _, _ in indexed])
        need(all(x[1] <= y[0] for x, y in zip(spans, spans[1:])), "overlapping native block roles")
        by_role = defaultdict(list)
        for i, (h, low, high) in enumerate(indexed):
            # Distinguish terminal (possibly underfilled) from full blocks of each keyspace.
            by_role[(low[0], i == len(indexed) - 1)].append(i)
        chosen = sorted({i for group in by_role.values() for i in pick(group)})
        observed = []
        for i in chosen:
            h, low, high = indexed[i]
            raw = r.block(h)
            entries, segs = unpack_block(raw)
            need(entries and entries[0][0] == low, "data first-key bound mismatch")
            keys = [ikey(key, True) for key, v, pos in entries]
            need(
                all(a < b for a, b in zip(keys, keys[1:])) and keys[-1] <= ikey(high),
                "out-of-order/key bounds in data",
            )
            need(all(k[0] and k[0][0] < len(ROLES) for k in keys), "unrecognized mqlite user key")
            roles = Counter(ROLES[k[0][0]] for k in keys)
            # BlockBuilder::estimated_size before adding the last entry; its optional new restart didn't yet exist.
            prev_restarts = len(segs) - int(segs[-1] == 1 and len(segs) > 1)
            before_last = entries[-1][2] + 4 * prev_restarts + 4
            observed.append(
                dict(
                    offset=h[0],
                    stored_bytes=h[1],
                    logical_bytes=len(raw),
                    entries=len(entries),
                    roles=dict(roles),
                    terminal=i == len(indexed) - 1,
                    threshold_lower=before_last + 1,
                    threshold_upper=None if i == len(indexed) - 1 else len(raw),
                    complete_restart_intervals=sorted(set(segs[:-1])),
                    tail_entries=segs[-1],
                    max_value_bytes=max(len(v) for _, v, _ in entries),
                    crc32=f"{zlib.crc32(raw + bytes([0])) & 0xFFFFFFFF:08x}",
                )
            )
        per_file = None
        if s.st_size <= 32768:
            per_file = hashlib.sha256(r.read(0, s.st_size)).hexdigest()
        need(stat_id(s) == stat_id(os.fstat(fd)), "file changed while being sampled")
        return {
            "file": path.name,
            "size_bytes": s.st_size,
            "file_sha256": per_file,
            "verified_regions_sha256": r.hash.hexdigest(),
            "read_bytes": r.read_bytes,
            "data_block_handles": len(indexed),
            "index_partitions": len(partitions),
            "sampled": observed,
            "first_key_role_counts": dict(Counter(ROLES[low[0]] for h, low, high in indexed)),
        }
    finally:
        os.close(fd)


def study(path):
    path = Path(path)
    need(not path.is_symlink(), "supply a closed seed or SST directly, not a symlink")
    directory = path.is_dir()

    def inventory():
        files = sorted(path.glob("*.sst")) if directory else [path]
        need(0 < len(files) <= MAX_FILES, "no SST files or file count exceeded the I/O bound")
        return [(f, stat_id(f.lstat())) for f in files]

    before = inventory()
    budget = [0]
    out = []
    for f, _ in before:
        try:
            out.append(inspect_file(f, budget))
        except (OSError, ValueError, struct.error) as e:
            raise ValueError(f"{f}: {e}") from e
    need(before == inventory(), "SST identities changed during directory observation")
    return {
        "format": "MMDB 6.0.5 SST v2, uncompressed",
        "scope": "sampled closed seed data handles",
        "source_revision": "bbfd67e314a799f48863be8ad5bf6819d17f22e8",
        "read_bytes": budget[0],
        "max_read_bytes": MAX_READ,
        "files": out,
    }


def verify_seed(path: Path, block_size: int, restart_interval: int) -> dict:
    """Validate 4/8 KiB layout and restarts on the controlled uniform-row plus secondary-index seed."""
    return validate_study(study(path), block_size, restart_interval)


def validate_study(report, block_size, restart_interval):
    need(
        block_size in (4096, 8192) and type(restart_interval) is int and restart_interval > 0,
        "unsupported expected layout",
    )
    evidence = defaultdict(list)
    for f in report["files"]:
        for b in f["sampled"]:
            label = f"{f['file']} offset {b['offset']}"
            need(
                all(n == restart_interval for n in b["complete_restart_intervals"])
                and 1 <= b["tail_entries"] <= restart_interval,
                f"{label}: unexpected restart interval",
            )
            upper = b["threshold_upper"]
            need(
                upper == (None if b["terminal"] else b["logical_bytes"]),
                f"{label}: inconsistent reported block size and threshold",
            )
            need(
                b["threshold_lower"] <= block_size and (upper is None or block_size <= upper),
                f"{label}: expected target {block_size} outside stock-builder interval [{b['threshold_lower']},{b['threshold_upper']}]",
            )
            if not b["terminal"] and len(b["roles"]) == 1 and b["complete_restart_intervals"]:
                evidence[next(iter(b["roles"]))].append(b)
    role_ranges = {}
    for role in ("rows", "indexes"):
        blocks = evidence[role]
        need(blocks, f"insufficient nonterminal, homogeneous {role} data-block evidence")
        lo = max(b["threshold_lower"] for b in blocks)
        hi = min(b["threshold_upper"] for b in blocks)
        other = 8192 if block_size == 4096 else 4096
        need(lo <= block_size <= hi and not lo <= other <= hi, f"{role}: 4/8 KiB targets ambiguous")
        sizes = sorted(b["logical_bytes"] for b in blocks)
        role_ranges[role] = dict(
            verified_full_blocks=len(blocks),
            target_interval=[lo, hi],
            min_logical_bytes=sizes[0],
            median_logical_bytes=sizes[len(sizes) // 2],
            max_logical_bytes=sizes[-1],
        )
    report.update(
        expected_block_size=block_size,
        expected_restart_interval=restart_interval,
        role_evidence=role_ranges,
    )
    return report


if __name__ == "__main__":
    try:
        if len(sys.argv) == 3 and sys.argv[1] == "inspect":
            report = study(Path(sys.argv[2]))
        elif len(sys.argv) == 5 and sys.argv[1] == "verify":
            report = verify_seed(Path(sys.argv[2]), int(sys.argv[3]), int(sys.argv[4]))
        else:
            raise ValueError(
                "usage: verify_stock_sst.py inspect CLOSED_DB_OR_SST | verify CLOSED_DB_OR_SST 4096|8192 RESTART"
            )
        print(json.dumps(report, sort_keys=True))
    except (OSError, ValueError) as exc:
        sys.exit(str(exc))
