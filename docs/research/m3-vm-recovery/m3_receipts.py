#!/usr/bin/env python3
"""Capture independently durable SQL receipts and reconcile a complete post-reopen export."""
import argparse
import collections
import hashlib
import json
import os
from pathlib import Path
import re
import sys
import uuid

OUTCOMES = {"confirmed", "rejected", "unknown"}
MAX_ID = (2**31 - 1) // 2


def require(condition, message):
    if not condition:
        raise ValueError(message)


def fields(obj, *keys):
    require(type(obj) is dict and set(obj) == set(keys), "unexpected or missing record fields")


def number(value):
    return type(value) is int and value >= 0


def identity(run, revision):
    require(type(run) is str and re.fullmatch(r"[0-9a-f]{32}", run), "invalid run ID")
    require(type(revision) is str and re.fullmatch(r"[0-9a-f]{40}", revision), "invalid build revision")


def encode(obj):
    return json.dumps(obj, sort_keys=True, separators=(",", ":"), allow_nan=False).encode() + b"\n"


def records(path):
    def unique(pairs):
        doc = dict(pairs)
        require(len(pairs) == len(doc), "duplicate JSON key")
        return doc

    with path.open("rb") as stream:
        for line in stream:
            require(line.endswith(b"\n"), f"truncated record in {path}")
            yield line, json.loads(line, object_pairs_hook=unique)


def observe(outcomes, event, rid):
    require(number(rid) and 1 <= rid <= MAX_ID, "invalid request ID")
    if event == "attempt":
        require(rid == len(outcomes) + 1, "attempt IDs must be consecutive from 1")
        outcomes[rid] = None
    else:
        require(type(event) is str and event in OUTCOMES, "unexpected event")
        require(rid in outcomes and outcomes[rid] is None, "unknown or already resolved attempt")
        outcomes[rid] = event


def seal_value(run, sequence, outcomes, digest):
    require("confirmed" in outcomes.values(), "run requires at least one confirmation")
    require(None not in outcomes.values(), "resolve every outstanding attempt, including unknowns")
    return {"kind": "seal", "run": run, "seq": sequence, "attempts": len(outcomes),
            "sha256": digest.hexdigest()}


def capture(path, revision, commands, output, run=None):
    run = run or uuid.uuid4().hex
    identity(run, revision)
    outcomes = {}
    seq = 1
    digest = hashlib.sha256()
    # Exclusive creation prevents reuse or appending to an existing history.
    with path.open("xb") as journal:
        def durable(entry):
            raw = encode(entry)
            journal.write(raw)
            journal.flush()
            os.fsync(journal.fileno())
            digest.update(raw)
            return raw

        def reply(raw):
            output.write(raw.decode())
            output.flush()

        raw = durable({"kind": "journal", "version": 1, "run": run, "revision": revision})
        parent = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY)
        try:
            os.fsync(parent)
        finally:
            os.close(parent)
        reply(raw)
        for command in commands:
            args = command.split()
            require(len(args) in (2, 3) and args[1] == run, "invalid command or mismatched run")
            event = args[0]
            if event == "seal":
                require(len(args) == 2, "expected seal RUN")
                reply(durable(seal_value(run, seq, outcomes, digest)))
                return
            require(len(args) == 3 and re.fullmatch(r"[1-9][0-9]{0,9}", args[2]), "expected EVENT RUN ID")
            rid = int(args[2])
            observe(outcomes, event, rid)
            reply(durable({"kind": event, "run": run, "seq": seq, "id": rid}))
            seq += 1
        raise ValueError("journal input ended without a seal")


def read_journal(path):
    it = records(path)
    header_bytes, header = next(it, (None, None))
    fields(header, "kind", "version", "run", "revision")
    require(header["kind"] == "journal" and type(header["version"]) is int and header["version"] == 1, "invalid journal header")
    run, revision = header["run"], header["revision"]
    identity(run, revision)
    digest = hashlib.sha256(header_bytes)
    outcomes = {}
    for seq, (raw, entry) in enumerate(it, 1):
        require(type(entry) is dict and entry.get("run") == run and number(entry.get("seq"))
                and entry["seq"] == seq, "journal run or sequence mismatch")
        if entry.get("kind") == "seal":
            require(number(entry.get("attempts")) and entry == seal_value(run, seq, outcomes, digest), "invalid journal seal")
            require(next(it, None) is None, "data after journal seal")
            digest.update(raw)
            return run, revision, outcomes, digest.hexdigest()
        fields(entry, "kind", "run", "seq", "id")
        observe(outcomes, entry["kind"], entry["id"])
        digest.update(raw)
    raise ValueError("missing journal seal")


def verify(journal, snapshot, expect_present=(), expect_absent=()):
    run, revision, outcomes, journal_sha = read_journal(journal)
    it = records(snapshot)
    raw, header = next(it, (None, None))
    fields(header, "kind", "version", "run", "revision", "tables", "rows", "indexes", "unique")
    require(header["kind"] == "snapshot" and type(header["version"]) is int and header["version"] == 1
            and (header["run"], header["revision"]) == (run, revision), "snapshot identity mismatch")
    require(all(number(header[k]) for k in ("tables", "rows", "indexes", "unique")), "invalid integrity counters")
    digest = hashlib.sha256(raw)
    tasks, claims = set(), set()
    last_task, last_claim = 0, 0
    for raw, obj in it:
        digest.update(raw)
        require(type(obj) is dict, "invalid snapshot row")
        kind = obj.get("kind")
        if kind == "end":
            fields(obj, "kind")
            require(next(it, None) is None, "data after snapshot end")
            break
        if kind == "task":
            fields(obj, "kind", "key", "state")
            key = obj["key"]
            require(number(key) and key % 2 == 0 and key > last_task and not claims, "duplicate, invalid or unordered task")
            rid = key // 2
            require(rid in outcomes and obj["state"] == f"task-{run}-{rid}", "unexpected task or corrupt payload")
            tasks.add(rid)
            last_task = key
        elif kind == "claim":
            fields(obj, "kind", "key", "task")
            key = obj["key"]
            require(number(key) and key % 2 == 1 and key > last_claim, "duplicate, invalid or unordered claim")
            rid = key // 2
            require(rid in outcomes and number(obj["task"]) and obj["task"] == key - 1, "unexpected claim or corrupt reference")
            claims.add(rid)
            last_claim = key
        else:
            raise ValueError("unexpected snapshot record")
    else:
        raise ValueError("missing snapshot end")
    require(tasks == claims, "partial SQL transaction after reopen")
    n = len(tasks)
    require((header["tables"], header["rows"], header["indexes"], header["unique"])
            == (3, 1 + n * 2, n * 2, n), "integrity or catalog count mismatch")
    for rid, outcome in outcomes.items():
        if outcome == "confirmed":
            require(rid in tasks, f"confirmed request {rid} missing")
        elif outcome == "rejected":
            require(rid not in tasks, f"rejected request {rid} is present")
    expectations = set()
    for ids, wanted in ((expect_present, True), (expect_absent, False)):
        for rid in ids:
            require(number(rid) and outcomes.get(rid) == "unknown" and rid not in expectations,
                    "cutpoint expectation must name a distinct unknown attempt")
            require((rid in tasks) == wanted, f"cutpoint recovery mismatch for request {rid}")
            expectations.add(rid)
    counts = collections.Counter(outcomes.values())
    unknown_present = sum(outcomes[rid] == "unknown" for rid in tasks)
    return {"scope": "receipt_consistency_only", "physical_power_loss": "requires_independent_evidence",
            "data_reconciled": True, "run": run, "revision": revision, "attempts": len(outcomes),
            "confirmed": counts["confirmed"], "rejected": counts["rejected"],
            "unknown_present": unknown_present, "unknown_absent": counts["unknown"] - unknown_present,
            "cutpoint_unknown_present": sorted(expect_present), "cutpoint_unknown_absent": sorted(expect_absent),
            "journal_sha256": journal_sha, "snapshot_sha256": digest.hexdigest()}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="cmd", required=True)
    cap = sub.add_parser("capture")
    cap.add_argument("journal", type=Path)
    cap.add_argument("revision")
    check = sub.add_parser("verify")
    check.add_argument("journal", type=Path)
    check.add_argument("snapshot", type=Path)
    check.add_argument("--expect-unknown-present", action="append", type=int, default=[])
    check.add_argument("--expect-unknown-absent", action="append", type=int, default=[])
    args = parser.parse_args()
    try:
        if args.cmd == "capture":
            capture(args.journal, args.revision, sys.stdin, sys.stdout)
        else:
            print(json.dumps(verify(args.journal, args.snapshot, args.expect_unknown_present,
                                    args.expect_unknown_absent), sort_keys=True))
    except (OSError, ValueError) as e:
        parser.exit(1, f"{e}\n")


if __name__ == "__main__":
    main()
