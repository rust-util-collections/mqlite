#!/usr/bin/env python3
"""Run one resource-rich SQL comparison and write its complete Markdown report."""
import argparse
import fcntl
import hashlib
import json
import math
import os
from pathlib import Path
import shutil
import subprocess
import sys
from datetime import datetime, timezone

ENGINES = ("mqlite", "sqlite", "turso")
MODES = ("throughput", "latency")
GIB = 1024**3
ROOT = Path(__file__).resolve().parent.parent


def read(path):
    return json.loads(path.read_bytes())


def cpu_ids(text):
    ids = set()
    for item in text.strip().split(","):
        ends = [int(n) for n in item.split("-")]
        ids.update(range(ends[0], ends[-1] + 1))
    return ids


def host_resources():
    memory = dict(line.split(":", 1) for line in Path("/proc/meminfo").read_text().splitlines())
    total, available = (int(memory[k].split()[0]) * 1024 for k in ("MemTotal", "MemAvailable"))
    allowed = os.sched_getaffinity(0)
    online = Path("/sys/devices/system/cpu/online").read_text().strip()
    if allowed != cpu_ids(online):
        raise ValueError(f"release the CPU restriction before measuring; online CPUs are {online}")
    budget = total // 3
    if budget < GIB or available < budget:
        raise ValueError("insufficient available RAM for one third of physical memory (minimum 1 GiB)")
    # A CPU quota can restrict total execution time even with a full affinity mask.
    cpu_quotas, memory_limits = [], []
    for line in Path("/proc/self/cgroup").read_text().splitlines():
        if not line.startswith("0::"):
            continue
        base = Path("/sys/fs/cgroup")
        group = base / line[3:].lstrip("/")
        for directory in [group, *group.parents]:
            if not directory.is_relative_to(base):
                break
            quota = directory / "cpu.max"
            if quota.is_file():
                limit, period = quota.read_text().split()
                if limit != "max":
                    cpu_quotas.append(int(limit) / int(period))
            limit = directory / "memory.max"
            if limit.is_file():
                value = limit.read_text().strip()
                if value != "max":
                    memory_limits.append(int(value))
    if cpu_quotas and min(cpu_quotas) < len(allowed):
        raise ValueError("CPU quota prevents use of the full host")
    if memory_limits and min(memory_limits) < budget:
        raise ValueError("memory cgroup is smaller than the round budget")
    topology = Path("/sys/devices/system/cpu")
    cores = {(d.joinpath("physical_package_id").read_text(), d.joinpath("core_id").read_text())
             for cpu in allowed for d in [topology / f"cpu{cpu}/topology"]}
    return dict(total=total, available=available, budget=budget, online=online,
                threads=len(allowed), cores=len(cores), cpu_quota=min(cpu_quotas, default=None),
                memory_limit=min(memory_limits, default=None), started=datetime.now(timezone.utc).isoformat())


def p99(histogram, count):
    if count <= 0 or sum(n for _, n in histogram) != count:
        raise ValueError("latency histogram does not cover all successful requests")
    rank = (99 * count + 99) // 100
    previous = 0
    for ns, n in histogram:
        if ns <= previous or n <= 0:
            raise ValueError("malformed latency histogram")
        previous = ns
    for ns, n in histogram:
        rank -= n
        if rank <= 0:
            return ns


def evaluate(record, manifest):
    scenario = manifest["scenarios"][0]
    sample = record.get("sample") or {}
    errors = []
    if record.get("error") or not sample.get("verified") or not sample.get("oracle_sha256"):
        errors.append(str(record.get("error") or "SQL final-state check failed"))
    counts = sample.get("measured", {})
    mode = record["measurement"]
    for phase in ("warmup", "measured"):
        c = sample.get(phase, {})
        if not c:
            errors.append(f"missing {phase}")
            continue
        if (c["requests"] != c["successes"] or c["attempts"] != c["requests"] + c["retries"]
                or any(c[k] for k in ("late", "failed", "omitted", "unknown"))):
            errors.append(f"{phase} has invalid request outcomes")
        if phase == "warmup" or mode == "latency":
            seconds = manifest["warmup_seconds" if phase == "warmup" else "measure_seconds"]
            if c["requests"] != math.ceil(seconds * scenario["offered_rate"]):
                errors.append(f"{phase} did not issue its full schedule")
    if counts.get("successes", 0) < scenario["minimum_requests"]:
        errors.append("insufficient successful requests")
    tail = None
    if mode == "latency" and counts:
        try:
            tail = p99(counts["latency_histogram"], counts["successes"])
        except ValueError as error:
            errors.append(str(error))
    elapsed = sample.get("wall_ns", 0)
    if elapsed <= 0:
        errors.append("missing measurement duration")
    rss = sample.get("peak_rss_kib")
    if rss is None or rss * 1024 > manifest["cache_bytes"]:
        errors.append("process peak RSS unavailable or above the round budget")
    cpu_window = sample.get("process_cpu_wall_ns")
    return dict(errors=errors, counts=counts, oracle=sample.get("oracle_sha256"),
                qps=counts.get("successes", 0) * 1e9 / elapsed if elapsed else None,
                p99=tail, cores=sample["process_cpu_ns"] / cpu_window if cpu_window else None,
                rss=rss, pss=(sample.get("resident_memory") or {}).get("pss_kib"))


def report(directory, status):
    m, h = read(directory / "input.json"), read(directory / "host.json")
    raw = directory / "raw"
    env = read(raw / "environment.json") if (raw / "environment.json").exists() else {}
    scenario = m["scenarios"][0]
    digest = hashlib.sha256((directory / "input.json").read_bytes()).hexdigest()
    rows, issues, record_errors = {}, [], {}
    journal = raw / "samples.jsonl"
    if journal.exists():
        with journal.open() as stream:
            for line in stream:
                key = None
                try:
                    record = json.loads(line)
                    engine, mode = record["engine"], record["measurement"]
                    if engine not in ENGINES or mode not in MODES:
                        raise ValueError("unknown engine or window")
                    key = engine, mode
                    if (key in rows or record["round"] != 0 or record["manifest_sha256"] != digest
                            or record["scenario"] != scenario):
                        raise ValueError("duplicate or unexpected trial identity")
                    value = evaluate(record, m)
                    value["input"] = record["dataset_sha256"], record["seed"]
                    rows[key] = value
                except (ValueError, KeyError, TypeError) as error:
                    message = f"Invalid journal record ({error})."
                    if key is None:
                        issues.append(message)
                    else:
                        record_errors.setdefault(key, []).append(message)
    for key, problems in record_errors.items():
        if key in rows:
            rows[key]["errors"].extend(problems)
    if (h["budget"] != h["total"] // 3 or m["cache_bytes"] != h["budget"] or h["budget"] < GIB
            or h["available"] < h["budget"] or (h["cpu_quota"] is not None and h["cpu_quota"] < h["threads"])
            or (h["memory_limit"] is not None and h["memory_limit"] < h["budget"])):
        issues.append("The recorded host resources did not meet the round requirements.")
    if not env or cpu_ids(env["cpu_affinity"]) != cpu_ids(h["online"]):
        issues.append("Runner CPU availability could not be confirmed.")
    lines = ["# SQL comparison round", "",
             f"Started {h['started']}. Source `{env.get('build_revision', 'unknown')}` "
             f"({env.get('build_tree_state', 'unknown')}).",
             "", "## Workload and host", "",
             f"- {scenario['family']} on {m['rows']:,} rows with 256-byte payloads. "
             f"Workset `{scenario['workset']}`, {scenario['connections']} concurrent connections. "
             f"Dataset seed `{m['seed']}`.",
             f"- {m['warmup_seconds']:g} s warmup and {m['measure_seconds']:g} s measured per trial. "
             f"Saturated throughput, then scheduled-arrival p99 at {scenario['offered_rate']:,.0f} requests/s "
             f"with a {m['request_timeout_ms']:,} ms deadline. File prewarm: {m['prewarm_files']}.",
             f"- {env.get('cpu', 'Unknown CPU').split(':')[-1].strip()}, {h['cores']} physical cores, "
             f"{h['threads']} logical CPUs ({h['online']}). The OS placed all threads.",
             f"- Physical RAM {h['total']/GIB:.2f} GiB, available at start {h['available']/GIB:.2f} GiB. "
             f"Per-engine configured budget {h['budget']:,} bytes ({h['budget']/GIB:.2f} GiB). "
             f"SQLite and Turso received a cache request of {max(1, h['budget']//1024//scenario['connections']):,} KiB per worker connection.",
             f"- mqlite with published MMDB 6.0.5, SQLite {env.get('sqlite','unknown')}, Turso {env.get('turso','unknown')}. "
             "mqlite uses WalSync. SQLite and Turso use WAL with FULL synchronization.",
             "", "## Measurements", "",
             "| Engine | Window | Successful / issued | Requests/s | p99 (µs) | Average logical CPUs | Live PSS (GiB) | Peak RSS (GiB) | Late / failed / omitted / unknown |",
             "|---|---|---:|---:|---:|---:|---:|---:|---|"]
    def number(value, scale=1, digits=2):
        return "—" if value is None else f"{value/scale:,.{digits}f}"
    missing = []
    for mode in MODES:
        for engine in ENGINES:
            v = rows.get((engine, mode))
            if v is None:
                missing.append(f"Missing {engine} {mode} window.")
                continue
            c = v["counts"]
            outcomes = " / ".join(str(c.get(k, "—")) for k in ("late", "failed", "omitted", "unknown"))
            lines.append(f"| {engine} | {mode} | {c.get('successes', 0):,} / {c.get('requests', 0):,} | "
                         f"{number(v['qps'], digits=0)} | {number(v['p99'], 1000)} | {number(v['cores'])} | "
                         f"{number(v['pss'], 1024**2)} | {number(v['rss'], 1024**2)} | {outcomes} |")
    lines.extend(["", "CPU use includes all threads in the benchmark process. Live PSS was sampled with workers "
                  "connected. The full latency histogram includes backlog from scheduled arrival.", "", "## Verdict", ""])
    comparison_issues = []
    for baseline in ENGINES[1:]:
        pair = [rows.get((engine, mode)) for engine in ("mqlite", baseline) for mode in MODES]
        mismatch = (scenario["family"] in ("point", "range") and all(pair)
                    and len({v["oracle"] for v in pair}) != 1)
        different_inputs = all(pair) and len({v["input"] for v in pair}) != 1
        if different_inputs:
            comparison_issues.append(f"Different datasets or request seeds for {baseline}.")
        if mismatch:
            comparison_issues.append(f"Read-only state digests disagreed against {baseline}.")
        if issues or mismatch or different_inputs or any(v is None or v["errors"] for v in pair):
            lines.append(f"- **{baseline}: inconclusive.** See the validation details below.")
            continue
        mq, ml, bq, bl = pair
        tp, lp = mq["qps"]/bq["qps"], ml["p99"]/bl["p99"]
        verdict = "met parity" if tp >= 1 and lp <= 1 else "below target"
        lines.append(f"- **{baseline}: {verdict}.** mqlite/baseline throughput {tp:.3f}×, p99 {lp:.3f}×.")
    issues.extend(missing + comparison_issues)
    for key, problems in record_errors.items():
        if key not in rows:
            issues.extend(f"{key[0]} {key[1]}: {p}" for p in problems)
    issues.extend(f"{e} {mode}: {', '.join(v['errors'])}." for (e, mode), v in rows.items() if v["errors"])
    if status:
        issues.append(f"Runner exit {status}. See runner.log for the underlying error.")
    lines.extend(["", *(issues or ["All six windows passed the request and SQL state checks."]), "",
                  "These results cover this workload and round. The manifest, environment, runner log and raw journal "
                  "are next to this report."])
    (directory / "report.md").write_text("\n".join(lines) + "\n")
    return not issues


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path, help="new directory outside the repository")
    parser.add_argument("--manifest", type=Path, help="use a predeclared single-workload manifest")
    parser.add_argument("--runner", type=Path, default=ROOT / "benchmarks/target/release/mqlite-benchmarks")
    args = parser.parse_args()
    out, runner = args.output.resolve(), args.runner.resolve(strict=True)
    if out.is_relative_to(ROOT):
        parser.error("keep round outputs outside the repository")
    lock_dir = Path.home() / ".cache/mqlite"
    lock_dir.mkdir(parents=True, exist_ok=True)
    with (lock_dir / "benchmark.lock").open("a") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            parser.error("a comparison round is already running")
        host = host_resources()
        out.mkdir(mode=0o700, parents=True)
        (out / "host.json").write_text(json.dumps(host, indent=2) + "\n")
        manifest = out / "input.json"
        if args.manifest:
            shutil.copyfile(args.manifest, manifest)
        else:
            subprocess.run([runner, "manifest", manifest], cwd=ROOT, check=True)
        m = read(manifest)
        if (m.get("rounds") != 1 or len(m.get("scenarios", [])) != 1
                or m.get("cache_bytes") != host["budget"] or m.get("purpose") != "resource_round"):
            message = "The manifest must specify one resource round, one workload and one third of this host's RAM."
            (out / "report.md").write_text("# Round did not start\n\n" + message + "\n")
            parser.error(message)
        with (out / "runner.log").open("w") as log:
            proc = subprocess.run([runner, "run", manifest, out / "raw"], cwd=ROOT, stdout=log, stderr=subprocess.STDOUT)
        valid = report(out, proc.returncode)
        print(out / "report.md")
        return 0 if valid else 1


if __name__ == "__main__":
    sys.exit(main())
