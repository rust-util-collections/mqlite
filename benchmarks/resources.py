"""Aggregate release resource and writer timing evidence separately from scores."""

import collections
import math
import statistics


def percentile_upper(buckets, quantile):
    total = sum(buckets.values())
    if not total:
        return None
    rank = math.ceil(quantile * total)
    for upper, count in sorted(buckets.items()):
        rank -= count
        if rank <= 0:
            return upper
    raise ValueError("invalid writer duration distribution")


class Resources:
    def __init__(self):
        self.cells = collections.defaultdict(list)
        self.writers = collections.defaultdict(lambda: collections.defaultdict(collections.Counter))

    def add(self, record):
        scenario = record["scenario"]
        sample = record["sample"]
        key = (scenario["family"], scenario["connections"], scenario["workset"], record["measurement"], record["engine"])
        residency = sample.get("resident_memory") or {}
        self.cells[key].append({
            "peak_rss_kib": sample.get("peak_rss_kib"),
            "live_pss_kib": residency.get("pss_kib"),
            "private_dirty_kib": residency.get("private_dirty_kib"),
            "peak_file_bytes": record["file_peak_bytes"],
            "final_file_bytes": record["final_file_bytes"],
            "checkpoint_ns": sample.get("checkpoint_ns"),
            "forced_compaction_ns": sample.get("forced_compaction_ns"),
            "worker_disconnect_ns": sample.get("worker_disconnect_ns"),
            "seed_copy_ns": record.get("seed_copy_ns"),
            "prewarm_ns": record.get("prewarm_ns"),
            "open_ns": record.get("initialization_ns"),
            "close_ns": record.get("close_ns"),
        })
        writer = sample.get("writer_metrics")
        if key[-1] != "mqlite":
            return
        if not isinstance(writer, dict) or not writer:
            raise ValueError(f"missing mqlite writer timing evidence in {key}")
        for field, count_field in (
            ("admitted_wait_histogram", "admitted"),
            ("rejected_wait_histogram", "rejected"),
            ("cancelled_wait_histogram", "cancelled"),
            ("hold_histogram", "admitted"),
            ("commit_histogram", None),
        ):
            histogram = writer.get(field)
            if histogram is None:
                raise ValueError(f"missing {field} in {key}")
            previous = -1
            counts = collections.Counter()
            for upper, count in histogram:
                if not isinstance(upper, int) or upper <= previous or upper < 0 or ((upper + 1) & upper) or not isinstance(count, int) or count <= 0:
                    raise ValueError(f"invalid writer histogram {field} in {key}")
                previous = upper
                counts[upper] += count
            if count_field is not None and sum(counts.values()) != writer[count_field]:
                raise ValueError(f"writer timing count mismatch {field} in {key}")
            self.writers[key][field].update(counts)

    def report(self):
        result = []
        for key, trials in sorted(self.cells.items()):
            resources = {}
            for field in trials[0]:
                values = [trial[field] for trial in trials if trial[field] is not None]
                if values:
                    resources[field] = {"max": max(values), "median": statistics.median(values), "observations": len(values)}
            item = {"family": key[0], "connections": key[1], "workset": key[2], "measurement": key[3], "engine": key[4], "resources": resources}
            if key in self.writers:
                item["writer_duration_upper_bounds_ns"] = {
                    name: {"count": sum(histogram.values()), "p50": percentile_upper(histogram, 0.50), "p95": percentile_upper(histogram, 0.95), "p99": percentile_upper(histogram, 0.99)}
                    for name, histogram in self.writers[key].items()
                }
            result.append(item)
        return result
