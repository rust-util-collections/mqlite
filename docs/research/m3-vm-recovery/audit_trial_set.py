"""Recheck archived QEMU cutpoint records and compare independent reopen exports."""
import argparse
from collections import Counter
import hashlib
import json
from pathlib import Path
import tarfile
import tempfile

from m3_receipts import require, verify

PHASES = ("prepared", "preflush", "withheld", "confirmed")


def read(path):
    return json.loads(path.read_bytes())


def digest(path):
    with path.open("rb") as source:
        return hashlib.file_digest(source, "sha256").hexdigest()

def verify_recovery_input(result, opening):
    receipt = opening / "recovery-input.json"
    if "recovery_mode" not in result and not receipt.exists():
        return  # Historical runs opened one recovery copy twice.
    require(result.get("recovery_mode") == "independent-cut-copies-v1", "unknown recovery image mode")
    require(read(receipt) == {"image": "recovered.raw", "initial_sha256": result["cut_image_sha256"]},
            "reopen did not start at the recorded cut image")
    argv = read(opening / "export.argv.json")
    require(argv.count("-drive") == 1, "ambiguous recovery drive")
    index = argv.index("-drive") + 1
    require(index < len(argv), "missing recovery drive")
    image = argv[index].split(",", 1)[0]
    require(image.startswith("file=") and Path(image[5:]).parts[-3:] ==
            (opening.parent.name, opening.name, "recovered.raw"), "wrong recovery image path")


def audit(results):
    published = read(results / "summary.json")
    archive = results / "records.tar.gz"
    require(digest(archive) == published["archive_sha256"], "evidence archive digest mismatch")
    require(published["physical_power_cut"] is False, "unsupported physical-power claim")
    cases = {entry["run"]: entry for entry in published["cases"]}
    require(len(cases) == len(published["cases"]) == 12, "incomplete case manifest")
    timings = read(results / "reopen-timing.json")["records"]
    times_by_run = {record["run"]: record for record in timings}
    require(len(times_by_run) == len(timings) == 12, "incomplete timing manifest")
    totals, ids = Counter(), set()
    with tempfile.TemporaryDirectory() as temp, tarfile.open(archive, "r:gz") as data:
        root = Path(temp)
        # Accept only regular relative evidence files. Never extract a disk image.
        for member in data:
            name = Path(member.name)
            require(member.isfile() and not name.is_absolute() and ".." not in name.parts
                    and member.size < 1 << 20, "invalid evidence entry")
            target = root / name
            target.parent.mkdir(exist_ok=True, parents=True)
            with target.open("xb") as out, data.extractfile(member) as source:
                out.write(source.read())
        for phase in PHASES:
            for number in (1, 2, 3):
                case = root / f"{phase}-{number}"
                result = read(case / "result.json")
                require(result["revision"] == published["source_revision"] and
                        result["phase"] == phase and result["round"] == number
                        and result["host_power_removed"] is False, "trial identity mismatch")
                run = result["run"]
                require(run not in ids, "repeated run identity")
                ids.add(run)
                descriptor = cases[run]
                require((descriptor["phase"],descriptor["round"],descriptor["cut_image_sha256"]) ==
                        (phase,number,result["cut_image_sha256"]), "cut disk identity mismatch")
                timing = times_by_run[run]
                require(timing["run"] == run and timing["revision"] == published["source_revision"]
                        and timing["cut_image_sha256"] == descriptor["cut_image_sha256"]
                        and timing["open_ns"] > 0 and timing["integrity_ns"] > 0,
                        "recovery timer descriptors do not match the cut disk")
                last = 10 + number
                absent = [last] if phase == "prepared" else []
                present = [last] if phase == "withheld" else []
                reports = []
                for attempt in (1, 2):
                    opening = case / f"open{attempt}"
                    verify_recovery_input(result, opening)
                    report = verify(case / "controller.jsonl", opening / "export.jsonl")
                    # The original capture stored the general receipt report. Also enforce
                    # the stronger, ID-specific invariant for the two controlled cutpoints.
                    if present or absent:
                        verify(case / "controller.jsonl", opening / "export.jsonl", present, absent)
                    require(report == read(opening / "verification.json") == result["verification"]
                            and report["run"] == run
                            and report["revision"] == published["source_revision"],
                            "reopen receipt mismatch")
                    reports.append(report)
                require(reports[0] == reports[1], "verification changed on second reopen")
                header = json.loads((case / "open1/export.jsonl").read_text().splitlines()[0])
                require(all(timing[k] == header[k] for k in ("tables","rows","indexes","unique")),
                        "timed reopen integrity differs from receipt export")
                report = reports[0]
                require(descriptor["journal_sha256"] == report["journal_sha256"]
                        and descriptor["export_sha256"] == report["snapshot_sha256"],
                        "case descriptors differ from observed data")
                require(report["attempts"] == last and report["rejected"] == 1
                        and report["confirmed"] == (8 + number + (phase == "confirmed")),
                        "unexpected application receipt counts")
                log = [json.loads(line) for line in (case / "events.jsonl").read_text().splitlines()]
                require([x["kind"] for x in log] == ["cut_begin","guest_stopped","recovered","recovered"]
                        and log[0]["run"] == run and log[0]["phase"] == phase
                        and log[1]["signal"] == 9, "cutpoint trace mismatch")
                nbd = read(case / "nbd.json")
                require(nbd == result["nbd"] and nbd["state"] == "disconnected"
                        and nbd["counters"]["fsyncs"] > 0 and nbd["counters"]["invalid"] == 0
                        and nbd["counters"]["rejected_full"] == 0, "disk model failed")
                if phase == "preflush":
                    gate = read(case / "barrier.json")
                    require(gate["state"] == "barrier" and gate["dirty_sectors"] > 0
                            and gate["dirty_sectors"] == nbd["dropped_dirty_sectors"]
                            and any(x["volatile_sha256"] != x["backing_sha256"] for x in nbd["samples"]),
                            "missing volatile-sector loss at the pre-sync cut")
                totals.update({k:report[k] for k in ["attempts","confirmed","rejected",
                                                       "unknown_present","unknown_absent"]})
                totals.update(guest_cuts=1,reopens=2,discarded_sectors=nbd["dropped_dirty_sectors"])
    require(dict(totals) == published["totals"], "published totals disagree with the records")
    return dict(scope="simulated_guest_and_volatile_cache_loss", verified=True, physical_power_cut=False, **totals)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("results", type=Path, help="external directory containing the captured recovery records")
    print(json.dumps(audit(parser.parse_args().results), indent=2))
