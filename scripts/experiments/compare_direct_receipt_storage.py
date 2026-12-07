"""Compare the H2 writable layer with a dedicated volume under the same direct HTTP and MySQL load."""
import argparse
from hashlib import sha256
import json
from math import isclose
from pathlib import Path

from .compare_direct_worker_mysql import worker_commits
from .summarize_direct_receipt_groups import TARGETS, summarize
from .summarize_direct_resource_waits import interrupted, resources
from .summarize_worker_window import epoch_ns


ORDER = ("01-layer", "02-volume", "03-volume", "04-layer")


def check_storage(storage, layout, *, h2_file="/lab/.mock-data/acceptances.mv.db"):
    assert storage["layout"] == layout and storage["engineDriver"]
    h2, db = storage["h2"], storage["mysql"]
    assert h2["file"] == h2_file and db["file"] == "/var/lib/mysql/ibdata1"
    assert h2["writable"] and db["writable"]
    assert (db["mountPoint"], db["dockerMount"], db["volumeDriver"]) == ("/var/lib/mysql", "volume", "local")
    if layout == "layer":
        assert (h2["mountPoint"], h2["dockerMount"]) == ("/", "writable-layer")
    else:
        assert layout == "volume"
        assert (h2["mountPoint"], h2["dockerMount"], h2["volumeDriver"]) == ("/lab/.mock-data", "volume", "local")


def write_devices(windows, role):
    return sorted({device for w in windows for device, counters in w["linux"][role]["io"]["devices"].items()
                   if counters.get("wbytes", 0) > 0 or counters.get("wios", 0) > 0})


def jdbc_period(windows):
    result = {}
    for phase in ("claim", "result"):
        rows = [w[phase] for w in windows]
        count = sum(r["count"] for r in rows)
        duration = sum(r["sumMs"] for r in rows)
        result[phase] = dict(count=count, sumMs=duration, meanMs=duration / count if count else None)
    return result


def timings(layer, volume):
    return dict(layer=layer, volume=volume, volumeMinusLayer=volume - layer,
                changePercent=100 * (volume / layer - 1))


def paired(layer, volume):
    return {p: timings(layer["periods"][p]["acceptance"]["intervalMs"], volume["periods"][p]["acceptance"]["intervalMs"])
            for p in ("early", "late", "all")}


def read_case(directory, full):
    run = summarize(directory, full, mysql_load=True)
    io = resources(directory, run, True)
    db, bins = worker_commits(directory, run, full)
    storage = json.loads((directory / "storage.json").read_bytes())
    layout = directory.name.split("-")[1]
    assert run["launch"]["receiptStorage"] == layout
    check_storage(storage, layout)
    devices = {role: write_devices(io["windows"], role) for role in ("mock", "mysql")}
    assert all(devices.values()), "Missing cgroup write counters"
    windows = [dict(through=row["through"], acceptance=row, io=observed, jdbc=jdbc)
               for row, observed, jdbc in zip(run["measurement"]["windows"], io["windows"], bins, strict=True)]
    assert all(w["through"] == w["io"]["through"] for w in windows)
    periods = {name: dict(acceptance=run["measurement"][name], io=io[name], jdbc=jdbc_period(part))
               for name, part in (("early", bins[:7]), ("late", bins[7:]), ("all", bins))}
    for phase in ("claim", "result"):
        assert periods["all"]["jdbc"][phase]["count"] == db[phase + "CommitsThroughLastAcceptance"]
    keep = ("startedUtc", "finish", "acceptanceMs", "directPerSecond", "reopenedStore", "httpAudit",
            "afterMeasurement", "receiptTraceSha256", "rawReportSha256")
    case = {k: run[k] for k in keep}
    case.update(launchedUtc=run["launch"]["startedUtc"], layout=layout, storage=storage, writeDevices=devices,
                maxLinuxReadEndLagMs=io["maxLinuxReadEndLagMs"], mysqlFileHistory=io["mysqlFileHistory"],
                jfr=io["jfr"], fileIoSha256=io["fileIoSha256"], db=db,
                boundaryTies=run["measurement"]["boundaryTies"], spanningGroups=run["measurement"]["spanningGroups"],
                periods=periods, windows=windows)
    fixed = {k: v for k, v in run["launch"].items() if k not in ("startedUtc", "receiptStorage")}
    return case, dict(launch=fixed, limits=run["limits"], java=run["java"], engineDriver=storage["engineDriver"],
                      mysqlFilesystem=storage["mysql"]["filesystem"]), run["goal"]


def analyze(root, reference):
    runs = {}
    conditions = goal = previous_finish = None
    for case in ORDER:
        current, fixed, threshold = read_case(root / case, reference)
        if previous_finish is not None:
            assert epoch_ns(current["launchedUtc"]) >= previous_finish
            assert fixed == conditions and threshold == goal
        previous_finish = epoch_ns(current["finish"]["finishedUtc"])
        conditions, goal = fixed, threshold
        runs[case] = current
    pairs = {name: paired(runs[a], runs[b]) for name, a, b in (
        ("layerThenVolume", ORDER[0], ORDER[1]), ("volumeThenLayer", ORDER[3], ORDER[2]))}
    pooled = {}
    for layout in ("layer", "volume"):
        trials = [r for r in runs.values() if r["layout"] == layout]
        mean_ms = {p: sum(t["periods"][p]["acceptance"]["intervalMs"] for t in trials) / len(trials)
                   for p in ("early", "late", "all")}
        assert isclose(mean_ms["early"] + mean_ms["late"], mean_ms["all"])
        pooled[layout] = dict(trials=len(trials), meanPeriodMs=mean_ms, receiptsPerSecond=TARGETS * 1000 / mean_ms["all"],
                              within120Seconds=sum(t["acceptanceMs"]["last"] <= goal["full100kTargetMs"] for t in trials))
    attempts = []
    for directory in sorted((root / "attempts").glob("*")):
        if not directory.is_dir():
            continue
        case, _ = directory.name.rsplit("-", 1)
        launch = json.loads((directory / "launch.json").read_bytes())
        assert {k: launch[k] for k in conditions["launch"]} == conditions["launch"]
        layout = launch["receiptStorage"]
        assert layout == runs[case]["layout"]
        item = interrupted(directory)
        assert epoch_ns(item["finishedUtc"]) <= epoch_ns(runs[case]["launchedUtc"])
        storage = json.loads((directory / "storage.json").read_bytes())
        check_storage(storage, layout)
        cutoff = directory / "partial-mock-acceptance.json"
        attempts.append(dict(case=case, layout=layout, storage=storage, **item,
                             cutoffSha256=sha256(cutoff.read_bytes()).hexdigest() if cutoff.exists() else None))
    for layout, summary in pooled.items():
        summary["interruptedTrials"] = sum(a["layout"] == layout for a in attempts)
        summary["attemptedTrials"] = summary["trials"] + summary["interruptedTrials"]
    return dict(reference=reference.name, referenceSha256=sha256(reference.read_bytes()).hexdigest(),
                order=ORDER, conditions=conditions, goal=goal, runs=runs, interruptedAttempts=attempts,
                pairedPeriodMs=pairs, byLayout=pooled)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("directory", "full_reference", "output"):
        parser.add_argument(name, type=Path)
    args = parser.parse_args()
    args.output.write_text(json.dumps(analyze(args.directory, args.full_reference), indent=2, allow_nan=False) + "\n")
