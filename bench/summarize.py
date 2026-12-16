"""Summarize one timerxbench suite without pooling separate percentile estimates."""
import argparse
import csv
import json
from pathlib import Path

CASES = ("single", "dual", "slot", "shards", "periodic", "paced", "fasttick", "limited")
CHECKS = ("Missing", "Duplicates", "Unexpected", "Early", "Cancelled", "LogErrors", "Remaining")


def summarize(path):
    data = json.loads(path.read_text(encoding="utf-8"))
    cfg = data["Config"]
    ready = max((s["Ready"] for s in data["Samples"] or []), default=0)
    valid = (cfg["Tasks"] == data["Registered"] == data["Completed"]
             and all(data[key] == 0 for key in CHECKS))
    row = dict(run=path.stem, valid=valid, n=cfg["Tasks"], completed=data["Completed"],
               per_second=round(data["Throughput"], 2), setup_ms=round(data["SetupMS"], 2),
               finish_ms=round(data["FinishMS"], 2), peak_ready=ready,
               peak_backlog=data["PeakBacklog"], peak_callbacks=data["PeakActive"])
    for phase in ("Start", "End"):
        for label, value in data[phase + "DelayMS"].items():
            row[f"{phase.lower()}_{label.lower()}_ms"] = round(value, 2)
    row.update({key: data[key] for key in CHECKS})
    row["election_events"] = data["ElectionEvents"]
    row["per_instance"] = "/".join(map(str, data["PerInstance"]))
    return row


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("directory", type=Path)
    parser.add_argument("--rounds", type=int, default=2)
    parser.add_argument("--extended", action="store_true", help="include burst100k and minute")
    args = parser.parse_args()
    if args.rounds < 1:
        parser.error("rounds must be positive")
    rows = [summarize(args.directory / f"{name}-{rnd}.json")
            for name in CASES for rnd in range(1, args.rounds + 1)]
    if args.extended:
        rows.extend(summarize(args.directory / f"{name}.json") for name in ("burst100k", "minute"))
    with (args.directory / "summary.csv").open("w", newline="", encoding="utf-8") as out:
        writer = csv.DictWriter(out, fieldnames=list(rows[0]), lineterminator="\n")
        writer.writeheader()
        writer.writerows(rows)
    print(f'{len(rows)} runs, {sum(row["completed"] for row in rows)} completed')
    if not all(row["valid"] for row in rows):
        raise SystemExit("one or more validation counters failed; review summary.csv")


if __name__ == "__main__":
    main()
