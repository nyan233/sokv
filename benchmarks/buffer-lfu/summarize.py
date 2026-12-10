#!/usr/bin/env python3
"""Summarize paired runs; profile runs are deliberately excluded."""
import argparse
import csv
import json
import pathlib
import re
import statistics

parser = argparse.ArgumentParser()
parser.add_argument("results", type=pathlib.Path)
args = parser.parse_args()
groups = {}
rows = []
for p in sorted(args.results.glob("*-cpu*-*-*.txt")):
    match = re.fullmatch(r"(\w+)-cpu(\d+)-(\d+)-(clock|lfu)\.txt", p.name)
    if not match:
        continue
    group, cpu, sample, policy = match.groups()
    for line in p.read_text().splitlines():
        if not line.startswith("Benchmark"):
            continue
        fields = line.split()
        name = re.sub(r"-\d+$", "", fields[0]).replace("BenchmarkBufferPolicy", "")
        metrics = {fields[n + 1]: float(fields[n]) for n in range(2, len(fields), 2)}
        rows.append({"workload": name, "cpu": int(cpu), "sample": int(sample), "policy": policy, **metrics})
        groups.setdefault((int(cpu), name, policy), []).append(metrics)
manifest = json.loads((args.results / "manifest.json").read_text())
for key, samples in groups.items():
    if len(samples) != manifest["rounds"]:
        raise SystemExit(f"incomplete {key}: {len(samples)} samples")
expected = 4 if manifest.get("suite") == "independent" else 28
if len(groups) != expected:
    raise SystemExit(f"expected {expected} workload/policy/cpu groups, found {len(groups)}")
with (args.results / "samples.csv").open("w") as f:
    writer = csv.DictWriter(f, fieldnames=list(rows[0]))
    writer.writeheader()
    writer.writerows(rows)
summary = []
for cpu, name in sorted({(key[0], key[1]) for key in groups}):
    row = {"cpu": cpu, "workload": name}
    for policy in ("clock", "lfu"):
        samples = groups[(cpu, name, policy)]
        for metric in ("ops/s", "ns/op", "p99-ns", "misses/op", "B/op"):
            row[f"{policy}_{metric}"] = statistics.median(s[metric] for s in samples)
        row[f"{policy}_ops_min"] = min(s["ops/s"] for s in samples)
        row[f"{policy}_ops_max"] = max(s["ops/s"] for s in samples)
    row["throughput_change_percent"] = (row["lfu_ops/s"] / row["clock_ops/s"] - 1) * 100
    summary.append(row)
with (args.results / "summary.csv").open("w") as f:
    writer = csv.DictWriter(f, fieldnames=list(summary[0]))
    writer.writeheader()
    writer.writerows(summary)
print("| CPU | Workload | CLOCK ops/s | LFU ops/s | Change | CLOCK p99 µs | LFU p99 µs | CLOCK misses/op | LFU misses/op |")
print("| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |")
for r in summary:
    print(f"| {r['cpu']} | {r['workload']} | {r['clock_ops/s']:,.0f} | {r['lfu_ops/s']:,.0f} | {r['throughput_change_percent']:+.1f}% | {r['clock_p99-ns']/1000:.3f} | {r['lfu_p99-ns']/1000:.3f} | {r['clock_misses/op']:.4f} | {r['lfu_misses/op']:.4f} |")
