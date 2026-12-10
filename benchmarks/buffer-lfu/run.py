#!/usr/bin/env python3
"""Run the identical fixture against CLOCK and LFU; retain all artifacts."""
import argparse
import hashlib
import json
import pathlib
import platform
import subprocess
import tempfile
import time

parser = argparse.ArgumentParser()
parser.add_argument("--clock", type=pathlib.Path, required=True)
parser.add_argument("--lfu", type=pathlib.Path, required=True)
parser.add_argument("--output", type=pathlib.Path, required=True)
parser.add_argument("--rounds", type=int, default=5)
parser.add_argument("--suite", choices=("matrix", "independent"), default="matrix")
args = parser.parse_args()
args.output.mkdir(parents=True, exist_ok=False)
artifacts = pathlib.Path(tempfile.mkdtemp(prefix="sokv-lfu-comparison-"))
roots = {"clock": args.clock.resolve(), "lfu": args.lfu.resolve()}
fixture = "buffer_policy_benchmark_test.go"
hashes = {label: hashlib.sha256((root / fixture).read_bytes()).hexdigest()
          for label, root in roots.items()}
if len(set(hashes.values())) != 1:
    raise SystemExit("benchmark fixtures differ")
scan_fixture = "buffer_policy_scan_benchmark_test.go"
scan_hashes = {label: hashlib.sha256((root / scan_fixture).read_bytes()).hexdigest()
               for label, root in roots.items()}
if len(set(scan_hashes.values())) != 1:
    raise SystemExit("independent-scan fixtures differ")
manifest = {"platform": platform.platform(), "fixture_sha256": hashes,
            "scan_fixture_sha256": scan_hashes, "suite": args.suite,
            "artifacts": str(artifacts), "rounds": args.rounds,
            "started_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
            "go": subprocess.check_output(["go", "version"], text=True).strip(),
            "roots": {k: str(v) for k, v in roots.items()}, "sources": {}}
for label, root in roots.items():
    manifest["sources"][label] = {
        p.name: hashlib.sha256(p.read_bytes()).hexdigest()
        for p in root.glob("*.go")}
    subprocess.run(["go", "test", "-tags", "research", "-c", "-o",
                    str(artifacts / (label + ".test"))], cwd=root, check=True)
(args.output / "manifest.json").write_text(json.dumps(manifest, indent=2) + "\n")
groups = [
    ("resident", "^BenchmarkBufferPolicy$/(ResidentRead|ResidentPin)$", "5000000x"),
    ("pages", "^BenchmarkBufferPolicy$/(HotScan|HotShift|ColdRandom)$", "65536x"),
    ("kv", "^BenchmarkBufferPolicyKV$", "16384x"),
]
if args.suite == "independent":
    groups = [("independent", "^BenchmarkBufferIndependentScan$", "65536x")]
for cpu in (1, 8):
    for group, pattern, work in groups:
        for repetition in range(args.rounds):
            order = ("clock", "lfu") if repetition % 2 == 0 else ("lfu", "clock")
            for label in order:
                command = [str(artifacts / (label + ".test")), "-test.run=^$",
                           "-test.bench=" + pattern, "-test.benchtime=" + work,
                           "-test.cpu=" + str(cpu), "-test.count=1", "-test.timeout=5m"]
                result = subprocess.run(command, cwd=roots[label], text=True,
                                        stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
                name = f"{group}-cpu{cpu}-{repetition + 1}-{label}.txt"
                (args.output / name).write_text(result.stdout)
                print(name, flush=True)
                for line in result.stdout.splitlines():
                    if line.startswith("Benchmark"):
                        print(line, flush=True)
                if result.returncode:
                    raise SystemExit(result.stdout)
for label in roots if args.suite == "matrix" else ():
    command = [str(artifacts / (label + ".test")), "-test.run=^$",
               "-test.bench=^BenchmarkBufferPolicy$/ResidentPin$",
               "-test.benchtime=2000000x", "-test.cpu=8", "-test.count=1",
               "-test.mutexprofile=" + str(artifacts / (label + ".mutex")),
               "-test.mutexprofilefraction=5", "-test.timeout=5m"]
    result = subprocess.run(command, cwd=roots[label], capture_output=True, text=True, check=True)
    (args.output / (label + "-profile-run.txt")).write_text(result.stdout)
    for sample in ("delay", "contentions"):
        profile = subprocess.check_output(
            ["go", "tool", "pprof", "-top", "-nodecount=15", "-sample_index=" + sample,
             str(artifacts / (label + ".test")), str(artifacts / (label + ".mutex"))], text=True)
        (args.output / (label + "-mutex-" + sample + ".txt")).write_text(profile)
print("completed; retained binaries/profiles:", artifacts, flush=True)
