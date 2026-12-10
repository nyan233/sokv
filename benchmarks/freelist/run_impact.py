#!/usr/bin/env python3
"""Sequential, alternating A/B runs. Never deletes fixtures or source snapshots."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import subprocess
import time

parser = argparse.ArgumentParser()
parser.add_argument('--root', type=Path, required=True)
parser.add_argument('--stage', choices=['seed', 'run'], required=True)
parser.add_argument('--rounds', type=int, default=5)
parser.add_argument('--layer', choices=['kv', 'sql'])
parser.add_argument('--case', choices=['read', 'write', 'reuse', 'mixed', 'mixed-checkpoint', 'maintenance'])
parser.add_argument('--transactions', type=int)
parser.add_argument('--label', default='')
args = parser.parse_args()
if args.rounds < 1 or (args.transactions is not None and (args.transactions < 8 or args.transactions % 8)):
    parser.error('positive rounds and transactions divisible by 8 are required')
if args.label and not all(ch.isalnum() or ch in '-_' for ch in args.label):
    parser.error('label must use letters, digits, hyphens or underscores')
root = args.root.resolve()
env = dict(os.environ, GOMAXPROCS='8', GOGC='100')
layers = ['kv', 'sql']
cases = [('read', 32768), ('write', 4096), ('reuse', 1024),
         ('mixed', 4096), ('mixed-checkpoint', 4096), ('maintenance', 4096)]
if args.layer:
    layers = [args.layer]
if args.case:
    cases = [(case, count) for case, count in cases if case == args.case]


def clone(source, dest):
    dest.mkdir(parents=True, exist_ok=False)
    for suffix in ['data', 'wal', 'wal.alt', 'control']:
        p = source / ('bench.' + suffix)
        # APFS clone avoids duplicating the unchanged fixture. It does not
        # share writable database files between benchmark processes.
        subprocess.run(['cp', '-c', str(p), str(dest / p.name)], check=True)


def run(variant, layer, mode, directory, stem, case='mixed', transactions=4096):
    cmd = [str(root / variant), '-mode', mode, '-layer', layer,
           '-dir', str(directory), '-case', case,
           '-transactions', str(transactions)]
    began = time.time()
    with (root / (stem + '.stderr')).open('w') as err:
        p = subprocess.run(cmd, env=env, text=True, stdout=subprocess.PIPE, stderr=err)
    (root / (stem + '.stdout')).write_text(p.stdout)
    if p.returncode:
        raise RuntimeError(f'{cmd}: exit {p.returncode}; see {stem}.stderr')
    result = json.loads(p.stdout)
    result.update(variant=variant, layer=layer, case=case, wall_seconds=time.time()-began)
    (root / (stem + '.json')).write_text(json.dumps(result, indent=2))
    return result


if args.stage == 'seed':
    binaries = {v: hashlib.sha256((root / v).read_bytes()).hexdigest()
                for v in ['baseline', 'current']}
    (root / 'binaries.json').write_text(json.dumps(binaries, indent=2))
    for layer in layers:
        seed = root / ('seed-' + layer + '-baseline')
        r = run('baseline', layer, 'seed', seed, 'seed-' + layer)
        upgraded = root / ('seed-' + layer + '-current')
        clone(seed, upgraded)
        q = run('current', layer, 'convert', upgraded, 'convert-' + layer)
        assert r['Reopened']['FreePages'] == q['Reopened']['FreePages']
        assert r['DataBytes'] == q['DataBytes']
        # Conversion changes WAL metadata only, not business pages.
        def digest(path):
            h = hashlib.sha256()
            with path.open('rb') as f:
                while block := f.read(1024*1024):
                    h.update(block)
            return h.hexdigest()
        assert digest(seed/'bench.data') == digest(upgraded/'bench.data')
        print(layer, 'seed ready', r['Reopened']['FreePages'], 'free pages',
              r['DataBytes'], 'data bytes', flush=True)
else:
    for round_id in range(args.rounds):
        variants = ['baseline', 'current'] if round_id % 2 == 0 else ['current', 'baseline']
        # Alternate case order too, while every pair still runs consecutively.
        jobs = [(layer, case, args.transactions or (262144 if layer == 'kv' and case == 'read' else count))
                for layer in layers for case, count in cases]
        if round_id % 2:
            jobs.reverse()
        for layer, case, count in jobs:
            for variant in variants:
                stem = f'{args.label + "-" if args.label else ""}r{round_id+1}-{layer}-{case}-{variant}'
                if (root / (stem + '.json')).exists():
                    previous = json.loads((root / (stem + '.json')).read_text())
                    assert previous['Config']['Transactions'] == count
                    print(stem, 'already complete; retaining sample', flush=True)
                    continue
                directory = root / 'runs' / stem
                clone(root / f'seed-{layer}-{variant}', directory)
                r = run(variant, layer, 'run', directory, stem,
                        case=case, transactions=count)
                print(stem, f"{r['OperationsPerSecond']:.0f} ops/s",
                      f"p99={r['P99MS']:.3f}ms",
                      f"checkpoints={len(r['CheckpointMS'] or [])}", flush=True)
