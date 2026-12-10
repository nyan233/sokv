#!/usr/bin/env python3
"""Validate complete paired runs and retain compact, reproducible results."""
import argparse
import csv
import hashlib
import json
from pathlib import Path
import statistics

parser = argparse.ArgumentParser()
parser.add_argument('--root', type=Path, required=True)
parser.add_argument('--out', type=Path, required=True)
parser.add_argument('--rounds', type=int, default=5)
parser.add_argument('--layer', choices=['kv', 'sql'])
parser.add_argument('--case', choices=['read', 'write', 'reuse', 'mixed', 'mixed-checkpoint', 'maintenance'])
parser.add_argument('--transactions', type=int)
parser.add_argument('--label', default='')
args = parser.parse_args()
root, out = args.root.resolve(), args.out.resolve()
out.mkdir(parents=True, exist_ok=True)
layers = ['kv', 'sql']
cases = ['read', 'write', 'reuse', 'mixed', 'mixed-checkpoint', 'maintenance']
if args.layer:
    layers = [args.layer]
if args.case:
    cases = [args.case]
variants = ['baseline', 'current']
records = []
lookup = {}
seeds = {layer: json.loads((root / f'seed-{layer}.json').read_text())
         for layer in layers}

for round_id in range(1, args.rounds + 1):
    for layer in layers:
        for case in cases:
            for variant in variants:
                name = f'{args.label + "-" if args.label else ""}r{round_id}-{layer}-{case}-{variant}.json'
                r = json.loads((root / name).read_text())
                r['round'] = round_id
                c = r['Config']
                expected_tx = (262144 if layer == 'kv' else 32768) if case == 'read' else (1024 if case == 'reuse' else 4096)
                expected_tx = args.transactions or expected_tx
                assert (r['variant'], r['layer'], r['case']) == (variant, layer, case), name
                assert c['Transactions'] == expected_tx and c['Batch'] == 16, name
                assert c['Workers'] == 8 and c['Tables'] == 1000 and c['Cache'] == 131072, name
                assert c['Live'] == 16 and c['Garbage'] == 64, name
                assert r['Before']['FreePages'] == seeds[layer]['Reopened']['FreePages'], name
                assert r['DataBytes'] == seeds[layer]['DataBytes'], name
                assert r['After']['FreePages'] == r['Reopened']['FreePages'], name
                assert r['After']['Evictions'] == 0, name
                count = expected_tx // 256 if case == 'mixed-checkpoint' else (12 if case == 'maintenance' else 0)
                assert len(r['CheckpointMS'] or []) == count, name
                if case == 'read':
                    assert r['After']['FreePages'] == r['Before']['FreePages'], name
                if case == 'reuse':
                    assert r['After']['FreePages'] < r['Before']['FreePages'] - expected_tx * c['Batch'], name
                records.append(r)
                lookup[(round_id, layer, case, variant)] = r


def measurements(r):
    checkpoints = r['CheckpointMS'] or []
    return dict(
        ops_s=r['OperationsPerSecond'], p50_ms=r['P50MS'], p99_ms=r['P99MS'],
        checkpoint_ms=statistics.median(checkpoints) if checkpoints else 0,
        checkpoint_total_ms=sum(checkpoints), vacuum_ms=r['VacuumMS'],
        open_ms=r['OpenMS'], close_ms=r['CloseMS'], reopen_ms=r['ReopenMS'],
        gc_count=r['GCs'], gc_pause_ms=r['GCPauseMS'],
        wal_size_change_bytes=r['After']['WALBytes'] - r['Before']['WALBytes'],
        retained_wal_bytes=r['After']['WALBytes'],
        log_syncs=r['After']['LogSyncs'] - r['Before']['LogSyncs'],
        allocated_pages=r['Before']['FreePages'] - r['After']['FreePages'],
    )


flat = [dict(round=r['round'], layer=r['layer'], case=r['case'],
             variant=r['variant'], **measurements(r)) for r in records]
with (out / 'impact-samples.csv').open('w', newline='') as f:
    writer = csv.DictWriter(f, fieldnames=list(flat[0]))
    writer.writeheader()
    writer.writerows(flat)

summary = []
for layer in layers:
    for case in cases:
        metrics = {}
        samples = {v: [measurements(lookup[(i, layer, case, v)])
                       for i in range(1, args.rounds + 1)] for v in variants}
        for metric in samples['baseline'][0]:
            a = [s[metric] for s in samples['baseline']]
            b = [s[metric] for s in samples['current']]
            med_a, med_b = statistics.median(a), statistics.median(b)
            pairs = [(y / x - 1) * 100 for x, y in zip(a, b) if x]
            metrics[metric] = dict(
                baseline_median=med_a, current_median=med_b,
                delta_pct=(med_b / med_a - 1) * 100 if med_a else None,
                baseline_range=[min(a), max(a)], current_range=[min(b), max(b)],
                paired_delta_pct=pairs,
                paired_range=[min(pairs), max(pairs)] if pairs else None,
            )
        summary.append(dict(layer=layer, case=case, rounds=args.rounds, metrics=metrics))
        if case != 'maintenance':
            m = metrics['ops_s']
            print(f"{layer:3} {case:17} {m['baseline_median']:10.0f} -> {m['current_median']:10.0f} ops/s {m['delta_pct']:+6.2f}% paired={m['paired_range']}")
        else:
            for metric in ['checkpoint_ms', 'vacuum_ms', 'close_ms', 'reopen_ms', 'retained_wal_bytes']:
                m = metrics[metric]
                print(f"{layer:3} {metric:17} {m['baseline_median']:10.2f} -> {m['current_median']:10.2f} {m['delta_pct']:+6.2f}% paired={m['paired_range']}")

(out / 'impact-summary.json').write_text(json.dumps(summary, indent=2) + '\n')
(out / 'impact-raw.json').write_text(json.dumps(records, indent=2) + '\n')
manifest = json.loads((root / 'source-manifest.json').read_text())
for name, hashes in manifest['sha256'].items():
    for variant in variants:
        actual = hashlib.sha256((root / (variant + '-source') / name).read_bytes()).hexdigest()
        assert actual == hashes[variant], (variant, name)
changed = {name for name, hashes in manifest['sha256'].items()
           if hashes['baseline'] != hashes['current']}
assert changed == set(manifest['modified_production'])
manifest['current_only_sha256'] = {
    name: hashlib.sha256((root / 'current-source' / name).read_bytes()).hexdigest()
    for name in manifest['current_only']
}
manifest['binaries'] = json.loads((root / 'binaries.json').read_text())
for variant in variants:
    assert hashlib.sha256((root / variant).read_bytes()).hexdigest() == manifest['binaries'][variant]
(out / 'impact-manifest.json').write_text(json.dumps(manifest, indent=2) + '\n')
print(f'Validated {len(records)} runs; all data files stayed at their seed size.')
