#!/usr/bin/env python3
"""Print tables from retained successful run_suite.py samples."""
import argparse
from collections import defaultdict
import json
from pathlib import Path
from statistics import median

ENGINES = ['sokv', 'bbolt', 'pebble', 'badger']

def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('results', type=Path)
    args = parser.parse_args()
    samples = [r for r in json.loads(args.results.read_text()) if r['Phase'] == 'run']
    if not samples or any(r['Errors'] or not r.get('verified_after_reopen') for r in samples):
        raise SystemExit('missing successful, verified samples')
    groups = defaultdict(list)
    for r in samples:
        engine, workload, threads, repeat = r['label'].split('-')
        groups[workload, int(threads[1:]), engine].append(r)
    keys = sorted({(w,t) for w,t,e in groups})
    print('| Workload | Callers | sokv | bbolt | Pebble | Badger* |')
    print('| --- | ---: | ---: | ---: | ---: | ---: |')
    for w,t in keys:
        cells = [f'{median(r["LogicalOpsPerSecond"] for r in groups[w,t,e]):,.0f}' if groups[w,t,e] else '—' for e in ENGINES]
        print('| '+w.upper()+' | '+str(t)+' | '+' | '.join(cells)+' |')
    print('\nEight-caller throughput ranges (all samples):\n')
    print('| Workload | sokv | bbolt | Pebble | Badger* |')
    print('| --- | ---: | ---: | ---: | ---: |')
    for w,t in keys:
        if t != 8: continue
        cells=[]
        for e in ENGINES:
            vals=[r['LogicalOpsPerSecond'] for r in groups[w,t,e]]
            cells.append(f'{min(vals):,.0f}–{max(vals):,.0f}' if vals else '—')
        print('| '+w.upper()+' | '+' | '.join(cells)+' |')
    print('\nEight-caller median of per-run p99, µs (Read / Update / RMW):\n')
    print('| Workload | sokv | bbolt | Pebble | Badger* |')
    print('| --- | ---: | ---: | ---: | ---: |')
    for w,t in keys:
        if t != 8: continue
        cells=[]
        for e in ENGINES:
            metrics=defaultdict(list)
            for r in groups[w,t,e]:
                for h in r['histograms']:
                    metrics[h['Operation']].append(int(h['99th(us)']))
            cells.append(' / '.join(f'{median(metrics[k]):,.0f}' if metrics[k] else '—' for k in ['READ','UPDATE','READ_MODIFY_WRITE']))
        print('| '+w.upper()+' | '+' | '.join(cells)+' |')
    print('\nSamples:',len(samples),'successful logical operations:',sum(r['Successful'] for r in samples),'errors:',sum(r['Errors'] for r in samples))
    print('Conflict retries by engine:',{e:sum(r['ConflictRetries'] for r in samples if r['Engine']==e) for e in ENGINES})
    print('Timed seconds min/max:',min(r['Seconds'] for r in samples),max(r['Seconds'] for r in samples))

if __name__ == '__main__':
    main()
