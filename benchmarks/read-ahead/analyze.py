#!/usr/bin/env python3
"""Aggregate paired experiments without pooling individual request latencies."""
import argparse
import csv
import json
from pathlib import Path
import statistics

p = argparse.ArgumentParser()
p.add_argument('--root', type=Path, required=True)
p.add_argument('--out', type=Path, required=True)
p.add_argument('--label', default='')
p.add_argument('--rounds', type=int, default=5)
args = p.parse_args()
prefix = args.label+'-' if args.label else ''
files = sorted(args.root.glob(prefix+'r[1-9]-*.json'))
records = [json.loads(f.read_text()) for f in files if not f.name.endswith('.input.json')]
assert records
rows = []
for r in records:
    c = r['Config']
    assert 1 <= r['round'] <= args.rounds
    assert c['Rows'] == 524288 and c['Cache'] == 512
    assert r['After']['ScanPrefetchErrors'] == 0
    assert r['After']['CachedPages'] <= c['Cache']
    assert r['After']['DemandFlushes'] == r['Before']['DemandFlushes']
    layer = 'sql' if c['Layer'] == 'sql' else 'kv'
    assert r['DataBytes'] == (args.root/('seed-'+layer)/'bench.data').stat().st_size
    reads = r['After']['DataPageReads']-r['Before']['DataPageReads']
    scheduled = r['After']['ScanPrefetchPages']-r['Before']['ScanPrefetchPages']
    if c['Width'] == 0 or c['Case'] == 'point':
        assert scheduled == 0
    if c['Case'] == 'hot':
        assert reads == 0
    rows.append(dict(round=r['round'], job=r['job'], width=c['Width'],
                     rows_s=r['RowsPerSecond'], queries_s=r['QueriesPerSecond'],
                     seconds=r['Seconds'], p50_ms=r['P50MS'], p99_ms=r['P99MS'],
                     data_reads=reads, peak_reads=r['After']['PeakDataPageReads'],
                     scheduled=scheduled, alloc_bytes=r['AllocBytes']))

summaries = []
for job in sorted({r['job'] for r in rows}):
    group = [r for r in rows if r['job'] == job]
    baseline = {r['round']: r for r in group if r['width'] == 0}
    assert len(baseline) == args.rounds
    for width in sorted({r['width'] for r in group}):
        sample = sorted((r for r in group if r['width'] == width), key=lambda r:r['round'])
        assert [r['round'] for r in sample] == list(range(1,args.rounds+1))
        metrics = {}
        for key in ['rows_s','queries_s','seconds','p50_ms','p99_ms','data_reads','peak_reads','scheduled','alloc_bytes']:
            a = [baseline[r['round']][key] for r in sample]
            b = [r[key] for r in sample]
            am,bm=statistics.median(a),statistics.median(b)
            pairs=[100*(y/x-1) for x,y in zip(a,b) if x]
            metrics[key]=dict(baseline_median=am,median=bm,
                              delta_pct=100*(bm/am-1) if am else None,
                              paired_deltas=pairs,
                              paired_range=[min(pairs),max(pairs)] if pairs else None)
        summaries.append(dict(job=job,width=width,rounds=args.rounds,metrics=metrics))
        if width:
            m=metrics['rows_s'];reads=metrics['data_reads']
            print(f"{job:16} w{width}: {m['baseline_median']:10.0f} -> {m['median']:10.0f} rows/s {m['delta_pct']:+6.2f}%, paired={m['paired_range']}; reads {reads['baseline_median']:.0f}->{reads['median']:.0f}")

args.out.mkdir(parents=True,exist_ok=True)
(args.out/'raw.json').write_text(json.dumps(records,indent=2)+'\n')
(args.out/'summary.json').write_text(json.dumps(summaries,indent=2)+'\n')
with (args.out/'samples.csv').open('w',newline='') as f:
    w=csv.DictWriter(f,fieldnames=list(rows[0]));w.writeheader();w.writerows(rows)
print('Validated',len(records),'samples.')
