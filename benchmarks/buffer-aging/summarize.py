#!/usr/bin/env python3
import collections
import json
import pathlib
import re
import statistics
import sys

root = pathlib.Path(sys.argv[1])
manifest = json.loads((root/'manifest.json').read_text())
values = collections.defaultdict(lambda: collections.defaultdict(lambda: collections.defaultdict(list)))
for run in manifest['runs']:
    assert run['exit'] == 0, run
    for line in (root/run['file']).read_text().splitlines():
        if not line.startswith('Benchmark'):
            continue
        parts = line.split()
        name = re.sub(r'-\d+$', '', parts[0])
        assert int(parts[1]) > 0
        for i in range(2, len(parts)-1, 2):
            values[name][run['policy']][parts[i+1]].append(float(parts[i]))
summary = {name: {policy: {metric: {'median': statistics.median(samples), 'min': min(samples),
                                   'max': max(samples), 'samples': samples}
                         for metric, samples in metrics.items()}
                  for policy, metrics in policies.items()}
           for name, policies in values.items()}
(root/'summary.json').write_text(json.dumps(summary, indent=2)+'\n')
policies = manifest['policies']
lines = ['# Fixed-work throughput medians (ops/s)', '', '| Workload | '+' | '.join(policies)+' |',
         '| --- | '+' | '.join('---:' for _ in policies)+' |']
for name, entries in summary.items():
    line = '| '+name.replace('BenchmarkBufferFixed', '').replace('BenchmarkSQLBufferPolicy', 'SQL')+' | '
    line += ' | '.join(f"{entries[p]['ops/s']['median']:,.0f}" for p in policies)+' |'
    lines.append(line)
(root/'summary.md').write_text('\n'.join(lines)+'\n')
print('\n'.join(lines))
