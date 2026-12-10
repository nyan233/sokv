#!/usr/bin/env python3
"""Check completeness, fixed counts, successful runs, and measured source hashes."""
import argparse
import collections
import hashlib
import json
import pathlib
import re

p = argparse.ArgumentParser()
p.add_argument('results', type=pathlib.Path)
p.add_argument('--baseline', type=pathlib.Path, required=True)
p.add_argument('--candidate', type=pathlib.Path, required=True)
args = p.parse_args()
m = json.loads((args.results/'manifest.json').read_text())
assert 'finished_utc' in m, 'run is incomplete'
groups = {'resident': (2, 2000000), 'scan': (4, 131072), 'random': (1, 65536),
          'kv': (2, 16384), 'sql': (4, 8192)}
seen = collections.Counter()
measurements = 0
for run in m['runs']:
    assert run['exit'] == 0, run['file']
    text = (args.results/run['file']).read_text()
    assert re.search(r'^PASS$', text, re.M), run['file']
    lines = [line.split() for line in text.splitlines() if line.startswith('Benchmark')]
    count, operations = groups[run['group']]
    assert len(lines) == count, run['file']
    assert all(int(line[1]) == operations for line in lines), run['file']
    measurements += len(lines)
    seen[run['group'], run['policy'], run['repeat']] += 1
for group in groups:
    for policy in m['policies']:
        for repeat in range(1, m['rounds']+1):
            assert seen[group, policy, repeat] == 1, (group, policy, repeat)
assert len(m['runs']) == len(groups)*len(m['policies'])*m['rounds']
for label, root in [('original', args.baseline), ('candidate', args.candidate)]:
    for name, digest in m['sources'][label].items():
        assert hashlib.sha256((root/name).read_bytes()).hexdigest() == digest, (label, name)
print(f'{args.results}: {len(m["runs"])} successful runs; {measurements} fixed-count measurements; all recorded Go source hashes match')
