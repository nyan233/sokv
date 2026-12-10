#!/usr/bin/env python3
"""Alternate fixed-work fixtures; retain every raw result and database artifact."""
import argparse
import hashlib
import json
import os
import pathlib
import platform
import subprocess
import tempfile
import time

p = argparse.ArgumentParser()
p.add_argument('--baseline', type=pathlib.Path, required=True)
p.add_argument('--candidate', type=pathlib.Path, required=True)
p.add_argument('--output', type=pathlib.Path, required=True)
p.add_argument('--rounds', type=int, default=3)
p.add_argument('--cpu', type=int, default=8)
p.add_argument('--policies', default='original,clock,lfu,aged-lfu,s3-fifo,sr-s3-fifo')
args = p.parse_args()
args.output.mkdir(parents=True, exist_ok=False)
artifacts = pathlib.Path(tempfile.mkdtemp(prefix='sokv-buffer-aging-'))
roots = {'original': args.baseline.resolve(), 'candidate': args.candidate.resolve()}
policies = args.policies.split(',')
manifest = {'platform': platform.platform(), 'cpu': args.cpu, 'rounds': args.rounds,
            'policies': policies, 'artifacts': str(artifacts), 'sources': {}, 'runs': [],
            'go': subprocess.check_output(['go', 'version'], text=True).strip(),
            'started_utc': time.strftime('%Y-%m-%dT%H:%M:%SZ', time.gmtime())}
fixtures = ['buffer_policy_fixed_benchmark_test.go', 'sql/buffer_policy_benchmark_test.go']
for fixture in fixtures:
    assert (roots['original']/fixture).read_bytes() == (roots['candidate']/fixture).read_bytes(), fixture
for label, root in roots.items():
    manifest['sources'][label] = {
        str(path.relative_to(root)): hashlib.sha256(path.read_bytes()).hexdigest()
        for path in list(root.glob('*.go')) + list((root/'sql').glob('*.go'))}
    for module, suffix in [(root, 'kv'), (root/'sql', 'sql')]:
        subprocess.run(['go', 'test', '-tags', 'research', '-c', '-o', str(artifacts/(label+'-'+suffix+'.test'))], cwd=module, check=True)

def save():
    (args.output/'manifest.json').write_text(json.dumps(manifest, indent=2)+'\n')

groups = [
    ('resident', 'kv', '^BenchmarkBufferFixed$/(ResidentRead|ResidentPin)$', '2000000x'),
    ('scan', 'kv', '^BenchmarkBufferFixed$/(HotScan|HotShift|IndependentScan|StaggeredShift)$', '131072x'),
    ('random', 'kv', '^BenchmarkBufferFixed$/ColdRandom$', '65536x'),
    ('kv', 'kv', '^BenchmarkBufferFixedKV$', '16384x'),
    ('sql', 'sql', '^BenchmarkSQLBufferPolicy$', '8192x'),
]
save()
for group, module, pattern, count in groups:
    for repeat in range(args.rounds):
        # Rotate and reverse to distribute early/late runs across policies.
        order = policies[repeat % len(policies):] + policies[:repeat % len(policies)]
        if repeat % 2:
            order.reverse()
        for policy in order:
            label = 'original' if policy == 'original' else 'candidate'
            env = dict(os.environ, SOKV_BUFFER_POLICY='' if policy == 'original' else policy)
            command = [str(artifacts/(label+'-'+module+'.test')), '-test.run=^$',
                       '-test.bench='+pattern, '-test.benchtime='+count, '-test.cpu='+str(args.cpu),
                       '-test.count=1', '-test.timeout=3m']
            start = time.monotonic()
            r = subprocess.run(command, cwd=roots[label] / ('sql' if module == 'sql' else ''),
                               env=env, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
            name = f'{group}-cpu{args.cpu}-{repeat+1}-{policy}.txt'
            (args.output/name).write_text(r.stdout)
            manifest['runs'].append({'file': name, 'group': group, 'policy': policy,
                                     'repeat': repeat+1, 'command': command, 'exit': r.returncode,
                                     'elapsed': time.monotonic()-start})
            save()
            print(name, flush=True)
            for line in r.stdout.splitlines():
                if line.startswith('Benchmark'):
                    print(line, flush=True)
            if r.returncode:
                raise SystemExit(r.stdout)
manifest['finished_utc'] = time.strftime('%Y-%m-%dT%H:%M:%SZ', time.gmtime())
save()
print('Completed; retained binaries:', artifacts, flush=True)
