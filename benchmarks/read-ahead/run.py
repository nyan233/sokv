#!/usr/bin/env python3
"""Sequential paired macOS AIO experiment. All fixtures are retained."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess

p = argparse.ArgumentParser()
p.add_argument('--root', type=Path, required=True)
p.add_argument('--stage', choices=['prepare', 'seed', 'run'], required=True)
p.add_argument('--rounds', type=int, default=5)
p.add_argument('--only', help='optional job label')
p.add_argument('--widths', default='0,4')
p.add_argument('--label', default='')
p.add_argument('--queries', type=int)
p.add_argument('--binary', default='bench')
args = p.parse_args()
root = args.root.resolve()
source = Path.cwd()
env = dict(os.environ, GOMAXPROCS='8', GOGC='100')
jobs = [('leaf', 'tree', 'scan', 1, 64, 8192)]
for layer in ['kv', 'sql']:
    jobs += [(f'{layer}-{case}', layer, case, 1, count, limit)
             for case, count, limit in [('scan', 32, 8192), ('reverse', 32, 8192),
                                         ('short', 2048, 16), ('point', 8192, 1),
                                         ('hot', 256, 4096)]]
    jobs += [(f'{layer}-concurrent', layer, 'scan', 8, 64, 4096)]
if args.only:
    jobs += [(f'{layer}-limit', layer, 'limit', 1, 2048, 16) for layer in ['kv', 'sql']]
    selected = set(args.only.split(','))
    jobs = [job for job in jobs if job[0] in selected]
    assert len(jobs) == len(selected), 'unknown job label'


def command(cmd, stem, extra_env=None):
    with (root / (stem + '.stderr')).open('w') as err:
        r = subprocess.run(cmd, text=True, stdout=subprocess.PIPE, stderr=err,
                           env=extra_env or env)
    (root / (stem + '.stdout')).write_text(r.stdout)
    if r.returncode:
        raise RuntimeError(f'{stem} failed: see retained stderr')
    return r.stdout


if args.stage == 'prepare':
    root.mkdir(exist_ok=False)
    shutil.copy2('/tmp/sokv-readahead-bench', root / 'bench')
    shutil.copy2('/tmp/sokv-readahead-leaf.test', root / 'leaf.test')
    files = subprocess.check_output(['git', 'ls-files', '--cached', '--others', '--exclude-standard'], text=True).splitlines()
    hashes = {}
    for name in files:
        src = source / name
        if src.is_file() and src.suffix in ['.go', '.mod', '.sum']:
            dst = root / 'source' / name
            dst.parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(src, dst)
            hashes[name] = hashlib.sha256(src.read_bytes()).hexdigest()
    manifest = dict(source=str(source), sources=hashes,
                    binaries={name: hashlib.sha256((root/name).read_bytes()).hexdigest()
                              for name in ['bench', 'leaf.test']})
    (root / 'manifest.json').write_text(json.dumps(manifest, indent=2))
    print(root, flush=True)
elif args.stage == 'seed':
    for layer in ['kv', 'sql']:
        cmd = [str(root/'bench'), '-mode', 'seed', '-layer', layer,
               '-dir', str(root/('seed-'+layer)), '-cache', '8192']
        command(cmd, 'seed-'+layer)
        print(layer, 'seed ready', (root/('seed-'+layer)/'bench.data').stat().st_size, flush=True)
else:
    for round_id in range(1, args.rounds+1):
        widths = [int(n) for n in args.widths.split(',')]
        ordered = list(jobs)
        if round_id % 2 == 0:
            widths.reverse()
            ordered.reverse()
        for label, layer, case, workers, queries, limit in ordered:
            queries = args.queries or queries
            assert queries > 0 and queries % workers == 0
            for width in widths:
                stem = f'{args.label + "-" if args.label else ""}r{round_id}-{label}-w{width}'
                if (root/(stem+'.json')).exists():
                    print(stem, 'retaining completed sample', flush=True)
                    continue
                directory = root/'runs'/stem
                directory.mkdir(parents=True, exist_ok=False)
                seed = root/('seed-sql' if layer == 'sql' else 'seed-kv')
                for suffix in ['data', 'wal', 'wal.alt', 'control']:
                    subprocess.run(['cp', '-c', str(seed/('bench.'+suffix)), str(directory/('bench.'+suffix))], check=True)
                c = dict(Mode='run', Layer=layer, Case=case, Dir=str(directory),
                         Rows=524288, Cache=512, Width=width, Workers=workers,
                         Queries=queries, Limit=limit)
                if layer == 'tree':
                    config = root/(stem+'.input.json')
                    config.write_text(json.dumps(c))
                    command([str(root/'leaf.test'), '-test.run', '^TestReadAheadLeafExperiment$', '-test.timeout=3m'],
                            stem, dict(env, SOKV_READAHEAD_INPUT=str(config)))
                    result = json.loads((directory/'result.json').read_text())
                else:
                    cmd = [str(root/args.binary)]
                    for name in ['mode','layer','case','dir','rows','cache','width','workers','queries','limit']:
                        cmd += ['-'+name, str(c[name.title()])]
                    result = json.loads(command(cmd, stem))
                result.update(round=round_id, job=label)
                assert result['DataBytes'] == (seed/'bench.data').stat().st_size
                assert result['After']['ScanPrefetchErrors'] == 0
                (root/(stem+'.json')).write_text(json.dumps(result, indent=2))
                reads = result['After']['DataPageReads']-result['Before']['DataPageReads']
                print(stem, f"{result['RowsPerSecond']:.0f} rows/s", f'reads={reads}',
                      f"peak={result['After']['PeakDataPageReads']}", flush=True)
