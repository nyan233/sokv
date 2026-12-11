#!/usr/bin/env python3
"""Run serialized, durable sokv/sql versus SQLite trials; retain all artifacts."""
import argparse
import csv
import hashlib
import json
import os
from pathlib import Path
import platform
import shutil
import statistics
import subprocess
import sys
import time

HERE = Path(__file__).resolve().parent
ROOT = HERE.parent.parent


def digest(path):
    h = hashlib.sha256()
    with path.open('rb') as stream:
        for block in iter(lambda: stream.read(1024 * 1024), b''):
            h.update(block)
    return h.hexdigest()


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--output', required=True, type=Path)
    parser.add_argument('--clients', nargs='+', type=int, default=[1, 4, 8])
    parser.add_argument('--rounds', type=int, default=3)
    parser.add_argument('--duration', default='60s')
    parser.add_argument('--warmup', default='10s')
    parser.add_argument('--warehouses', type=int, default=1)
    parser.add_argument('--items', type=int, default=100000)
    parser.add_argument('--districts', type=int, default=10)
    parser.add_argument('--customers', type=int, default=3000)
    parser.add_argument('--pending-orders', type=int, default=900)
    parser.add_argument('--cache-pages', type=int, default=16384)
    args = parser.parse_args()
    out = args.output.resolve()
    out.mkdir(parents=True, exist_ok=False)
    env = dict(os.environ, CGO_ENABLED='1', GOMAXPROCS='8')
    executable = out / 'tpcc'
    metadata = {'started_utc': time.strftime('%Y-%m-%dT%H:%M:%SZ', time.gmtime()),
                'platform': platform.platform(), 'machine': platform.machine(),
                'go': subprocess.check_output(['go', 'version'], text=True).strip(),
                'base_commit': subprocess.check_output(['git', 'rev-parse', 'HEAD'], cwd=ROOT, text=True).strip(),
                'arguments': {k: str(v) if isinstance(v, Path) else v for k, v in vars(args).items()},
                'gomaxprocs': 8, 'cgo_enabled': True, 'source_sha256': {}}
    source = out / 'source'
    source.mkdir()
    paths = [*ROOT.glob('*.go'), *ROOT.glob('go.*'), *ROOT.glob('internal/directio/*.go'),
             *ROOT.glob('sql/*.go'), *ROOT.glob('sql/go.*')]
    paths += [p for p in HERE.rglob('*') if p.is_file() and p.suffix in {'.go', '.py', '.mod', '.sum'}]
    for path in sorted(set(paths)):
        rel = path.relative_to(ROOT)
        dest = source / rel
        dest.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(path, dest)
        metadata['source_sha256'][str(rel)] = digest(path)
    subprocess.run(['go', 'build', '-o', str(executable), './cmd/tpcc'], cwd=HERE, env=env, check=True)
    metadata['binary_sha256'] = digest(executable)
    metadata['dependencies'] = subprocess.check_output(['go', 'list', '-m', 'all'], cwd=HERE, text=True).splitlines()
    (out/'metadata.json').write_text(json.dumps(metadata, indent=2)+'\n')
    common = []
    for flag in ['warehouses', 'items', 'districts', 'customers', 'pending_orders', 'cache_pages']:
        common += ['-'+flag.replace('_', '-'), str(getattr(args, flag))]
    common += ['-io-workers', '0', '-queue-depth', '256', '-seed', '1', '-batch', '256']
    stages = []

    def run(label, command, backend, directory, extra=()):
        cmd = [str(executable), command, '-backend', backend, '-dir', str(directory), *common, *extra]
        print(time.strftime('%H:%M:%S'), label, flush=True)
        start = time.monotonic()
        with (out/(label+'.json')).open('w') as stdout, (out/(label+'.stderr')).open('w') as stderr:
            process = subprocess.run(cmd, env=env, stdout=stdout, stderr=stderr, timeout=1800)
        item = {'label': label, 'command': cmd, 'wall_seconds': time.monotonic()-start, 'exit_code': process.returncode}
        stages.append(item)
        (out/'stages.json').write_text(json.dumps(stages, indent=2)+'\n')
        if process.returncode:
            raise RuntimeError(f'{label} failed: {(out/(label+".stderr")).read_text()}')
        report = json.loads((out/(label+'.json')).read_text())
        if 'error' in report:
            raise RuntimeError(f'{label}: {report["error"]}')
        if command == 'run':
            rate = report['totals']['commits']/report['elapsed_seconds']
            print(f'  commits/s={rate:.2f}, p99={report["totals"]["p99_ms"]:.2f}ms, '
                  f'retries={report["totals"]["retries"]}', flush=True)
        return report

    seeds = {}
    validations = {}
    for backend in ['sokv', 'sqlite']:
        directory = out/('seed-'+backend)
        run('seed-'+backend, 'seed', backend, directory)
        validations[backend] = run('seed-'+backend+'-validate', 'validate', backend, directory)
        seeds[backend] = directory
    if validations['sokv']['digest'] != validations['sqlite']['digest']:
        raise RuntimeError('Initial logical datasets differ')
    print('Seed digests match:', validations['sokv']['digest'], flush=True)
    rows = []
    for round_number in range(1, args.rounds+1):
        clients_list = args.clients if round_number % 2 else list(reversed(args.clients))
        for clients in clients_list:
            backends = ['sokv', 'sqlite'] if (round_number+clients) % 2 == 0 else ['sqlite', 'sokv']
            for backend in backends:
                label = f'{backend}-c{clients}-r{round_number}'
                directory = out/label
                required = sum(p.stat().st_size for p in seeds[backend].iterdir() if p.is_file())
                if shutil.disk_usage(out).free < required+30*1024**3:
                    raise RuntimeError('Less than 30 GiB free after the next fixture; retained files were not removed')
                shutil.copytree(seeds[backend], directory)
                extra = ['-clients', str(clients), '-run-id', str(round_number), '-warmup', args.warmup,
                         '-duration', args.duration, '-max-retries', '1000']
                report = run(label, 'run', backend, directory, extra)
                validated = run(label+'-validate', 'validate', backend, directory, ['-clients', str(clients)])
                totals = report['totals']
                if totals['unexpected_errors'] or totals['requests'] != totals['commits']+totals['expected_aborts']:
                    raise RuntimeError('Incomplete request accounting: '+label)
                if any(report['metrics'][kind]['requests'] == 0 for kind in report['metrics']):
                    raise RuntimeError('Missing transaction type in sample: '+label)
                rows.append({'backend': backend, 'clients': clients, 'round': round_number,
                             'commits_per_second': totals['commits']/report['elapsed_seconds'],
                             'committed_new_orders_per_minute': report['committed_new_orders_per_minute'],
                             'p50_ms': totals['p50_ms'], 'p95_ms': totals['p95_ms'], 'p99_ms': totals['p99_ms'],
                             'commits': totals['commits'], 'expected_aborts': totals['expected_aborts'],
                             'retries': totals['retries'], 'unexpected_errors': totals['unexpected_errors'],
                             'elapsed_seconds': report['elapsed_seconds'], 'validated_digest': validated['digest'],
                             'closed_file_bytes': sum(report['file_bytes_after_close'].values())})
                with (out/'samples.csv').open('w', newline='') as stream:
                    writer = csv.DictWriter(stream, rows[0].keys()); writer.writeheader(); writer.writerows(rows)
    summary = []
    for clients in args.clients:
        for backend in ['sokv', 'sqlite']:
            selected = [r for r in rows if r['backend'] == backend and r['clients'] == clients]
            entry = {'backend': backend, 'clients': clients, 'samples': len(selected)}
            for key in ['commits_per_second', 'committed_new_orders_per_minute', 'p50_ms', 'p95_ms', 'p99_ms', 'retries', 'closed_file_bytes']:
                values = [r[key] for r in selected]
                entry[key] = {'median': statistics.median(values), 'min': min(values), 'max': max(values)}
            summary.append(entry)
    (out/'summary.json').write_text(json.dumps(summary, indent=2)+'\n')
    print('Completed and validated all samples:', out, flush=True)


if __name__ == '__main__':
    main()
