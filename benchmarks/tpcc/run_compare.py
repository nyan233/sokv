#!/usr/bin/env python3
"""Compare a retained sokv baseline binary with the current checkout; keep files."""
import argparse
import csv
import hashlib
import json
import os
from pathlib import Path
import platform
import re
import shutil
import statistics
import subprocess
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
    parser.add_argument('--baseline', required=True, type=Path)
    parser.add_argument('--seed', required=True, type=Path)
    parser.add_argument('--output', required=True, type=Path)
    parser.add_argument('--clients', nargs='+', type=int, default=[1, 4, 8])
    parser.add_argument('--rounds', type=int, default=3)
    parser.add_argument('--warmup', default='10s')
    parser.add_argument('--duration', default='60s')
    parser.add_argument('--candidate-label', default='early-row-lock')
    parser.add_argument('--extra-candidate', action='append', default=[], metavar='LABEL=PATH',
                        help='additional frozen executable with adjacent metadata.json')
    args = parser.parse_args()
    baseline, seed, out = args.baseline.resolve(), args.seed.resolve(), args.output.resolve()
    if not baseline.is_file() or not (seed/'tpcc.data').is_file():
        parser.error('provide the retained baseline executable and complete single-warehouse seed')
    if args.rounds < 1 or any(c < 1 for c in args.clients):
        parser.error('rounds and clients must be positive')
    extras = {}
    labels = {'baseline'}
    for label in [args.candidate_label]:
        if not re.fullmatch(r'[a-z0-9][a-z0-9-]*', label) or label in labels:
            parser.error('candidate labels must be unique lowercase names')
        labels.add(label)
    for specification in args.extra_candidate:
        label, separator, path = specification.partition('=')
        if not separator or not re.fullmatch(r'[a-z0-9][a-z0-9-]*', label) or label in labels:
            parser.error('extra candidates require a unique LABEL=PATH')
        labels.add(label)
        extras[label] = Path(path).resolve()
        if not extras[label].is_file() or not (extras[label].parent/'metadata.json').is_file():
            parser.error('extra executable and adjacent metadata.json must exist')
    out.mkdir(parents=True, exist_ok=False)
    env = dict(os.environ, CGO_ENABLED='1', GOMAXPROCS='8')
    binaries = {'baseline': out/'tpcc-baseline', args.candidate_label: out/('tpcc-'+args.candidate_label)}
    shutil.copy2(baseline, binaries['baseline'])
    subprocess.run(['go', 'build', '-o', str(binaries[args.candidate_label]), './cmd/tpcc'],
                   cwd=HERE, env=env, check=True)
    for label, path in extras.items():
        recorded = json.loads((path.parent/'metadata.json').read_text())
        if digest(path) != recorded['binary_sha256']:
            raise RuntimeError('extra executable differs from its metadata: '+label)
        binaries[label] = out/('tpcc-'+label)
        shutil.copy2(path, binaries[label])
        shutil.copy2(path.parent/'metadata.json', out/(label+'-metadata.json'))
    metadata = {
        'started_utc': time.strftime('%Y-%m-%dT%H:%M:%SZ', time.gmtime()),
        'platform': platform.platform(),
        'go': subprocess.check_output(['go', 'version'], text=True).strip(),
        'base_commit': subprocess.check_output(['git', 'rev-parse', 'HEAD'], cwd=ROOT, text=True).strip(),
        'arguments': {k: str(v) if isinstance(v, Path) else v for k, v in vars(args).items()},
        'gomaxprocs': 8, 'cgo_enabled': True,
        'binary_sha256': {k: digest(v) for k, v in binaries.items()},
        'seed_sha256': {p.name: digest(p) for p in seed.iterdir() if p.is_file()},
        'source_sha256': {},
    }
    paths = [*ROOT.glob('*.go'), *ROOT.glob('go.*'), *ROOT.glob('internal/directio/*.go'),
             *ROOT.glob('sql/*.go'), *ROOT.glob('sql/go.*')]
    paths += [p for p in HERE.rglob('*') if p.is_file() and p.suffix in {'.go', '.py', '.mod', '.sum'}]
    for path in sorted(set(paths)):
        relative = path.relative_to(ROOT)
        target = out/'source'/relative
        target.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(path, target)
        metadata['source_sha256'][str(relative)] = digest(path)
    old_metadata = baseline.parent/'metadata.json'
    if old_metadata.is_file():
        old = json.loads(old_metadata.read_text())
        if metadata['binary_sha256']['baseline'] != old['binary_sha256']:
            raise RuntimeError('baseline binary does not match its recorded metadata')
        metadata['changed_recorded_sources'] = [p for p, h in old['source_sha256'].items()
                                                if metadata['source_sha256'].get(p) != h]
        shutil.copy2(old_metadata, out/'baseline-metadata.json')
    host = baseline.parent/'host.json'
    if host.is_file():
        shutil.copy2(host, out/'host.json')
    (out/'metadata.json').write_text(json.dumps(metadata, indent=2)+'\n')
    with (out/'product.patch').open('w') as patch:
        subprocess.run(['git', 'diff', '--', '*.go', 'sql/*.go'], cwd=ROOT, stdout=patch, check=True)
    common = ['-backend', 'sokv', '-warehouses', '1', '-items', '100000', '-districts', '10',
              '-customers', '3000', '-pending-orders', '900', '-cache-pages', '16384',
              '-io-workers', '0', '-queue-depth', '256', '-seed', '1', '-batch', '256']
    stages, samples = [], []

    def run(label, variant, command, directory, extra=()):
        cmd = [str(binaries[variant]), command, '-dir', str(directory), *common, *extra]
        print(time.strftime('%H:%M:%S'), label, flush=True)
        start = time.monotonic()
        with (out/(label+'.json')).open('w') as stdout, (out/(label+'.stderr')).open('w') as stderr:
            result = subprocess.run(cmd, env=env, stdout=stdout, stderr=stderr, timeout=1800)
        stages.append({'label': label, 'command': cmd, 'wall_seconds': time.monotonic()-start,
                       'exit_code': result.returncode})
        (out/'stages.json').write_text(json.dumps(stages, indent=2)+'\n')
        if result.returncode:
            raise RuntimeError(f'{label}: {(out/(label+".stderr")).read_text()}')
        report = json.loads((out/(label+'.json')).read_text())
        if 'error' in report:
            raise RuntimeError(f'{label}: {report["error"]}')
        return report

    seed_digests = []
    for variant in binaries:
        directory = out/('seed-check-'+variant)
        shutil.copytree(seed, directory)
        seed_digests.append(run('seed-check-'+variant, variant, 'validate', directory)['digest'])
    if len(set(seed_digests)) != 1:
        raise RuntimeError('baseline and candidate see different seed data')
    for round_number in range(1, args.rounds+1):
        for clients in args.clients if round_number % 2 else list(reversed(args.clients)):
            variants = list(binaries)
            if len(variants) == 2:
                if (round_number+clients) % 2:
                    variants.reverse()
            else:
                offset = (round_number-1+args.clients.index(clients)) % len(variants)
                variants = variants[offset:]+variants[:offset]
            for variant in variants:
                label = f'{variant}-c{clients}-r{round_number}'
                directory = out/label
                required = sum(p.stat().st_size for p in seed.iterdir() if p.is_file())
                if shutil.disk_usage(out).free < required+30*1024**3:
                    raise RuntimeError('copy would leave less than 30 GiB free; all files retained')
                shutil.copytree(seed, directory)
                report = run(label, variant, 'run', directory,
                             ['-clients', str(clients), '-run-id', str(round_number),
                              '-warmup', args.warmup, '-duration', args.duration, '-max-retries', '1000'])
                totals = report['totals']
                rate = totals['commits']/report['elapsed_seconds']
                print(f'  commits/s={rate:.2f}, p99={totals["p99_ms"]:.2f}ms, retries={totals["retries"]}', flush=True)
                validation = run(label+'-validate', variant, 'validate', directory, ['-clients', str(clients)])
                if totals['unexpected_errors'] or totals['requests'] != totals['commits']+totals['expected_aborts']:
                    raise RuntimeError('unexpected error or incomplete accounting: '+label)
                if any(m['requests'] == 0 for m in report['metrics'].values()):
                    raise RuntimeError('sample is missing a transaction type: '+label)
                samples.append({'variant': variant, 'clients': clients, 'round': round_number,
                                'commits_per_second': rate,
                                'committed_new_orders_per_minute': report['committed_new_orders_per_minute'],
                                'retries_per_100_requests': 100*totals['retries']/totals['requests'],
                                **{k: totals[k] for k in ['commits', 'expected_aborts', 'retries', 'unexpected_errors',
                                                         'p50_ms', 'p95_ms', 'p99_ms']},
                                'elapsed_seconds': report['elapsed_seconds'],
                                'validated_digest': validation['digest']})
                with (out/'samples.csv').open('w', newline='') as stream:
                    writer = csv.DictWriter(stream, samples[0].keys())
                    writer.writeheader()
                    writer.writerows(samples)
    summary = []
    for clients in args.clients:
        for variant in binaries:
            selected = [s for s in samples if s['clients'] == clients and s['variant'] == variant]
            entry = {'variant': variant, 'clients': clients, 'samples': len(selected)}
            for key in ['commits_per_second', 'committed_new_orders_per_minute', 'p50_ms', 'p95_ms', 'p99_ms', 'retries', 'retries_per_100_requests']:
                values = [s[key] for s in selected]
                entry[key] = {'median': statistics.median(values), 'min': min(values), 'max': max(values)}
            summary.append(entry)
    (out/'summary.json').write_text(json.dumps(summary, indent=2)+'\n')
    print('Completed and validated all comparisons:', out, flush=True)


if __name__ == '__main__':
    main()
