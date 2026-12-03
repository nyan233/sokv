#!/usr/bin/env python3
"""Build and interleave the actual JSON/binary revisions. Retain every artifact."""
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
import tempfile
import time


def run(command, cwd, env):
    result = subprocess.run(command, cwd=cwd, env=env, text=True, stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
    if result.returncode:
        raise RuntimeError(f"{command!r} failed ({result.returncode}):\n{result.stdout}")
    return result.stdout


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--baseline', required=True, type=Path)
    parser.add_argument('--optimized', type=Path, default=Path(__file__).resolve().parents[2])
    parser.add_argument('--output', type=Path)
    parser.add_argument('--rounds', type=int, default=5)
    parser.add_argument('--operations', type=int, default=256)
    parser.add_argument('--cpu', type=int, default=8)
    parser.add_argument('--codec-time', default='200ms')
    parser.add_argument('--suite', choices=['all', 'codec', 'sql', 'parallel-write'], default='all')
    args = parser.parse_args()
    if min(args.rounds, args.operations, args.cpu) < 1:
        parser.error('rounds, operations and cpu must be positive')
    roots = {'json': args.baseline.resolve(), 'binary': args.optimized.resolve()}
    if roots['json'] == roots['binary']:
        parser.error('baseline and optimized must be different worktrees')
    if args.output:
        out = args.output.resolve()
        out.mkdir(parents=True, exist_ok=False)
    else:
        out = Path(tempfile.mkdtemp(prefix='sokv-sql-storage-'))
    print(f'Artifacts: {out}', flush=True)
    env = os.environ.copy()
    env.update(CGO_ENABLED='0', GOFLAGS='-mod=readonly -buildvcs=false', GOMAXPROCS=str(args.cpu), GOWORK='off')
    harness = roots['binary'] / 'sql/storage_benchmark_test.go'
    baseline_harness = roots['json'] / 'sql/storage_benchmark_test.go'
    if baseline_harness.exists() and baseline_harness.read_bytes() != harness.read_bytes():
        raise RuntimeError('baseline benchmark file differs; refusing to overwrite it')
    if not baseline_harness.exists():
        shutil.copyfile(harness, baseline_harness)
    metadata = {'platform': platform.platform(), 'machine': platform.machine(), 'cpu': args.cpu,
                'rounds': args.rounds, 'operations': args.operations, 'codec_time': args.codec_time, 'suite': args.suite,
                'harness_sha256': hashlib.sha256(harness.read_bytes()).hexdigest(),
                'go_version': run(['go', 'version'], roots['binary'] / 'sql', env).strip(), 'variants': {}}
    binaries = {}
    for variant, root in roots.items():
        source_dir = out / 'source' / variant
        source_dir.mkdir(parents=True)
        hashes = {}
        sql_dir = root / 'sql'
        for src in sorted(sql_dir.glob('*.go')):
            shutil.copyfile(src, source_dir / src.name)
            hashes[src.name] = hashlib.sha256(src.read_bytes()).hexdigest()
        for name in ['go.mod', 'go.sum']:
            shutil.copyfile(root / name, source_dir / name)
        if (sql_dir / 'go.mod').is_file():
            module_dir = source_dir / 'sql-module'
            module_dir.mkdir()
            for name in ['go.mod', 'go.sum']:
                shutil.copyfile(sql_dir / name, module_dir / name)
        metadata['variants'][variant] = {'root': str(root), 'head': run(['git', 'rev-parse', 'HEAD'], root, env).strip(),
                                         'status': run(['git', 'status', '--short'], root, env), 'sql_source_sha256': hashes}
        binary = out / (variant + ('.exe' if os.name == 'nt' else '.test'))
        print(f'Building {variant}', flush=True)
        build = run(['go', 'test', '-c', '-o', str(binary), '.'], sql_dir, env)
        (out / f'{variant}-build.log').write_text(build)
        binaries[variant] = binary
    (out / 'metadata.json').write_text(json.dumps(metadata, indent=2) + '\n')
    suites = []
    if args.suite in ['all', 'codec']:
        suites.append(('codec', '^BenchmarkSQL(RowCodec|CatalogDecode)$', args.codec_time, 7))
    if args.suite in ['all', 'sql']:
        suites.append(('sql', '^BenchmarkSQLStorage$', f'{args.operations}x', 6))
    if args.suite == 'parallel-write':
        suites.append(('parallel-write', '^BenchmarkSQLStorage$/^parallel_insert_tables$', f'{args.operations}x', 1))
    records = []
    for iteration in range(args.rounds):
        order = ['json', 'binary'] if iteration % 2 == 0 else ['binary', 'json']
        for variant in order:
            fixture_dir = out / f'fixtures-{iteration + 1}-{variant}'
            fixture_dir.mkdir()
            env['SOKV_SQL_BENCH_ROOT'] = str(fixture_dir)
            for suite, pattern, duration, expected in suites:
                print(f'Round {iteration + 1}/{args.rounds}: {variant} {suite}', flush=True)
                command = [str(binaries[variant]), '-test.run=^$', f'-test.bench={pattern}',
                           f'-test.benchtime={duration}', '-test.benchmem', f'-test.cpu={args.cpu}', '-test.timeout=10m']
                started = time.time()
                output = run(command, roots[variant], env)
                (out / f'round-{iteration + 1}-{variant}-{suite}.log').write_text(output)
                count = 0
                for line in output.splitlines():
                    parts = line.split()
                    if not parts or not parts[0].startswith('Benchmark') or len(parts) < 4 or parts[3] != 'ns/op':
                        continue
                    metrics = {parts[i + 1]: float(parts[i]) for i in range(2, len(parts) - 1, 2)}
                    records.append({'round': iteration + 1, 'variant': variant, 'benchmark': parts[0],
                                    'iterations': int(parts[1]), 'ns_per_op': metrics['ns/op'],
                                    'bytes_per_op': metrics['B/op'], 'allocs_per_op': metrics['allocs/op'],
                                    'rows_per_s': metrics.get('rows/s', ''),
                                    'encoded_bytes': metrics.get('encoded-B/row', metrics.get('encoded-B/schema', '')),
                                    'data_file_bytes': metrics.get('data-file-B', ''), 'wal_files_bytes': metrics.get('wal-files-B', '')})
                    count += 1
                if count != expected:
                    raise RuntimeError(f'expected {expected} {suite} results, found {count}: {output}')
                print(f'  {count} cases completed in {time.time() - started:.1f}s', flush=True)
                with (out / 'samples.csv').open('w', newline='') as file:
                    writer = csv.DictWriter(file, fieldnames=list(records[0]))
                    writer.writeheader()
                    writer.writerows(records)
    summary = []
    for benchmark in sorted({r['benchmark'] for r in records}):
        values = {variant: [r for r in records if r['variant'] == variant and r['benchmark'] == benchmark] for variant in roots}
        row = {'benchmark': benchmark}
        for variant, samples in values.items():
            ns = [r['ns_per_op'] for r in samples]
            row.update({f'{variant}_median_ns': statistics.median(ns), f'{variant}_min_ns': min(ns), f'{variant}_max_ns': max(ns)})
            for metric in ['bytes_per_op', 'allocs_per_op', 'rows_per_s', 'encoded_bytes', 'data_file_bytes', 'wal_files_bytes']:
                populated = [r[metric] for r in samples if r[metric] != '']
                row[f'{variant}_{metric}'] = statistics.median(populated) if populated else ''
        row['speedup'] = row['json_median_ns'] / row['binary_median_ns']
        summary.append(row)
    with (out / 'summary.csv').open('w', newline='') as file:
        writer = csv.DictWriter(file, fieldnames=list(summary[0]))
        writer.writeheader()
        writer.writerows(summary)
    for row in summary:
        print(f"{row['benchmark']}: JSON {row['json_median_ns']:.1f} ns/op -> binary {row['binary_median_ns']:.1f} ns/op ({row['speedup']:.2f}x)", flush=True)
    print(f'Finished; raw samples, sources, binaries and fixtures retained at {out}', flush=True)


if __name__ == '__main__':
    main()
