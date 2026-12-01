#!/usr/bin/env python3
"""Sequential go-ycsb comparison. Retains fixtures/logs; never cleans directories."""
import argparse
import csv
import hashlib
import json
import os
from pathlib import Path
import platform
import shutil
import subprocess
import time

HERE = Path(__file__).resolve().parent

def run(binary, root, env, phase, engine, database, workload, records, operations, threads, label):
    summary = root / (label + '.json')
    cmd = [str(binary), phase, engine, '-P', str(HERE / 'workloads' / ('workload' + workload)),
           '-p', 'dir=' + str(database), '-p', f'recordcount={records}',
           '-p', f'operationcount={operations}', '-p', f'threadcount={threads}',
           '-p', 'verify_before_run=true', '-summary', str(summary)]
    log = root / (label + '.log')
    with log.open('x') as out:
        out.write('COMMAND ' + json.dumps(cmd) + '\n'); out.flush()
        result = subprocess.run(cmd, stdout=out, stderr=subprocess.STDOUT, env=env)
    if result.returncode:
        raise RuntimeError(f'{label} failed ({result.returncode}); see {log}')
    record = json.loads(summary.read_text())
    histograms = []
    for line in log.read_text().splitlines():
        if line.startswith('[{'):
            histograms = json.loads(line)
    if not histograms or any(h['Operation'].endswith('_ERROR') for h in histograms):
        raise RuntimeError(f'{label}: missing histogram or operation errors')
    record['histograms'] = histograms
    record['label'] = label
    record['database_bytes_after_close'] = sum(p.stat().st_size for p in database.rglob('*') if p.is_file())
    print(f'{label}: {record["LogicalOpsPerSecond"]:.1f} logical ops/s, retries={record["ConflictRetries"]}, {record["Seconds"]:.2f}s', flush=True)
    return record

def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--binary', required=True, type=Path)
    parser.add_argument('--output', required=True, type=Path, help='new output directory; must not exist')
    parser.add_argument('--records', type=int, default=20000)
    parser.add_argument('--operations', type=int, default=4096, help='per mixed-workload sample')
    parser.add_argument('--read-operations', type=int, default=500000)
    parser.add_argument('--repeats', type=int, default=3)
    parser.add_argument('--threads', default='1,8,32')
    parser.add_argument('--workloads', default='abcf')
    parser.add_argument('--base-from', type=Path, help='reuse a completed suite baseline with the same binary and record count')
    parser.add_argument('--engines', default='sokv,bbolt,badger,pebble')
    parser.add_argument('--gomaxprocs', type=int, default=8)
    args = parser.parse_args()
    if not args.workloads or any(w not in 'abcf' for w in args.workloads):
        parser.error('--workloads must contain only a, b, c, f')
    binary = args.binary.resolve()
    root = args.output.resolve(); root.mkdir(parents=True, exist_ok=False)
    env = dict(os.environ, GOMAXPROCS=str(args.gomaxprocs))
    engines = args.engines.split(','); threads = [int(n) for n in args.threads.split(',')]
    metadata = dict(arguments={k: str(v) if isinstance(v, Path) else v for k, v in vars(args).items()},
                    platform=platform.platform(), started=time.strftime('%Y-%m-%dT%H:%M:%S%z'),
                    binary_sha256=hashlib.sha256(binary.read_bytes()).hexdigest())
    (root / 'metadata.json').write_text(json.dumps(metadata, indent=2))
    results = []
    def save(record):
        results.append(record)
        (root / 'results.json').write_text(json.dumps(results, indent=2))
    if args.base_from:
        source = args.base_from.resolve()
        previous = json.loads((source / 'metadata.json').read_text())
        if not (source / 'samples.csv').is_file():
            raise ValueError('source suite has not completed')
        if previous['binary_sha256'] != metadata['binary_sha256'] or previous['arguments']['records'] != args.records:
            raise ValueError('baseline binary or record count differs')
        for engine in engines:
            loaded = json.loads((source / ('load-' + engine + '.json')).read_text())
            if loaded['Engine'] != engine or loaded['Phase'] != 'load' or loaded['Successful'] != args.records or loaded['Errors']:
                raise ValueError('baseline load is not complete')
            shutil.copytree(source / ('base-' + engine), root / ('base-' + engine))
    else:
        for engine in engines:
            save(run(binary, root, env, 'load', engine, root / ('base-' + engine), 'a',
                     args.records, args.records, 8, 'load-' + engine))
    for repeat in range(args.repeats):
        # Rotate engine and workload order to reduce a fixed ordering bias.
        order = engines[repeat % len(engines):] + engines[:repeat % len(engines)]
        workloads = args.workloads if repeat % 2 == 0 else args.workloads[::-1]
        for workload in workloads:
            for thread in threads:
                for engine in order:
                    label = f'{engine}-{workload}-t{thread}-r{repeat}'
                    database = root / (label + '.db')
                    shutil.copytree(root / ('base-' + engine), database)
                    operations = args.read_operations if workload == 'c' else args.operations
                    record = run(binary, root, env, 'run', engine, database, workload,
                                 args.records, operations, thread, label)
                    # Independent reopen and a complete row-shape check after each sample.
                    cmd = [str(binary), 'verify', engine, '-P', str(HERE / 'workloads' / ('workload' + workload)),
                           '-p', 'dir=' + str(database), '-p', f'recordcount={args.records}']
                    with (root / (label + '-verify.log')).open('x') as out:
                        subprocess.run(cmd, env=env, stdout=out, stderr=subprocess.STDOUT, check=True)
                    record['verified_after_reopen'] = True
                    save(record)
    with (root / 'samples.csv').open('w', newline='') as f:
        writer = csv.writer(f, lineterminator='\n')
        writer.writerow(['engine','workload','threads','repeat','successful','seconds','logical_ops_per_second','retries','read_p99_us','update_p99_us','rmw_p99_us','database_bytes_after_close'])
        for record in results:
            if record['Phase'] != 'run': continue
            _, workload, thread, repeat = record['label'].split('-')
            h = {v['Operation']: v for v in record['histograms']}
            writer.writerow([record['Engine'], workload, thread[1:], repeat[1:], record['Successful'], record['Seconds'], record['LogicalOpsPerSecond'], record['ConflictRetries'],
                             h.get('READ',{}).get('99th(us)',''), h.get('UPDATE',{}).get('99th(us)',''), h.get('READ_MODIFY_WRITE',{}).get('99th(us)',''),record['database_bytes_after_close']])
    print('Completed; retained all artifacts at', root, flush=True)

if __name__ == '__main__':
    main()
