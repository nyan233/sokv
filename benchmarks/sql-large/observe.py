#!/usr/bin/env python3
"""Observe one large-SQL benchmark command inside its owned artifact directory.

The database is admission-controlled by the Go harness. This independent watcher
adds filesystem/free-space/RSS observations and an emergency process stop before
the user's total file budget. It never deletes a file.
"""

import argparse
import json
import os
from pathlib import Path
import re
import signal
import subprocess
import time


GIB = 1024 ** 3


def footprint(root):
    logical = allocated = 0
    files = {}
    for base, dirs, names in os.walk(root, followlinks=False):
        for name in dirs + names:
            path = Path(base) / name
            if path.is_symlink():
                raise RuntimeError(f'unexpected symlink inside owned artifacts: {path}')
        for name in names:
            path = Path(base) / name
            try:
                info = path.stat()
            except FileNotFoundError:
                continue
            logical += info.st_size
            allocated += getattr(info, 'st_blocks', 0) * 512
            if path.suffix in ('.data', '.wal', '.alt', '.control'):
                files[str(path.relative_to(root))] = info.st_size
    volume = os.statvfs(root)
    return {'logical_bytes': logical, 'allocated_bytes': allocated,
            'available_bytes': volume.f_bavail * volume.f_frsize, 'database_files': files}


def resident_bytes(pid):
    result = subprocess.run(['ps', '-o', 'rss=', '-p', str(pid)],
                            text=True, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL)
    return int(result.stdout.strip() or 0) * 1024 if result.returncode == 0 else 0


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--artifact-root', required=True, type=Path)
    parser.add_argument('--label', required=True)
    parser.add_argument('--max-bytes', type=int, default=200_000_000_000)
    parser.add_argument('--min-free-bytes', type=int, default=32 * GIB)
    parser.add_argument('--max-rss-bytes', type=int, default=24 * GIB)
    parser.add_argument('command', nargs=argparse.REMAINDER)
    args = parser.parse_args()
    command = args.command[1:] if args.command[:1] == ['--'] else args.command
    if not command or not re.fullmatch(r'[a-zA-Z0-9_-]+', args.label):
        parser.error('a safe label and a command after -- are required')
    if not 16 * GIB <= args.max_bytes <= 200_000_000_000 or args.min_free_bytes < 32 * GIB:
        parser.error('budget must be <= 200 GB and free-space floor >= 32 GiB')
    root = args.artifact_root.resolve(strict=True)
    ownership = json.loads((root / 'ownership.json').read_text())
    if Path(ownership['owned_root']) != root or not ownership.get('run_id'):
        raise RuntimeError('artifact ownership marker does not match')
    logs = root / 'logs'
    logs.mkdir(exist_ok=True)
    prefix = logs / args.label
    with prefix.with_suffix('.command.json').open('x') as output:
        json.dump({'command': command, 'cwd': os.getcwd(), 'ownership': ownership['run_id'],
                   'max_bytes': args.max_bytes, 'min_free_bytes': args.min_free_bytes,
                   'max_rss_bytes': args.max_rss_bytes}, output, indent=2)
        output.write('\n')
    started = time.monotonic()
    stop_reason = None
    interrupted = None
    peak_logical = peak_allocated = peak_rss = 0
    minimum_available = float('inf')
    with prefix.with_suffix('.stdout.jsonl').open('x') as stdout, \
            prefix.with_suffix('.stderr.log').open('x') as stderr, \
            prefix.with_suffix('.monitor.jsonl').open('x') as monitor:
        child = subprocess.Popen(command, stdout=stdout, stderr=stderr, start_new_session=True)
        print(json.dumps({'event': 'started', 'pid': child.pid, 'logs': str(prefix)}), flush=True)
        last_rss = last_record = 0.0
        rss = 0
        try:
            while True:
                current = time.monotonic()
                state = footprint(root)
                if current - last_rss >= 1:
                    rss, last_rss = resident_bytes(child.pid), current
                peak_logical = max(peak_logical, state['logical_bytes'])
                peak_allocated = max(peak_allocated, state['allocated_bytes'])
                peak_rss = max(peak_rss, rss)
                minimum_available = min(minimum_available, state['available_bytes'])
                used = max(state['logical_bytes'], state['allocated_bytes'])
                danger = (used >= args.max_bytes - 4 * GIB or
                          state['available_bytes'] <= args.min_free_bytes + 4 * GIB or
                          rss >= args.max_rss_bytes)
                warning = (used >= args.max_bytes - 8 * GIB or
                           state['available_bytes'] <= args.min_free_bytes + 8 * GIB)
                if (warning or danger) and interrupted is None and child.poll() is None:
                    stop_reason = 'space_or_memory_guard'
                    interrupted = current
                    os.killpg(child.pid, signal.SIGINT)
                    print(json.dumps({'event': 'interrupted', 'reason': stop_reason, **state,
                                      'rss_bytes': rss}), flush=True)
                if interrupted is not None and child.poll() is None and (danger or current - interrupted > 60):
                    os.killpg(child.pid, signal.SIGKILL)
                    stop_reason += '_killed'
                if current - last_record >= 1 or child.poll() is not None:
                    monitor.write(json.dumps({'elapsed_seconds': current - started,
                                              'rss_bytes': rss, **state}) + '\n')
                    monitor.flush()
                    last_record = current
                if child.poll() is not None:
                    break
                time.sleep(0.25)
        except BaseException:
            if child.poll() is None:
                os.killpg(child.pid, signal.SIGINT)
                try:
                    child.wait(timeout=30)
                except subprocess.TimeoutExpired:
                    os.killpg(child.pid, signal.SIGKILL)
                    child.wait()
            raise
        returncode = child.wait()
    result = {'exit_code': returncode, 'stop_reason': stop_reason,
              'elapsed_seconds': time.monotonic() - started,
              'peak_logical_bytes': peak_logical, 'peak_allocated_bytes': peak_allocated,
              'sampled_peak_rss_bytes': peak_rss, 'minimum_available_bytes': minimum_available}
    with prefix.with_suffix('.observer.json').open('x') as output:
        json.dump(result, output, indent=2)
        output.write('\n')
    print(json.dumps({'event': 'finished', **result}), flush=True)
    raise SystemExit(1 if returncode or stop_reason else 0)


if __name__ == '__main__':
    main()
