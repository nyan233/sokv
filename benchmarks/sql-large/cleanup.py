#!/usr/bin/env python3
"""Delete only this explicitly owned benchmark directory after saving results."""

import argparse
import json
import os
from pathlib import Path
import shutil
import subprocess
import tempfile
import time


def available(path):
    state = os.statvfs(path)
    return state.f_bavail * state.f_frsize


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--owned-root', required=True, type=Path)
    parser.add_argument('--run-id', required=True)
    parser.add_argument('--report', required=True, type=Path,
                        help='cleanup evidence, stored outside the deleted directory')
    parser.add_argument('--pointer', type=Path,
                        help='optional task-created pointer containing exactly the owned path')
    args = parser.parse_args()
    if args.owned_root.is_symlink():
        raise RuntimeError('refusing a symlink root')
    root = args.owned_root.resolve(strict=True)
    if root.parent != Path(tempfile.gettempdir()).resolve() or not root.name.startswith('sokv-sql-large-'):
        raise RuntimeError('owned root must be the dedicated benchmark temporary directory')
    marker = json.loads((root / 'ownership.json').read_text())
    if (marker['owned_root'] != str(root) or marker['run_id'] != args.run_id or
            marker.get('delete_generated_database_after_run') is not True):
        raise RuntimeError('ownership/cleanup authorization marker does not match')
    report = args.report.resolve()
    if report.is_relative_to(root):
        raise RuntimeError('cleanup report must be outside owned root')
    if args.pointer:
        if args.pointer.is_symlink() or Path(args.pointer.read_text().strip()).resolve() != root:
            raise RuntimeError('task pointer does not identify this run')
    for command in (root / 'logs').glob('*.command.json'):
        completed = command.with_name(command.name.removesuffix('.command.json') + '.observer.json')
        if not completed.is_file():
            raise RuntimeError(f'command has no completion evidence: {command}')
    # On the measurement host, ensure the database/benchmark processes have
    # actually released all files before removing their directory.
    lsof = shutil.which('lsof')
    if lsof:
        opened = subprocess.run([lsof, '-nP', '+D', str(root)], text=True,
                                stdout=subprocess.PIPE, stderr=subprocess.PIPE)
        if opened.stdout.strip() or opened.returncode not in (0, 1):
            raise RuntimeError(f'open files or lsof error; refusing cleanup:\n{opened.stdout}\n{opened.stderr}')
    inventory = []
    for base, dirs, names in os.walk(root, followlinks=False):
        for name in dirs + names:
            if (Path(base) / name).is_symlink():
                raise RuntimeError('unexpected symlink inside owned root')
        for name in names:
            path = Path(base) / name
            state = path.stat()
            inventory.append({'path': str(path.relative_to(root)), 'bytes': state.st_size,
                              'allocated_bytes': getattr(state, 'st_blocks', 0) * 512})
    before = available(root.parent)
    started = time.monotonic()
    shutil.rmtree(root)
    if args.pointer:
        args.pointer.unlink()
    evidence = {'run_id': args.run_id, 'deleted_root': str(root),
                'root_exists_after': root.exists(), 'files': inventory,
                'logical_bytes_removed': sum(f['bytes'] for f in inventory),
                'allocated_bytes_removed': sum(f['allocated_bytes'] for f in inventory),
                'available_bytes_before': before, 'available_bytes_after': available(root.parent),
                'elapsed_seconds': time.monotonic() - started}
    report.parent.mkdir(parents=True, exist_ok=True)
    report.write_text(json.dumps(evidence, indent=2) + '\n')
    print(json.dumps({k: v for k, v in evidence.items() if k != 'files'}))


if __name__ == '__main__':
    main()
