#!/usr/bin/env python3
"""Offline acceptance for the compact MLH1 handoff capability.

Reproduces the four seed-861307 workloads, then for each one runs a warm-up
conversion followed by three measured rounds in fresh working directories.
Every round performs the real handoff -> receive -> byte comparison cycle and
the re-encode equivalence check where MLD1 is buildable.  The pass criterion
is the maximum handoff size across the three measured rounds against the
declared caps; all three rounds must verify and restore successfully.

The harness itself only orchestrates subprocesses.  Resource limits (2 CPUs,
2048 MiB memory, 128 PIDs) are applied to each conversion child when the
taskset/prlimit tools are available, and only one conversion runs at a time.
"""
import argparse
import hashlib
import json
import os
from pathlib import Path
import platform
import random
import shutil
import struct
import subprocess
import sys
import tempfile
import time

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / 'tests'))

from minimal_lexicon_dag import LexiconError, RawBuilder  # noqa: E402
from oracle import raw  # noqa: E402

SEED = 861307
WORDS = 2048
PYTHON = sys.executable or os.readlink('/proc/self/exe')
CAPS = {'shared-suffix': 768, 'low-reuse': 59000, 'prefix-chains': 8000,
        'random-96': 218000}
MLR1_RANDOM96 = 217092


def digest(data):
    return hashlib.sha256(data).hexdigest()


def make_workloads():
    """Build the three manifest inputs and the independent random.Random workload."""
    rng = random.Random(SEED)
    shared = [(bytes([lead]) + b'/suffix/' + bytes([tail]), tail)
              for lead in range(64) for tail in range(32)]
    keys = set()
    while len(keys) < WORDS:
        keys.add(rng.randbytes(rng.randrange(5, 33)))
    distinct = [(key, rng.getrandbits(64)) for key in sorted(keys)]
    chains = [(bytes([lead]) + b'\x80' * depth, (1 << 64) - 1 - lead * 64 - depth)
              for lead in range(32) for depth in range(64)]
    independent = random.Random(SEED)
    words = set()
    while len(words) < WORDS:
        words.add(independent.randbytes(96))
    words = sorted(words)
    random_rows = [(word, independent.getrandbits(64)) for word in words]
    return {'shared-suffix': shared, 'low-reuse': distinct,
            'prefix-chains': chains, 'random-96': random_rows}


def resource_prefix():
    """Best-effort fixed-resource wrapper; absent tools mean the host is trusted."""
    prefix = []
    taskset = shutil.which('taskset')
    if taskset:
        prefix += [taskset, '-c', '0,1']
    prlimit = shutil.which('prlimit')
    if prlimit:
        prefix += [prlimit, '--cpu=30', '--as=2147483648', '--nproc=128']
    return prefix


def run_conversion(args, workdir, env):
    command = resource_prefix() + [PYTHON, '-B', '-m', 'minimal_lexicon_dag'] + args
    started = time.monotonic_ns()
    child = subprocess.run(command, cwd=ROOT, env=env, capture_output=True, timeout=120)
    duration_ms = (time.monotonic_ns() - started) / 1e6
    if child.returncode != 0:
        raise RuntimeError(f'conversion failed: {command}\n{child.stderr.decode(errors="replace")}')
    return json.loads(child.stdout), duration_ms


def cycle(name, source_bytes, workdir, env):
    """One full handoff -> receive -> verify cycle in a private directory."""
    folder = workdir / name
    folder.mkdir(parents=True, exist_ok=True)
    mlr = folder / 'input.mlr'
    mlh = folder / 'handoff.mlh'
    restored = folder / 'restored.mlr'
    mlr.write_bytes(source_bytes)
    _, pack_ms = run_conversion(['handoff', str(mlr), '-o', str(mlh)], workdir, env)
    receive_result, receive_ms = run_conversion(['receive', str(mlh), '-o', str(restored)], workdir, env)
    restored_bytes = restored.read_bytes()
    if restored_bytes != source_bytes:
        raise AssertionError(f'{name}: restored MLR1 differs from the source')
    evidence = {
        'handoff_bytes': mlh.stat().st_size,
        'mlr1_bytes': len(source_bytes),
        'words': receive_result['words'],
        'restored_sha256': digest(restored_bytes),
        'source_sha256': digest(source_bytes),
        'pack_ms': round(pack_ms, 3),
        'receive_ms': round(receive_ms, 3),
    }
    # Re-encode equivalence only where the frozen encoder can build a graph.
    can_encode = True
    try:
        RawBuilder().read(__import__('io').BytesIO(source_bytes))
    except LexiconError as exc:
        can_encode = False
        evidence['frozen_encode'] = exc.category
    if can_encode:
        direct = folder / 'direct.mld'
        rebuilt = folder / 'rebuilt.mld'
        run_conversion(['encode', str(mlr), '-o', str(direct)], workdir, env)
        run_conversion(['encode', str(restored), '-o', str(rebuilt)], workdir, env)
        if direct.read_bytes() != rebuilt.read_bytes():
            raise AssertionError(f'{name}: re-encoded MLD1 is not byte-identical')
        verify, _ = run_conversion(['verify', str(rebuilt)], workdir, env)
        evidence['mld1_sha256'] = digest(rebuilt.read_bytes())
        evidence['mld1_verify_words'] = verify['words']
    return evidence


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--report-dir', type=Path)
    args = parser.parse_args()
    if sys.flags.optimize:
        raise RuntimeError('acceptance requires enabled assertions')
    env = os.environ.copy()
    workloads = make_workloads()
    sources = {name: raw(rows) for name, rows in workloads.items()}
    if len(sources['random-96']) != MLR1_RANDOM96:
        raise AssertionError('random-96 MLR1 must be exactly 217092 bytes')
    # The random workload must hit the frozen graph-budget before handoff.
    try:
        RawBuilder().read(__import__('io').BytesIO(sources['random-96']))
        raise AssertionError('random-96 was expected to trigger graph-budget')
    except LexiconError as exc:
        if exc.category != 'graph-budget':
            raise
    rounds = []
    with tempfile.TemporaryDirectory(prefix='mld-handoff-') as temporary:
        root = Path(temporary)
        # One warm-up round, then three measured rounds in fresh directories.
        warm = root / 'warmup'
        for name, data in sources.items():
            cycle(name, data, warm, env)
        for round_index in range(3):
            workdir = root / f'round-{round_index}'
            workdir.mkdir()
            result = {}
            for name, data in sources.items():
                result[name] = cycle(name, data, workdir, env)
            rounds.append(result)
    verdict = {}
    for name in CAPS:
        sizes = [round_[name]['handoff_bytes'] for round_ in rounds]
        cap = CAPS[name]
        verdict[name] = {'cap': cap, 'sizes': sizes, 'max_size': max(sizes),
                         'within_cap': max(sizes) <= cap,
                         'all_restored': all(
                             round_[name]['restored_sha256'] == round_[name]['source_sha256']
                             for round_ in rounds)}
        if not verdict[name]['within_cap'] or not verdict[name]['all_restored']:
            raise AssertionError(f'{name} failed acceptance: {verdict[name]}')
    report = {
        'kind': 'handoff-acceptance-v1',
        'seed': SEED,
        'python': platform.python_version(),
        'resource_wrapper': resource_prefix(),
        'workloads': {name: {'words': len(rows), 'mlr1_bytes': len(sources[name]),
                             'mlr1_sha256': digest(sources[name])}
                      for name, rows in workloads.items()},
        'rounds': rounds,
        'verdict': verdict,
        'passed': True,
    }
    line = json.dumps(report, sort_keys=True, ensure_ascii=True).encode('ascii')
    if args.report_dir is not None:
        args.report_dir.mkdir(parents=True, exist_ok=True)
        (args.report_dir / 'handoff.json').write_bytes(line + b'\n')
        (args.report_dir / 'handoff.sha256').write_text(digest(line + b'\n') + '\n')
    print(line.decode('ascii'), flush=True)


if __name__ == '__main__':
    main()
