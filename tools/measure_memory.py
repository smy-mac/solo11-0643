#!/usr/bin/env python3
"""Protocol-faithful tracemalloc peak comparison for the publish operation.

Memory protocol (seed 861307 ``low-reuse``):

* original MLR1 is 58,241 bytes; the frozen MLD1 is 415,284 bytes;
* both code versions encode the same MLR1 and decode the same frozen MLD1;
* regular files, 8,192-byte read blocks, one worker process per run;
* module import, fixture preparation and opening happen before tracing;
* tracemalloc peaks from immediately before ``files.publish`` until it returns
  successfully (staging, readback verification and fsync included);
* each version/direction gets one warmup, then three measured runs in fresh
  processes and fresh working directories, alternating versions;
* the reported peak per direction is the max of the three measured runs;
* the submitted root must be at most 65% of the frozen root's same-direction
  max.

Usage:
  python3 -B tools/measure_memory.py --frozen-root /tmp/mld-frozen \\
      [--submitted-root /workspace] [--runs 3] [--report report.json]
  python3 -B tools/measure_memory.py --worker CODE_ROOT DIRECTION IN OUT
"""
import argparse
import hashlib
import json
import os
from pathlib import Path
import random
import shutil
import subprocess
import sys
import tempfile
import tracemalloc

ROOT = Path(__file__).resolve().parents[1]
SEED = 861307
WORDS = 2048
BLOCK = 8192
GATE = 0.65


def low_reuse_mlr():
    """Exact seed-861307 low-reuse MLR1 stream (58,241 bytes)."""
    rng = random.Random(SEED)
    keys = set()
    while len(keys) < WORDS:
        keys.add(rng.randbytes(rng.randrange(5, 33)))
    rows = [(key, rng.getrandbits(64)) for key in sorted(keys)]
    parts = [b'MLR1']
    for word, payload in rows:
        parts.append(len(word).to_bytes(2, 'little') + word + payload.to_bytes(8, 'little'))
    return b''.join(parts)


def worker(code_root, direction, input_path, output_path):
    sys.path.insert(0, str(Path(code_root).resolve()))
    from minimal_lexicon_dag.files import publish  # imported before tracing

    source = open(input_path, 'rb')  # opened before tracing
    try:
        tracemalloc.start(1)
        try:
            result = publish(direction, source, output_path, BLOCK)
            _, peak = tracemalloc.get_traced_memory()
        finally:
            tracemalloc.stop()
    finally:
        source.close()
    print(json.dumps({'direction': direction, 'peak_bytes': peak, 'receipt': result},
                     sort_keys=True), flush=True)


def run_worker_process(tool, code_root, direction, src, dst, workdir):
    cmd = [sys.executable or '/usr/bin/python3', '-B', str(tool),
           '--worker', str(code_root), direction, str(src), str(dst)]
    env = os.environ.copy()
    env['PYTHONPATH'] = str(code_root) + (os.pathsep + env['PYTHONPATH'] if env.get('PYTHONPATH') else '')
    proc = subprocess.run(cmd, cwd=workdir, env=env, capture_output=True, timeout=300)
    if proc.returncode != 0:
        sys.stderr.write(proc.stderr.decode(errors='replace'))
        raise RuntimeError(f'worker failed: {cmd}\n{proc.stderr.decode(errors="replace")}')
    line = proc.stdout.strip().splitlines()[-1]
    return json.loads(line)


def build_frozen_mld(frozen_root, mlr_path, mld_path):
    """Produce the shared frozen MLD1 with the frozen code root."""
    cmd = [sys.executable or '/usr/bin/python3', '-B', '-m', 'minimal_lexicon_dag',
           'encode', str(mlr_path), '-o', str(mld_path)]
    env = os.environ.copy()
    env['PYTHONPATH'] = str(frozen_root) + (os.pathsep + env['PYTHONPATH'] if env.get('PYTHONPATH') else '')
    proc = subprocess.run(cmd, cwd=str(frozen_root), env=env, capture_output=True, timeout=300)
    if proc.returncode != 0:
        sys.stderr.write(proc.stderr.decode(errors='replace'))
        raise RuntimeError('frozen MLD1 generation failed')


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--frozen-root', default=os.environ.get('MLD_FROZEN_ROOT', '/tmp/mld-frozen'))
    parser.add_argument('--submitted-root', default=str(ROOT))
    parser.add_argument('--runs', type=int, default=3)
    parser.add_argument('--report', default=None)
    parser.add_argument('--worker', nargs=4, metavar=('CODE_ROOT', 'DIRECTION', 'IN', 'OUT'))
    args = parser.parse_args()

    if args.worker:
        code_root, direction, input_path, output_path = args.worker
        worker(code_root, direction, input_path, output_path)
        return 0

    frozen_root = Path(args.frozen_root).resolve()
    submitted_root = Path(args.submitted_root).resolve()
    if not (frozen_root / 'minimal_lexicon_dag' / 'files.py').is_file():
        raise SystemExit(f'frozen root not found: {frozen_root} (pass --frozen-root)')

    run_root = Path(tempfile.mkdtemp(prefix='mld-memory-protocol-', dir='/tmp'))
    fixture_dir = run_root / 'fixtures'
    fixture_dir.mkdir()
    mlr = low_reuse_mlr()
    mlr_path = fixture_dir / 'low-reuse.mlr'
    mld_path = fixture_dir / 'low-reuse.frozen.mld'
    mlr_path.write_bytes(mlr)
    assert len(mlr) == 58241 and hashlib.sha256(mlr).hexdigest() == \
        '844cb8bd49a6990fed90f9e8dcb212d6370a4728bc19be5208cf2ef9a77e4a6a'
    build_frozen_mld(frozen_root, mlr_path, mld_path)
    assert mld_path.stat().st_size == 415284

    versions = [('frozen', frozen_root), ('submitted', submitted_root)]
    records = []

    def one(version, root, direction, tag, measured):
        wd = Path(tempfile.mkdtemp(prefix=f'{version}-{direction}-{tag}-', dir=run_root))
        src = wd / ('input.mlr' if direction == 'encode' else 'input.mld')
        dst = wd / ('out.mld' if direction == 'encode' else 'out.mlr')
        shutil.copyfile(mlr_path if direction == 'encode' else mld_path, src)
        os.chmod(src, 0o600)
        data = run_worker_process(Path(__file__).resolve(), root, direction, src, dst, wd)
        if direction == 'encode':
            assert dst.read_bytes() == mld_path.read_bytes(), 'encode output != frozen MLD1'
        else:
            assert dst.read_bytes() == mlr, 'decode output != original MLR1'
        rec = {'version': version, 'direction': direction, 'tag': tag, 'measured': measured,
               'workdir': str(wd), 'peak_bytes': data['peak_bytes'], 'receipt': data['receipt']}
        records.append(rec)
        print(f'{tag:>9} {version:<9} {direction:<6} peak={data["peak_bytes"]/1048576:7.3f} MiB',
              file=sys.stderr, flush=True)

    print(f'run root: {run_root}', file=sys.stderr)
    for version, root in versions:  # one warmup per version/direction
        for direction in ('encode', 'decode'):
            one(version, root, direction, 'warmup', False)
    for trial in range(1, args.runs + 1):  # alternating measured runs
        for direction in ('encode', 'decode'):
            for version, root in versions:
                one(version, root, direction, f'm{trial}', True)

    summary = {}
    for version, _ in versions:
        summary[version] = {}
        for direction in ('encode', 'decode'):
            peaks = [r['peak_bytes'] for r in records
                     if r['version'] == version and r['direction'] == direction and r['measured']]
            summary[version][direction] = {'peaks': peaks, 'max': max(peaks)}
    verdict = {}
    passed = True
    for direction in ('encode', 'decode'):
        frozen_max = summary['frozen'][direction]['max']
        submitted_max = summary['submitted'][direction]['max']
        ratio = submitted_max / frozen_max
        ok = submitted_max <= frozen_max * GATE
        passed &= ok
        verdict[direction] = {'frozen_max_bytes': frozen_max,
                              'submitted_max_bytes': submitted_max,
                              'ratio': ratio, 'gate': GATE, 'passed': ok,
                              'limit_bytes': frozen_max * GATE}
    report = {'seed': SEED, 'words': WORDS, 'block': BLOCK, 'runs': args.runs,
              'mlr_bytes': len(mlr), 'mld_bytes': mld_path.stat().st_size,
              'frozen_root': str(frozen_root), 'submitted_root': str(submitted_root),
              'records': records, 'summary': summary, 'verdict': verdict, 'passed': passed}
    line = json.dumps(report, sort_keys=True)
    print(line)
    if args.report:
        Path(args.report).write_text(line + '\n')
    return 0 if passed else 1


if __name__ == '__main__':
    sys.exit(main())
