#!/usr/bin/env python3
"""Run the offline tests and measure two direct children per trial."""
import argparse
import hashlib
import json
import math
import os
from pathlib import Path
import platform
import py_compile
import random
import selectors
import signal
import statistics
import subprocess
import sys
import tempfile
import time
import traceback

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
sys.path.insert(1, str(ROOT / 'tests'))

import minimal_lexicon_dag
from minimal_lexicon_dag import PackLoader
from minimal_lexicon_dag.files import publish
from oracle import pack_rows, prefix, raw, trie_sizes

SEED = 861307
WORDS = 2048
QUERIES = 64
LIMIT = 8
PYTHON = sys.executable or os.readlink('/proc/self/exe')


def digest(data):
    return hashlib.sha256(data).hexdigest()


def json_bytes(value):
    return json.dumps(value, sort_keys=True, ensure_ascii=True).encode('ascii')


def make_manifest():
    rng = random.Random(SEED)
    shared = [(bytes([lead]) + b'/suffix/' + bytes([tail]), tail)
              for lead in range(64) for tail in range(32)]
    keys = set()
    while len(keys) < WORDS:
        keys.add(rng.randbytes(rng.randrange(5, 33)))
    distinct = [(key, rng.getrandbits(64)) for key in sorted(keys)]
    chains = [(bytes([lead]) + b'\x80' * depth, (1 << 64) - 1 - lead * 64 - depth)
              for lead in range(32) for depth in range(64)]
    manifest = []
    for name, rows in zip(('shared-suffix', 'low-reuse', 'prefix-chains'), (shared, distinct, chains)):
        words = dict(rows)
        lookup, prefixes, indices = [], [], [0, WORDS - 1]
        for index in range(QUERIES):
            key = rows[rng.randrange(WORDS)][0]
            if index % 3 == 0:
                key += b'\xff'
                while key in words:
                    key += b'\xff'
            lookup.append(key)
            prefixes.append(key[:rng.randrange(len(key) + 1)])
            if index >= 2:
                indices.append(rng.randrange(WORDS))
        sizes = [rng.randrange(257, 8193) for _ in range(3)]
        manifest.append((name, rows, lookup, prefixes, indices, sizes))
    return manifest


def describe(manifest):
    return [{'name': name, 'words': len(rows), 'word_bytes': sum(len(word) for word, _ in rows),
             'raw_bytes': len(raw(rows)), 'input_sha256': digest(raw(rows)),
             'chunks': sizes, 'query_sha256': digest(json_bytes([
                 [key.hex() for key in lookup], [key.hex() for key in prefixes], indices]))}
            for name, rows, lookup, prefixes, indices, sizes in manifest]


def prepare_worker(folder, manifest):
    jobs = []
    for name, rows, lookup, prefixes, indices, sizes in manifest:
        job = folder / name
        job.mkdir()
        source = raw(rows)
        (job / 'input').write_bytes(source)
        values = dict(rows)
        expected = ([values.get(key) for key in lookup],
                    [prefix(rows, key, LIMIT) for key in prefixes], [rows[i] for i in indices])
        jobs.append((job, rows, source, lookup, prefixes, indices, sizes, expected, trie_sizes(rows)))
    return jobs


def job_operations(jobs):
    results = []
    for job, _, _, lookup, prefixes, indices, sizes, _, _ in jobs:
        with (job / 'input').open('rb') as source:
            encoded = publish('encode', source, job / 'pack', sizes[0])
        with (job / 'pack').open('rb') as packed:
            decoded = publish('decode', packed, job / 'restored', sizes[1])
        with (job / 'pack').open('rb') as packed:
            graph = PackLoader().read(packed, sizes[2])
        actual = ([graph.lookup(key) for key in lookup],
                  [graph.prefix(key, LIMIT) for key in prefixes], [graph.select(i) for i in indices])
        results.append((encoded, decoded, graph.count, actual))
    return results


def verify_jobs(jobs, results):
    evidence = []
    for job_info, result in zip(jobs, results, strict=True):
        job, rows, source, _, _, _, _, expected, (trie, classes) = job_info
        encoded, decoded, count, actual = result
        assert actual == expected, job.name
        assert count == encoded['words'] == decoded['words'] == WORDS
        assert (job / 'restored').read_bytes() == source
        packed = (job / 'pack').read_bytes()
        assert pack_rows(packed) == rows
        assert encoded['pack_sha256'] == decoded['pack_sha256'] == packed[-32:].hex()
        assert decoded['output_sha256'] == digest(source)
        assert encoded['states'] == classes
        if job.name == 'shared-suffix':
            assert encoded['states'] < trie
        evidence.append({'name': job.name, 'trie_states': trie, 'pack_states': classes,
                         'pack_bytes': len(packed), 'pack_sha256': digest(packed)})
    return evidence


def worker(folder, manifest, release, ready, verify):
    status = 1
    try:
        with (folder / 'stdout').open('w', encoding='utf-8', buffering=1) as stdout, \
                (folder / 'stderr').open('w', encoding='utf-8', buffering=1) as stderr:
            sys.stdout, sys.stderr = stdout, stderr
            try:
                jobs = prepare_worker(folder, manifest)
                os.write(ready, b'R')
                if os.read(release, 1) != b'G':
                    raise RuntimeError('start barrier closed')
                started = time.monotonic_ns()
                results = job_operations(jobs)
                finished = time.monotonic_ns()
                os.write(ready, b'F')
                if os.read(verify, 1) != b'V':
                    raise RuntimeError('verification barrier closed')
                evidence = verify_jobs(jobs, results)
                print(json.dumps({'pid': os.getpid(), 'started_ns': started, 'finished_ns': finished,
                                  'packs': evidence}))
                status = 0
            except BaseException:
                traceback.print_exc()
    finally:
        os._exit(status)


def trial(folder, manifest, suite_limit):
    folder.mkdir()
    deadline = min(time.monotonic() + 90, suite_limit)
    release_read, release_write = os.pipe()
    ready_read, ready_write = os.pipe()
    verify_read, verify_write = os.pipe()
    workers = {}
    active = set()
    collected = {}
    try:
        for index in range(2):
            location = folder / str(index)
            location.mkdir()
            pid = os.fork()
            if pid == 0:
                os.close(release_write)
                os.close(ready_read)
                os.close(verify_write)
                worker(location, manifest, release_read, ready_write, verify_read)
            workers[pid] = location
            active.add(pid)
        os.close(ready_write)
        ready_write = None
        with selectors.DefaultSelector() as selector:
            selector.register(ready_read, selectors.EVENT_READ)

            def await_workers(marker):
                received = b''
                while len(received) < 2:
                    if not selector.select(max(0, deadline - time.monotonic())):
                        raise TimeoutError(f'worker barrier {marker!r} timed out')
                    data = os.read(ready_read, 2 - len(received))
                    if not data:
                        raise RuntimeError(f'worker barrier {marker!r} closed')
                    received += data
                assert received == marker * 2

            await_workers(b'R')
            released = time.monotonic_ns()
            assert os.write(release_write, b'GG') == 2
            await_workers(b'F')
            assert os.write(verify_write, b'VV') == 2
        while active:
            for pid in tuple(active):
                observed, status, usage = os.wait4(pid, os.WNOHANG)
                if observed:
                    active.remove(pid)
                    collected[pid] = (status, usage.ru_maxrss)
            if active:
                if time.monotonic() >= deadline:
                    raise TimeoutError('workload exceeded round deadline')
                time.sleep(0.005)
    finally:
        for pid in active:
            try:
                os.kill(pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
        for pid in active:
            os.wait4(pid, 0)
        for fd in (release_read, release_write, ready_read, ready_write, verify_read, verify_write):
            if fd is not None:
                os.close(fd)
        for pid, location in workers.items():
            for name in ('stdout', 'stderr'):
                log = location / name
                if log.exists():
                    print(f'worker {pid} {name} ({folder.name})', flush=True)
                    print(log.read_text(), end='', flush=True)
    samples = []
    factor = {'Linux': 1, 'Darwin': 1024}[platform.system()]
    for pid, location in workers.items():
        status, rss = collected[pid]
        assert os.WIFEXITED(status) and os.WEXITSTATUS(status) == 0, (pid, status)
        assert rss > 0
        sample = json.loads((location / 'stdout').read_text())
        assert sample['pid'] == pid and released <= sample['started_ns'] <= sample['finished_ns']
        samples.append(sample | {'exit_status': os.WEXITSTATUS(status), 'peak_rss_kib': rss / factor})
    duration = (max(sample['finished_ns'] for sample in samples) - released) / 1e9
    return {'duration_s': duration, 'throughput_packs_s': 6 / duration,
            'released_ns': released, 'workers': samples}


def run_tests(deadline):
    command = [PYTHON, '-B', '-m', 'unittest', 'discover', '-s', 'tests', '-v']
    with subprocess.Popen(command, cwd=ROOT, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                          start_new_session=True) as child:
        try:
            stdout, stderr = child.communicate(timeout=max(0, deadline - time.monotonic()))
        except BaseException:
            try:
                os.killpg(child.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
            stdout, stderr = child.communicate(timeout=5)
            print(stdout.decode(errors='replace'), end='', flush=True)
            print(stderr.decode(errors='replace'), end='', file=sys.stderr, flush=True)
            raise
    evidence = {'command': command, 'exit_status': child.returncode,
                'stdout': stdout.decode(), 'stderr': stderr.decode()}
    print(evidence['stdout'], end='', flush=True)
    print(evidence['stderr'], end='', file=sys.stderr, flush=True)
    if child.returncode:
        raise RuntimeError(f'tests failed ({child.returncode})')
    return evidence


def read_if_available(path):
    try:
        return Path(path).read_text().strip()
    except OSError:
        return 'unknown'


def environment():
    group = Path('/sys/fs/cgroup')
    return {'machine': platform.node() or 'unknown', 'execution_platform': platform.platform(),
            'architecture': platform.machine(), 'host_platform': 'unknown',
            'python': platform.python_version(), 'image': os.environ.get('BASELINE_IMAGE', 'unknown'),
            'image_digest': os.environ.get('BASELINE_IMAGE_DIGEST', 'unknown'),
            'limits': {name: read_if_available(group / path) for name, path in
                       [('cpu', 'cpu.max'), ('memory', 'memory.max'), ('pids', 'pids.max')]},
            'ipv4_routes': read_if_available('/proc/net/route'),
            'ipv6_routes': read_if_available('/proc/net/ipv6_route'),
            'module_path': str(Path(minimal_lexicon_dag.__file__).resolve())}


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--report-dir', type=Path)
    args = parser.parse_args()
    if sys.flags.optimize:
        raise RuntimeError('baseline requires enabled assertions')
    deadline = time.monotonic() + 600
    module = Path(minimal_lexicon_dag.__file__).resolve()
    assert module.parent == ROOT / 'minimal_lexicon_dag'
    inputs = make_manifest()
    descriptions = describe(inputs)
    with tempfile.TemporaryDirectory(prefix='mld-baseline-') as temporary:
        scratch = Path(temporary)
        files = sorted(path for folder in ('minimal_lexicon_dag', 'tests', 'tools')
                       for path in (ROOT / folder).glob('*.py'))
        sources = {}
        for index, path in enumerate(files):
            py_compile.compile(str(path), cfile=str(scratch / f'{index}.pyc'), doraise=True)
            sources[str(path.relative_to(ROOT))] = digest(path.read_bytes())
        sources['README.md'] = digest((ROOT / 'README.md').read_bytes())
        tests = run_tests(deadline)
        rounds = [trial(scratch / f'round-{index}', inputs, deadline) for index in range(4)]
    measured = rounds[1:]
    speed = statistics.median(item['throughput_packs_s'] for item in measured)
    rss = max(worker['peak_rss_kib'] for item in measured for worker in item['workers'])
    assert all(math.isfinite(value) and value > 0 for value in (speed, rss))
    report = {
        'kind': 'systems-baseline-v1',
        'workload': {'records': 6, 'concurrency': 2, 'warmup': 1, 'repetitions': 3, 'seed': SEED,
                     'words_per_pack': WORDS, 'queries_per_kind_per_pack': QUERIES, 'prefix_limit': LIMIT,
                     'inputs': descriptions, 'manifest_sha256': digest(json_bytes(descriptions))},
        'checks': [{'name': name, 'passed': True} for name in
                   ('compile and independent codec/query oracles', 'concurrent two-process publication and queries',
                    'malformed inputs, callback failure, reset and same-target lock contention',
                    'pre-replace SIGKILL preserves old target and both CLI directions recover')],
        'measurements': [{'name': 'throughput', 'value': speed, 'unit': 'packs/s'},
                         {'name': 'peak_rss', 'value': rss, 'unit': 'KiB'}],
        'rss_scope': 'wait4 on exact work PIDs, maximum individual lifetime peak among six measured children',
        'environment': environment(), 'source_sha256': sources,
        'command': [PYTHON, '-B', *sys.argv], 'exit_status': 0, 'rounds': rounds, 'tests': tests,
    }
    line = json_bytes(report)
    if args.report_dir is not None:
        args.report_dir.mkdir(parents=True, exist_ok=True)
        (args.report_dir / 'baseline.json').write_bytes(line + b'\n')
        (args.report_dir / 'baseline.sha256').write_text(digest(line + b'\n') + '\n')
        for stream in ('stdout', 'stderr'):
            (args.report_dir / f'tests.{stream}').write_text(tests[stream])
    print(line.decode('ascii'), flush=True)


if __name__ == '__main__':
    main()
