#!/usr/bin/env python3
"""Resource and byte/query acceptance for the suffix production command.

Implements the fixed workstation measurement protocol from the task
specification:

* fixed sample -- 32,768 words, word ``i`` is the two-byte big-endian
  sequence number ``i`` followed by 254 ``0x80`` bytes, payload all zero;
  cumulative word bytes are exactly 8 MiB and no random seed is used;
* outside the measured interval the frozen encoder builds the source MLD1
  (3,901 bytes) and the byte-comparison artifact, i.e. frozen ``encode`` of
  the independently constructed byte-reversed sorted table (4,027 bytes);
* one warmup process, then ``--rounds`` (default 3) measured rounds in fresh
  processes and fresh working directories, exactly one production process at
  a time; each measured process is wrapped by ``tools/trace_reverse.py`` so
  ``tracemalloc`` records the Python allocation peak from startup through
  publication return (including pre-publish acceptance);
* every round compares the actually published bytes with the comparison
  artifact and queries the published file through one reused
  :class:`~minimal_lexicon_dag.SuffixQuery` for an empty suffix, a suffix
  matching more than one page and a no-match suffix, checked against an
  independent pure-Python oracle;
* the maximum peak must not exceed ``--peak-limit-mib`` (default 6 MiB).

The tool exits non-zero if any size, byte, query or resource check fails.
"""
import argparse
import hashlib
import io
import json
import os
from pathlib import Path
import platform
import subprocess
import sys
import tempfile
import time

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from minimal_lexicon_dag import RawBuilder, SuffixQuery  # noqa: E402

PYTHON = sys.executable or os.readlink('/proc/self/exe')
TRACER = ROOT / 'tools' / 'trace_reverse.py'

WORD_COUNT = 32768
WORD_TAIL = b'\x80' * 254
WORD_BYTES_TOTAL = WORD_COUNT * 256
SOURCE_EXPECTED_BYTES = 3901
REVERSE_EXPECTED_BYTES = 4027
PEAK_LIMIT_BYTES = 6 * 1024 * 1024

# Three acceptance queries: empty (every word), a selective suffix with 128
# matches (more than one 32-row page), and a suffix with no matches.
QUERY_CASES = (
    {'name': 'empty', 'suffix': b'', 'limit': 1024},
    {'name': 'multi-page', 'suffix': b'\x00' + WORD_TAIL, 'limit': 32},
    {'name': 'no-match', 'suffix': b'\xff', 'limit': 16},
)


def mlr_raw(rows):
    """Independent small MLR1 framing (same on-wire layout as the codec)."""
    return b'MLR1' + b''.join(
        len(word).to_bytes(2, 'little') + bytes(word) + int(payload).to_bytes(8, 'little')
        for word, payload in rows)


def frozen_encode(rows):
    """Encode a word table with the frozen v1 RawBuilder/write_pack path."""
    sink = io.BytesIO()
    RawBuilder(sink.write).read(io.BytesIO(mlr_raw(rows)))
    return sink.getvalue()


def sample_rows():
    return [(i.to_bytes(2, 'big') + WORD_TAIL, 0) for i in range(WORD_COUNT)]


def reversed_sorted_rows(rows):
    return sorted(((word[::-1], payload) for word, payload in rows),
                  key=lambda record: record[0])


def oracle_suffix(rows, suffix, limit):
    """Independent suffix filter ordered by artifact (reversed-key) order."""
    matches = [(word, payload) for word, payload in rows if word.endswith(suffix)]
    matches.sort(key=lambda record: record[0][::-1])
    page = matches[:limit]
    return [(word, payload) for word, payload in page], len(matches) > limit


def sha256_bytes(data):
    return hashlib.sha256(data).hexdigest()


def read_cgroup(path):
    try:
        return Path(path).read_text().strip()
    except OSError:
        return 'unknown'


def environment_report():
    group = Path('/sys/fs/cgroup')
    return {
        'python': platform.python_version(),
        'executable': PYTHON,
        'platform': platform.platform(),
        'machine': platform.machine(),
        'cgroup': {name: read_cgroup(group / file) for name, file in (
            ('cpu_max', 'cpu.max'), ('memory_max', 'memory.max'),
            ('pids_max', 'pids.max'), ('pids_current', 'pids.current'),
            ('memory_current', 'memory.current'))},
        'single_production_process': True,
    }


def run_production(workdir, source, target_name, peak_path, timeout=180):
    command = [PYTHON, '-B', str(TRACER), 'reverse', str(source), '-o', target_name]
    env = os.environ.copy()
    env['MLD_TRACE_OUT'] = str(peak_path)
    started = time.monotonic()
    child = subprocess.run(command, cwd=str(workdir), env=env,
                           capture_output=True, text=True, timeout=timeout)
    wall = time.monotonic() - started
    try:
        peak_sample = json.loads(peak_path.read_text(encoding='utf-8'))
    except (OSError, json.JSONDecodeError):
        peak_sample = None
    return child, wall, peak_sample


def query_round(artifact, rows):
    query = SuffixQuery.open(artifact)  # one reused instance for all cases
    evidence = []
    for case in QUERY_CASES:
        suffix, limit = case['suffix'], case['limit']
        records, more = query.suffix(suffix, limit)
        expected, expected_more = oracle_suffix(rows, suffix, limit)
        actual = [(word, payload) for word, payload in records]
        evidence.append({
            'name': case['name'],
            'suffix_hex': suffix.hex(),
            'suffix_length': len(suffix),
            'limit': limit,
            'returned': len(records),
            'more': more,
            'expected_returned': len(expected),
            'expected_more': expected_more,
            'matched': actual == expected and more == expected_more,
            'first_word_hex': records[0][0].hex() if records else None,
        })
    return evidence


def workdir_entries(workdir):
    entries = []
    for path in sorted(workdir.iterdir()):
        try:
            stat = path.stat()
        except OSError:
            continue
        entries.append({'name': path.name, 'bytes': stat.st_size,
                        'is_file': path.is_file(), 'is_symlink': path.is_symlink()})
    return entries


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--rounds', type=int, default=3)
    parser.add_argument('--report-dir', type=Path)
    parser.add_argument('--peak-limit-mib', type=float, default=6.0)
    parser.add_argument('--no-warmup', action='store_true',
                        help='skip the single warmup production process')
    parser.add_argument('--keep', action='store_true',
                        help='keep the temporary measurement work directory')
    args = parser.parse_args(argv)
    if not 1 <= args.rounds <= 16:
        raise SystemExit('--rounds must be between 1 and 16')
    peak_limit = int(args.peak_limit_mib * 1024 * 1024)

    rows = sample_rows()
    word_bytes = sum(len(word) for word, _ in rows)
    assert word_bytes == WORD_BYTES_TOTAL, word_bytes

    with tempfile.TemporaryDirectory(prefix='mld-suffix-measure-') as temporary:
        root = Path(temporary)
        prep = root / 'prep'
        prep.mkdir()

        # ---- preparation OUTSIDE the measured interval --------------------
        source_bytes = frozen_encode(rows)
        expected_bytes = frozen_encode(reversed_sorted_rows(rows))
        (prep / 'source.mld').write_bytes(source_bytes)
        (prep / 'expected.mld').write_bytes(expected_bytes)
        prep_checks = {
            'word_count': WORD_COUNT,
            'cumulative_word_bytes': word_bytes,
            'source_bytes': len(source_bytes),
            'expected_bytes': len(expected_bytes),
            'source_expected_bytes': SOURCE_EXPECTED_BYTES,
            'reverse_expected_bytes': REVERSE_EXPECTED_BYTES,
            'source_size_matches_frozen_baseline': len(source_bytes) == SOURCE_EXPECTED_BYTES,
            'comparison_size_matches_frozen_baseline': len(expected_bytes) == REVERSE_EXPECTED_BYTES,
            'source_sha256': sha256_bytes(source_bytes),
            'expected_sha256': sha256_bytes(expected_bytes),
        }
        if not (prep_checks['source_size_matches_frozen_baseline'] and
                prep_checks['comparison_size_matches_frozen_baseline']):
            report = {'kind': 'suffix-workbench-measure-v1', 'passed': False,
                      'prep': prep_checks, 'environment': environment_report()}
            print(json.dumps(report, sort_keys=True), flush=True)
            return 2

        rounds_report = []
        max_peak = 0
        passed = True

        def run_round(index, label):
            nonlocal max_peak, passed
            workdir = root / label
            workdir.mkdir()
            peak_path = workdir / 'peak.json'
            child, wall, sample = run_production(
                workdir, prep / 'source.mld', 'artifact.mld', peak_path)
            round_info = {'index': index, 'label': label, 'workdir': str(workdir),
                         'returncode': child.returncode, 'wall_s': round(wall, 4),
                         'stdout': child.stdout.strip(), 'stderr': child.stderr.strip()}
            if child.returncode != 0 or sample is None or sample.get('rc') != 0:
                round_info['failure'] = 'production process failed'
                rounds_report.append(round_info)
                passed = False
                return round_info
            peak = int(sample['peak_bytes'])
            max_peak = max(max_peak, peak)
            round_info['peak_bytes'] = peak
            round_info['peak_mib'] = round(peak / 1024 / 1024, 3)
            round_info['current_bytes'] = sample.get('current_bytes')
            round_info['peak_within_limit'] = peak <= peak_limit

            artifact = workdir / 'artifact.mld'
            published = artifact.read_bytes() if artifact.exists() else b''
            byte_match = published == expected_bytes
            round_info['published_bytes'] = len(published)
            round_info['published_sha256'] = sha256_bytes(published)
            round_info['bytes_match_comparison'] = byte_match
            round_info['queries'] = query_round(artifact, rows)
            round_info['queries_passed'] = all(item['matched'] for item in round_info['queries'])
            round_info['workdir_entries'] = workdir_entries(workdir)
            round_info['no_stage_leftover'] = not any(
                entry['name'].startswith('.mld-') and entry['name'].endswith('.stage')
                for entry in round_info['workdir_entries'])
            round_ok = (round_info['peak_within_limit'] and byte_match and
                        round_info['queries_passed'] and round_info['no_stage_leftover'])
            round_info['passed'] = round_ok
            passed = passed and round_ok
            rounds_report.append(round_info)
            return round_info

        warmup = run_round(-1, 'warmup') if not args.no_warmup else {
            'label': 'warmup', 'skipped': True, 'passed': True}
        for index in range(args.rounds):
            run_round(index, f'round-{index}')

        report = {
            'kind': 'suffix-workbench-measure-v1',
            'passed': passed and max_peak <= peak_limit,
            'peak_limit_bytes': peak_limit,
            'peak_limit_mib': args.peak_limit_mib,
            'max_peak_bytes': max_peak,
            'max_peak_mib': round(max_peak / 1024 / 1024, 3),
            'warmup_passed': warmup.get('passed', False),
            'warmup_skipped': bool(args.no_warmup),
            'rounds_requested': args.rounds,
            'prep': prep_checks,
            'environment': environment_report(),
            'rounds': rounds_report,
            'command': [PYTHON, '-B', str(Path(__file__).resolve()), *sys.argv[1:]],
            'temp_dir': str(root) if args.keep else None,
        }
        line = json.dumps(report, sort_keys=True, ensure_ascii=True)
        if args.report_dir is not None:
            args.report_dir.mkdir(parents=True, exist_ok=True)
            (args.report_dir / 'suffix-measure.json').write_bytes(line.encode('ascii') + b'\n')
            (args.report_dir / 'suffix-measure.sha256').write_text(
                hashlib.sha256(line.encode('ascii')).hexdigest() + '\n', encoding='ascii')
        print(line, flush=True)
        return 0 if report['passed'] else 1


if __name__ == '__main__':
    sys.exit(main())
