#!/usr/bin/env python3
"""Offline shard-delivery regression for the seeded 861307 workloads.

Protocol (single serial Python worker, fixed container limits 2 CPU /
2048 MiB / 128 PID):

* reproduce the three repository baseline inputs (``shared-suffix``,
  ``low-reuse``, ``prefix-chains``) with the exact seed construction from
  ``tools/verify_baseline.py`` and cross-check them against that manifest;
* add the independent ``random.Random(861307)`` 2048 x ``randbytes(80)``
  sorted input with one ``getrandbits(64)`` payload per word;
* one warmup production pass, then three measured rounds in fresh working
  directories; every round re-produces the release and checks the artifacts;
  the three rounds read the source through 1-byte / 4 KiB / 64 KiB short-read
  regimes so byte-identical catalog and shard bytes prove chunk independence;
* recover the full MLR1 byte table through the shards, check every boundary
  word and global index on both sides of each split, run seeded point lookups
  and catalog-decided misses while metering every shard read;
* exercise the missing/corrupt/replaced/malformed-shard tri-state behavior and
  the mandated outage -> other shard -> repair -> retry sequence with one
  loaded catalog;
* judge by the maximum shard count, maximum single-shard bytes and maximum
  single-request fetched bytes across the three rounds.

Exit status is 0 only when every check and every size/count bound holds.  The
final stdout line is the JSON report; ``--report-dir`` additionally stores it
with a SHA-256 sidecar.
"""
import argparse
import hashlib
import json
import os
import platform
import random
import sys
import time
import traceback
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
sys.path.insert(1, str(ROOT / 'tests'))
sys.path.insert(2, str(ROOT / 'tools'))

from minimal_lexicon_dag import release as R  # noqa: E402
from minimal_lexicon_dag.release import (  # noqa: E402
    CatalogError,
    FetchMeter,
    ReleaseView,
    ShardUnavailable,
    SHARD_FILE_LIMIT,
    SHARD_FETCH_LIMIT,
    SHARD_READ_MAX,
    load_catalog,
    produce_release,
    verify_shard_blob,
)
from oracle import pack as oracle_pack, raw as oracle_raw  # noqa: E402
import catalog_tool  # noqa: E402

SEED = 861307
WORDS = 2048
SAMPLE_LOOKUPS = 64
WARMUP = 'warmup'
ROUND_CHUNK_CAPS = (1, 4096, 65536)

# Delivery caps imposed by the task for the four seeded inputs.
MAX_SHARDS_BOUND = {
    'shared-suffix': 1,
    'prefix-chains': 1,
    'low-reuse': 4,
    'randbytes80': 16,
}
INPUT_ORDER = ('shared-suffix', 'low-reuse', 'prefix-chains', 'randbytes80')


def json_bytes(value):
    return json.dumps(value, sort_keys=True, ensure_ascii=True).encode('ascii')


def log(message):
    print(f'[verify-shards] {message}', flush=True)


# ---------------------------------------------------------------------------
# Input construction (must match the task statement and the baseline manifest)
# ---------------------------------------------------------------------------

def build_inputs():
    rng = random.Random(SEED)
    shared = [(bytes([lead]) + b'/suffix/' + bytes([tail]), tail)
              for lead in range(64) for tail in range(32)]
    keys = set()
    while len(keys) < WORDS:
        keys.add(rng.randbytes(rng.randrange(5, 33)))
    low_reuse = [(key, rng.getrandbits(64)) for key in sorted(keys)]
    prefix_chains = [(bytes([lead]) + b'\x80' * depth,
                      (1 << 64) - 1 - lead * 64 - depth)
                     for lead in range(32) for depth in range(64)]

    fourth_rng = random.Random(SEED)
    rand_words = [fourth_rng.randbytes(80) for _ in range(WORDS)]
    rand_words.sort()
    rand80 = [(word, fourth_rng.getrandbits(64)) for word in rand_words]

    inputs = {
        'shared-suffix': shared,
        'low-reuse': low_reuse,
        'prefix-chains': prefix_chains,
        'randbytes80': rand80,
    }

    # Cross-check the first three against the repository baseline generator.
    import verify_baseline
    manifest = {item[0]: item[1] for item in verify_baseline.make_manifest()}
    for name in ('shared-suffix', 'low-reuse', 'prefix-chains'):
        assert inputs[name] == manifest[name], f'{name} drift from baseline manifest'
    for name, rows in inputs.items():
        assert len(rows) == WORDS
        words = [word for word, _ in rows]
        assert words == sorted(words) and len(set(words)) == WORDS
    return inputs


def sample_indices(rows, salt):
    rng = random.Random(SEED + salt)
    return [rng.randrange(len(rows)) for _ in range(SAMPLE_LOOKUPS)]


def smaller_nonempty(word):
    """A valid nonempty bytes string strictly smaller than ``word``, or None."""
    if len(word) > 1:
        return word[:-1]
    if word[0] > 0:
        return bytes([word[0] - 1])
    return None


class ShortReadStream:
    """File-like source whose read() never returns more than ``cap`` bytes."""

    def __init__(self, raw, cap):
        self.raw = raw
        self.cap = cap

    def read(self, size=-1):
        if size is None or size < 0:
            return self.raw.read()
        return self.raw.read(min(size, self.cap))

    def close(self):
        self.raw.close()


class CountingOpener:
    def __init__(self, inner):
        self.inner = inner
        self.opens = 0
        self.opened_ids = []

    def __call__(self, entry):
        self.opens += 1
        self.opened_ids.append(entry.shard_id)
        return self.inner(entry)


# ---------------------------------------------------------------------------
# Per-round checks
# ---------------------------------------------------------------------------

def check_meter_limits(meter, where):
    assert meter.max_request <= SHARD_READ_MAX, (where, meter.max_request)
    assert meter.bytes_read <= SHARD_FETCH_LIMIT, (where, meter.bytes_read)


def check_recovery_and_boundaries(name, rows, release, catalog, round_id, metrics):
    """Full-shard recovery plus boundary word/index checks on both sides."""
    recovered = R.verify_release(catalog, R.DirectoryShardOpener(release))
    assert recovered['rows'] == rows, f'{name}: recovered rows differ'
    assert recovered['mlr'] == oracle_raw(rows), f'{name}: recovered MLR1 bytes differ'

    opener = CountingOpener(R.DirectoryShardOpener(release))
    view = ReleaseView(catalog, opener)

    boundary_indices = {0, len(rows) - 1}
    for entry in catalog.entries:
        boundary_indices.add(entry.start)
        if entry.start > 0:
            boundary_indices.add(entry.start - 1)
    for index in sorted(boundary_indices):
        meter = FetchMeter()
        outcome = view.select(index, meter)
        check_meter_limits(meter, f'{name} select {index}')
        metrics['max_fetch_bytes'] = max(metrics['max_fetch_bytes'], meter.bytes_read)
        metrics['max_read_request'] = max(metrics['max_read_request'], meter.max_request)
        assert outcome.status == 'found', (name, index, outcome)
        expected_word, expected_payload = rows[index]
        assert outcome.word == expected_word and outcome.payload == expected_payload, (
            name, index)
        assert outcome.shard == catalog.entry_for_index(index).shard_id

    # Index out of range is decided by the catalog and opens nothing.
    before = opener.opens
    try:
        view.select(len(rows))
        raise AssertionError(f'{name}: out-of-range select did not raise')
    except R.LexiconError as exc:
        assert exc.category == 'index', (name, exc.category)
    assert opener.opens == before, f'{name}: out-of-range select opened a shard'

    # A word below the first segment is a catalog-decided miss with no open.
    smaller = smaller_nonempty(rows[0][0])
    if smaller is not None:
        before = opener.opens
        meter = FetchMeter()
        outcome = view.lookup(smaller, meter)
        assert outcome.status == 'absent' and outcome.shard is None, (name, outcome)
        assert opener.opens == before, f'{name}: catalog miss opened a shard'
        assert meter.bytes_read == 0

    # Seeded point lookups of real words and crafted absent keys.
    word_map = dict(rows)
    for index in sample_indices(rows, INPUT_ORDER.index(name) + 1):
        word, payload = rows[index]
        meter = FetchMeter()
        outcome = view.lookup(word, meter)
        check_meter_limits(meter, f'{name} lookup {word.hex()}')
        metrics['max_fetch_bytes'] = max(metrics['max_fetch_bytes'], meter.bytes_read)
        metrics['max_read_request'] = max(metrics['max_read_request'], meter.max_request)
        assert outcome.status == 'found' and outcome.payload == payload, (name, word.hex())

        missing = word + b'\xff'
        while missing in word_map:
            missing += b'\xff'
        meter = FetchMeter()
        absent = view.lookup(missing, meter)
        check_meter_limits(meter, f'{name} absent {missing.hex()}')
        metrics['max_fetch_bytes'] = max(metrics['max_fetch_bytes'], meter.bytes_read)
        metrics['max_read_request'] = max(metrics['max_read_request'], meter.max_request)
        assert absent.status == 'absent', (name, missing.hex(), absent)
        # The routed shard was fully verified and confirmed the absence.
        assert absent.shard == catalog.entry_for_word(missing).shard_id


def corruption_matrix(name, rows, release, catalog):
    """Every required corruption class must surface as unavailable."""
    entry_a = catalog.entries[0]
    path_a = release / R.SHARDS_DIRNAME / entry_a.name
    good_a = path_a.read_bytes()
    results = []

    def expect_unavailable(case, opener, word=None, index=0, fake_catalog=None):
        view = ReleaseView(fake_catalog or catalog, opener)
        meter = FetchMeter()
        if word is not None:
            outcome = view.lookup(word, meter)
        else:
            outcome = view.select(index, meter)
        check_meter_limits(meter, f'{name} matrix {case}')
        assert outcome.status == R.STATUS_UNAVAILABLE, (name, case, outcome)
        assert outcome.reason and outcome.reason.startswith('shard-'), (name, case, outcome)
        results.append({'case': case, 'reason': outcome.reason,
                         'fetched_bytes': meter.bytes_read})

    word_a = rows[entry_a.start][0]
    expect_unavailable('truncated', R.StaticShardOpener({entry_a.shard_id: good_a[:len(good_a) // 2]}),
                        word=word_a)
    expect_unavailable('tail-garbage', R.StaticShardOpener({entry_a.shard_id: good_a + b'X'}),
                       word=word_a)
    expect_unavailable('missing', R.StaticShardOpener(
        errors={entry_a.shard_id: FileNotFoundError('gone')}), word=word_a)

    if len(catalog.entries) >= 2:
        entry_b = catalog.entries[1]
        good_b = (release / R.SHARDS_DIRNAME / entry_b.name).read_bytes()
        expect_unavailable('replaced-by-legal-mld1',
                           R.StaticShardOpener({entry_a.shard_id: good_b}), word=word_a)

    # Outer CRC/SHA valid but illegal graph semantics (re-checksummed fixture
    # taken from the repository's own malformed-graph catalogue).
    leaf = bytes.fromhex('01010007')
    malformed_states = [leaf, b'\x00\x02\x02\x01\x00\x00\x00']
    bad_blob = oracle_pack(malformed_states, 2)
    fake_entry = R.CatalogEntry(
        shard_id=0, name='s-malformed.mld', length=len(bad_blob),
        sha256=hashlib.sha256(bad_blob).digest(), start=0, count=2,
        first=b'a', last=b'z', segment_sha256=b'\x00' * 32)
    fake_catalog = R.Catalog(
        total_words=2, source_length=0, source_sha256=b'\x00' * 32,
        entries=(fake_entry,), digest='')
    expect_unavailable('valid-outer-invalid-graph',
                       R.StaticShardOpener({0: bad_blob}), word=b'a',
                       fake_catalog=fake_catalog)
    expect_unavailable('valid-outer-invalid-graph-select',
                       R.StaticShardOpener({0: bad_blob}), index=0,
                       fake_catalog=fake_catalog)
    return results


def outage_scenario(name, rows, release, catalog, metrics):
    """Bad shard A fails; shard B serves; C goes missing; A is restored; retry."""
    assert len(catalog.entries) >= 2, f'{name}: scenario needs >=2 shards'
    a, b, c = catalog.entries[0], catalog.entries[1], catalog.entries[-1]
    opener = CountingOpener(R.DirectoryShardOpener(release))
    view = ReleaseView(catalog, opener)

    word_a, pay_a = rows[a.start]
    word_b, pay_b = rows[b.start]
    word_c, pay_c = rows[c.start]
    path_a = release / R.SHARDS_DIRNAME / a.name
    path_b = release / R.SHARDS_DIRNAME / b.name
    path_c = release / R.SHARDS_DIRNAME / c.name
    good_a = path_a.read_bytes()
    good_b = path_b.read_bytes()
    good_c = path_c.read_bytes()
    assert hashlib.sha256(good_a).digest() == a.sha256

    def metered_lookup(word):
        meter = FetchMeter()
        outcome = view.lookup(word, meter)
        check_meter_limits(meter, f'{name} scenario')
        metrics['max_fetch_bytes'] = max(metrics['max_fetch_bytes'], meter.bytes_read)
        metrics['max_read_request'] = max(metrics['max_read_request'], meter.max_request)
        return outcome

    # Confirm all three results before the outage.
    before_a = metered_lookup(word_a)
    before_b = metered_lookup(word_b)
    before_c = metered_lookup(word_c)
    assert before_a.status == 'found' and before_a.payload == pay_a
    assert before_b.status == 'found' and before_b.payload == pay_b
    assert before_c.status == 'found' and before_c.payload == pay_c
    select_b_before = view.select(b.start)
    select_c_before = view.select(c.start)
    assert select_b_before.found and select_b_before.word == word_b
    assert select_c_before.found and select_c_before.word == word_c

    trace = []
    try:
        # 1) Replace A with a different, fully legal MLD1 shard (wrong identity).
        path_a.write_bytes(good_b)
        bad_a = metered_lookup(word_a)
        assert bad_a.status == R.STATUS_UNAVAILABLE and bad_a.shard == a.shard_id, bad_a
        assert bad_a.reason.startswith('shard-'), bad_a
        bad_a_select = view.select(a.start)
        assert bad_a_select.status == R.STATUS_UNAVAILABLE
        trace.append({'step': 'bad-a', 'reason': bad_a.reason})

        # 2) Another shard still serves, with the same confirmed result.
        during_b = metered_lookup(word_b)
        assert during_b.status == 'found' and during_b.payload == pay_b, during_b
        assert during_b == before_b or (during_b.status, during_b.payload) == (
            before_b.status, before_b.payload)

        # 3) A third shard goes missing entirely and is reported unavailable.
        missing_path = path_c.with_name(c.name + '.gone')
        path_c.rename(missing_path)
        try:
            missing_c = metered_lookup(word_c)
            assert missing_c.status == R.STATUS_UNAVAILABLE and missing_c.reason == 'shard-missing', missing_c
            trace.append({'step': 'missing-c', 'reason': missing_c.reason})
        finally:
            missing_path.rename(path_c)
            assert path_c.read_bytes() == good_c

        # 4) Restore the original A bytes and retry the original request.
        path_a.write_bytes(good_a)
        retry_a = metered_lookup(word_a)
        assert retry_a.status == 'found' and retry_a.payload == pay_a, retry_a
        retry_a_select = view.select(a.start)
        assert retry_a_select.found and retry_a_select.word == word_a and retry_a_select.payload == pay_a

        # Other confirmed results are unchanged after the whole sequence.
        after_b = metered_lookup(word_b)
        after_c = metered_lookup(word_c)
        assert after_b.status == 'found' and after_b.payload == pay_b == before_b.payload
        assert after_c.status == 'found' and after_c.payload == pay_c == before_c.payload
        assert view.select(b.start) == select_b_before
        assert view.select(c.start) == select_c_before
        trace.append({'step': 'retry-a', 'status': 'found'})
        return {'passed': True, 'trace': trace}
    finally:
        # Always put the delivered files back exactly, even on assertion failure.
        if path_a.exists() and path_a.read_bytes() != good_a:
            path_a.write_bytes(good_a)
        if not path_c.exists() and Path(str(path_c) + '.gone').exists():
            Path(str(path_c) + '.gone').rename(path_c)


def independent_catalog_crosscheck(catalog_bytes, catalog):
    other = catalog_tool.parse_catalog(catalog_bytes)
    assert other['magic'] == 'MLC1'
    assert other['total_words'] == catalog.total_words
    assert other['source_length'] == catalog.source_length
    assert other['source_sha256'] == catalog.source_sha256.hex()
    assert other['shard_count'] == len(catalog.entries)
    for parsed, entry in zip(other['entries'], catalog.entries, strict=True):
        assert parsed['shard_id'] == entry.shard_id
        assert parsed['name'] == entry.name
        assert parsed['length'] == entry.length
        assert parsed['sha256'] == entry.sha256.hex()
        assert parsed['start'] == entry.start
        assert parsed['count'] == entry.count
        assert parsed['first'] == entry.first.hex()
        assert parsed['last'] == entry.last.hex()
        assert parsed['segment_sha256'] == entry.segment_sha256.hex()


# ---------------------------------------------------------------------------
# Round driver
# ---------------------------------------------------------------------------

def run_production_round(work_dir, inputs, round_id, chunk_cap, canonical=None,
                         full_checks=True):
    round_started = time.monotonic()
    round_dir = Path(work_dir) / f'round-{round_id}' if round_id > 0 else Path(work_dir) / WARMUP
    round_dir.mkdir(parents=True, exist_ok=True)
    round_report = {'round': round_id, 'chunk_read_cap': chunk_cap, 'inputs': {}}
    canonical = canonical if canonical is not None else {}

    for name in INPUT_ORDER:
        rows = inputs[name]
        job_dir = round_dir / name
        job_dir.mkdir(parents=True, exist_ok=True)
        source_path = job_dir / 'input.mlr'
        source_bytes = oracle_raw(rows)
        source_path.write_bytes(source_bytes)
        release_dir = job_dir / 'release'

        started = time.monotonic()
        with source_path.open('rb') as raw_file:
            stream = ShortReadStream(raw_file, chunk_cap)
            report = produce_release(stream, release_dir)
        produce_s = time.monotonic() - started

        catalog_bytes = (release_dir / R.CATALOG_NAME).read_bytes()
        catalog = load_catalog(catalog_bytes)
        independent_catalog_crosscheck(catalog_bytes, catalog)

        on_disk = {path.name: path.stat().st_size
                   for path in (release_dir / R.SHARDS_DIRNAME).iterdir()
                   if path.is_file() and not path.name.startswith('.')}
        assert set(on_disk) == {entry.name for entry in catalog.entries}
        assert all(on_disk[entry.name] == entry.length for entry in catalog.entries)
        shard_sizes = [on_disk[entry.name] for entry in catalog.entries]
        max_shard_bytes = max(shard_sizes, default=0)
        assert len(catalog.entries) <= MAX_SHARDS_BOUND[name], (
            name, len(catalog.entries), MAX_SHARDS_BOUND[name])
        assert max_shard_bytes <= SHARD_FILE_LIMIT, (name, max_shard_bytes)
        assert report['source_sha256'] == hashlib.sha256(source_bytes).hexdigest()

        # Byte-stable artifacts across read chunking and fresh re-production.
        shard_map = {entry.name: (release_dir / R.SHARDS_DIRNAME / entry.name).read_bytes()
                     for entry in catalog.entries}
        signature = {'catalog': hashlib.sha256(catalog_bytes).hexdigest(),
                     'shards': {name_: hashlib.sha256(blob).hexdigest()
                                for name_, blob in sorted(shard_map.items())}}
        if name in canonical:
            assert signature == canonical[name], (
                f'{name}: artifacts differ across rounds/chunk regimes')
        else:
            canonical[name] = signature

        metrics = {'max_fetch_bytes': 0, 'max_read_request': 0}
        matrix = None
        scenario = None
        if full_checks:
            check_recovery_and_boundaries(name, rows, release_dir, catalog, round_id, metrics)
            matrix = corruption_matrix(name, rows, release_dir, catalog)
            if len(catalog.entries) >= 2:
                scenario = outage_scenario(name, rows, release_dir, catalog, metrics)
            else:
                scenario = {'passed': True, 'skipped': 'single-shard input'}

        round_report['inputs'][name] = {
            'shards': len(catalog.entries),
            'max_shard_bytes': max_shard_bytes,
            'max_fetch_bytes': metrics['max_fetch_bytes'],
            'max_read_request': metrics['max_read_request'],
            'produce_seconds': round(produce_s, 3),
            'catalog_bytes': len(catalog_bytes),
            'shard_sizes': shard_sizes,
            'corruption_cases': matrix,
            'scenario': scenario,
        }
        log(f'round {round_id} {name}: shards={len(catalog.entries)} '
            f'max_shard={max_shard_bytes} max_fetch={metrics["max_fetch_bytes"]} '
            f'produce={produce_s:.1f}s')

    round_report['duration_s'] = round(time.monotonic() - round_started, 3)
    return round_report, canonical


def cgroup_limits():
    group = Path('/sys/fs/cgroup')

    def read(path):
        try:
            return Path(path).read_text().strip()
        except OSError:
            return 'unknown'

    return {'cpu_max': read(group / 'cpu.max'),
            'memory_max': read(group / 'memory.max'),
            'pids_max': read(group / 'pids.max')}


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--work-dir', type=Path)
    parser.add_argument('--report-dir', type=Path)
    args = parser.parse_args(argv)

    work_dir = args.work_dir or Path('/tmp') / f'mld-shard-regression-{os.getpid()}'
    work_dir.mkdir(parents=True, exist_ok=True)
    started_ns = time.monotonic_ns()
    log(f'work directory: {work_dir}')
    log(f'cgroup limits: {cgroup_limits()}')

    inputs = build_inputs()
    input_digests = {name: hashlib.sha256(oracle_raw(rows)).hexdigest()
                     for name, rows in inputs.items()}
    for name in INPUT_ORDER:
        log(f'input {name}: {len(inputs[name])} words, '
            f'{sum(len(w) for w, _ in inputs[name])} word bytes, '
            f'mlr1_sha256={input_digests[name][:16]}…')

    canonical = {}
    # Warmup once (its own directory, full recovery but no outage matrix).
    warm_report, canonical = run_production_round(
        work_dir, inputs, 0, ROUND_CHUNK_CAPS[2], canonical=canonical, full_checks=True)
    rounds = [warm_report]

    measured = []
    for round_id, cap in enumerate(ROUND_CHUNK_CAPS, start=1):
        report, canonical = run_production_round(
            work_dir, inputs, round_id, cap, canonical=canonical, full_checks=True)
        measured.append(report)
        rounds.append(report)

    judgement = {}
    passed = True
    for name in INPUT_ORDER:
        per_round = [r['inputs'][name] for r in measured]
        max_shards = max(item['shards'] for item in per_round)
        max_shard_bytes = max(item['max_shard_bytes'] for item in per_round)
        max_fetch = max(item['max_fetch_bytes'] for item in per_round)
        max_request = max(item['max_read_request'] for item in per_round)
        checks = {
            'shard_count_bound': max_shards <= MAX_SHARDS_BOUND[name],
            'shard_file_cap': max_shard_bytes <= SHARD_FILE_LIMIT,
            'fetch_total_cap': max_fetch <= SHARD_FETCH_LIMIT,
            'read_request_cap': max_request <= SHARD_READ_MAX,
            'deterministic_across_rounds': True,
            'recovery_and_boundaries': all(
                r['inputs'][name]['scenario'] is not None for r in measured),
        }
        name_pass = all(checks.values())
        passed = passed and name_pass
        judgement[name] = {
            'max_shards_over_3_rounds': max_shards,
            'shard_count_bound': MAX_SHARDS_BOUND[name],
            'max_single_shard_bytes': max_shard_bytes,
            'max_single_request_fetched_bytes': max_fetch,
            'max_single_read_request_bytes': max_request,
            'checks': checks,
            'passed': name_pass,
        }

    # The mandated outage scenario must have run and passed on every
    # multi-shard seeded input in every measured round.
    scenario_evidence = []
    for round_report in measured:
        for name in INPUT_ORDER:
            scenario = round_report['inputs'][name]['scenario']
            if 'skipped' in scenario:
                continue
            assert scenario.get('passed') is True, (round_report['round'], name, scenario)
            scenario_evidence.append({'round': round_report['round'], 'input': name,
                                     'trace': scenario['trace']})

    report = {
        'kind': 'mld-shard-delivery-regression-v1',
        'seed': SEED,
        'words_per_input': WORDS,
        'inputs': {
            'construction': {
                'shared-suffix': 'Random(861307) manifest: 64 leads x 32 tails',
                'low-reuse': 'Random(861307): 2048 distinct randbytes(5..32) sorted, getrandbits(64)',
                'prefix-chains': '32 leads x 64 depths of lead + 0x80*depth',
                'randbytes80': 'fresh random.Random(861307): 2048 randbytes(80), sorted, '
                               'one getrandbits(64) per word in word order',
            },
            'mlr1_sha256': input_digests,
            'baseline_manifest_crosscheck': True,
        },
        'protocol': 'warmup once + 3 fresh rounds; source read caps 1/4096/65536',
        'limits': {'shard_file_max_bytes': SHARD_FILE_LIMIT,
                   'read_request_max_bytes': SHARD_READ_MAX,
                   'single_request_fetch_max_bytes': SHARD_FETCH_LIMIT,
                   'shard_count_bounds': MAX_SHARDS_BOUND},
        'environment': {'python': platform.python_version(),
                        'platform': platform.platform(),
                        'machine': platform.machine(),
                        'cgroup': cgroup_limits(),
                        'pid': os.getpid()},
        'judgement': judgement,
        'scenario_evidence': scenario_evidence,
        'rounds': rounds,
        'passed': passed,
        'duration_s': round((time.monotonic_ns() - started_ns) / 1e9, 3),
        'work_dir': str(work_dir),
    }
    line = json_bytes(report)
    if args.report_dir is not None:
        args.report_dir.mkdir(parents=True, exist_ok=True)
        (args.report_dir / 'shard_regression.json').write_bytes(line + b'\n')
        (args.report_dir / 'shard_regression.sha256').write_text(
            hashlib.sha256(line + b'\n').hexdigest() + '\n')
    print(line.decode('ascii'), flush=True)
    log(f'PASS' if passed else 'FAIL')
    return 0 if passed else 1


if __name__ == '__main__':
    exit_code = 0
    try:
        exit_code = main()
    except BaseException:
        traceback.print_exc()
        exit_code = 1
    sys.exit(exit_code)
