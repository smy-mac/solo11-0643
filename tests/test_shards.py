"""Tests for MLC1 release catalogs and independently valid MLD1 shards."""
import hashlib
import io
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

from minimal_lexicon_dag import (
    CatalogError,
    LexiconError,
    PackLoader,
    ReleaseView,
    ShardUnavailable,
    load_catalog,
    produce_release,
    verify_release,
    verify_shard_blob,
    FetchMeter,
    DirectoryShardOpener,
    StaticShardOpener,
    SHARD_FILE_LIMIT,
    SHARD_FETCH_LIMIT,
    SHARD_READ_MAX,
)
from minimal_lexicon_dag.release import (
    Catalog,
    CatalogEntry,
    fetch_shard_bytes,
    parse_mlr1,
    plan_segments,
)

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / 'tools'))
from oracle import pack as oracle_pack, raw as oracle_raw  # noqa: E402
import catalog_tool  # noqa: E402


def sorted_rows(rows):
    return sorted(rows, key=lambda pair: pair[0])


SPECIAL_ROWS = sorted_rows([
    (b'\x00', 0),
    (bytes(range(256)), 1),
    (b'\x00\xff', (1 << 64) - 1),
    (b'\xff' * 256, 123456789),
])

MULTI_ROWS = [(f'word-{i:04d}-suffix'.encode(), i * 7 + 1) for i in range(60)]
MULTI_CAP = 900


class ShardReleaseTestBase(unittest.TestCase):
    def setUp(self):
        self.folder = tempfile.TemporaryDirectory()
        self.addCleanup(self.folder.cleanup)
        self.root = Path(self.folder.name)
        self.command = [sys.executable or os.readlink('/proc/self/exe'),
                        '-B', '-m', 'minimal_lexicon_dag']
        self.env = os.environ.copy()
        self.env.pop('MLD_TEST_BARRIER', None)

    def produce(self, rows, name='release', cap=SHARD_FILE_LIMIT, stream=None):
        directory = self.root / name
        source = stream if stream is not None else io.BytesIO(oracle_raw(rows))
        report = produce_release(source, directory, cap=cap)
        catalog = load_catalog((directory / 'catalog.mlc').read_bytes())
        return directory, report, catalog

    def cli(self, *args, **kwargs):
        return subprocess.run(self.command + list(map(str, args)), cwd=ROOT,
                              env=self.env, capture_output=True, timeout=20, **kwargs)


class ProductionAndRecoveryTests(ShardReleaseTestBase):
    def test_empty_vocabulary_is_a_zero_shard_release(self):
        directory, report, catalog = self.produce([], name='empty')
        self.assertEqual(report['shards'], [])
        self.assertEqual(catalog.entries, ())
        self.assertEqual(catalog.total_words, 0)
        self.assertEqual((directory / 'shards').is_dir(), True)
        view = ReleaseView(catalog, DirectoryShardOpener(directory))
        outcome = view.lookup(b'anything')
        self.assertEqual((outcome.status, outcome.shard), ('absent', None))
        with self.assertRaisesRegex(LexiconError, 'index'):
            view.select(0)
        verified = verify_release(catalog, DirectoryShardOpener(directory))
        self.assertEqual(verified['mlr'], b'MLR1')
        # The standalone stdlib parser reads the same catalog.
        parsed = catalog_tool.parse_catalog((directory / 'catalog.mlc').read_bytes())
        self.assertEqual((parsed['total_words'], parsed['shard_count']), (0, 0))

    def test_special_byte_values_zero_and_max_payload_survive(self):
        directory, _report, catalog = self.produce(SPECIAL_ROWS, name='special')
        self.assertEqual(len(catalog.entries), 1)
        recovered = verify_release(catalog, DirectoryShardOpener(directory))
        self.assertEqual(recovered['rows'], SPECIAL_ROWS)
        self.assertEqual(recovered['mlr'], oracle_raw(SPECIAL_ROWS))
        view = ReleaseView(catalog, DirectoryShardOpener(directory))
        for index, (word, payload) in enumerate(SPECIAL_ROWS):
            meter = FetchMeter()
            outcome = view.lookup(word, meter)
            self.assertEqual(outcome.status, 'found')
            self.assertEqual(outcome.payload, payload)
            selected = view.select(index, meter)
            self.assertEqual((selected.word, selected.payload), (word, payload))
            self.assertLessEqual(meter.max_request, SHARD_READ_MAX)
            self.assertLessEqual(meter.bytes_read, SHARD_FETCH_LIMIT)

    def test_forced_multi_shard_boundaries_and_global_indices(self):
        segments = plan_segments(MULTI_ROWS, MULTI_CAP)
        self.assertGreaterEqual(len(segments), 3)
        self.assertTrue(all(len(pack) <= MULTI_CAP for _s, _e, pack in segments))
        directory, report, catalog = self.produce(MULTI_ROWS, name='multi', cap=MULTI_CAP)
        self.assertEqual(len(catalog.entries), len(segments))
        self.assertTrue(all(entry.length <= MULTI_CAP for entry in catalog.entries))

        recovered = verify_release(catalog, DirectoryShardOpener(directory))
        self.assertEqual(recovered['rows'], MULTI_ROWS)
        self.assertEqual(recovered['mlr'], oracle_raw(MULTI_ROWS))

        view = ReleaseView(catalog, DirectoryShardOpener(directory))
        boundary_indices = {0, len(MULTI_ROWS) - 1}
        for entry in catalog.entries:
            boundary_indices.add(entry.start)
            if entry.start:
                boundary_indices.add(entry.start - 1)
        for index in sorted(boundary_indices):
            outcome = view.select(index)
            self.assertEqual(outcome.status, 'found', (index, outcome))
            self.assertEqual((outcome.word, outcome.payload), MULTI_ROWS[index])
        for entry in catalog.entries:
            word, payload = MULTI_ROWS[entry.start]
            outcome = view.lookup(word)
            self.assertEqual((outcome.status, outcome.payload, outcome.shard),
                             ('found', payload, entry.shard_id))

        # Every delivered shard is independently accepted by the existing
        # PackLoader (the core of `verify`) and decodes to its segment MLR1.
        for entry in catalog.entries:
            blob = (directory / 'shards' / entry.name).read_bytes()
            graph = PackLoader().read(io.BytesIO(blob))
            self.assertEqual(graph.count, entry.count)
            restored = io.BytesIO()
            graph.restore(restored.write)
            rows = list(parse_mlr1(restored.getvalue()))
            start = entry.start
            self.assertEqual(rows, MULTI_ROWS[start:start + entry.count])

    def test_catalog_only_miss_and_index_oob_open_nothing(self):
        directory, _report, catalog = self.produce(MULTI_ROWS, name='route', cap=MULTI_CAP)

        class Counting(DirectoryShardOpener):
            def __init__(self, root):
                super().__init__(root)
                self.opens = 0

            def __call__(self, entry):
                self.opens += 1
                return super().__call__(entry)

        opener = Counting(directory)
        view = ReleaseView(catalog, opener)
        smaller = MULTI_ROWS[0][0][:-1]
        outcome = view.lookup(smaller)
        self.assertEqual((outcome.status, outcome.shard), ('absent', None))
        self.assertEqual(opener.opens, 0)
        with self.assertRaisesRegex(LexiconError, 'index'):
            view.select(len(MULTI_ROWS))
        self.assertEqual(opener.opens, 0)


class CatalogValidationTests(ShardReleaseTestBase):
    def _catalog_bytes(self, rows=MULTI_ROWS, cap=MULTI_CAP):
        directory, _report, catalog = self.produce(rows, name='cat', cap=cap)
        return directory / 'catalog.mlc', catalog

    def test_truncated_trailing_and_bad_hashes_rejected(self):
        path, catalog = self._catalog_bytes()
        data = path.read_bytes()
        for broken, category in (
            (data[:-1], 'catalog-truncated'),
            (data[:20], 'catalog-truncated'),
            (data + b'x', 'catalog-trailing'),
        ):
            with self.assertRaises(CatalogError) as failure:
                load_catalog(broken)
            self.assertEqual(failure.exception.category, category)
        crc_broken = bytearray(data)
        crc_broken[-36] ^= 0xFF
        with self.assertRaisesRegex(CatalogError, 'catalog-crc'):
            load_catalog(bytes(crc_broken))
        sha_broken = bytearray(data)
        sha_broken[-1] ^= 0xFF
        with self.assertRaisesRegex(CatalogError, 'catalog-sha256'):
            load_catalog(bytes(sha_broken))
        # The independent parser rejects the same bytes.
        with self.assertRaises(catalog_tool.CatalogFormatError):
            catalog_tool.parse_catalog(data[:-1])

    def test_overlap_gap_and_bad_counts_rejected(self):
        _path, catalog = self._catalog_bytes()
        entries = catalog.entries
        first = entries[0]
        second = entries[1]
        good_crc_then_semantics = None

        def catalog_with(entries, total):
            return __import__('minimal_lexicon_dag.release', fromlist=['build_catalog']).build_catalog(
                total, catalog.source_length, catalog.source_sha256, entries)

        # Gap / bad start: second segment does not continue where the first ended.
        bad_start = CatalogEntry(
            second.shard_id, second.name, second.length, second.sha256,
            start=first.start + first.count + 1, count=second.count,
            first=second.first, last=second.last, segment_sha256=second.segment_sha256)
        with self.assertRaisesRegex(CatalogError, 'catalog-segment'):
            load_catalog(catalog_with((first, bad_start), first.count + bad_start.count))

        # Overlapping boundary words despite contiguous counts.
        overlap = CatalogEntry(
            second.shard_id, second.name, second.length, second.sha256,
            start=first.count, count=second.count,
            first=first.last, last=second.last, segment_sha256=second.segment_sha256)
        with self.assertRaisesRegex(CatalogError, 'catalog-overlap'):
            load_catalog(catalog_with((first, overlap), first.count + overlap.count))

        # Declared total does not match the partition.
        with self.assertRaisesRegex(CatalogError, 'catalog-count'):
            load_catalog(catalog_with(entries, catalog.total_words + 1))

        # A shard length above the hard file cap is rejected structurally.
        too_big = CatalogEntry(
            first.shard_id, first.name, SHARD_FILE_LIMIT + 1, first.sha256,
            first.start, first.count, first.first, first.last, first.segment_sha256)
        with self.assertRaisesRegex(CatalogError, 'catalog-length'):
            load_catalog(catalog_with((too_big,), first.count))

    def test_unsafe_names_rejected(self):
        with self.assertRaises(LexiconError):
            from minimal_lexicon_dag.release import build_catalog
            entry = CatalogEntry(0, '../escape.mld', 10, b'\x00' * 32, 0, 1,
                                 b'a', b'b', b'\x00' * 32)
            build_catalog(1, 4, hashlib.sha256(b'MLR1').digest(), (entry,))


class PartialAvailabilityTests(ShardReleaseTestBase):
    def _multi_release(self):
        return self.produce(MULTI_ROWS, name='outage', cap=MULTI_CAP)

    def test_corruption_classes_all_unavailable_and_other_shard_serves(self):
        directory, _report, catalog = self._multi_release()
        a, b = catalog.entries[0], catalog.entries[1]
        path_a = directory / 'shards' / a.name
        good_a = path_a.read_bytes()
        good_b = (directory / 'shards' / b.name).read_bytes()
        word_a = MULTI_ROWS[a.start][0]
        word_b = MULTI_ROWS[b.start][0]

        cases = [
            ('flip', StaticShardOpener({a.shard_id: bytes(bytearray(good_a)[:-1] +
                 bytes([good_a[-1] ^ 0xFF]))})),
            ('truncated', StaticShardOpener({a.shard_id: good_a[:len(good_a) // 2]})),
            ('tail', StaticShardOpener({a.shard_id: good_a + b'garbage'})),
            ('missing', StaticShardOpener(errors={a.shard_id: FileNotFoundError()})),
            ('replaced', StaticShardOpener({a.shard_id: good_b})),
        ]
        for case, opener in cases:
            with self.subTest(case=case):
                view = ReleaseView(catalog, opener)
                outcome = view.lookup(word_a)
                self.assertEqual(outcome.status, 'unavailable')
                self.assertTrue(outcome.reason.startswith('shard-'), outcome)
                select_outcome = view.select(a.start)
                self.assertEqual(select_outcome.status, 'unavailable')

        # The untouched second shard keeps answering with the same catalog.
        view = ReleaseView(catalog, DirectoryShardOpener(directory))
        self.assertEqual(view.lookup(word_b).payload, MULTI_ROWS[b.start][1])

        # Re-checksummed outer-valid MLD1 with illegal graph semantics.
        malformed = oracle_pack([bytes.fromhex('01010007'),
                                 b'\x00\x02\x02\x01\x00\x00\x00'], 2)
        bad_entry = CatalogEntry(0, 'bad.mld', len(malformed),
                                 hashlib.sha256(malformed).digest(), 0, 2,
                                 b'a', b'z', b'\x00' * 32)
        bad_catalog = Catalog(2, 0, b'\x00' * 32, (bad_entry,), '')
        bad_view = ReleaseView(bad_catalog, StaticShardOpener({0: malformed}))
        outcome = bad_view.lookup(b'a')
        self.assertEqual(outcome.status, 'unavailable')
        self.assertTrue((outcome.reason or '').startswith('shard-'), outcome.reason)

    def test_outage_repair_retry_keeps_other_results(self):
        directory, _report, catalog = self._multi_release()
        view = ReleaseView(catalog, DirectoryShardOpener(directory))
        a, b, c = catalog.entries[0], catalog.entries[1], catalog.entries[-1]
        word_a, pay_a = MULTI_ROWS[a.start]
        word_b, pay_b = MULTI_ROWS[b.start]
        word_c, pay_c = MULTI_ROWS[c.start]
        path_a = directory / 'shards' / a.name
        path_c = directory / 'shards' / c.name
        good_a = path_a.read_bytes()
        good_c = path_c.read_bytes()

        self.assertEqual(view.lookup(word_a).payload, pay_a)
        self.assertEqual(view.lookup(word_b).payload, pay_b)
        self.assertEqual(view.lookup(word_c).payload, pay_c)

        # Bad A -> unavailable; B still served; C disappears -> unavailable.
        mutated = bytearray(good_a)
        mutated[len(mutated) // 2] ^= 0xFF
        path_a.write_bytes(bytes(mutated))
        bad = view.lookup(word_a)
        self.assertEqual(bad.status, 'unavailable')
        self.assertEqual(view.lookup(word_b).payload, pay_b)
        gone = path_c.with_name(c.name + '.gone')
        path_c.rename(gone)
        try:
            missing = view.lookup(word_c)
            self.assertEqual((missing.status, missing.reason), ('unavailable', 'shard-missing'))
        finally:
            gone.rename(path_c)
            self.assertEqual(path_c.read_bytes(), good_c)

        # Restore A and retry the original request; everything is stable.
        path_a.write_bytes(good_a)
        retry = view.lookup(word_a)
        self.assertEqual((retry.status, retry.payload), ('found', pay_a))
        self.assertEqual(view.select(a.start).word, word_a)
        self.assertEqual(view.lookup(word_b).payload, pay_b)
        self.assertEqual(view.lookup(word_c).payload, pay_c)

    def test_fetch_budget_and_one_byte_tail_probe(self):
        entry = CatalogEntry(0, 'x.mld', SHARD_FILE_LIMIT, b'\x00' * 32, 0, 1,
                             b'a', b'b', b'\x00' * 32)
        meter = FetchMeter()
        with self.assertRaisesRegex(ShardUnavailable, 'shard-oversize'):
            fetch_shard_bytes(io.BytesIO(b'x' * (SHARD_FILE_LIMIT + 1)), entry, meter)
        self.assertEqual(meter.bytes_read, SHARD_FETCH_LIMIT)
        self.assertLessEqual(meter.max_request, SHARD_READ_MAX)
        self.assertEqual(meter.request_sizes[-1], 1)
        self.assertEqual(meter.request_sizes[:2], [SHARD_READ_MAX, SHARD_READ_MAX])


class ProductionSafetyAndDeterminismTests(ShardReleaseTestBase):
    def test_truncated_source_preserves_existing_release(self):
        directory, _report, catalog = self.produce(MULTI_ROWS, name='keep', cap=MULTI_CAP)
        catalog_before = (directory / 'catalog.mlc').read_bytes()
        shards_before = {p.name: p.read_bytes()
                         for p in (directory / 'shards').iterdir() if p.is_file()}
        truncated = oracle_raw(MULTI_ROWS)[:-7]
        with self.assertRaises(LexiconError):
            produce_release(io.BytesIO(truncated), directory, cap=MULTI_CAP)
        self.assertEqual((directory / 'catalog.mlc').read_bytes(), catalog_before)
        for name, blob in shards_before.items():
            self.assertEqual((directory / 'shards' / name).read_bytes(), blob)
        # The old release is still fully queryable with the same catalog.
        view = ReleaseView(catalog, DirectoryShardOpener(directory))
        self.assertEqual(view.lookup(MULTI_ROWS[0][0]).payload, MULTI_ROWS[0][1])

    def test_shard_write_failure_keeps_existing_catalog(self):
        directory, _report, catalog = self.produce(MULTI_ROWS, name='keep2', cap=MULTI_CAP)
        catalog_before = (directory / 'catalog.mlc').read_bytes()
        with patch('minimal_lexicon_dag.release._atomic_write', side_effect=OSError('disk')):
            with self.assertRaises(OSError):
                produce_release(io.BytesIO(oracle_raw(SPECIAL_ROWS)), directory,
                                cap=SHARD_FILE_LIMIT)
        self.assertEqual((directory / 'catalog.mlc').read_bytes(), catalog_before)
        view = ReleaseView(catalog, DirectoryShardOpener(directory))
        self.assertEqual(view.lookup(MULTI_ROWS[0][0]).payload, MULTI_ROWS[0][1])

    def test_artifacts_independent_of_read_chunking(self):
        class CapStream:
            def __init__(self, data, cap):
                self.data = data
                self.pos = 0
                self.cap = cap

            def read(self, size=-1):
                if size is None or size < 0:
                    size = len(self.data) - self.pos
                size = min(size, self.cap)
                chunk = self.data[self.pos:self.pos + size]
                self.pos += len(chunk)
                return chunk

        data = oracle_raw(MULTI_ROWS)
        one, _, cat_one = self.produce(MULTI_ROWS, name='chunk1', cap=MULTI_CAP,
                                        stream=CapStream(data, 1))
        big, _, cat_big = self.produce(MULTI_ROWS, name='chunk64', cap=MULTI_CAP,
                                       stream=CapStream(data, 65536))
        self.assertEqual((one / 'catalog.mlc').read_bytes(), (big / 'catalog.mlc').read_bytes())
        names_one = sorted(p.name for p in (one / 'shards').iterdir())
        names_big = sorted(p.name for p in (big / 'shards').iterdir())
        self.assertEqual(names_one, names_big)
        for name in names_one:
            self.assertEqual((one / 'shards' / name).read_bytes(),
                             (big / 'shards' / name).read_bytes())
        self.assertEqual(cat_one.entries, cat_big.entries)

    def test_cli_release_workflow_and_corrupt_exit_code(self):
        source = self.root / 'words.mlr'
        source.write_bytes(oracle_raw(MULTI_ROWS[:12]))
        release = self.root / 'cli-rel'

        produced = self.cli('release-produce', source, '-o', release)
        self.assertEqual(produced.returncode, 0, produced.stderr)
        report = json.loads(produced.stdout)
        self.assertEqual(report['total_words'], 12)
        self.assertGreaterEqual(len(report['shards']), 1)
        catalog = release / 'catalog.mlc'

        info = self.cli('release-info', catalog)
        self.assertEqual(info.returncode, 0, info.stderr)
        self.assertEqual(json.loads(info.stdout)['total_words'], 12)

        word_hex = MULTI_ROWS[0][0].hex()
        lookup = self.cli('release-lookup', catalog, word_hex)
        self.assertEqual(lookup.returncode, 0, lookup.stderr)
        payload = json.loads(lookup.stdout)
        self.assertEqual(payload['status'], 'found')
        self.assertEqual(payload['payload'], MULTI_ROWS[0][1])
        self.assertLessEqual(payload['max_read_request'], SHARD_READ_MAX)

        absent = self.cli('release-lookup', catalog, 'deadbeef')
        self.assertEqual(absent.returncode, 0, absent.stderr)
        self.assertEqual(json.loads(absent.stdout)['status'], 'absent')

        selected = self.cli('release-select', catalog, 11)
        self.assertEqual(selected.returncode, 0, selected.stderr)
        row = json.loads(selected.stdout)
        self.assertEqual(row['word'], MULTI_ROWS[11][0].hex())
        self.assertEqual(row['payload'], MULTI_ROWS[11][1])

        verified = self.cli('release-verify', catalog)
        self.assertEqual(verified.returncode, 0, verified.stderr)
        self.assertTrue(json.loads(verified.stdout)['verified'])

        # The existing verify/decode commands accept a delivered shard alone.
        shard_name = report['shards'][0]['name']
        shard_path = release / 'shards' / shard_name
        verify = self.cli('verify', shard_path)
        self.assertEqual(verify.returncode, 0, verify.stderr)
        decoded = self.root / 'shard.mlr'
        decode = self.cli('decode', shard_path, '-o', decoded)
        self.assertEqual(decode.returncode, 0, decode.stderr)
        self.assertTrue(decoded.read_bytes().startswith(b'MLR1'))

        tool = subprocess.run([sys.executable, '-B', str(ROOT / 'tools' / 'catalog_tool.py'),
                               'dump', catalog], capture_output=True, timeout=10)
        self.assertEqual(tool.returncode, 0, tool.stderr)
        self.assertEqual(json.loads(tool.stdout)['shard_count'], len(report['shards']))

        # Corrupt one shard -> tri-state unavailable with the dedicated exit code.
        shard = bytearray(shard_path.read_bytes())
        shard[min(40, len(shard) - 1)] ^= 0xFF
        shard_path.write_bytes(bytes(shard))
        bad = self.cli('release-lookup', catalog, word_hex)
        self.assertEqual(bad.returncode, 4, bad.stdout + bad.stderr)
        body = json.loads(bad.stdout)
        self.assertEqual(body['status'], 'unavailable')
        self.assertTrue(body['error'].startswith('shard-'))

        bad_catalog = self.cli('release-info', self.root / 'missing.mlc')
        self.assertEqual(bad_catalog.returncode, 1)
        self.assertEqual(json.loads(bad_catalog.stderr)['error'], 'io')


if __name__ == '__main__':
    unittest.main()
