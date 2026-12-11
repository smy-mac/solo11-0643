"""Offline regressions for the low-memory publication handoff.

Covers the seed-861307 ``low-reuse`` workload, byte-identical frozen MLD1
and byte-exact MLR1 recovery, the mandated bad vectors with split-invariant
first-error category/offset, readback vocabulary-change rejection, target
preservation on every failure class, single-stage disk discipline and the
tracemalloc peak budget of the compact publication engines.
"""
import hashlib
import io
import json
import os
from pathlib import Path
import random
import shutil
import subprocess
import sys
import tempfile
import tracemalloc
import unittest
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(Path(__file__).resolve().parent))

from minimal_lexicon_dag import PackLoader, RawBuilder, LexiconError
from minimal_lexicon_dag.compact import CompactMlrVerify, CompactPackReader, CompactRawReader
from minimal_lexicon_dag.files import HashSink, publish

from oracle import (GOLDEN, LOW_REUSE_MLD_BYTES, LOW_REUSE_MLD_FILE_SHA256,
                    LOW_REUSE_MLR_BYTES, LOW_REUSE_MLR_SHA256,
                    LOW_REUSE_PACK_TRAILER, low_reuse_rows, low_reuse_mlr,
                    pack, pack_rows, raw)

PYTHON = sys.executable or os.readlink('/proc/self/exe')
U64 = (1 << 64) - 1
BLOCK = 8192


def sha256_bytes(data):
    return hashlib.sha256(data).hexdigest()


def old_encode(records):
    """Reference implementation output for a record set."""
    sink = io.BytesIO()
    graph = RawBuilder(sink.write).read(io.BytesIO(raw(records)))
    return graph, sink.getvalue()


def run_diagnostic(cls, data, block):
    try:
        cls().read(io.BytesIO(data), block)
        return ('ok', None, None)
    except LexiconError as exc:
        return ('err', exc.category, exc.offset)


def encoded_node(count, target, branches=1):
    def number(value):
        chunks = []
        while value >= 128:
            chunks.append((value % 128) + 128)
            value //= 128
        return bytes(chunks + [value])
    return b'\0' + number(count) + bytes([branches]) + (b'\1' + number(target)) * branches


# The rechecksummed-but-still-illegal graph reference vectors from the repo.
LEAF = bytes.fromhex('01010007')
GRAPH_FIXTURES = [
    ([b'\1\1\0\x80', b'\0\1\1\1\0'], 1, 'state-boundary'),
    ([b'\1\1\0\x87\0', b'\0\1\1\1\0'], 1, 'integer-canonical'),
    ([b'\1\1\0' + b'\xff' * 10, b'\0\1\1\1\0'], 1, 'integer-range'),
    ([LEAF, b'\0\2\2\1\0\0\0'], 2, 'label-order'),
    ([LEAF, b'\0\1\1\x81\2\0'], 1, 'integer-range'),
    ([LEAF, b'\0\1\1\1\1'], 1, 'integer-range'),
    ([LEAF, b'\0\1\1\1\2'], 1, 'integer-range'),
    ([LEAF, b'\0\2\1\1\0'], 1, 'word-count'),
    ([LEAF, LEAF[:-1] + b'\10', b'\0\1\1\1\0'], 1, 'unreachable'),
    ([LEAF, LEAF, b'\0\2\2\1\0\1\1'], 2, 'equivalent-state'),
    ([LEAF, LEAF[:-1] + b'\10', b'\0\2\2\1\1\1\0'], 2, 'postorder'),
    ([LEAF] + [encoded_node(1, i) for i in range(257)], 257, 'expansion-budget'),
]
_expansion = [LEAF] + [encoded_node(2 ** (i + 1), i, 2) for i in range(16)]
_expansion += [encoded_node(65536, i) for i in range(16, 130)]
GRAPH_FIXTURES.append((_expansion, 146, 'expansion-budget'))


class SeedHandoffTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.dir = Path(self.tmp.name)
        self.mlr = low_reuse_mlr()
        self.mlr_path = self.dir / 'low-reuse.mlr'
        self.mld_path = self.dir / 'low-reuse.mld'
        self.restored_path = self.dir / 'restored.mlr'
        self.mlr_path.write_bytes(self.mlr)

    def test_seed_fixture_matches_benchmark_sizes_and_digests(self):
        self.assertEqual(len(self.mlr), LOW_REUSE_MLR_BYTES)
        self.assertEqual(sha256_bytes(self.mlr), LOW_REUSE_MLR_SHA256)
        rows = low_reuse_rows()
        self.assertEqual(len(rows), 2048)
        self.assertEqual([w for w, _ in rows], sorted(w for w, _ in rows))

    def test_encode_publish_is_byte_identical_to_frozen_mld(self):
        with self.mlr_path.open('rb') as source:
            receipt = publish('encode', source, self.mld_path, BLOCK)
        packed = self.mld_path.read_bytes()
        self.assertEqual(len(packed), LOW_REUSE_MLD_BYTES)
        self.assertEqual(sha256_bytes(packed), LOW_REUSE_MLD_FILE_SHA256)
        self.assertEqual(packed[-32:].hex(), LOW_REUSE_PACK_TRAILER)
        self.assertEqual(receipt, {
            'words': 2048, 'states': 35938, 'edges': 35937, 'word_bytes': 37757,
            'pack_sha256': LOW_REUSE_PACK_TRAILER, 'output_sha256': LOW_REUSE_PACK_TRAILER})
        # Independent permissive interpreter agrees with the seed vocabulary.
        self.assertEqual(pack_rows(packed), low_reuse_rows())

    def test_decode_publish_restores_original_mlr_byte_for_byte(self):
        with self.mlr_path.open('rb') as source:
            publish('encode', source, self.mld_path, BLOCK)
        with self.mld_path.open('rb') as packed:
            receipt = publish('decode', packed, self.restored_path, BLOCK)
        restored = self.restored_path.read_bytes()
        self.assertEqual(restored, self.mlr)
        self.assertEqual(sha256_bytes(restored), LOW_REUSE_MLR_SHA256)
        self.assertEqual(receipt['words'], 2048)
        self.assertEqual(receipt['states'], 35938)
        self.assertEqual(receipt['edges'], 35937)
        self.assertEqual(receipt['pack_sha256'], LOW_REUSE_PACK_TRAILER)
        self.assertEqual(receipt['output_sha256'], LOW_REUSE_MLR_SHA256)

    def test_reopened_artifact_queries_match_independent_oracle(self):
        with self.mlr_path.open('rb') as source:
            publish('encode', source, self.mld_path, BLOCK)
        rows = low_reuse_rows()
        values = dict(rows)
        with self.mld_path.open('rb') as packed:
            graph = PackLoader().read(packed, BLOCK)
        rng = random.Random(861308)
        for _ in range(64):
            word = rows[rng.randrange(len(rows))][0]
            self.assertEqual(graph.lookup(word), values[word])
            prefix = word[:rng.randrange(len(word) + 1)]
            expected = [row for row in rows if row[0].startswith(prefix)][:8]
            records, more = graph.prefix(prefix, 8)
            self.assertEqual(records, expected)
            self.assertEqual(more, len([row for row in rows if row[0].startswith(prefix)]) > 8)
        for index in (0, 1, 2047, 1024):
            self.assertEqual(graph.select(index), rows[index])
        self.assertEqual(graph.count, 2048)

    def test_cli_verify_lookup_prefix_select_on_published_seed(self):
        with self.mlr_path.open('rb') as source:
            publish('encode', source, self.mld_path, BLOCK)
        env = os.environ.copy()
        command = [PYTHON, '-B', '-m', 'minimal_lexicon_dag']

        def cli(*args, input_bytes=None):
            return subprocess.run(command + list(map(str, args)), cwd=ROOT, env=env,
                                  input=input_bytes, capture_output=True, timeout=30)

        result = cli('verify', self.mld_path)
        self.assertEqual(result.returncode, 0, result.stderr)
        verify = json.loads(result.stdout)
        self.assertEqual((verify['words'], verify['states'], verify['edges']), (2048, 35938, 35937))
        result = cli('lookup', self.mld_path, low_reuse_rows()[0][0].hex())
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(json.loads(result.stdout),
                         {'found': True, 'payload': low_reuse_rows()[0][1]})
        result = cli('prefix', self.mld_path, '', '--limit', 1)
        self.assertEqual(result.returncode, 0, result.stderr)
        payload = json.loads(result.stdout)
        self.assertEqual(len(payload['records']), 1)
        self.assertTrue(payload['more'])
        result = cli('select', self.mld_path, 2047)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(json.loads(result.stdout),
                         {'word': low_reuse_rows()[-1][0].hex(),
                          'payload': low_reuse_rows()[-1][1]})


class EdgeCaseCorpusTests(unittest.TestCase):
    """Shared suffixes, word-is-prefix, zero and max payload, empty and v1 max."""

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.dir = Path(self.tmp.name)

    def publish_roundtrip(self, records, tag, select_all=True):
        mlr = raw(records)
        source = self.dir / f'{tag}.mlr'
        mld = self.dir / f'{tag}.mld'
        restored = self.dir / f'{tag}.restored.mlr'
        source.write_bytes(mlr)
        _, expected_pack = old_encode(records)
        with source.open('rb') as stream:
            receipt = publish('encode', stream, mld, BLOCK)
        actual_pack = mld.read_bytes()
        self.assertEqual(actual_pack, expected_pack, f'{tag}: MLD1 not byte-identical')
        self.assertEqual(actual_pack[-32:].hex(), receipt['pack_sha256'])
        # The artifact reopens through the unchanged reference loader and answers.
        with mld.open('rb') as packed:
            graph = PackLoader().read(packed, BLOCK)
        self.assertEqual(len(graph.states), receipt['states'])
        for word, payload in records:
            self.assertEqual(graph.lookup(word), payload, f'{tag} lookup {word!r}')
        if select_all:
            indices = range(len(records))
        else:
            indices = sorted(set([0, 1, 255, 256, 257, len(records) - 2, len(records) - 1]))
        for index in indices:
            self.assertEqual(graph.select(index), records[index], f'{tag} select {index}')
        for key in (b'', records[0][0][:1] if records else b'', b'\xff', b'absent'):
            rows = [row for row in records if row[0].startswith(key)]
            got, more = graph.prefix(key, 1024)
            self.assertEqual(got, rows[:1024])
            self.assertEqual(more, len(rows) > 1024)
        with mld.open('rb') as packed:
            decode_receipt = publish('decode', packed, restored, BLOCK)
        self.assertEqual(restored.read_bytes(), mlr, f'{tag}: MLR1 restore mismatch')
        self.assertEqual(decode_receipt['output_sha256'], sha256_bytes(mlr))
        return receipt

    def test_empty_vocabulary(self):
        self.publish_roundtrip([], 'empty')

    def test_golden_shared_suffix(self):
        self.publish_roundtrip([(b'ab', 7), (b'cb', 7)], 'shared-suffix')

    def test_word_is_own_prefix_zero_and_max_payload(self):
        records = [(b'a', 0), (b'ab', 1), (b'abc', U64), (b'abcd', 0)]
        self.publish_roundtrip(records, 'prefix-chain')

    def test_zero_and_u64_payloads_with_long_word(self):
        records = [(b'\x00', 0), (b'\x00\xff', U64), (b'\xff' * 256, 1)]
        self.publish_roundtrip(records, 'payload-extremes')

    def test_large_shared_suffix_family(self):
        records = [(bytes([lead]) + b'/suffix/' + bytes([tail]), tail)
                   for lead in range(64) for tail in range(32)]
        self.publish_roundtrip(records, 'shared-family')

    def test_exactly_65536_words_v1_limit(self):
        records = [(bytes([lo, hi]), lo + hi * 256)
                   for lo in range(256) for hi in range(256)]
        self.assertEqual(len(records), 65536)
        words = [w for w, _ in records]
        self.assertEqual(words, sorted(words))
        receipt = self.publish_roundtrip(records, 'max-words', select_all=False)
        self.assertEqual(receipt['words'], 65536)
        self.assertLessEqual(receipt['states'], 131072)
        self.assertLessEqual(receipt['edges'], 262144)


class DiagnosticParityTests(unittest.TestCase):
    """Compact engines must reproduce category + zero-based offset exactly."""

    def assertSameDiagnostic(self, data, kind, blocks=(2, 7, 64, BLOCK)):
        old_cls = PackLoader if kind == 'mld' else RawBuilder
        new_cls = CompactPackReader if kind == 'mld' else CompactRawReader
        for block in blocks:
            old = run_diagnostic(old_cls, data, block)
            new = run_diagnostic(new_cls, data, block)
            self.assertEqual(new, old, f'kind={kind} len={len(data)} block={block} '
                                      f'old={old} new={new}')

    def test_every_golden_prefix_is_split_invariant(self):
        for end in range(len(GOLDEN) + 1):
            self.assertSameDiagnostic(GOLDEN[:end], 'mld', blocks=(1, 7, 64, 8192))
        gold_raw = raw([(b'ab', 7), (b'cb', 7)])
        for end in range(len(gold_raw) + 1):
            self.assertSameDiagnostic(gold_raw[:end], 'mlr', blocks=(1, 7, 64, 8192))

    def test_named_bad_vectors(self):
        mlr = low_reuse_mlr()
        mld = self._frozen_mld()
        # Last-record payload truncation of MLR1.
        for cut in (1, 3, 5, 8):
            data = mlr[:len(mlr) - cut]
            self.assertSameDiagnostic(data, 'mlr')
            self.assertEqual(run_diagnostic(CompactRawReader, data, BLOCK),
                             ('err', 'truncated', len(data)))
        # MLD1 missing one tail summary byte.
        short = mld[:-1]
        self.assertSameDiagnostic(short, 'mld')
        self.assertEqual(run_diagnostic(CompactPackReader, short, BLOCK),
                         ('err', 'truncated', len(short)))
        # MLD1 with trailing bytes.
        tail = mld + b'x'
        self.assertSameDiagnostic(tail, 'mld')
        self.assertEqual(run_diagnostic(CompactPackReader, tail, BLOCK),
                         ('err', 'trailing', len(mld)))

    def test_mlr_readback_verifier_parity(self):
        gold_raw = raw([(b'ab', 7), (b'cb', 7)])
        for end in range(len(gold_raw) + 1):
            for block in (1, 7, BLOCK):
                self.assertEqual(run_diagnostic(CompactMlrVerify, gold_raw[:end], block),
                                 run_diagnostic(RawBuilder, gold_raw[:end], block))
        mlr = low_reuse_mlr()
        for cut in (1, 3, 5, 8):
            data = mlr[:len(mlr) - cut]
            for block in (7, 64, BLOCK):
                self.assertEqual(run_diagnostic(CompactMlrVerify, data, block),
                                 run_diagnostic(RawBuilder, data, block))

    def test_rechecksummed_graph_reference_vectors(self):
        for states, edges, category in GRAPH_FIXTURES:
            data = pack(states, edges)
            for block in (1, 2, 7, 64, BLOCK):
                old = run_diagnostic(PackLoader, data, block)
                new = run_diagnostic(CompactPackReader, data, block)
                self.assertEqual(new, old, f'fixture {category} block {block}: {old} vs {new}')
            self.assertEqual(run_diagnostic(CompactPackReader, data, BLOCK)[1], category)

    def test_random_mutations_keep_parity(self):
        rng = random.Random(20261211)
        mld = self._frozen_mld()
        mlr = low_reuse_mlr()
        for base, kind in ((GOLDEN, 'mld'), (mld, 'mld'), (mlr, 'mlr')):
            for _ in range(15):
                data = bytearray(base)
                pos = rng.randrange(len(data))
                data[pos] ^= 1 << rng.randrange(8)
                self.assertSameDiagnostic(bytes(data), kind, blocks=(64, BLOCK))

    def test_arbitrary_feed_splits(self):
        rng = random.Random(424242)
        mlr = low_reuse_mlr()
        mld = self._frozen_mld()
        vectors = [('mlr', mlr[:-5]), ('mld', mld[:-1]), ('mld', mld + b'z'),
                  ('mld', pack(GRAPH_FIXTURES[10][0], GRAPH_FIXTURES[10][1]))]
        for kind, data in vectors:
            old_cls = PackLoader if kind == 'mld' else RawBuilder
            new_cls = CompactPackReader if kind == 'mld' else CompactRawReader
            for _ in range(6):
                cuts = sorted(rng.sample(range(1, len(data)), rng.randrange(1, 6)))
                boundaries = [0] + cuts + [len(data)]
                chunks = [data[boundaries[i]:boundaries[i + 1]]
                          for i in range(len(boundaries) - 1)]
                results = []
                for cls in (old_cls, new_cls):
                    reader = cls()
                    try:
                        for chunk in chunks:
                            reader.feed(chunk)
                        reader.finish()
                        results.append(('ok',))
                    except LexiconError as exc:
                        results.append(('err', exc.category, exc.offset))
                self.assertEqual(results[0], results[1], f'{kind} cuts={cuts}')

    @staticmethod
    def _frozen_mld():
        # The compact encoder is byte-identical to the frozen artifact, so the
        # seed encode itself supplies the reference MLD1 without a binary fixture.
        sink = io.BytesIO()
        RawBuilder(sink.write).read(io.BytesIO(low_reuse_mlr()), BLOCK)
        return sink.getvalue()


class PublicationSafetyTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.dir = Path(self.tmp.name)
        self.source = self.dir / 'source.mlr'
        self.target = self.dir / 'target'
        self.old_target = b'old target bytes \x00\x01\x02' * 8
        self.target.write_bytes(self.old_target)
        self.source.write_bytes(raw([(b'ab', 7), (b'cb', 7)]))

    def stage_files(self):
        return list(self.dir.glob('.mld-*.stage'))

    def test_bad_input_preserves_old_target_and_cleans_stage(self):
        bad_mld = self.dir / 'bad.mld'
        bad_mld.write_bytes(GOLDEN[:-1])
        with bad_mld.open('rb') as source:
            with self.assertRaises(LexiconError) as failure:
                publish('decode', source, self.target, BLOCK)
        self.assertEqual(failure.exception.category, 'truncated')
        self.assertEqual(self.target.read_bytes(), self.old_target)
        self.assertEqual(self.stage_files(), [])

        bad_mlr = self.dir / 'bad.mlr'
        good = raw([(b'x', 1)])
        bad_mlr.write_bytes(good[:-3])
        with bad_mlr.open('rb') as source:
            with self.assertRaises(LexiconError) as failure:
                publish('encode', source, self.target, BLOCK)
        self.assertEqual(failure.exception.category, 'truncated')
        self.assertEqual(self.target.read_bytes(), self.old_target)
        self.assertEqual(self.stage_files(), [])

    def test_readback_vocabulary_change_is_rejected(self):
        """A readback digest mismatch (changed words/payloads) must abort."""

        class TamperedHashSink(HashSink):
            calls = 0

            def write(self, data):
                type(self).calls += 1
                if type(self).calls == 2:  # second write is the first record chunk
                    raw = bytes(data)
                    data = raw[:-1] + bytes([raw[-1] ^ 0xFF])
                return super().write(data)

        with patch('minimal_lexicon_dag.files.HashSink', TamperedHashSink):
            with self.source.open('rb') as source:
                with self.assertRaises(LexiconError) as failure:
                    publish('encode', source, self.target, BLOCK)
        self.assertEqual(failure.exception.category, 'stage-verification')
        self.assertEqual(self.target.read_bytes(), self.old_target)
        self.assertEqual(self.stage_files(), [])

    def test_decode_readback_count_digest_mismatch_rejected(self):
        class FakeVerifier:
            offset = 58241

            class input_hash:
                @staticmethod
                def hexdigest():
                    return '0' * 64

            def read(self, source, chunk_size=BLOCK):
                return 12345

        good_mld = self.dir / 'good.mld'
        with self.source.open('rb') as source:
            with good_mld.open('wb') as sink:
                CompactRawReader(sink.write).read(source, BLOCK)
        with patch('minimal_lexicon_dag.files.CompactMlrVerify', FakeVerifier):
            with good_mld.open('rb') as packed:
                with self.assertRaises(LexiconError) as failure:
                    publish('decode', packed, self.target, BLOCK)
        self.assertEqual(failure.exception.category, 'stage-verification')
        self.assertEqual(self.target.read_bytes(), self.old_target)
        self.assertEqual(self.stage_files(), [])

    def test_write_failure_preserves_target(self):
        def boom(*args, **kwargs):
            raise LexiconError('output-io')

        with patch('minimal_lexicon_dag.compact.write_all', boom):
            with self.source.open('rb') as source:
                with self.assertRaises(LexiconError) as failure:
                    publish('encode', source, self.target, BLOCK)
        self.assertEqual(failure.exception.category, 'output-io')
        self.assertEqual(self.target.read_bytes(), self.old_target)
        self.assertEqual(self.stage_files(), [])

    def test_source_change_before_replace_rejects(self):
        def mutate_source():
            with self.source.open('ab') as handle:
                handle.write(b'changed-after-verify')

        with self.source.open('rb') as source:
            with self.assertRaises(LexiconError) as failure:
                publish('encode', source, self.target, BLOCK, before_replace=mutate_source)
        self.assertEqual(failure.exception.category, 'source-changed')
        self.assertEqual(self.target.read_bytes(), self.old_target)
        self.assertEqual(self.stage_files(), [])

    def test_single_stage_at_most_16_mib_at_barrier(self):
        seen = {}

        def inspect_stage():
            stages = self.stage_files()
            seen['count'] = len(stages)
            seen['size'] = stages[0].stat().st_size if stages else 0
            seen['names'] = [p.name for p in stages]

        with self.source.open('rb') as source:
            receipt = publish('encode', source, self.target, BLOCK, before_replace=inspect_stage)
        self.assertEqual(seen['count'], 1)
        self.assertLessEqual(seen['size'], 16 << 20)
        self.assertTrue(seen['names'][0].startswith('.mld-') and seen['names'][0].endswith('.stage'))
        self.assertEqual(self.stage_files(), [])
        self.assertEqual(self.target.read_bytes(), GOLDEN)
        self.assertEqual(receipt['words'], 2)

    def test_corrected_rerun_to_same_target_recovers(self):
        # First a bad decode attempt against the seeded golden MLD truncation.
        good_mld = self.dir / 'good.mld'
        with self.source.open('rb') as source:
            publish('encode', source, good_mld, BLOCK)
        self.target.write_bytes(b'keep-me-until-good-rerun')
        bad = self.dir / 'bad.mld'
        bad.write_bytes(good_mld.read_bytes()[:-1])
        with bad.open('rb') as source:
            with self.assertRaises(LexiconError):
                publish('decode', source, self.target, BLOCK)
        self.assertEqual(self.target.read_bytes(), b'keep-me-until-good-rerun')
        # Corrected rerun to the same target succeeds and the receiver reopens.
        with good_mld.open('rb') as packed:
            receipt = publish('decode', packed, self.target, BLOCK)
        self.assertEqual(self.target.read_bytes(), raw([(b'ab', 7), (b'cb', 7)]))
        with self.target.open('rb') as restored:
            rows = RawBuilder().read(restored, BLOCK).count
        self.assertEqual(rows, 2)
        self.assertEqual(receipt['output_sha256'],
                         sha256_bytes(raw([(b'ab', 7), (b'cb', 7)])))


class MemoryBudgetTests(unittest.TestCase):
    """Tracemalloc peak of publish on the seed low-reuse sample.

    The authoritative gate is the protocol-faithful three-process comparison
    against the frozen baseline (tools/measure_memory.py); this in-suite
    bound guards against regressions back to the multi-graph object path.
    """

    ENCODE_LIMIT = 14 << 20
    DECODE_LIMIT = 16 << 20

    def test_publish_peaks(self):
        work = Path(tempfile.mkdtemp(prefix='mld-reg-mem-'))
        self.addCleanup(shutil.rmtree, work, ignore_errors=True)
        mlr = low_reuse_mlr()
        mlr_path = work / 'low-reuse.mlr'
        mld_path = work / 'low-reuse.mld'
        restored_path = work / 'restored.mlr'
        mlr_path.write_bytes(mlr)
        # All preparation (including the reference frozen MLD via the compact
        # encoder, which is byte-identical) finishes before tracing starts.
        with mlr_path.open('rb') as source:
            publish('encode', source, mld_path, BLOCK)
        self.assertEqual(mld_path.read_bytes()[-32:].hex(), LOW_REUSE_PACK_TRAILER)

        if not tracemalloc.is_tracing():
            tracemalloc.start(1)
        try:
            tracemalloc.reset_peak()
            with mlr_path.open('rb') as source:
                publish('encode', source, work / 'encode-out.mld', BLOCK)
            encode_peak = tracemalloc.get_traced_memory()[1]

            tracemalloc.reset_peak()
            with mld_path.open('rb') as packed:
                publish('decode', packed, restored_path, BLOCK)
            decode_peak = tracemalloc.get_traced_memory()[1]
        finally:
            tracemalloc.stop()
        self.assertEqual((work / 'encode-out.mld').read_bytes(), mld_path.read_bytes())
        self.assertEqual(restored_path.read_bytes(), mlr)
        self.assertLessEqual(encode_peak, self.ENCODE_LIMIT,
                             f'encode peak {encode_peak} > {self.ENCODE_LIMIT}')
        self.assertLessEqual(decode_peak, self.DECODE_LIMIT,
                             f'decode peak {decode_peak} > {self.DECODE_LIMIT}')


if __name__ == '__main__':
    unittest.main()
