"""Offline regressions for the reversed-key production command and suffix query.

Coverage:
* byte-exact ``reverse`` artifacts versus the frozen encoder on the
  independently constructed reversed+sorted word table (empty dictionary,
  zero/max-u64 payloads, every byte value, shared states, a word that is
  exactly another word's suffix, pagination and boundary ``more``);
* :class:`SuffixQuery` reuse, validation, ordering in artifact key order and
  results checked against an independent pure-Python oracle;
* the three 84-byte golden mutations (``truncated``@83, ``trailing``@84,
  ``terminal-flag``@36) through query loading, verify and production source
  loading, including one-byte-at-a-time streams;
* publication conventions for ``reverse``: same-file rejection, non-blocking
  lock contention, pre-replace SIGKILL recovery, directory-sync uncertainty,
  input/result failures preserving the old target and republish giving the
  new dictionary to freshly opened queries while old instances survive;
* the fixed 32,768-word / 8 MiB resource protocol via tools/measure_suffix.py
  (tracemalloc peak <= 6 MiB, 3901/4027 byte fixtures, three query cases).
"""
import hashlib
import io
import json
import os
from pathlib import Path
import selectors
import shutil
import signal
import subprocess
import sys
import tempfile
import unittest
from unittest import mock

ROOT = Path(__file__).resolve().parents[1]
TESTS_DIR = Path(__file__).resolve().parent
for path in (str(ROOT), str(TESTS_DIR)):
    if path not in sys.path:
        sys.path.insert(0, path)

from minimal_lexicon_dag import (  # noqa: E402
    LexiconError,
    PackLoader,
    RawBuilder,
    SuffixQuery,
    encode_reversed,
)
from minimal_lexicon_dag.core import U64  # noqa: E402
from minimal_lexicon_dag.files import publish  # noqa: E402
from oracle import GOLDEN, pack_rows, raw, trie_sizes  # noqa: E402

# Rows encoded by the repository's 84-byte golden artifact (see oracle.GOLDEN).
GOLD_ROWS = [(b'ab', 7), (b'cb', 7)]


def frozen_pack(records):
    """Run the frozen v1 encode path on already-framed logical rows."""
    sink = io.BytesIO()
    RawBuilder(sink.write).read(io.BytesIO(raw(records)))
    return sink.getvalue()


def sorted_rows(rows):
    return sorted(rows, key=lambda record: record[0])


def reversed_table(rows):
    return sorted(((word[::-1], payload) for word, payload in rows),
                  key=lambda record: record[0])


def oracle_suffix(rows, suffix, limit):
    """Independent suffix oracle ordered by the artifact (reversed key)."""
    matches = [(word, payload) for word, payload in rows if word.endswith(suffix)]
    matches.sort(key=lambda record: record[0][::-1])
    return matches[:limit], len(matches) > limit


class SlowByteReader:
    """Source returning exactly one byte per read to force short reads."""

    def __init__(self, data):
        self._data = data
        self._pos = 0

    def read(self, size=-1):
        if self._pos >= len(self._data):
            return b''
        chunk = self._data[self._pos:self._pos + 1]
        self._pos += 1
        return chunk


SPECIAL_TABLE = [
    (b'\x00', 0),
    (b'\x00\xff', U64),
    (b'\xff' * 256, 1),
    (bytes(range(256)), 42),
    (b'a' * 256, U64 - 1),
]

CHAIN_TABLE = [
    (b'ff', 1),
    (b'00ff', 2),
    (b'1234ff', 3),
    (b'xx00ff', 4),
    (b'00', 5),
]

SHARED_TAIL_TABLE = [
    (bytes([lead]) + b'/suffix/' + bytes([tail]), lead * 100 + tail)
    for lead in range(16) for tail in range(16)
]

PAGED_TABLE = [(b'num-' + i.to_bytes(4, 'big') + b'.end', i) for i in range(2000)]

TABLES = {
    'empty': [],
    'golden': GOLD_ROWS,
    'special-byte-values': SPECIAL_TABLE,
    'suffix-chain': CHAIN_TABLE,
    'shared-tail': SHARED_TAIL_TABLE,
    'paged-2000': PAGED_TABLE,
}


class SuffixCorrectnessTests(unittest.TestCase):
    def setUp(self):
        self.folder = tempfile.TemporaryDirectory()
        self.addCleanup(self.folder.cleanup)
        self.directory = Path(self.folder.name)

    def publish_reverse(self, rows, name='artifact.mld', source_name='source.mld'):
        rows = sorted_rows(rows)
        source = self.directory / source_name
        source.write_bytes(frozen_pack(rows))
        target = self.directory / name
        with source.open('rb') as stream:
            result = publish('reverse', stream, target)
        return rows, target, result

    def test_byte_exact_against_frozen_encode_and_independent_pack(self):
        for name, table in TABLES.items():
            with self.subTest(table=name):
                rows, target, result = self.publish_reverse(table, name=f'{name}.mld')
                expected = frozen_pack(reversed_table(rows))
                published = target.read_bytes()
                self.assertEqual(published, expected)
                # pack_sha256 is the trailing SHA-256 over magic..body/CRC.
                self.assertEqual(published[-32:].hex(), result['pack_sha256'])
                self.assertEqual(hashlib.sha256(published[:-32]).hexdigest(),
                                 result['pack_sha256'])
                # The independent permissive interpreter sees exactly the
                # reversed, lexicographically ordered word table.
                self.assertEqual(pack_rows(published), reversed_table(rows))
                graph = SuffixQuery.open(target).graph
                self.assertEqual(graph.count, len(rows))
                self.assertEqual(result['words'], len(rows))

    def test_suffix_results_match_independent_oracle_and_order(self):
        suffixes = [b'', b'\x00', b'\xff', b'ff', b'00', b'end',
                    b'/suffix/', b'\xde\xad\xbe\xef', b'\x80' * 254]
        for name, table in TABLES.items():
            rows, target, _ = self.publish_reverse(table, name=f'q-{name}.mld')
            query = SuffixQuery.open(target)
            for suffix in suffixes:
                if len(suffix) > 256:
                    continue
                for limit in (1, 2, 7, 32, 1024):
                    records, more = query.suffix(suffix, limit)
                    expected, expected_more = oracle_suffix(rows, suffix, limit)
                    self.assertEqual(records, expected, (name, suffix, limit))
                    self.assertEqual(more, expected_more, (name, suffix, limit))
            # Reusing one instance with interleaved queries stays stable.
            first = query.suffix(b'', 8)
            query.suffix(b'ff', 3)
            second = query.suffix(b'', 8)
            self.assertEqual(first, second)
            self.assertIsInstance(query.suffix(b'', 1024)[1], bool)

    def test_word_equals_suffix_and_exact_page_boundary(self):
        rows, target, _ = self.publish_reverse(CHAIN_TABLE)
        query = SuffixQuery.open(target)
        # b'ff' is itself a word and is a suffix of three longer words;
        # order follows artifact (reversed-key) order.
        records, more = query.suffix(b'ff', 10)
        expected_ff = oracle_suffix(sorted_rows(CHAIN_TABLE), b'ff', 10)[0]
        self.assertEqual(records, expected_ff)
        # Artifact key order of the reversed keys ff, ff00, ff00xx, ff4321
        # maps back to this original-direction order.
        self.assertEqual([word for word, _ in records],
                         [b'ff', b'00ff', b'xx00ff', b'1234ff'])
        self.assertFalse(more)
        # Exactly four words end in b'ff' (b'00' does not).
        self.assertEqual(len(records), 4)
        page3, more3 = query.suffix(b'ff', 3)
        self.assertEqual(len(page3), 3)
        self.assertTrue(more3)
        page4, more4 = query.suffix(b'ff', 4)
        self.assertEqual(len(page4), 4)
        self.assertFalse(more4)
        # A full word as its own suffix always includes that word.
        for word, payload in CHAIN_TABLE:
            records, more = query.suffix(word, 1024)
            self.assertIn((word, payload), records)

    def test_empty_suffix_paginates_in_artifact_key_order(self):
        rows, target, _ = self.publish_reverse(PAGED_TABLE)
        query = SuffixQuery.open(target)
        page, more = query.suffix(b'', 1024)
        self.assertEqual(len(page), 1024)
        self.assertTrue(more)
        expected, expected_more = oracle_suffix(rows, b'', 1024)
        self.assertEqual(page, expected)
        # The first page is ordered by reversed key: all reversed keys start
        # with b'.dne-' (reverse of '.end'), then the reversed sequence bytes.
        self.assertTrue(page[0][0].startswith(b'num-'))
        # The selective suffix matches exactly 2000 words, one page of 1024
        # plus a remainder.
        records, more = query.suffix(b'.end', 1024)
        self.assertEqual(len(records), 1024)
        self.assertTrue(more)
        self.assertEqual(records, oracle_suffix(rows, b'.end', 1024)[0])
        single, single_more = query.suffix(b'.end', 1)
        self.assertEqual(len(single), 1)
        self.assertTrue(single_more)
        none_records, none_more = query.suffix(b'\xfe\xfe\xfe', 16)
        self.assertEqual(none_records, [])
        self.assertFalse(none_more)

    def test_shared_states_are_present_in_reversed_artifact(self):
        # 256 words share a 32-byte 0x80 tail in the original direction and
        # carry the same zero payload: after reversal the common tail becomes
        # a shared 32-byte prefix and all 256 terminals merge into one state.
        shared_merge = [(bytes([i]) + b'\x80' * 32, 0) for i in range(256)]
        rows, target, _ = self.publish_reverse(shared_merge, name='shared.mld')
        data = target.read_bytes()
        graph = SuffixQuery.open(target).graph
        raw_nodes, classes = trie_sizes(reversed_table(rows))
        self.assertEqual(len(graph.states), classes)
        self.assertLess(len(graph.states), raw_nodes,
                        'expected DAG sharing to merge trie nodes')
        self.assertGreater(graph.count, len(graph.states))
        self.assertLess(len(graph.states), raw_nodes // 2)
        # Every source word ends with the shared 32-byte tail.
        query = SuffixQuery.open(target)
        records, more = query.suffix(b'\x80' * 32, 1024)
        expected, expected_more = oracle_suffix(rows, b'\x80' * 32, 1024)
        self.assertEqual(records, expected)
        self.assertEqual(more, expected_more)
        self.assertEqual(len(records), 256)
        self.assertFalse(more)
        # The `/suffix/` table still exercises a shared middle substring and
        # is checked against the oracle even when payloads keep states distinct.
        rows2, target2, _ = self.publish_reverse(SHARED_TAIL_TABLE, name='shared2.mld')
        records, more = SuffixQuery.open(target2).suffix(b'/suffix/\x00', 1024)
        expected, expected_more = oracle_suffix(rows2, b'/suffix/\x00', 1024)
        self.assertEqual(records, expected)
        self.assertEqual((len(records), more), (16, expected_more))

    def test_query_argument_validation(self):
        _, target, _ = self.publish_reverse(GOLD_ROWS)
        query = SuffixQuery.open(target)
        for bad_suffix in (b'x' * 257, 'not-bytes', None, 123):
            with self.assertRaises(LexiconError) as failure:
                query.suffix(bad_suffix)
            self.assertEqual(failure.exception.category, 'suffix')
        for bad_limit in (0, 1025, -1, '8', 1.5, True, None):
            with self.assertRaises(LexiconError) as failure:
                query.suffix(b'', bad_limit)
            self.assertEqual(failure.exception.category, 'limit')
        # Boundary values are accepted.
        self.assertEqual(len(query.suffix(b'x' * 256, 1)[0]), 0)
        self.assertEqual(len(query.suffix(b'', 1)[0]), 1)

    def test_open_accepts_path_and_stream_and_rejects_bad_before_instance(self):
        _, target, _ = self.publish_reverse(GOLD_ROWS, name='open.mld')
        self.assertIsInstance(SuffixQuery.open(str(target)), SuffixQuery)
        self.assertIsInstance(SuffixQuery.open(target), SuffixQuery)
        with target.open('rb') as stream:
            self.assertIsInstance(SuffixQuery.open(stream), SuffixQuery)
        for data in (GOLDEN[:-1], GOLDEN + b'x', b'not an mld'):
            with self.assertRaises(LexiconError):
                SuffixQuery.open(io.BytesIO(data))

    def test_conversion_core_creates_no_extra_data_files(self):
        rows = sorted_rows(PAGED_TABLE)
        source = self.directory / 'conv-source.mld'
        source.write_bytes(frozen_pack(rows))
        before = {path.name for path in self.directory.iterdir()}
        sink = io.BytesIO()
        with source.open('rb') as stream:
            info = encode_reversed(stream, sink.write)
        after = {path.name for path in self.directory.iterdir()}
        # The bounded sort lives in typed arrays; the only on-disk artifact is
        # the publication stage owned by files.publish (not exercised here).
        self.assertEqual(before, after)
        self.assertEqual(info['count'], len(rows))
        self.assertEqual(sink.getvalue(), frozen_pack(reversed_table(rows)))


class GoldenDiagnosticTests(unittest.TestCase):
    def setUp(self):
        self.folder = tempfile.TemporaryDirectory()
        self.addCleanup(self.folder.cleanup)
        self.directory = Path(self.folder.name)
        self.command = [sys.executable or os.readlink('/proc/self/exe'), '-B',
                        '-m', 'minimal_lexicon_dag']
        self.environment = os.environ.copy()
        self.environment.pop('MLD_TEST_BARRIER', None)

    def cli(self, *args, input=None):
        return subprocess.run(self.command + list(map(str, args)), cwd=ROOT,
                              env=self.environment, capture_output=True,
                              input=input, timeout=30)

    def mutated_goldens(self):
        flag = bytearray(GOLDEN)
        flag[36] = 2
        flag[-32:] = hashlib.sha256(bytes(flag[:-32])).digest()
        return [
            ('truncated', 83, GOLDEN[:-1]),
            ('trailing', 84, GOLDEN + b'x'),
            ('terminal-flag', 36, bytes(flag)),
        ]

    def test_mutations_match_verify_offsets_in_query_and_production(self):
        for category, offset, data in self.mutated_goldens():
            with self.subTest(category=category):
                # Query loader via in-memory stream and one-byte reader.
                with self.assertRaises(LexiconError) as failure:
                    SuffixQuery.open(io.BytesIO(data))
                self.assertEqual((failure.exception.category, failure.exception.offset),
                                 (category, offset))
                with self.assertRaises(LexiconError) as slow_failure:
                    SuffixQuery.open(SlowByteReader(data))
                self.assertEqual((slow_failure.exception.category,
                                  slow_failure.exception.offset), (category, offset))
                # The production source loader and the verify CLI agree.
                bad = self.directory / f'bad-{category}.mld'
                bad.write_bytes(data)
                verify = self.cli('verify', bad)
                self.assertEqual(verify.returncode, 1)
                self.assertEqual(json.loads(verify.stderr)['error'], category)
                self.assertEqual(json.loads(verify.stderr)['offset'], offset)
                query_cli = self.cli('suffix', bad, '00', '--limit', '10')
                self.assertEqual(query_cli.returncode, 1)
                self.assertEqual(json.loads(query_cli.stderr)['error'], category)
                self.assertEqual(json.loads(query_cli.stderr)['offset'], offset)
                out = self.directory / f'out-{category}.mld'
                reverse_cli = self.cli('reverse', bad, '-o', out)
                self.assertEqual(reverse_cli.returncode, 1)
                self.assertEqual(json.loads(reverse_cli.stderr)['error'], category)
                self.assertEqual(json.loads(reverse_cli.stderr)['offset'], offset)
                self.assertFalse(out.exists())

    def test_valid_golden_reverse_artifact_queries(self):
        source = self.directory / 'golden.mld'
        source.write_bytes(GOLDEN)
        target = self.directory / 'golden-rev.mld'
        result = self.cli('reverse', source, '-o', target)
        self.assertEqual(result.returncode, 0, result.stderr)
        expected = frozen_pack(reversed_table(GOLD_ROWS))
        self.assertEqual(target.read_bytes(), expected)
        query = SuffixQuery.open(target)
        records, more = query.suffix(b'b', 10)
        self.assertEqual(records, [(b'ab', 7), (b'cb', 7)])
        self.assertFalse(more)
        cli_result = self.cli('suffix', target, '62', '--limit', '10')
        self.assertEqual(cli_result.returncode, 0, cli_result.stderr)
        self.assertEqual(json.loads(cli_result.stdout),
                         {'records': [{'word': '6162', 'payload': 7},
                                      {'word': '6362', 'payload': 7}],
                          'more': False})


class PublicationLifecycleTests(unittest.TestCase):
    def setUp(self):
        self.folder = tempfile.TemporaryDirectory()
        self.addCleanup(self.folder.cleanup)
        self.directory = Path(self.folder.name)
        self.source = self.directory / 'source.mld'
        self.target = self.directory / 'target.mld'
        self.command = [sys.executable or os.readlink('/proc/self/exe'), '-B',
                       '-m', 'minimal_lexicon_dag']
        self.environment = os.environ.copy()
        self.environment.pop('MLD_TEST_BARRIER', None)

    def cli(self, *args, env=None, input=None, timeout=30):
        run_env = self.environment if env is None else env
        return subprocess.run(self.command + list(map(str, args)), cwd=ROOT,
                              env=run_env, capture_output=True, input=input, timeout=timeout)

    def write_source(self, rows, name='source.mld'):
        path = self.directory / name
        path.write_bytes(frozen_pack(sorted_rows(rows)))
        return path

    def test_cli_aliases_and_suffix_command(self):
        rows = [(b'alpha', 1), (b'beta', 2), (b'00ff', 3)]
        source = self.write_source(rows)
        expected = frozen_pack(reversed_table(sorted_rows(rows)))
        target = self.directory / 'alias-target.mld'
        result = self.cli('reverse-pack', source, '-o', target)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(target.read_bytes(), expected)
        probe = self.cli('suffix-query', target, '6666', '--limit', '10')
        self.assertEqual(probe.returncode, 0, probe.stderr)
        payload = json.loads(probe.stdout)
        # b'ff' is the suffix of b'00ff' and of... 'alpha'/'beta' end 'a'
        # (0x61), so only b'00ff' matches 6666.
        self.assertEqual(payload, {'records': [{'word': '30306666', 'payload': 3}],
                                   'more': False})
        verify = self.cli('verify', target)
        self.assertEqual(verify.returncode, 0, verify.stderr)

    def test_suffix_command_also_acts_as_production_and_other_aliases(self):
        rows = [(b'00ff', 3), (b'ab', 1)]
        source = self.write_source(rows, 'dual-source.mld')
        expected = frozen_pack(reversed_table(sorted_rows(rows)))
        # `suffix SOURCE -o TARGET` is the production form (name-compatible).
        dual_target = self.directory / 'dual.mld'
        dual = self.cli('suffix', source, '-o', dual_target)
        self.assertEqual(dual.returncode, 0, dual.stderr)
        self.assertEqual(dual_target.read_bytes(), expected)
        # Additional production aliases dispatch to the same conversion.
        for alias in ('make-suffix', 'suffix-build', 'reverse-keys'):
            alias_target = self.directory / f'{alias}.mld'
            result = self.cli(alias, source, '-o', alias_target)
            self.assertEqual(result.returncode, 0, (alias, result.stderr))
            self.assertEqual(alias_target.read_bytes(), expected)
        # The query form still works with an omitted hex (empty suffix).
        query = self.cli('suffix', dual_target, '--limit', '2')
        self.assertEqual(query.returncode, 0, query.stderr)
        self.assertEqual(json.loads(query.stdout)['records'],
                         [{'word': '6162', 'payload': 1},
                          {'word': '30306666', 'payload': 3}])

    def test_stdin_short_reads_production(self):
        data = GOLDEN
        expected = frozen_pack(reversed_table(GOLD_ROWS))
        target = self.directory / 'stdin-rev.mld'
        with subprocess.Popen(self.command + ['reverse', '-', '-o', target], cwd=ROOT,
                              stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                              stderr=subprocess.PIPE, env=self.environment,
                              bufsize=0) as child:
            for byte in data:
                self.assertEqual(child.stdin.write(bytes([byte])), 1)
            child.stdin.close()
            child.stdin = None
            output, error = child.communicate(timeout=30)
            self.assertEqual(child.returncode, 0, error)
            self.assertEqual(json.loads(output)['words'], 2)
        self.assertEqual(target.read_bytes(), expected)
        self.assertEqual(SuffixQuery.open(target).suffix(b'b', 10)[0],
                         [(b'ab', 7), (b'cb', 7)])

    def test_failed_runs_preserve_target_then_republish_new_dictionary(self):
        d1 = [(b'alpha', 1), (b'beta', 2)]
        d2 = [(b'gamma', 3), (b'delta', 4), (b'epsilon', 5)]
        source1 = self.write_source(d1, 'd1.mld')
        target = self.target
        ok = self.cli('reverse', source1, '-o', target)
        self.assertEqual(ok.returncode, 0, ok.stderr)
        d1_bytes = target.read_bytes()
        query_d1 = SuffixQuery.open(target)
        self.assertEqual(query_d1.suffix(b'a', 10),
                         oracle_suffix(sorted_rows(d1), b'a', 10))

        old = d1_bytes
        # Malformed source: diagnostic + byte-for-byte target preservation.
        bad = self.directory / 'truncated.mld'
        bad.write_bytes(GOLDEN[:-1])
        failure = self.cli('reverse', bad, '-o', target)
        self.assertEqual(failure.returncode, 1)
        self.assertEqual(json.loads(failure.stderr)['error'], 'truncated')
        self.assertEqual(target.read_bytes(), old)
        self.assertEqual(list(self.directory.glob('.mld-*.stage')), [])

        # Legal source whose reversed result crosses the v1 state budget.
        over = [(b'\xff' * 96 + i.to_bytes(2, 'big'), i) for i in range(2048)]
        over_source = self.write_source(over, 'over.mld')
        # The source dictionary itself packages normally.
        self.assertEqual(pack_count(over_source), 2048)
        over_failure = self.cli('reverse', over_source, '-o', target)
        self.assertEqual(over_failure.returncode, 1, over_failure.stdout)
        self.assertEqual(json.loads(over_failure.stderr)['error'], 'result-budget')
        self.assertEqual(target.read_bytes(), old)
        self.assertEqual(list(self.directory.glob('.mld-*.stage')), [])
        # The already-open D1 instance keeps answering despite failed opens.
        self.assertEqual(query_d1.suffix(b'a', 10),
                         oracle_suffix(sorted_rows(d1), b'a', 10))
        with self.assertRaises(LexiconError):
            SuffixQuery.open(bad)

        # Corrected rerun to the same path publishes the D2 dictionary.
        source2 = self.write_source(d2, 'd2.mld')
        republish = self.cli('reverse', source2, '-o', target)
        self.assertEqual(republish.returncode, 0, republish.stderr)
        self.assertNotEqual(target.read_bytes(), old)
        query_d2 = SuffixQuery.open(target)
        for suffix in (b'', b'a', b'a' * 1, b'gamma', b'epsilon'):
            self.assertEqual(query_d2.suffix(suffix, 1024),
                             oracle_suffix(sorted_rows(d2), suffix, 1024))
        # The old instance still sees the dictionary it was opened against.
        self.assertEqual(query_d1.suffix(b'', 1024)[0],
                         oracle_suffix(sorted_rows(d1), b'', 1024)[0])

    def test_same_file_busy_kill_recovery_and_live_temp_boundary(self):
        rows = [(b'k' + i.to_bytes(2, 'big') + b'-tail', i) for i in range(1024)]
        source = self.write_source(rows)
        expected = frozen_pack(reversed_table(sorted_rows(rows)))
        self.target.write_bytes(b'old target bytes')
        old = self.target.read_bytes()

        same_file = self.cli('reverse', source, '-o', source)
        self.assertEqual(same_file.returncode, 1)
        self.assertEqual(json.loads(same_file.stderr)['error'], 'same-file')

        barrier_env = self.environment | {'MLD_TEST_BARRIER': '1'}
        child = subprocess.Popen(self.command + ['reverse', source, '-o', self.target],
                                 cwd=ROOT, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                                 env=barrier_env, bufsize=0)
        try:
            with selectors.DefaultSelector() as selector:
                selector.register(child.stderr, selectors.EVENT_READ)
                self.assertTrue(selector.select(20), 'reverse never reached barrier')
            self.assertEqual(child.stderr.readline(),
                             b'test-barrier: staged, verified, synced\n')
            # Live resource boundary at the publication barrier: exactly one
            # stage data file, <= 16 MiB and already carrying the verified
            # bytes; the barrier runs after the stage handle closes but before
            # replace, so the pending stage is the single temp data file.
            stages = list(self.directory.glob('.mld-*.stage'))
            self.assertEqual(len(stages), 1)
            self.assertLessEqual(stages[0].stat().st_size, 16 * 1024 * 1024)
            self.assertEqual(stages[0].read_bytes(), expected)
            fd_links = []
            for fd in Path(f'/proc/{child.pid}/fd').iterdir():
                try:
                    fd_links.append(os.readlink(fd))
                except OSError:
                    pass
            # No unlinked-but-open temp data file (the clause that counts
            # deleted open files) and the persistent lock is the only other
            # .mld-* filesystem object held by the process.
            self.assertFalse(any('(deleted)' in link and '.mld-' in link for link in fd_links),
                            fd_links)
            self.assertTrue(any(link.endswith('.lock') for link in fd_links), fd_links)

            busy = self.cli('reverse', source, '-o', self.target)
            self.assertEqual(busy.returncode, 1, busy.stderr)
            self.assertEqual(json.loads(busy.stderr)['error'], 'busy')
            child.send_signal(signal.SIGKILL)
            _, stderr = child.communicate(timeout=10)
            self.assertEqual(child.returncode, -signal.SIGKILL)
        finally:
            if child.poll() is None:
                child.kill()
            child.communicate(timeout=10)
        self.assertEqual(self.target.read_bytes(), old)
        self.assertEqual(len(list(self.directory.glob('.mld-*.stage'))), 1)

        recovered = self.cli('reverse', source, '-o', self.target)
        self.assertEqual(recovered.returncode, 0, recovered.stderr)
        self.assertEqual(self.target.read_bytes(), expected)
        self.assertEqual(list(self.directory.glob('.mld-*.stage')), [])
        query = SuffixQuery.open(self.target)
        page, more = query.suffix(b'-tail', 100)
        self.assertEqual(len(page), 100)
        self.assertTrue(more)
        all_records, all_more = query.suffix(b'-tail', 1024)
        self.assertEqual(len(all_records), 1024)
        self.assertFalse(all_more)

    def test_directory_sync_failure_reports_publication_unconfirmed(self):
        rows = [(b'dir-sync-word', 9)]
        source = self.write_source(rows, 'dir-source.mld')
        expected = frozen_pack(reversed_table(sorted_rows(rows)))
        original_fsync = os.fsync

        def sync(fd):
            import stat as stat_module
            if stat_module.S_ISDIR(os.fstat(fd).st_mode):
                raise OSError('directory sync failed')
            original_fsync(fd)

        with source.open('rb') as stream, mock.patch('os.fsync', side_effect=sync):
            with self.assertRaisesRegex(LexiconError, 'publication-unconfirmed'):
                publish('reverse', stream, self.target)
        self.assertEqual(self.target.read_bytes(), expected)


class ResourceMeasurementToolTests(unittest.TestCase):
    def test_measurement_tool_protocol_one_round(self):
        report_dir = Path(tempfile.mkdtemp(prefix='mld-suffix-test-report-'))
        self.addCleanup(shutil.rmtree, report_dir, ignore_errors=True)
        command = [sys.executable or os.readlink('/proc/self/exe'), '-B',
                   str(ROOT / 'tools' / 'measure_suffix.py'),
                   '--rounds', '1', '--no-warmup', '--report-dir', str(report_dir)]
        result = subprocess.run(command, cwd=ROOT, capture_output=True, text=True, timeout=300)
        self.assertEqual(result.returncode, 0, result.stderr[-3000:])
        report_path = report_dir / 'suffix-measure.json'
        self.assertTrue(report_path.exists())
        report = json.loads(report_path.read_text(encoding='utf-8'))
        self.assertTrue(report['passed'], json.dumps(report, sort_keys=True)[-2000:])
        self.assertLessEqual(report['max_peak_bytes'], 6 * 1024 * 1024)
        self.assertEqual(report['prep']['source_bytes'], 3901)
        self.assertEqual(report['prep']['expected_bytes'], 4027)
        self.assertTrue(report['prep']['source_size_matches_frozen_baseline'])
        self.assertTrue(report['prep']['comparison_size_matches_frozen_baseline'])
        rounds = report['rounds']
        self.assertEqual(len(rounds), 1)
        round_report = rounds[0]
        self.assertEqual(round_report['returncode'], 0)
        self.assertTrue(round_report['peak_within_limit'])
        self.assertTrue(round_report['bytes_match_comparison'])
        self.assertTrue(round_report['queries_passed'])
        self.assertTrue(round_report['no_stage_leftover'])
        names = {item['name']: item for item in round_report['queries']}
        self.assertEqual((names['empty']['returned'], names['empty']['more']), (1024, True))
        self.assertEqual((names['multi-page']['returned'], names['multi-page']['more']), (32, True))
        self.assertEqual((names['no-match']['returned'], names['no-match']['more']), (0, False))


def pack_count(path):
    with Path(path).open('rb') as stream:
        return PackLoader().read(stream).count


if __name__ == '__main__':
    unittest.main(verbosity=2)
