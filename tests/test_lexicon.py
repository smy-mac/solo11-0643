import hashlib
import io
import json
import os
from pathlib import Path
import selectors
import signal
import struct
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

from minimal_lexicon_dag import Graph, LexiconError, PackLoader, RawBuilder
from minimal_lexicon_dag.core import State
from minimal_lexicon_dag.files import publish
from oracle import GOLDEN, pack, pack_rows, prefix, raw, raw_rows, trie_sizes

ROOT = Path(__file__).resolve().parents[1]
GOLD_ROWS = [(b'ab', 7), (b'cb', 7)]
LEAF = bytes.fromhex('01010007')


def encode(records):
    sink = io.BytesIO()
    graph = RawBuilder(sink.write).read(io.BytesIO(raw(records)))
    return graph, sink.getvalue()


def encoded_node(count, target, branches=1):
    def number(value):
        chunks = []
        while value >= 128:
            chunks.append((value % 128) + 128)
            value //= 128
        return bytes(chunks + [value])
    return b'\0' + number(count) + bytes([branches]) + (b'\1' + number(target)) * branches


class CodecTests(unittest.TestCase):
    def test_golden_exact_bytes_and_short_write(self):
        self.assertEqual(encode(GOLD_ROWS)[1], GOLDEN)
        self.assertEqual(pack_rows(GOLDEN), GOLD_ROWS)
        output = bytearray()

        def short(data):
            output.extend(data[:1])
            return 1

        graph = PackLoader(short).read(io.BytesIO(GOLDEN), 1)
        self.assertEqual(bytes(output), raw(GOLD_ROWS))
        self.assertEqual((len(graph.states), graph.edge_count), (3, 3))

    def test_independent_oracles(self):
        samples = [[], GOLD_ROWS, [(b'ab', 7), (b'cb', 8)],
                   [(bytes([i]), i) for i in range(256)],
                   [(b'\x00', 0), (b'\x00\xff', 2**64 - 1), (b'\xff' * 256, 1)]]
        for records in samples:
            with self.subTest(size=len(records)):
                built, data = encode(records)
                graph = PackLoader().read(io.BytesIO(data))
                out = io.BytesIO()
                graph.restore(out.write)
                self.assertEqual(raw_rows(out.getvalue()), records)
                self.assertEqual(pack_rows(data), records)
                self.assertEqual(len(built.states), trie_sizes(records)[1])
                self.assertEqual(len(graph.states), trie_sizes(records)[1])
                for index, (word, payload) in enumerate(records):
                    self.assertEqual(graph.select(index), (word, payload))
                    self.assertEqual(graph.lookup(word), payload)
                self.assertIsNone(graph.lookup(b'absent'))
                for key in (b'', b'\0', b'a', b'\xff', b'absent'):
                    self.assertEqual(graph.prefix(key, 8), prefix(records, key, 8))
                iterator = graph.iter_prefix()
                second = graph.iter_prefix()
                self.assertEqual(next(iterator, None), next(second, None))
                self.assertEqual(list(iterator), list(second))
                with self.assertRaisesRegex(LexiconError, 'index'):
                    graph.select(len(records))

    def test_select_skips_a_shared_branch_by_count(self):
        _, data = encode([(b'a' + bytes([i]), 7) for i in range(256)] + [(b'z', 9)])
        graph = PackLoader().read(io.BytesIO(data))
        seen = []

        class Probe(tuple):
            def __getitem__(self, index):
                seen.append(index)
                return super().__getitem__(index)

        probed = Graph(Probe(graph.states), graph.edge_count, graph.word_bytes)
        with patch.object(Graph, '_walk', side_effect=AssertionError('select enumerated')):
            self.assertEqual(probed.select(256), (b'z', 9))
        self.assertEqual(seen, [-1, -1, graph.states[-1].edges[0][1], graph.states[-1].edges[1][1]])

    def test_every_split_and_interleaved_instances(self):
        for kind, data in ((RawBuilder, raw(GOLD_ROWS)), (PackLoader, GOLDEN)):
            for split in range(len(data) + 1):
                left, right = kind(), kind()
                left.feed(data[:split])
                right.feed(data[:split])
                left.feed(data[split:])
                right.feed(data[split:])
                self.assertEqual(left.finish().select(1), GOLD_ROWS[1])
                self.assertEqual(right.finish().select(0), GOLD_ROWS[0])

    def test_truncations_and_reset(self):
        for kind, data, legal in ((RawBuilder, raw(GOLD_ROWS), {4, 16}), (PackLoader, GOLDEN, set())):
            reader = kind()
            for end in range(len(data)):
                if end in legal:
                    continue
                reader.reset()
                reader.feed(data[:end])
                with self.assertRaises(LexiconError) as failure:
                    reader.finish()
                self.assertEqual((failure.exception.category, failure.exception.offset), ('truncated', end))
                with self.assertRaises(LexiconError) as again:
                    reader.feed(data)
                self.assertIs(again.exception, failure.exception)
            reader.reset()
            self.assertEqual(reader.read(io.BytesIO(data)).count, 2)

    def test_callback_error_zero_progress_and_reentry(self):
        for kind, data in ((RawBuilder, raw(GOLD_ROWS)), (PackLoader, GOLDEN)):
            reader = kind()

            def swallow_reentry(_):
                with self.assertRaisesRegex(LexiconError, 'reentry'):
                    reader.reset()
                return 1

            def fail(_):
                raise RuntimeError('sink closed')

            for callback, expected in ((fail, 'output-io'), (lambda _: 0, 'write-progress'),
                                       (swallow_reentry, 'reentry')):
                reader.reset(callback)
                reader.feed(data)
                with self.assertRaisesRegex(LexiconError, expected):
                    reader.finish()
                with self.assertRaisesRegex(LexiconError, expected):
                    reader.finish()
            reader.reset()
            graph = reader.read(io.BytesIO(data))
            reader.reset()
            self.assertEqual(graph.lookup(b'ab'), 7)

    def test_checksums_raw_order_and_limits(self):
        broken = [(b'X' + GOLDEN[1:], 'magic', 0), (GOLDEN + b'x', 'trailing', len(GOLDEN)),
                  (GOLDEN[:32] + bytes([GOLDEN[32] ^ 1]) + GOLDEN[33:], 'crc', 32),
                  (GOLDEN[:-1] + bytes([GOLDEN[-1] ^ 1]), 'sha256', len(GOLDEN) - 32),
                  (GOLDEN[:4] + struct.pack('<I', 131073) + GOLDEN[8:], 'state-budget', 4)]
        for data, category, offset in broken:
            for block in (1, 7, 65536):
                reader = PackLoader(lambda _: self.fail('invalid pack reached output'))
                with self.assertRaises(LexiconError) as failure:
                    reader.read(io.BytesIO(data), block)
                self.assertEqual((failure.exception.category, failure.exception.offset), (category, offset))
        for records in ([GOLD_ROWS[0]] * 2, GOLD_ROWS[::-1]):
            with self.assertRaisesRegex(LexiconError, 'word-order'):
                encode(records)
        for data, category in ((b'XLRS', 'magic'), (b'MLR1\0\0', 'word-length'),
                               (raw([(b'w' * 257, 0)]), 'word-length')):
            with self.assertRaisesRegex(LexiconError, category):
                RawBuilder().read(io.BytesIO(data))

    def test_rechecksummed_malformed_graphs(self):
        fixtures = [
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
        expansion = [LEAF] + [encoded_node(2**(i + 1), i, 2) for i in range(16)]
        expansion += [encoded_node(65536, i) for i in range(16, 130)]
        fixtures.append((expansion, 146, 'expansion-budget'))
        for states, edges, category in fixtures:
            with self.subTest(category=category, size=len(states)):
                with self.assertRaisesRegex(LexiconError, category):
                    PackLoader(lambda _: self.fail('invalid graph reached output')).read(io.BytesIO(pack(states, edges)))


class PublicationTests(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.directory = Path(folder.name)
        self.source = self.directory / 'source'
        self.target = self.directory / 'target'
        self.target.write_bytes(b'old complete artifact')
        self.command = [sys.executable or os.readlink('/proc/self/exe'), '-B', '-m', 'minimal_lexicon_dag']
        self.environment = os.environ.copy()
        self.environment.pop('MLD_TEST_BARRIER', None)

    def cli(self, *args, **kwargs):
        return subprocess.run(self.command + list(map(str, args)), cwd=ROOT, env=self.environment,
                              capture_output=True, timeout=10, **kwargs)

    def test_stdin_short_reads_and_cli_queries(self):
        with subprocess.Popen(self.command + ['encode', '-', '-o', str(self.target)], cwd=ROOT,
                              stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                              env=self.environment, bufsize=0) as child:
            for byte in raw(GOLD_ROWS):
                self.assertEqual(child.stdin.write(bytes([byte])), 1)
            child.stdin.close()
            child.stdin = None
            output, error = child.communicate(timeout=10)
            self.assertEqual(child.returncode, 0, error)
            self.assertEqual(json.loads(output)['words'], 2)
        self.assertEqual(self.target.read_bytes(), GOLDEN)
        for args, expected in [(['lookup', self.target, '6162'], {'found': True, 'payload': 7}),
                               (['lookup', self.target, 'ff'], {'found': False}),
                               (['select', self.target, 1], {'word': '6362', 'payload': 7}),
                               (['prefix', self.target, '', '--limit', 1],
                                {'records': [{'word': '6162', 'payload': 7}], 'more': True})]:
            result = self.cli(*args)
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertEqual(json.loads(result.stdout), expected)
        self.assertEqual(json.loads(self.cli('verify', '-', input=GOLDEN).stdout)['states'], 3)

    def test_stalled_stdin_deadline_preserves_target(self):
        script = (
            'import signal, sys; from minimal_lexicon_dag.__main__ import main; '
            'timer = signal.setitimer; '
            'signal.setitimer = lambda kind, seconds: timer(kind, min(seconds, 0.25)); '
            'sys.exit(main())'
        )
        old = self.target.read_bytes()
        command = [self.command[0], '-B', '-c', script, 'encode', '-', '-o', str(self.target)]
        with subprocess.Popen(command, cwd=ROOT, env=self.environment, stdin=subprocess.PIPE,
                              stdout=subprocess.PIPE, stderr=subprocess.PIPE) as child:
            try:
                # Leave the input open after a partial frame to exercise the CLI deadline.
                child.stdin.write(b'MLR1\x02')
                child.stdin.flush()
                self.assertEqual(child.wait(timeout=5), 1)
                output, error = child.communicate(timeout=5)
                self.assertEqual(output, b'')
                self.assertEqual(json.loads(error)['error'], 'deadline')
            finally:
                if child.poll() is None:
                    child.kill()
                child.communicate(timeout=5)
        self.assertEqual(self.target.read_bytes(), old)
        self.assertEqual(list(self.directory.glob('.mld-*.stage')), [])

    def test_kill_and_recover_both_directions_and_busy(self):
        for mode, data, expected in (('encode', raw(GOLD_ROWS), GOLDEN), ('decode', GOLDEN, raw(GOLD_ROWS))):
            with self.subTest(mode=mode):
                self.source.write_bytes(data)
                old = self.target.read_bytes()
                args = [mode, str(self.source), '-o', str(self.target)]
                child = subprocess.Popen(self.command + args, cwd=ROOT, stdout=subprocess.PIPE,
                                         stderr=subprocess.PIPE,
                                         env=self.environment | {'MLD_TEST_BARRIER': '1'})
                try:
                    with selectors.DefaultSelector() as selector:
                        selector.register(child.stderr, selectors.EVENT_READ)
                        self.assertTrue(selector.select(8), 'child never reached publication barrier')
                    self.assertEqual(child.stderr.readline(), b'test-barrier: staged, verified, synced\n')
                    busy = self.cli(*args)
                    self.assertEqual(busy.returncode, 1, busy.stderr)
                    self.assertEqual(json.loads(busy.stderr)['error'], 'busy')
                    child.send_signal(signal.SIGKILL)
                    killed_stdout, killed_stderr = child.communicate(timeout=5)
                    self.assertEqual(child.returncode, -signal.SIGKILL)
                finally:
                    if child.poll() is None:
                        child.kill()
                    child.communicate(timeout=5)
                self.assertEqual(self.target.read_bytes(), old)
                self.assertEqual(len(list(self.directory.glob('.mld-*.stage'))), 1)
                recovered = self.cli(*args)
                self.assertEqual(recovered.returncode, 0, recovered.stderr)
                self.assertEqual(self.target.read_bytes(), expected)
                self.assertEqual(list(self.directory.glob('.mld-*.stage')), [])
                print(json.dumps({'recovery': mode, 'command': self.command + args, 'pid': child.pid,
                                  'killed_exit_status': child.returncode,
                                  'killed_stdout': killed_stdout.decode(),
                                  'killed_stderr': 'test-barrier: staged, verified, synced\n' + killed_stderr.decode(),
                                  'busy_exit_status': busy.returncode, 'busy_stdout': busy.stdout.decode(),
                                  'busy_stderr': busy.stderr.decode(),
                                  'retry_exit_status': recovered.returncode,
                                  'retry_stdout': recovered.stdout.decode(),
                                  'retry_stderr': recovered.stderr.decode(),
                                  'old_sha256': hashlib.sha256(old).hexdigest(),
                                  'new_sha256': hashlib.sha256(expected).hexdigest()}))

    def test_bad_input_and_unsafe_targets_are_not_published(self):
        self.source.write_bytes(GOLDEN[:-1])
        old = self.target.read_bytes()
        result = self.cli('decode', self.source, '-o', self.target)
        self.assertEqual(json.loads(result.stderr)['error'], 'truncated')
        self.assertEqual(self.target.read_bytes(), old)
        self.target.unlink()
        result = self.cli('decode', self.source, '-o', self.target)
        self.assertEqual(result.returncode, 1)
        self.assertFalse(self.target.exists())
        self.target.symlink_to(self.source)
        result = self.cli('decode', self.source, '-o', self.target)
        self.assertEqual(json.loads(result.stderr)['error'], 'target-type')
        self.target.unlink()
        self.target.hardlink_to(self.source)
        result = self.cli('decode', self.source, '-o', self.target)
        self.assertEqual(json.loads(result.stderr)['error'], 'same-file')

    def test_directory_sync_failure_reports_visible_publication(self):
        self.source.write_bytes(raw(GOLD_ROWS))
        original = os.fsync

        def sync(fd):
            import stat
            if stat.S_ISDIR(os.fstat(fd).st_mode):
                raise OSError('directory sync failed')
            original(fd)

        with self.source.open('rb') as stream, patch('os.fsync', side_effect=sync):
            with self.assertRaisesRegex(LexiconError, 'publication-unconfirmed'):
                publish('encode', stream, self.target)
        self.assertEqual(self.target.read_bytes(), GOLDEN)
