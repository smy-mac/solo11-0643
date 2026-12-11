import hashlib
import io
import json
import os
from pathlib import Path
import random
import selectors
import signal
import struct
import subprocess
import sys
import unittest
import zlib

from minimal_lexicon_dag import LexiconError, RawBuilder
from minimal_lexicon_dag.core import BLOCK, STREAM, WORD_BYTES, WORDS
from minimal_lexicon_dag.files import publish
from minimal_lexicon_dag.handoff import (
    DIGEST_SIZE, HEADER_SIZE, HandoffLoader, HandoffPacker, MAGIC, VERSION, front_code,
)
from oracle import raw, raw_rows

ROOT = Path(__file__).resolve().parents[1]
SEED = 861307
GOLD_ROWS = [(b'ab', 7), (b'cb', 7)]
COMMAND = [sys.executable or os.readlink('/proc/self/exe'), '-B', '-m', 'minimal_lexicon_dag']


def make_manifest_rows():
    """The three seed-861307 manifest inputs, generated exactly as the baseline."""
    rng = random.Random(SEED)
    shared = [(bytes([lead]) + b'/suffix/' + bytes([tail]), tail)
              for lead in range(64) for tail in range(32)]
    keys = set()
    while len(keys) < 2048:
        keys.add(rng.randbytes(rng.randrange(5, 33)))
    distinct = [(key, rng.getrandbits(64)) for key in sorted(keys)]
    chains = [(bytes([lead]) + b'\x80' * depth, (1 << 64) - 1 - lead * 64 - depth)
              for lead in range(32) for depth in range(64)]
    return {'shared-suffix': shared, 'low-reuse': distinct, 'prefix-chains': chains}


def make_random96():
    """Independent random.Random(861307): 2048 distinct randbytes(96) words + payloads."""
    rng = random.Random(SEED)
    words = set()
    while len(words) < 2048:
        words.add(rng.randbytes(96))
    return [(word, rng.getrandbits(64)) for word in sorted(words)]


def pack_handoff(rows, chunk_size=BLOCK):
    sink = io.BytesIO()
    info = HandoffPacker(sink.write).read(io.BytesIO(raw(rows)), chunk_size)
    return sink.getvalue(), info


def parse_header(blob):
    (magic, version, records, words_coded, words_plain,
     payloads_coded, payloads_plain, crc) = struct.unpack_from('<4sBIIIIII', blob, 0)
    return {'magic': magic, 'version': version, 'records': records,
            'words_coded': words_coded, 'words_plain': words_plain,
            'payloads_coded': payloads_coded, 'payloads_plain': payloads_plain,
            'crc': crc}


def rebuild(blob, header):
    """Recompute CRC and trailer after mutating the frame body."""
    head = bytearray(blob[:HEADER_SIZE])
    head[25:29] = struct.pack('<I', zlib.crc32(bytes(head[:25])))
    frame = bytes(head) + blob[HEADER_SIZE:-DIGEST_SIZE]
    return frame + hashlib.sha256(frame).digest()


class HandoffRoundTripTests(unittest.TestCase):
    def test_basic_round_trip_all_chunk_sizes(self):
        cases = [
            [],
            [(b'a', 0)],
            [(b'\x00', 0), (b'\x00\xff', 2 ** 64 - 1), (b'\xff' * 256, 1)],
            [(bytes([i]), i) for i in range(256)],
            [(b'aa', 1), (b'ab', 2), (b'b', 3), (b'ba' * 128, 4)],
        ]
        for rows in cases:
            source = raw(rows)
            blob, info = pack_handoff(rows)
            self.assertEqual(info['handoff_bytes'], len(blob))
            self.assertEqual(info['words'], len(rows))
            for chunk_size in list(range(1, 17)) + [64, 4096, BLOCK]:
                out = io.BytesIO()
                result = HandoffLoader(out.write).read(io.BytesIO(blob), chunk_size)
                self.assertEqual(out.getvalue(), source)
                self.assertEqual(result['restored'], source)
                self.assertEqual(raw_rows(out.getvalue()), rows)

    def test_deterministic_under_every_split(self):
        rows = make_manifest_rows()['shared-suffix']
        blob, _ = pack_handoff(rows)
        # The same MLR1 must produce identical handoff bytes for any short-read split.
        for split in range(0, len(raw(rows)) + 1, 97):
            source = raw(rows)
            left = io.BytesIO(source[:split])
            right = io.BytesIO(source[split:])

            class Chain:
                def read(self, size):
                    chunk = left.read(size)
                    return chunk if chunk else right.read(size)

            sink = io.BytesIO()
            HandoffPacker(sink.write).read(Chain(), 1)
            self.assertEqual(sink.getvalue(), blob)
        # Loader output is identical regardless of how MLH bytes are split.
        for split in range(0, len(blob) + 1):
            first = HandoffLoader()
            second = HandoffLoader()
            first.feed(blob[:split])
            second.feed(blob[:split])
            first.feed(blob[split:])
            second.feed(blob[split:])
            self.assertEqual(first.finish()['restored'], second.finish()['restored'])

    def test_manifest_size_caps_and_random96(self):
        caps = {'shared-suffix': 768, 'low-reuse': 59000, 'prefix-chains': 8000}
        for name, rows in make_manifest_rows().items():
            blob, _ = pack_handoff(rows)
            self.assertLessEqual(len(blob), caps[name], name)
            # Round trip and full semantic validation at chunk size 1.
            out = io.BytesIO()
            HandoffLoader(out.write).read(io.BytesIO(blob), 1)
            self.assertEqual(out.getvalue(), raw(rows))
        random_rows = make_random96()
        self.assertEqual(len(raw(random_rows)), 217092)
        # The frozen encoder rejects this lexicon at the graph budget.
        with self.assertRaisesRegex(LexiconError, 'graph-budget'):
            RawBuilder(io.BytesIO().write).read(io.BytesIO(raw(random_rows)))
        blob, info = pack_handoff(random_rows)
        self.assertLessEqual(len(blob), 218000)
        out = io.BytesIO()
        received = HandoffLoader(out.write).read(io.BytesIO(blob), 37)
        self.assertEqual(out.getvalue(), raw(random_rows))
        self.assertEqual(received['words'], 2048)

    def test_zero_and_max_payloads_preserved(self):
        rows = [(b'a', 0), (b'b', 2 ** 64 - 1)]
        blob, _ = pack_handoff(rows)
        out = io.BytesIO()
        HandoffLoader(out.write).read(io.BytesIO(blob))
        self.assertEqual(raw_rows(out.getvalue()), rows)

    def test_all_byte_values(self):
        rows = [(bytes([value]), value) for value in range(256)]
        blob, _ = pack_handoff(rows)
        out = io.BytesIO()
        HandoffLoader(out.write).read(io.BytesIO(blob), 1)
        self.assertEqual(out.getvalue(), raw(rows))


class HandoffRejectTests(unittest.TestCase):
    def setUp(self):
        self.blob, _ = pack_handoff(GOLD_ROWS)
        self.header = parse_header(self.blob)

    def _expect(self, data, category, chunk_sizes=(1, 7, 33, BLOCK)):
        for chunk_size in chunk_sizes:
            sink = io.BytesIO()
            loader = HandoffLoader(sink.write)
            with self.assertRaises(LexiconError) as failure:
                loader.read(io.BytesIO(data), chunk_size)
            self.assertEqual(failure.exception.category, category, (category, chunk_size))
            # A rejected session must never deliver restored bytes.
            self.assertEqual(sink.getvalue(), b'')

    def test_bad_magic(self):
        self._expect(b'XLH1' + self.blob[4:], 'magic')

    def test_bad_version(self):
        data = bytearray(self.blob)
        data[4] = VERSION + 1
        self._expect(rebuild(bytes(data), self.header), 'version')

    def test_header_crc_corruption(self):
        data = bytearray(self.blob)
        data[25] ^= 0x01
        self._expect(bytes(data), 'crc')

    def test_trailer_sha_corruption(self):
        data = bytearray(self.blob)
        data[-1] ^= 0x01
        self._expect(bytes(data), 'sha256')

    def test_truncation_reports_physical_eof_at_every_length(self):
        for end in range(len(self.blob)):
            categories = set()
            offsets = set()
            for chunk_size in (1, 5, 64, BLOCK):
                loader = HandoffLoader()
                with self.assertRaises(LexiconError) as failure:
                    loader.read(io.BytesIO(self.blob[:end]), chunk_size)
                categories.add(failure.exception.category)
                offsets.add(failure.exception.offset)
            self.assertEqual(categories, {'truncated'}, end)
            self.assertEqual(offsets, {end}, end)  # zero-based physical EOF offset

    def test_trailing_data_reports_first_extra_byte(self):
        data = self.blob + b'surprise'
        for chunk_size in (1, 5, 64, BLOCK):
            loader = HandoffLoader()
            with self.assertRaises(LexiconError) as failure:
                loader.read(io.BytesIO(data), chunk_size)
            self.assertEqual((failure.exception.category, failure.exception.offset),
                             ('trailing', len(self.blob)))

    def test_corrupt_deflate_stream_rejected_split_independently(self):
        data = bytearray(self.blob)
        body_start = HEADER_SIZE
        data[body_start + 1] ^= 0xFF
        data = rebuild(bytes(data), self.header)
        categories = set()
        for chunk_size in (1, 2, 3, 7, 64, BLOCK):
            with self.assertRaises(LexiconError) as failure:
                HandoffLoader().read(io.BytesIO(data), chunk_size)
            categories.add(failure.exception.category)
        self.assertEqual(categories, {'deflate'})

    def test_declared_lengths_beyond_budgets_rejected(self):
        # Declared plain word stream exceeds the 8 MiB word-byte budget.
        head = struct.pack('<4sBIIIII', MAGIC, VERSION, 1, 10, WORD_BYTES + 1, 10, 8)
        head += struct.pack('<I', zlib.crc32(head))
        self._expect(head + b'\x00' * 20 + b'\x00' * DIGEST_SIZE, 'expansion-budget')
        # Payload plain length is not a whole multiple of eight for the record count.
        head = struct.pack('<4sBIIIII', MAGIC, VERSION, 1, 10, 4, 10, 7)
        head += struct.pack('<I', zlib.crc32(head))
        self._expect(head + b'\x00' * 20 + b'\x00' * DIGEST_SIZE, 'payload-budget')
        # Payload plain length cannot hold the declared record count.
        head = struct.pack('<4sBIIIII', MAGIC, VERSION, WORDS, 0, 0, 0, (WORDS - 1) * 8)
        head += struct.pack('<I', zlib.crc32(head))
        self._expect(head + b'\x00' * DIGEST_SIZE, 'payload-budget')
        # Record count above the 65536 hard limit (u32 can still encode the value).
        head = struct.pack('<4sBIIIII', MAGIC, VERSION, WORDS + 1, 0, 0, 0, (WORDS + 1) * 8)
        head += struct.pack('<I', zlib.crc32(head))
        self._expect(head + b'\x00' * DIGEST_SIZE, 'word-budget')

    def test_declared_total_over_stream_limit(self):
        huge = STREAM - HEADER_SIZE - DIGEST_SIZE + 1
        head = struct.pack('<4sBIIIII', MAGIC, VERSION, 0, huge, 0, 0, 0)
        head += struct.pack('<I', zlib.crc32(head))
        self._expect(head + b'x' + b'\x00' * DIGEST_SIZE, 'stream-budget')

    def test_semantic_duplicate_and_order_rejected(self):
        # Two records that decode to the same word once front coding is applied.
        good_rows = GOLD_ROWS
        good_blob, _ = pack_handoff(good_rows)
        header = parse_header(good_blob)
        words = front_code([(b'ab', 0), (b'ab', 0)])  # invalid: duplicate
        payloads = struct.pack('<QQ', 1, 2)
        cw = zlib.compressobj(6, zlib.DEFLATED, -15)
        coded_words = cw.compress(words) + cw.flush()
        cp = zlib.compressobj(6, zlib.DEFLATED, -15)
        coded_payloads = cp.compress(payloads) + cp.flush()
        head = struct.pack('<4sBIIIII', MAGIC, VERSION, 2, len(coded_words), len(words),
                           len(coded_payloads), len(payloads))
        head += struct.pack('<I', zlib.crc32(head))
        frame = head + coded_words + coded_payloads
        malformed = frame + hashlib.sha256(frame).digest()
        self._expect(malformed, 'word-order')

    def _frame(self, words, payloads, records):
        cw = zlib.compressobj(6, zlib.DEFLATED, -15)
        coded_words = cw.compress(words) + cw.flush()
        cp = zlib.compressobj(6, zlib.DEFLATED, -15)
        coded_payloads = cp.compress(payloads) + cp.flush()
        head = struct.pack('<4sBIIIII', MAGIC, VERSION, records,
                           len(coded_words), len(words), len(coded_payloads), len(payloads))
        head += struct.pack('<I', zlib.crc32(head))
        frame = head + coded_words + coded_payloads
        return frame + hashlib.sha256(frame).digest()

    def test_front_coding_malformations_rejected(self):
        payload = b'\x00' * 8
        for words, category in (
            (b'\x05\x01a', 'front-code'),              # common prefix longer than previous word
            (b'\x00\x80\x00a', 'front-code'),          # non-minimal ULEB (0 in two bytes)
            (b'\x00\x81\x80\x00a', 'front-code'),      # non-minimal ULEB (redundant group)
            (b'\x00' + b'\xff' * 10 + b'a', 'front-code'),  # overlong ULEB
            (b'\x00\x00', 'word-budget'),              # zero-length word
            (b'\x00\x81\x02' + b'a' * 257, 'word-budget'),  # 257-byte word
        ):
            self._expect(self._frame(words, payload, 1), category)

    def test_partial_frame_at_word_stream_end_is_rejected(self):
        # A complete frame for 'a' followed by an unparseable partial tail.
        # Checksums and budgets are all valid; only the record semantics are broken.
        payload = b'\x00' * 8
        for tail in (b'\x00', b'\x00\x80', b'\x00\x04xy'):
            self._expect(self._frame(b'\x00\x01a' + tail, payload, 1), 'front-code')
        # A stray word byte with a zero record count must likewise be refused.
        self._expect(self._frame(b'\x00', b'', 0), 'front-code')
        # The same diagnostics hold at every read chunk size.
        blob = self._frame(b'\x00\x01a\x00', payload, 1)
        categories = set()
        for chunk_size in (1, 2, 7, 64, BLOCK):
            with self.assertRaises(LexiconError) as failure:
                HandoffLoader().read(io.BytesIO(blob), chunk_size)
            categories.add(failure.exception.category)
        self.assertEqual(categories, {'front-code'})
        # A valid handoff leaves the state machine at a frame boundary with no buffer.
        good, _ = pack_handoff(GOLD_ROWS)
        loader = HandoffLoader()
        loader.read(io.BytesIO(good), 1)
        self.assertEqual(loader._stage, 0)
        self.assertEqual(bytes(loader._word_buf), b'')

    def test_decompression_cannot_exceed_declared_plain_length(self):
        # Header claims a tiny plain length but the deflate stream expands past it.
        big = b'\x00\x01a' * 4096
        cw = zlib.compressobj(6, zlib.DEFLATED, -15)
        coded_words = cw.compress(big) + cw.flush()
        payload = b'\x00' * 8
        cp = zlib.compressobj(6, zlib.DEFLATED, -15)
        coded_payloads = cp.compress(payload) + cp.flush()
        head = struct.pack('<4sBIIIII', MAGIC, VERSION, 1,
                           len(coded_words), 4, len(coded_payloads), len(payload))
        head += struct.pack('<I', zlib.crc32(head))
        frame = head + coded_words + coded_payloads
        malformed = frame + hashlib.sha256(frame).digest()
        self._expect(malformed, 'expansion-budget')

    def test_invalid_mlr1_inputs_are_rejected_by_packer(self):
        for data, category in (
            (b'XLRS', 'magic'),
            (raw([(b'w' * 257, 0)]), 'word-length'),
            (raw([GOLD_ROWS[0]] * 2), 'word-order'),
            (raw(GOLD_ROWS[::-1]), 'word-order'),
        ):
            with self.assertRaisesRegex(LexiconError, category):
                HandoffPacker().read(io.BytesIO(data))

    def test_reset_allows_next_valid_file_after_failure(self):
        loader = HandoffLoader()
        with self.assertRaises(LexiconError):
            loader.read(io.BytesIO(self.blob[:10]))
        # The failed instance stays dead until explicitly reset.
        with self.assertRaises(LexiconError):
            loader.feed(self.blob)
        loader.reset()
        restored = loader.read(io.BytesIO(self.blob))
        self.assertEqual(restored['restored'], raw(GOLD_ROWS))
        # A second reset with a fresh sink handles another legal handoff.
        other, _ = pack_handoff([(b'z', 9)])
        out = io.BytesIO()
        loader.reset(out.write)
        self.assertEqual(loader.read(io.BytesIO(other))['restored'], raw([(b'z', 9)]))
        self.assertEqual(raw_rows(out.getvalue()), [(b'z', 9)])

    def test_sink_contract_zero_progress_failure_and_reentry(self):
        for callback, expected in (
            (lambda _: 0, 'write-progress'),
            (lambda _: (_ for _ in ()).throw(RuntimeError('closed')), 'output-io'),
        ):
            with self.assertRaisesRegex(LexiconError, expected):
                HandoffLoader(callback).read(io.BytesIO(self.blob))
        # Short writes are retried until the full restoration is delivered.
        out = bytearray()
        HandoffLoader(lambda data: (out.extend(data[:1]), 1)[1]).read(io.BytesIO(self.blob), 1)
        self.assertEqual(bytes(out), raw(GOLD_ROWS))
        # reset() from inside a sink callback is a reentry error.
        loader = HandoffLoader()

        def reentrant(_):
            with self.assertRaisesRegex(LexiconError, 'reentry'):
                loader.reset()
            return 1

        loader.reset(reentrant)
        with self.assertRaisesRegex(LexiconError, 'reentry'):
            loader.read(io.BytesIO(self.blob))


class HandoffPublicationTests(unittest.TestCase):
    def setUp(self):
        import tempfile
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.directory = Path(self.temp.name)
        self.source = self.directory / 'source.mlr'
        self.handoff = self.directory / 'source.mlh'
        self.target = self.directory / 'restored.mlr'
        self.source.write_bytes(raw(GOLD_ROWS))
        self.env = os.environ.copy()
        self.env.pop('MLD_TEST_BARRIER', None)

    def cli(self, *args, **kwargs):
        return subprocess.run(COMMAND + list(map(str, args)), cwd=ROOT, env=self.env,
                              capture_output=True, timeout=20, **kwargs)

    def test_publish_round_trip_and_stdin(self):
        result = self.cli('handoff', self.source, '-o', self.handoff)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(json.loads(result.stdout)['words'], 2)
        back = self.cli('receive', self.handoff, '-o', self.target)
        self.assertEqual(back.returncode, 0, back.stderr)
        self.assertEqual(self.target.read_bytes(), self.source.read_bytes())
        # Stdin handoff one byte at a time.
        with subprocess.Popen(COMMAND + ['handoff', '-', '-o', str(self.handoff)], cwd=ROOT,
                              env=self.env, stdin=subprocess.PIPE,
                              stdout=subprocess.PIPE, stderr=subprocess.PIPE) as child:
            for byte in self.source.read_bytes():
                child.stdin.write(bytes([byte]))
            child.stdin.close()
            self.assertEqual(child.wait(timeout=20), 0, child.stderr.read())
        self.assertEqual(self.cli('receive', '-', '-o', self.target,
                                  input=self.handoff.read_bytes()).returncode, 0)
        self.assertEqual(self.target.read_bytes(), self.source.read_bytes())

    def test_bad_input_preserves_existing_target(self):
        self.target.write_bytes(b'previous complete artifact')
        original = self.target.read_bytes()
        result = self.cli('receive', self.source, '-o', self.target)  # MLR1 where MLH1 expected
        self.assertNotEqual(result.returncode, 0)
        self.assertEqual(json.loads(result.stderr)['error'], 'magic')
        self.assertEqual(self.target.read_bytes(), original)
        # Corrupt handoff also leaves the target untouched.
        good, _ = pack_handoff(GOLD_ROWS)
        broken = self.directory / 'broken.mlh'
        broken.write_bytes(good[:-1])
        result = self.cli('receive', broken, '-o', self.target)
        self.assertEqual(json.loads(result.stderr)['error'], 'truncated')
        self.assertEqual(self.target.read_bytes(), original)

    def test_rerun_after_failure_reopens_published_file(self):
        self.cli('handoff', self.source, '-o', self.handoff)
        broken = self.directory / 'broken.mlh'
        broken.write_bytes(self.handoff.read_bytes()[:-5])
        self.assertEqual(self.cli('receive', broken, '-o', self.target).returncode, 1)
        self.assertFalse(self.target.exists())
        ok = self.cli('receive', self.handoff, '-o', self.target)
        self.assertEqual(ok.returncode, 0, ok.stderr)
        self.assertEqual(self.target.read_bytes(), self.source.read_bytes())
        # Re-running to the same target replaces it atomically and still restores.
        again = self.cli('receive', self.handoff, '-o', self.target)
        self.assertEqual(again.returncode, 0, again.stderr)
        self.assertEqual(self.target.read_bytes(), self.source.read_bytes())

    def test_library_publish_modes_share_locking_contract(self):
        old = b'old bytes'
        self.target.write_bytes(old)
        with self.source.open('rb') as stream:
            publish('handoff', stream, self.handoff)
        with self.handoff.open('rb') as stream:
            publish('receive', stream, self.target)
        self.assertEqual(self.target.read_bytes(), self.source.read_bytes())
        # No scratch residue remains.
        self.assertEqual(list(self.directory.glob('.mld-*.stage')), [])

    def test_sigkill_before_replace_preserves_target_and_rerun_recovers(self):
        # First publish a valid handoff so receive has a legal source.
        self.assertEqual(self.cli('handoff', self.source, '-o', self.handoff).returncode, 0)
        original = b'previous complete artifact'
        self.target.write_bytes(original)
        barrier_env = self.env | {'MLD_TEST_BARRIER': '1'}
        child = subprocess.Popen(COMMAND + ['receive', str(self.handoff), '-o', str(self.target)],
                                 cwd=ROOT, env=barrier_env,
                                 stdout=subprocess.PIPE, stderr=subprocess.PIPE)
        try:
            with selectors.DefaultSelector() as selector:
                selector.register(child.stderr, selectors.EVENT_READ)
                self.assertTrue(selector.select(8), 'child never reached the barrier')
            self.assertEqual(child.stderr.readline(),
                             b'test-barrier: staged, verified, synced\n')
            # A second writer is rejected by the non-blocking lock.
            busy = self.cli('receive', self.handoff, '-o', self.target)
            self.assertEqual(json.loads(busy.stderr)['error'], 'busy')
            child.send_signal(signal.SIGKILL)
            child.communicate(timeout=5)
            self.assertEqual(child.returncode, -signal.SIGKILL)
        finally:
            if child.poll() is None:
                child.kill()
                child.communicate(timeout=5)
        # The target is byte-for-byte preserved and the staged file remains.
        self.assertEqual(self.target.read_bytes(), original)
        self.assertEqual(len(list(self.directory.glob('.mld-*.stage'))), 1)
        # A corrected rerun reopens the published path and restores the lexicon.
        recovered = self.cli('receive', self.handoff, '-o', self.target)
        self.assertEqual(recovered.returncode, 0, recovered.stderr)
        self.assertEqual(self.target.read_bytes(), self.source.read_bytes())
        self.assertEqual(list(self.directory.glob('.mld-*.stage')), [])


if __name__ == '__main__':
    unittest.main()
