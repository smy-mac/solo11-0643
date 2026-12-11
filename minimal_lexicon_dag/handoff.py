"""Compact handoff (MLH1): transport an ordered MLR1 lexicon without graph limits.

The sender parses a valid MLR1 stream and rewrites it into two independently
described raw-DEFLATE streams: a front-coded word stream (common-prefix
reference to the previous word) and a fixed-width payload stream.  No DAG is
built, so lexicons that exceed the MLD1 graph budgets can still be handed off.

The receiver validates framing, checksums, stream budgets and the full record
semantics (strictly ascending unique words, record count, word length,
word-byte and payload budgets, true EOF) before a single restored MLR1 byte
is delivered to the caller.  Every parser follows the same
feed/finish/reset contract as the MLR1/MLD1 readers in
:mod:`minimal_lexicon_dag.core`.
"""
from hashlib import sha256
import struct
import zlib

from .core import BLOCK, DEPTH, STREAM, WORD_BYTES, WORDS, LexiconError, _Reader, uleb, write_all

MAGIC = b'MLH1'
VERSION = 1
LEVEL = 6
# magic(4) version(1) count(4) four u32 fields(16) crc32(4)
HEADER_SIZE = 29
DIGEST_SIZE = 32
PAYLOAD_WIDTH = 8
# The restored MLR1 stream is bounded by the same 16 MiB stream limit.
RESTORED_LIMIT = STREAM
MAX_ULEB = 10


def _compressor():
    return zlib.compressobj(LEVEL, zlib.DEFLATED, -zlib.MAX_WBITS)


def front_code(records):
    """Return the canonical front-coded word stream for sorted MLR1 records."""
    out = bytearray()
    previous = b''
    for word, _ in records:
        common = 0
        ceiling = min(len(word), len(previous))
        while common < ceiling and word[common] == previous[common]:
            common += 1
        out.append(common)
        out += uleb(len(word) - common)
        out += word[common:]
        previous = word
    return bytes(out)


class HandoffPacker(_Reader):
    """Parse MLR1 input and emit a canonical MLH1 handoff file to the sink."""

    def _parse(self):
        self.at_boundary = False
        self.records = 0
        self.word_bytes = 0
        self.previous = b''
        self.word_stream = bytearray()
        self.payload_stream = bytearray()
        yield from self._magic(b'MLR1')
        while True:
            self.at_boundary = True
            start = self.offset
            length = int.from_bytes((yield 2), 'little')
            self.at_boundary = False
            if not 1 <= length <= DEPTH:
                self._fail('word-length', start)
            if self.records == WORDS or self.word_bytes + length > WORD_BYTES:
                self._fail('word-budget', start)
            word = bytes((yield length))
            if word <= self.previous:
                self._fail('word-order', start + 2)
            payload = int.from_bytes((yield 8), 'little')
            common = 0
            ceiling = min(length, len(self.previous))
            while common < ceiling and word[common] == self.previous[common]:
                common += 1
            self.word_stream.append(common)
            self.word_stream += uleb(length - common)
            self.word_stream += word[common:]
            self.payload_stream += struct.pack('<Q', payload)
            self.previous = word
            self.records += 1
            self.word_bytes += length

    def _finish(self):
        if not self.at_boundary or self._buffer:
            self._fail('truncated', self.offset)
        if len(self.payload_stream) != self.records * PAYLOAD_WIDTH:
            self._fail('payload-budget', self.offset)
        words = bytes(self.word_stream)
        payloads = bytes(self.payload_stream)
        compressor = _compressor()
        coded_words = compressor.compress(words) + compressor.flush()
        compressor = _compressor()
        coded_payloads = compressor.compress(payloads) + compressor.flush()
        header = struct.pack('<4sBIIIII', MAGIC, VERSION, self.records,
                             len(coded_words), len(words),
                             len(coded_payloads), len(payloads))
        header += struct.pack('<I', zlib.crc32(header))
        frame = header + coded_words + coded_payloads
        total = len(frame) + DIGEST_SIZE
        if total > STREAM:
            self._fail('stream-budget', STREAM)
        if self.sink is not None:
            write_all(self.sink, frame)
            write_all(self.sink, sha256(frame).digest())
        result = {'words': self.records, 'word_bytes': self.word_bytes,
                  'handoff_bytes': total, 'word_stream': len(words),
                  'payload_stream': len(payloads)}
        self.word_stream.clear()
        self.payload_stream.clear()
        return result


class _StreamValidator:
    """Bounded incremental raw-DEFLATE decompressor with explicit budgets."""

    def __init__(self, loader, compressed_limit, plain_limit):
        self._loader = loader
        self._compressed_limit = compressed_limit
        self._plain_limit = plain_limit
        self._zlib = zlib.decompressobj(-zlib.MAX_WBITS)
        self.consumed = 0
        self.plain_len = 0

    def push(self, chunk):
        """Decompress one compressed chunk, honouring the declared length."""
        remaining = self._compressed_limit - self.consumed
        if remaining <= 0:
            return b''
        part = bytes(memoryview(chunk)[:min(remaining, BLOCK)])
        self.consumed += len(part)
        pieces = bytearray()
        try:
            pending = part
            while True:
                plain = self._zlib.decompress(pending, max_length=BLOCK)
                pieces += plain
                tail = self._zlib.unconsumed_tail
                if tail:
                    # Output cap hit: the leftover compressed input must be re-fed.
                    pending = tail
                    continue
                break
            self.plain_len += len(pieces)
            if self.plain_len > self._plain_limit:
                self._loader._fail('expansion-budget', self._plain_limit)
            return bytes(pieces)
        except zlib.error:
            self._loader._fail('deflate', self._loader.offset)

    def finish(self, expected_plain):
        if self.consumed != self._compressed_limit or not self._zlib.eof or self._zlib.unused_data:
            self._loader._fail('deflate', self._loader.offset)
        tail = self._zlib.flush()
        self.plain_len += len(tail)
        if self.plain_len != expected_plain or self.plain_len > self._plain_limit:
            self._loader._fail('expansion-budget', self._plain_limit)
        return tail


class HandoffLoader(_Reader):
    """Validate MLH1 and restore byte-identical MLR1 only after true EOF."""

    def _parse(self):
        self._word_frames_data = []
        self._restored_len = 0
        self._frame_digest = sha256()
        yield from self._magic(MAGIC)
        head = yield HEADER_SIZE - 4
        self._frame_digest.update(MAGIC)
        self._frame_digest.update(head)
        (version, records, words_coded, words_plain,
         payloads_coded, payloads_plain, coded_crc) = struct.unpack('<BIIIIII', head)
        if version != VERSION:
            self._fail('version', 4)
        if records > WORDS:
            self._fail('word-budget', 5)
        if words_plain > WORD_BYTES:
            self._fail('expansion-budget', 13)
        if payloads_plain != records * PAYLOAD_WIDTH or payloads_plain > WORDS * PAYLOAD_WIDTH:
            self._fail('payload-budget', 21)
        declared_total = HEADER_SIZE + words_coded + payloads_coded + DIGEST_SIZE
        if declared_total > STREAM:
            self._fail('stream-budget', STREAM)
        if coded_crc != zlib.crc32(MAGIC + head[:21]):
            self._fail('crc', 25)
        self._records = records
        self._declared_total = declared_total
        word_validator = _StreamValidator(self, words_coded, words_plain)
        payload_validator = _StreamValidator(self, payloads_coded, payloads_plain)
        self._init_word_state()
        if words_coded:
            while word_validator.consumed < words_coded:
                chunk = yield min(words_coded - word_validator.consumed, BLOCK)
                self._frame_digest.update(chunk)
                self._consume_words(word_validator.push(chunk))
        word_validator.finish(words_plain)
        # Every decompressed word byte must form a complete frame: no dangling
        # common byte, ULEB continuation or partial suffix may remain.
        if self._word_frames != records or self._stage or self._word_buf:
            self._fail('front-code', self._stream_pos)
        if self._word_bytes_total > WORD_BYTES:
            self._fail('word-bytes', 13)
        self._init_payload_state()
        if payloads_coded:
            while payload_validator.consumed < payloads_coded:
                chunk = yield min(payloads_coded - payload_validator.consumed, BLOCK)
                self._frame_digest.update(chunk)
                self._consume_payloads(payload_validator.push(chunk))
        payload_validator.finish(payloads_plain)
        if self._payload_index != records or self._payload_carry:
            self._fail('payload-budget', self._stream_pos)
        trailer = yield DIGEST_SIZE
        if trailer != self._frame_digest.digest():
            self._fail('sha256', self.offset - DIGEST_SIZE)
        assembled = bytearray()
        payload_view = memoryview(self._payload_data)
        for index, frame in enumerate(self._word_frames_data):
            assembled += frame
            assembled += payload_view[index * PAYLOAD_WIDTH:(index + 1) * PAYLOAD_WIDTH]
        self._result = bytes(assembled)
        yield None

    def _init_word_state(self):
        self._word_frames = 0
        self._word_bytes_total = 0
        self._previous = b''
        self._word_buf = bytearray()
        self._consumed_plain = 0
        self._stream_pos = 0
        self._stage = 0          # 0: common byte, 1: suffix ULEB128, 2: suffix bytes
        self._common = 0
        self._suffix_len = 0
        self._uleb = bytearray()

    def _init_payload_state(self):
        self._payload_index = 0
        self._payload_carry = bytearray()
        self._payload_data = bytearray()
        self._stream_pos = 0

    def _track_frame(self, frame):
        # Bounded by 65536 records * (2 + 256) plus the 8 MiB word-byte budget.
        if self._restored_len + len(frame) > RESTORED_LIMIT:
            self._fail('stream-budget', RESTORED_LIMIT)
        self._word_frames_data.append(frame)
        self._restored_len += len(frame)

    def _consume_words(self, chunk):
        if not chunk:
            return
        self._word_buf += chunk
        index = 0

        def absolute(position):
            return self._consumed_plain + position

        while index < len(self._word_buf):
            if self._stage == 0:
                common = self._word_buf[index]
                if common > len(self._previous):
                    self._fail('front-code', absolute(index))
                self._common = common
                index += 1
                self._stage = 1
                self._uleb = bytearray()
            if self._stage == 1:
                start = index
                while index < len(self._word_buf) and self._word_buf[index] & 0x80:
                    if len(self._uleb) >= MAX_ULEB - 1:
                        self._fail('front-code', absolute(index))
                    self._uleb.append(self._word_buf[index])
                    index += 1
                if index == len(self._word_buf):
                    break  # terminating byte arrives in a later chunk
                self._uleb.append(self._word_buf[index])
                index += 1
                suffix_len = self._decode_uleb(bytes(self._uleb), absolute(start))
                word_len = self._common + suffix_len
                if not 1 <= word_len <= DEPTH or self._word_frames >= WORDS:
                    self._fail('word-budget', absolute(start))
                if self._word_bytes_total + word_len > WORD_BYTES:
                    self._fail('word-budget', absolute(start))
                self._suffix_len = suffix_len
                self._stage = 2
            if self._stage == 2:
                if len(self._word_buf) - index < self._suffix_len:
                    break
                suffix = bytes(self._word_buf[index:index + self._suffix_len])
                index += self._suffix_len
                word = self._previous[:self._common] + suffix
                if word <= self._previous:
                    self._fail('word-order', absolute(index))
                self._track_frame(struct.pack('<H', len(word)) + word)
                self._previous = word
                self._word_frames += 1
                self._word_bytes_total += len(word)
                self._stage = 0
        # Keep only the unconsumed tail (a partial ULEB terminator or suffix).
        if index:
            del self._word_buf[:index]
            self._consumed_plain += index
        self._stream_pos = self._consumed_plain + len(self._word_buf)

    def _decode_uleb(self, blob, error_offset):
        value = 0
        for index, byte in enumerate(blob):
            if index == MAX_ULEB - 1 and (byte > 1 or byte & 0x80):
                self._fail('front-code', error_offset)
            value |= (byte & 127) << (7 * index)
            if not byte & 0x80:
                # Shortest form: a terminating 0x00 after prior groups is redundant.
                if index and byte == 0:
                    self._fail('front-code', error_offset)
                return value
        self._fail('front-code', error_offset)

    def _consume_payloads(self, chunk):
        if not chunk:
            return
        self._stream_pos += len(chunk)
        data = bytes(self._payload_carry) + bytes(chunk)
        usable = len(data) - len(data) % PAYLOAD_WIDTH
        complete = data[:usable]
        if self._payload_index + len(complete) // PAYLOAD_WIDTH > self._records:
            self._fail('payload-budget', self._stream_pos)
        if self._restored_len + len(complete) > RESTORED_LIMIT:
            self._fail('stream-budget', RESTORED_LIMIT)
        self._payload_data += complete
        self._restored_len += len(complete)
        self._payload_index += len(complete) // PAYLOAD_WIDTH
        self._payload_carry = data[usable:]

    def _finish(self):
        if self._need is not None:
            self._fail('truncated', self.offset)
        if self.offset != self._declared_total:
            self._fail('trailing', self._declared_total)
        restored = b'MLR1' + bytes(self._result)
        if len(restored) > RESTORED_LIMIT:
            self._fail('stream-budget', RESTORED_LIMIT)
        self.restoration = None
        if self.sink is not None:
            digest = sha256()
            length = 0

            def emit(data):
                nonlocal length
                write_all(self.sink, data)
                digest.update(data)
                length += len(data)

            emit(restored)
            self.restoration = (length, digest.hexdigest())
        self._word_frames_data.clear()
        self._payload_data.clear()
        return {'words': self._records, 'restored_bytes': len(restored), 'restored': restored}

    def reset(self, sink=None):
        super().reset(sink)
        self.restoration = None
