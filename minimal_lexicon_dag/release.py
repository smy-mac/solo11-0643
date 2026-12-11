"""Sharded release delivery for ordered MLR1 word tables.

A *release* is a trusted MLC1 catalog (``catalog.mlc``) plus independently
valid MLD1 shard files (``shards/<name>.mld``).  Each shard carries one
contiguous, non-overlapping segment of the globally sorted vocabulary and is
itself a canonical MLD1 artifact accepted by the existing ``verify`` and
``decode`` paths.

The query side never opens a shard while loading the catalog.  Routing by the
catalog's boundary words sends one request to at most one shard.  A shard that
is missing, truncated, garbage-tailed, replaced, or semantically invalid makes
the request ``unavailable`` -- never a fabricated miss -- while every other
shard keeps serving.
"""
from bisect import bisect_right
from dataclasses import dataclass
from hashlib import sha256
import io
import os
from pathlib import Path
import re
import struct
import tempfile
from zlib import crc32

from .core import (
    BLOCK,
    DEPTH,
    STREAM,
    WORDS,
    WORD_BYTES,
    LexiconError,
    PackLoader,
    RawBuilder,
    _Reader,
)

CATALOG_MAGIC = b'MLC1'
CATALOG_VERSION = 1
CATALOG_NAME = 'catalog.mlc'
SHARDS_DIRNAME = 'shards'

#: Hard maximum of one complete shard file.
SHARD_FILE_LIMIT = 131_072
#: Maximum bytes requested in one shard stream read.
SHARD_READ_MAX = 64 << 10
#: Maximum bytes actually fetched for one request, including the one-byte
#: probe used to confirm an over-limit tail.
SHARD_FETCH_LIMIT = SHARD_FILE_LIMIT + 1
NAME_MAX = 128
NAME_RE = re.compile(rb'[A-Za-z0-9][A-Za-z0-9._-]{0,127}\Z')

STATUS_FOUND = 'found'
STATUS_ABSENT = 'absent'
STATUS_UNAVAILABLE = 'unavailable'


class ReleaseError(LexiconError):
    """Base class for shard-release catalog and delivery errors."""


class CatalogError(ReleaseError):
    """The release catalog is truncated, framed badly or internally inconsistent."""


class ShardUnavailable(ReleaseError):
    """The routed shard cannot be fetched or proven to match the catalog."""

    def __init__(self, category, shard=None, offset=None):
        self.shard = shard
        super().__init__(category, offset)


# ---------------------------------------------------------------------------
# MLR1 record framing (the same wire record used by the core format)
# ---------------------------------------------------------------------------

def record_frame(word, payload):
    if not isinstance(word, bytes):
        raise ReleaseError('word')
    return struct.pack('<H', len(word)) + word + struct.pack('<Q', payload)


def mlr_bytes(rows):
    return b'MLR1' + b''.join(record_frame(word, payload) for word, payload in rows)


def parse_mlr1(data):
    """Strictly parse a complete MLR1 byte string into ``(word, payload)`` rows."""
    if not isinstance(data, (bytes, bytearray, memoryview)) or bytes(data[:4]) != b'MLR1':
        raise ReleaseError('mlr-magic')
    data = bytes(data)
    cursor = 4
    rows = []
    previous = b''
    while cursor < len(data):
        if len(data) - cursor < 2:
            raise ReleaseError('mlr-truncated', cursor)
        length = struct.unpack_from('<H', data, cursor)[0]
        cursor += 2
        if not 1 <= length <= DEPTH:
            raise ReleaseError('mlr-word-length', cursor - 2)
        if len(data) - cursor < length + 8:
            raise ReleaseError('mlr-truncated', cursor)
        word = data[cursor:cursor + length]
        cursor += length
        payload = struct.unpack_from('<Q', data, cursor)[0]
        cursor += 8
        if word <= previous:
            raise ReleaseError('mlr-word-order', cursor)
        previous = word
        rows.append((word, payload))
    return rows


class MlrScanner(_Reader):
    """Stream-validate a whole ordered MLR1 source and collect its records.

    Unlike :class:`RawBuilder` this never builds the unified DAG, so an input
    whose whole graph would exceed the MLD1 state budget is still accepted.
    """

    def _parse(self):
        self.records = []
        self.previous = b''
        self.word_bytes = 0
        self.at_boundary = True
        yield from self._magic(b'MLR1')
        while True:
            self.at_boundary = True
            start = self.offset
            length = int.from_bytes((yield 2), 'little')
            self.at_boundary = False
            if not 1 <= length <= DEPTH:
                self._fail('word-length', start)
            if len(self.records) == WORDS or self.word_bytes + length > WORD_BYTES:
                self._fail('word-budget', start)
            word = bytes((yield length))
            if word <= self.previous:
                self._fail('word-order', start + 2)
            payload = int.from_bytes((yield 8), 'little')
            self.previous = word
            self.records.append((word, payload))
            self.word_bytes += length

    def _finish(self):
        if not self.at_boundary or self._buffer:
            self._fail('truncated', self.offset)
        return self.records


def scan_mlr1(source, chunk_size=BLOCK):
    """Read a sequential MLR1 source to legal EOF and return its rows."""
    scanner = MlrScanner()
    return scanner.read(source, chunk_size)


# ---------------------------------------------------------------------------
# Catalog (MLC1) wire format
# ---------------------------------------------------------------------------

@dataclass(frozen=True, slots=True)
class CatalogEntry:
    shard_id: int
    name: str
    length: int
    sha256: bytes
    start: int
    count: int
    first: bytes
    last: bytes
    segment_sha256: bytes


@dataclass(frozen=True, slots=True)
class Catalog:
    total_words: int
    source_length: int
    source_sha256: bytes
    entries: tuple
    digest: str

    def entry_for_word(self, word):
        firsts = tuple(entry.first for entry in self.entries)
        index = bisect_right(firsts, word) - 1
        return self.entries[index] if index >= 0 else None

    def entry_for_index(self, index):
        starts = tuple(entry.start for entry in self.entries)
        position = bisect_right(starts, index) - 1
        return self.entries[position] if position >= 0 else None


class _Cursor:
    __slots__ = ('data', 'pos')

    def __init__(self, data):
        self.data = data
        self.pos = 0

    def take(self, size, category='catalog-truncated'):
        if size < 0 or self.pos + size > len(self.data):
            raise CatalogError(category, self.pos)
        chunk = self.data[self.pos:self.pos + size]
        self.pos += size
        return chunk

    def u8(self):
        return self.take(1)[0]

    def u16(self):
        return struct.unpack('<H', self.take(2))[0]

    def u32(self):
        return struct.unpack('<I', self.take(4))[0]

    def u64(self):
        return struct.unpack('<Q', self.take(8))[0]


def build_catalog(total_words, source_length, source_sha256, entries):
    """Serialize an MLC1 catalog.  ``entries`` are :class:`CatalogEntry`."""
    if len(entries) > WORDS:
        raise ReleaseError('catalog-count')
    body = bytearray(CATALOG_MAGIC)
    body += struct.pack('<BBH', CATALOG_VERSION, 0, 0)
    body += struct.pack('<Q', total_words)
    body += struct.pack('<Q', source_length)
    body += bytes(source_sha256)
    body += struct.pack('<I', len(entries))
    for entry in entries:
        name = entry.name.encode('ascii')
        if not 1 <= len(name) <= NAME_MAX or NAME_RE.match(name) is None:
            raise ReleaseError('catalog-name')
        body += struct.pack('<I', entry.shard_id)
        body += struct.pack('<B', len(name))
        body += name
        body += struct.pack('<I', entry.length)
        body += bytes(entry.sha256)
        body += struct.pack('<Q', entry.start)
        body += struct.pack('<I', entry.count)
        body += struct.pack('<H', len(entry.first)) + entry.first
        body += struct.pack('<H', len(entry.last)) + entry.last
        body += bytes(entry.segment_sha256)
    crc = crc32(body) & 0xFFFFFFFF
    trailer = sha256(body + struct.pack('<I', crc)).digest()
    return bytes(body) + struct.pack('<I', crc) + trailer


def load_catalog(data):
    """Parse and fully validate trusted MLC1 catalog bytes."""
    if not isinstance(data, (bytes, bytearray, memoryview)):
        raise CatalogError('catalog-bytes')
    data = bytes(data)
    cursor = _Cursor(data)
    if cursor.take(4) != CATALOG_MAGIC:
        raise CatalogError('catalog-magic', 0)
    version = cursor.u8()
    flags = cursor.u8()
    reserved = cursor.u16()
    if version != CATALOG_VERSION:
        raise CatalogError('catalog-version', 4)
    if flags != 0:
        raise CatalogError('catalog-flags', 5)
    if reserved != 0:
        raise CatalogError('catalog-reserved', 6)
    total_words = cursor.u64()
    source_length = cursor.u64()
    source_sha = cursor.take(32)
    shard_count = cursor.u32()
    if total_words > WORDS or shard_count > WORDS:
        raise CatalogError('catalog-count', 56)
    if not 4 <= source_length <= STREAM:
        raise CatalogError('catalog-source', 16)

    entries = []
    seen_names = set()
    for ordinal in range(shard_count):
        entry_offset = cursor.pos
        shard_id = cursor.u32()
        if shard_id != ordinal:
            raise CatalogError('catalog-entry-id', entry_offset)
        name_len = cursor.u8()
        if not 1 <= name_len <= NAME_MAX:
            raise CatalogError('catalog-name', cursor.pos - 1)
        name_bytes = cursor.take(name_len, 'catalog-name')
        if NAME_RE.match(name_bytes) is None:
            raise CatalogError('catalog-name', cursor.pos - name_len)
        name = name_bytes.decode('ascii')
        if name in seen_names:
            raise CatalogError('catalog-name', entry_offset)
        seen_names.add(name)
        length = cursor.u32()
        if not 1 <= length <= SHARD_FILE_LIMIT:
            raise CatalogError('catalog-length', cursor.pos - 4)
        shard_digest = cursor.take(32)
        start = cursor.u64()
        count = cursor.u32()
        if not 1 <= count <= WORDS:
            raise CatalogError('catalog-count', cursor.pos - 4)
        first_len = cursor.u16()
        if not 1 <= first_len <= DEPTH:
            raise CatalogError('catalog-boundary-length', cursor.pos - 2)
        first = cursor.take(first_len, 'catalog-boundary')
        last_len = cursor.u16()
        if not 1 <= last_len <= DEPTH:
            raise CatalogError('catalog-boundary-length', cursor.pos - 2)
        last = cursor.take(last_len, 'catalog-boundary')
        segment_digest = cursor.take(32)
        entries.append(CatalogEntry(
            shard_id=ordinal, name=name, length=length, sha256=shard_digest,
            start=start, count=count, first=bytes(first), last=bytes(last),
            segment_sha256=segment_digest))

    remaining = len(data) - cursor.pos
    if remaining < 36:
        raise CatalogError('catalog-truncated', cursor.pos)
    if remaining > 36:
        raise CatalogError('catalog-trailing', cursor.pos + 36)
    encoded_crc = cursor.take(4)
    encoded_sha = cursor.take(32)
    body_end = cursor.pos - 36
    if int.from_bytes(encoded_crc, 'little') != crc32(data[:body_end]) & 0xFFFFFFFF:
        raise CatalogError('catalog-crc', body_end)
    if encoded_sha != sha256(data[:body_end + 4]).digest():
        raise CatalogError('catalog-sha256', body_end + 4)

    # Semantic consistency: contiguous, non-overlapping, ordered segments and
    # counts that exactly partition the declared total vocabulary.
    expected_start = 0
    for entry in entries:
        if entry.start != expected_start:
            raise CatalogError('catalog-segment', 0)
        if entry.first > entry.last:
            raise CatalogError('catalog-boundary-order', 0)
        expected_start += entry.count
    if expected_start != total_words:
        raise CatalogError('catalog-count', 0)
    for previous, current in zip(entries, entries[1:]):
        if previous.last >= current.first:
            raise CatalogError('catalog-overlap', 0)
    if total_words == 0 and entries:
        raise CatalogError('catalog-count', 0)

    return Catalog(total_words, source_length, bytes(source_sha), tuple(entries),
                   encoded_sha.hex())


# ---------------------------------------------------------------------------
# Deterministic segmentation
# ---------------------------------------------------------------------------

def build_shard_pack(rows):
    """Build the canonical MLD1 bytes for one contiguous segment."""
    sink = io.BytesIO()
    RawBuilder(sink.write).read(io.BytesIO(mlr_bytes(rows)))
    return sink.getvalue()


def plan_segments(rows, cap=SHARD_FILE_LIMIT):
    """Split ordered rows into maximal consecutive segments fitting ``cap``.

    Boundaries are found by memoized binary search over actual canonical MLD1
    builds, so the result depends only on the records -- never on the read
    chunking of the source stream.  Every returned pack is independently a
    valid MLD1 not exceeding ``cap``.
    """
    total = len(rows)
    planned = []
    start = 0
    while start < total:
        remaining = total - start
        cache = {}

        def fits(length, _start=start):
            if length in cache:
                return cache[length]
            try:
                pack = build_shard_pack(rows[_start:_start + length])
            except LexiconError:
                result = (False, None)
            else:
                result = (len(pack) <= cap, pack if len(pack) <= cap else None)
            cache[length] = result
            return result

        if not fits(1)[0]:
            # A single record has at most a 256-byte word and always builds a
            # tiny chain; reaching here means the input violates MLR1 limits.
            raise ReleaseError('shard-word-budget')
        left, right, best = 1, remaining, 1
        while left <= right:
            middle = (left + right) // 2
            ok, _pack = fits(middle)
            if ok:
                best = middle
                left = middle + 1
            else:
                right = middle - 1
        ok, pack = fits(best)
        if not ok or pack is None:
            raise ReleaseError('shard-plan')
        planned.append((start, start + best, pack))
        start += best
    return planned


# ---------------------------------------------------------------------------
# Production: scan source, plan, write immutable shards, commit catalog last
# ---------------------------------------------------------------------------

def _fsync_directory(path):
    fd = os.open(os.fspath(path), os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def _atomic_write(path, data, mode=0o644):
    directory = path.parent
    fd, temporary = tempfile.mkstemp(dir=directory, prefix='.' + path.name + '.',
                                      suffix='.tmp')
    try:
        with os.fdopen(fd, 'wb') as handle:
            os.fchmod(handle.fileno(), mode)
            handle.write(data)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(temporary, path)
    except BaseException:
        try:
            os.unlink(temporary)
        except FileNotFoundError:
            pass
        raise


def produce_release(source, release_dir, *, chunk_size=BLOCK, cap=SHARD_FILE_LIMIT):
    """Produce a usable release directory from an ordered MLR1 byte stream.

    The source is read and validated to legal EOF first.  All shard files are
    written and read-back verified before the catalog is atomically published;
    the catalog is the commit marker, so a failed source or shard write leaves
    any previous release of the same directory usable.
    """
    release = Path(release_dir)
    if release.exists() and not release.is_dir():
        raise ReleaseError('release-type')
    if type(cap) is not int or not 1 <= cap <= SHARD_FILE_LIMIT:
        raise ReleaseError('shard-cap')
    scanner = MlrScanner()
    rows = scanner.read(source, chunk_size)
    # MLR1 framing is canonical, so re-encoding the parsed records must be
    # byte-identical to the validated source stream (same guarantee the
    # single-artifact publication relies on for its restore check).
    source_mlr = mlr_bytes(rows)
    if len(source_mlr) != scanner.offset or sha256(source_mlr).digest() != scanner.input_hash.digest():
        raise ReleaseError('source-canonical')
    source_length = scanner.offset
    source_sha = scanner.input_hash.digest()

    planned = plan_segments(rows, cap)

    release.mkdir(parents=True, exist_ok=True)
    shards_dir = release / SHARDS_DIRNAME
    if shards_dir.exists() and not shards_dir.is_dir():
        raise ReleaseError('release-type')
    shards_dir.mkdir(parents=True, exist_ok=True)

    entries = []
    shard_reports = []
    for shard_id, (start, end, pack) in enumerate(planned):
        if len(pack) > cap:
            raise ReleaseError('shard-size', shard_id)
        segment_rows = rows[start:end]
        segment_frames = b''.join(record_frame(word, payload) for word, payload in segment_rows)
        shard_digest = sha256(pack).digest()
        name = f's-{shard_digest.hex()}.mld'
        target = shards_dir / name
        _atomic_write(target, pack)
        _fsync_directory(shards_dir)
        # Read the delivered bytes back and prove the written artifact is the
        # exact declared shard and passes the independent MLD1 validation.
        delivered = target.read_bytes()
        entry = CatalogEntry(
            shard_id=shard_id, name=name, length=len(delivered),
            sha256=sha256(delivered).digest(), start=start, count=end - start,
            first=segment_rows[0][0], last=segment_rows[-1][0],
            segment_sha256=sha256(segment_frames).digest())
        verify_shard_blob(entry, delivered)
        entries.append(entry)
        shard_reports.append({
            'id': shard_id, 'name': name, 'bytes': len(delivered),
            'sha256': entry.sha256.hex(), 'start': start, 'count': end - start,
            'first': entry.first.hex(), 'last': entry.last.hex(),
            'segment_sha256': entry.segment_sha256.hex()})

    catalog_bytes = build_catalog(len(rows), source_length, source_sha, entries)
    catalog_path = release / CATALOG_NAME
    _atomic_write(catalog_path, catalog_bytes)
    _fsync_directory(release)

    return {
        'release_dir': str(release),
        'catalog': str(catalog_path),
        'catalog_bytes': len(catalog_bytes),
        'catalog_sha256': sha256(catalog_bytes).hexdigest(),
        'total_words': len(rows),
        'source_bytes': source_length,
        'source_sha256': source_sha.hex(),
        'shards': shard_reports,
    }


def produce_release_file(path, release_dir, **kwargs):
    with open(os.fspath(path), 'rb') as source:
        return produce_release(source, release_dir, **kwargs)


# ---------------------------------------------------------------------------
# Query-side fetch and verification
# ---------------------------------------------------------------------------

class FetchMeter:
    """Observes one request's shard stream reads for the offline regression."""

    __slots__ = ('request_sizes', 'got_sizes', 'bytes_read', 'max_request')

    def __init__(self):
        self.request_sizes = []
        self.got_sizes = []
        self.bytes_read = 0
        self.max_request = 0

    def record(self, wanted, got):
        self.request_sizes.append(wanted)
        self.got_sizes.append(len(got))
        self.max_request = max(self.max_request, wanted)
        self.bytes_read += len(got)


def _read_once(stream, wanted, meter):
    chunk = stream.read(wanted)
    if not isinstance(chunk, (bytes, bytearray, memoryview)):
        raise ShardUnavailable('shard-io')
    chunk = bytes(chunk)
    if len(chunk) > wanted:
        raise ShardUnavailable('shard-io')
    if meter is not None:
        meter.record(wanted, chunk)
    return chunk


def fetch_shard_bytes(stream, entry, meter=None):
    """Drain one shard stream under the 64 KiB-request / 131073-byte budget."""
    blob = bytearray()
    while len(blob) < SHARD_FILE_LIMIT:
        wanted = min(SHARD_READ_MAX, SHARD_FILE_LIMIT - len(blob))
        chunk = _read_once(stream, wanted, meter)
        if not chunk:
            break
        blob.extend(chunk)
        if meter is not None and meter.bytes_read > SHARD_FETCH_LIMIT:
            raise ShardUnavailable('read-budget', entry.shard_id)
    if len(blob) == SHARD_FILE_LIMIT:
        # One extra byte confirms whether an over-limit tail exists.
        tail = _read_once(stream, 1, meter)
        if tail:
            raise ShardUnavailable('shard-oversize', entry.shard_id)
        if meter is not None and meter.bytes_read > SHARD_FETCH_LIMIT:
            raise ShardUnavailable('read-budget', entry.shard_id)
    return bytes(blob)


@dataclass(frozen=True, slots=True)
class LoadedShard:
    graph: object
    records: tuple


def verify_shard_blob(entry, data):
    """Validate a fetched shard against its catalog entry.

    Runs the existing strict MLD1 verifier (checksums, graph semantics and
    EOF via the byte stream) and then confirms the declared identity, length,
    segment boundaries, word count and exact segment record hash.
    """
    if len(data) != entry.length:
        raise ShardUnavailable('shard-length', entry.shard_id)
    if sha256(data).digest() != entry.sha256:
        raise ShardUnavailable('shard-identity', entry.shard_id)

    restored = bytearray()

    def sink(chunk):
        restored.extend(chunk)
        return len(chunk)

    loader = PackLoader(sink)
    try:
        graph = loader.read(io.BytesIO(data), SHARD_READ_MAX)
    except LexiconError as exc:
        raise ShardUnavailable(f'shard-{exc.category}', entry.shard_id, exc.offset) from exc

    try:
        records = tuple(parse_mlr1(bytes(restored)))
    except ReleaseError as exc:
        raise ShardUnavailable(exc.category, entry.shard_id, exc.offset) from exc

    if graph.count != entry.count or len(records) != entry.count:
        raise ShardUnavailable('shard-count', entry.shard_id)
    if not records:
        raise ShardUnavailable('shard-count', entry.shard_id)
    if records[0][0] != entry.first or records[-1][0] != entry.last:
        raise ShardUnavailable('shard-boundary', entry.shard_id)
    segment_frames = b''.join(record_frame(word, payload) for word, payload in records)
    if sha256(segment_frames).digest() != entry.segment_sha256:
        raise ShardUnavailable('shard-segment', entry.shard_id)
    return LoadedShard(graph=graph, records=records)


class DirectoryShardOpener:
    """Open ``shards/<catalog-declared name>`` under a release directory."""

    def __init__(self, release_dir):
        self.release_dir = Path(release_dir)
        self.shards_dir = self.release_dir / SHARDS_DIRNAME

    def __call__(self, entry):
        return open(self.shards_dir / entry.name, 'rb')


class StaticShardOpener:
    """Test opener serving fixed bytes (or raising) per shard id."""

    def __init__(self, blobs=None, errors=None):
        self.blobs = dict(blobs or {})
        self.errors = dict(errors or {})
        self.opens = []

    def __call__(self, entry):
        self.opens.append(entry.shard_id)
        if entry.shard_id in self.errors:
            raise self.errors[entry.shard_id]
        blob = self.blobs.get(entry.shard_id, b'')
        return io.BytesIO(blob)


@dataclass(frozen=True, slots=True)
class LookupOutcome:
    status: str
    payload: int | None = None
    shard: int | None = None
    reason: str | None = None

    @property
    def found(self):
        return self.status == STATUS_FOUND

    @property
    def unavailable(self):
        return self.status == STATUS_UNAVAILABLE

    def to_dict(self):
        result = {'status': self.status}
        if self.payload is not None or self.status == STATUS_FOUND:
            result['payload'] = self.payload
        if self.shard is not None:
            result['shard'] = self.shard
        if self.reason is not None:
            result['error'] = self.reason
        return result


@dataclass(frozen=True, slots=True)
class SelectOutcome:
    status: str
    word: bytes | None = None
    payload: int | None = None
    shard: int | None = None
    reason: str | None = None

    @property
    def found(self):
        return self.status == STATUS_FOUND

    @property
    def unavailable(self):
        return self.status == STATUS_UNAVAILABLE

    def to_dict(self):
        result = {'status': self.status}
        if self.word is not None:
            result['word'] = self.word.hex()
        if self.payload is not None or self.status == STATUS_FOUND:
            result['payload'] = self.payload
        if self.shard is not None:
            result['shard'] = self.shard
        if self.reason is not None:
            result['error'] = self.reason
        return result


class ReleaseView:
    """Query a loaded catalog through a caller-supplied shard stream opener."""

    def __init__(self, catalog, opener):
        self.catalog = catalog
        self.opener = opener

    def _load(self, entry, meter=None):
        try:
            stream = self.opener(entry)
        except FileNotFoundError as exc:
            raise ShardUnavailable('shard-missing', entry.shard_id) from exc
        except OSError as exc:
            raise ShardUnavailable('shard-io', entry.shard_id) from exc
        try:
            data = fetch_shard_bytes(stream, entry, meter)
            return verify_shard_blob(entry, data)
        except ShardUnavailable:
            raise
        except OSError as exc:
            raise ShardUnavailable('shard-io', entry.shard_id) from exc
        finally:
            close = getattr(stream, 'close', None)
            if callable(close):
                close()

    def lookup(self, word, meter=None):
        if not isinstance(word, bytes) or not 1 <= len(word) <= DEPTH:
            raise LexiconError('word')
        entry = self.catalog.entry_for_word(word)
        if entry is None:
            # The catalog alone proves the word is below every segment.
            return LookupOutcome(STATUS_ABSENT)
        try:
            loaded = self._load(entry, meter)
        except ShardUnavailable as exc:
            return LookupOutcome(STATUS_UNAVAILABLE, shard=entry.shard_id, reason=exc.category)
        payload = loaded.graph.lookup(word)
        if payload is None:
            return LookupOutcome(STATUS_ABSENT, shard=entry.shard_id)
        return LookupOutcome(STATUS_FOUND, payload=payload, shard=entry.shard_id)

    def lookup_payload(self, word, meter=None):
        """Like :meth:`Graph.lookup`: payload or ``None`` for a confirmed miss.

        Raises :class:`ShardUnavailable` when the routed shard cannot be
        confirmed.
        """
        outcome = self.lookup(word, meter)
        if outcome.unavailable:
            raise ShardUnavailable(outcome.reason or 'shard-unavailable', outcome.shard)
        return outcome.payload

    def select(self, index, meter=None):
        if type(index) is not int or not 0 <= index < self.catalog.total_words:
            raise LexiconError('index')
        entry = self.catalog.entry_for_index(index)
        local = index - entry.start
        try:
            loaded = self._load(entry, meter)
        except ShardUnavailable as exc:
            return SelectOutcome(STATUS_UNAVAILABLE, shard=entry.shard_id, reason=exc.category)
        word, payload = loaded.graph.select(local)
        return SelectOutcome(STATUS_FOUND, word=word, payload=payload, shard=entry.shard_id)

    def select_row(self, index, meter=None):
        outcome = self.select(index, meter)
        if outcome.unavailable:
            raise ShardUnavailable(outcome.reason or 'shard-unavailable', outcome.shard)
        return outcome.word, outcome.payload


def load_release_view(release_dir):
    """Load ``<release_dir>/catalog.mlc`` and bind the directory shard opener."""
    release = Path(release_dir)
    catalog = load_catalog((release / CATALOG_NAME).read_bytes())
    return ReleaseView(catalog, DirectoryShardOpener(release))


def verify_release(catalog, opener, meter=None):
    """Open every shard once, verify all, and reconstruct the source MLR1."""
    rows = []
    for entry in catalog.entries:
        stream = opener(entry)
        try:
            data = fetch_shard_bytes(stream, entry, meter)
        finally:
            close = getattr(stream, 'close', None)
            if callable(close):
                close()
        loaded = verify_shard_blob(entry, data)
        rows.extend(loaded.records)
    restored = mlr_bytes(rows)
    if len(restored) != catalog.source_length or sha256(restored).digest() != catalog.source_sha256:
        raise ReleaseError('release-source-mismatch')
    for previous, current in zip(rows, rows[1:]):
        if previous[0] >= current[0]:
            raise ReleaseError('release-order')
    return {'rows': rows, 'mlr': restored}
