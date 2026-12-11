"""Memory-compact streaming engines for MLR1/MLD1 publication.

The public ``core.RawBuilder`` / ``core.PackLoader`` object graph is the
reference implementation used by the query CLI and the test oracles.  The
publication path (``files.publish``) instead uses the engines in this module:

* ``CompactRawReader`` parses sorted MLR1 with the identical grammar and
  diagnostic order, builds the canonical minimal DAG in flat arrays
  (``array``/``bytearray``) and serializes the byte-frozen MLD1 directly in
  postorder ID order -- no second renumbered object graph is ever built.
* ``CompactPackReader`` validates MLD1 with the same state-machine checks
  and offsets as ``core.PackLoader``, keeps the graph in flat arrays and can
  emit the restored MLR1 only after full validation and real EOF.
* ``CompactMlrVerify`` is a small grammar/hash/count readback pass for staged
  MLR1.

All chunk accumulation and error recording is reused from ``core._Reader``,
so short-read splits cannot change the first error category or zero-based
offset.
"""
from array import array
from hashlib import sha256
import struct
import sys
from zlib import crc32

from .core import (
    BODY,
    BLOCK,
    DEPTH,
    EDGES,
    STREAM,
    STATES,
    U64,
    WORD_BYTES,
    WORDS,
    LexiconError,
    _Reader,
    uleb,
    write_all,
)


class HashSink:
    """Sink that hashes and counts every byte written, without storing it."""

    def __init__(self):
        self.digest = sha256()
        self.length = 0

    def write(self, data):
        self.digest.update(data)
        self.length += len(data)
        return len(data)


class CompactGraph:
    """Array-backed canonical graph in wire (postorder) state ID order."""

    __slots__ = ('term', 'payload', 'counts', 'edge_start', 'labels',
                 'targets', 'edge_count', 'word_bytes', 'digest')

    def __init__(self, term, payload, counts, edge_start, labels, targets,
                 edge_count, word_bytes, digest=None):
        self.term = term
        self.payload = payload
        self.counts = counts
        self.edge_start = edge_start
        self.labels = labels
        self.targets = targets
        self.edge_count = edge_count
        self.word_bytes = word_bytes
        self.digest = digest

    @property
    def states(self):
        """Number of states (lets ``files.summary`` share the rich API)."""
        return len(self.term)

    @property
    def count(self):
        return self.counts[-1]

    def degree(self, state_id):
        return self.edge_start[state_id + 1] - self.edge_start[state_id]

    def iter_records(self):
        """Yield ``(word, payload)`` in canonical lexicographic DFS order.

        Mirrors ``core.Graph._walk``: a terminal state is emitted on entry
        before its outgoing edges, and shared states are re-entered through
        every incoming edge so each path contributes its word.
        """
        root = len(self.term) - 1
        path = bytearray()
        stack = [[root, 0]]
        if self.term[root]:
            yield bytes(path), self.payload[root]
        while stack:
            frame = stack[-1]
            state_id = frame[0]
            begin = self.edge_start[state_id]
            end = self.edge_start[state_id + 1]
            if frame[1] >= end - begin:
                stack.pop()
                if stack:
                    path.pop()
                continue
            edge_index = begin + frame[1]
            frame[1] += 1
            label = self.labels[edge_index]
            target = self.targets[edge_index]
            path.append(label)
            stack.append([target, 0])
            if self.term[target]:
                yield bytes(path), self.payload[target]

    def restore(self, sink):
        """Serialize the original sorted MLR1 stream to ``sink``."""
        digest = sha256()
        length = 0

        def emit(data):
            nonlocal length
            write_all(sink, data)
            digest.update(data)
            length += len(data)

        emit(b'MLR1')
        for word, payload in self.iter_records():
            emit(struct.pack('<H', len(word)) + word + struct.pack('<Q', payload))
        return length, digest.hexdigest()


def compact_postorder(edge_start, labels, targets, root):
    """Postorder completion sequence of a flat graph rooted at ``root``.

    Equivalent to ``core.postorder`` over rich ``State`` objects with
    label-sorted edge tuples.
    """
    seen = {root}
    stack = [[root, 0]]
    order = []
    while stack:
        frame = stack[-1]
        state_id = frame[0]
        begin = edge_start[state_id]
        end = edge_start[state_id + 1]
        if frame[1] >= end - begin:
            stack.pop()
            order.append(state_id)
            continue
        edge_index = begin + frame[1]
        frame[1] += 1
        target = targets[edge_index]
        if target not in seen:
            seen.add(target)
            stack.append([target, 0])
    return order


def signature_bytes(flag, payload, edges):
    """Canonical structural signature; ``edges`` is ordered ``(label, id)``."""
    out = bytearray([flag])
    if flag:
        out += uleb(payload)
    out += uleb(len(edges))
    previous = -1
    for label, target in edges:
        out += uleb(label - previous)
        previous = label
        out += uleb(target)
    return bytes(out)


def encode_state(flag, count, payload, labels, targets, begin, end, remap=None):
    """Encode one v1 state body (``state_bytes`` equivalent)."""
    out = bytearray([flag])
    out += uleb(count) + uleb(end - begin)
    if flag:
        out += uleb(payload)
    previous = -1
    for index in range(begin, end):
        label = labels[index]
        target = targets[index]
        out += uleb(label - previous)
        previous = label
        out += uleb(remap[target] if remap is not None else target)
    return out


def edges_body_length(flag, count, payload, edges):
    """Length of the state body produced from an ordered edge list."""
    total = 1 + len(uleb(count)) + len(uleb(len(edges)))
    if flag:
        total += len(uleb(payload))
    previous = -1
    for label, target in edges:
        total += len(uleb(label - previous)) + len(uleb(target))
        previous = label
    return total


class CompactRawReader(_Reader):
    """Incremental sorted-MLR1 reader building a compact canonical DAG.

    When a sink is bound, ``_finish`` writes the canonical MLD1 artifact to
    it in the exact frozen byte layout and returns a ``BuildOutcome``.
    """

    def _parse(self):
        self.at_boundary = False
        self.records = self.word_bytes = self.edge_count = 0
        self.previous = b''
        # Active (not yet closed) prefix path: [terminal_payload, edge list].
        self.path = [[None, []]]
        # Interned canonical states in first-completion (intern) ID order.
        self.i_term = bytearray()
        self.i_payload = array('Q')
        self.i_count = array('I')
        self.i_start = array('I', [0])
        self.i_labels = bytearray()
        self.i_targets = array('I')
        self.interned = {}
        self.body_bytes = 0
        self.pack_digest = None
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
            while common < min(length, len(self.previous)) and word[common] == self.previous[common]:
                common += 1
            self._freeze(common)
            self.path.extend([None, []] for _ in range(length - common))
            self.path[-1][0] = payload
            self.previous = word
            self.records += 1
            self.word_bytes += length

    def _intern(self, state):
        payload, edges = state
        flag = 1 if payload is not None else 0
        key = signature_bytes(flag, payload if flag else 0, edges)
        found = self.interned.get(key)
        if found is not None:
            return found
        if len(self.i_term) >= STATES or self.edge_count + len(edges) > EDGES:
            self._fail('graph-budget', self.offset)
        count = int(flag) + sum(self.i_count[target] for _, target in edges)
        self.body_bytes += edges_body_length(flag, count, payload if flag else 0, edges)
        if self.body_bytes > BODY:
            self._fail('body-budget', self.offset)
        state_id = len(self.i_term)
        self.interned[key] = state_id
        self.i_term.append(flag)
        self.i_payload.append(payload if flag else 0)
        self.i_count.append(count)
        for label, target in edges:
            self.i_labels.append(label)
            self.i_targets.append(target)
        self.i_start.append(len(self.i_targets))
        self.edge_count += len(edges)
        return state_id

    def _freeze(self, depth):
        while len(self.path) > depth + 1:
            label = self.previous[len(self.path) - 2]
            target = self._intern(self.path.pop())
            self.path[-1][1].append((label, target))

    def _write_pack(self, order):
        size = len(self.i_term)
        remap = array('I', [0]) * size
        for wire_id, intern_id in enumerate(order):
            remap[intern_id] = wire_id
        directory = bytearray(16 + 4 * (size + 1))
        struct.pack_into('<4sIII', directory, 0, b'MLD1', size, self.edge_count, 0)
        total = 0
        for wire_id in range(size):
            intern_id = order[wire_id]
            struct.pack_into('<I', directory, 16 + 4 * wire_id, total)
            begin = self.i_start[intern_id]
            end = self.i_start[intern_id + 1]
            total += len(encode_state(self.i_term[intern_id], self.i_count[intern_id],
                                      self.i_payload[intern_id], self.i_labels,
                                      self.i_targets, begin, end, remap))
        struct.pack_into('<I', directory, 16 + 4 * size, total)
        struct.pack_into('<I', directory, 12, total)
        if len(directory) + 4 + total + 32 > STREAM:
            raise LexiconError('stream-budget')
        directory += struct.pack('<I', crc32(directory))
        digest = sha256(directory)
        write_all(self._receive, directory)
        for wire_id in range(size):
            intern_id = order[wire_id]
            begin = self.i_start[intern_id]
            end = self.i_start[intern_id + 1]
            data = encode_state(self.i_term[intern_id], self.i_count[intern_id],
                                self.i_payload[intern_id], self.i_labels,
                                self.i_targets, begin, end, remap)
            digest.update(data)
            write_all(self._receive, data)
        write_all(self._receive, digest.digest())
        self.pack_digest = digest.hexdigest()
        return total

    def _finish(self):
        if not self.at_boundary or self._buffer:
            self._fail('truncated', self.offset)
        self._freeze(0)
        root = self._intern(self.path.pop())
        order = compact_postorder(self.i_start, self.i_labels, self.i_targets, root)
        if len(order) != len(self.i_term):
            # The incremental builder always reaches every interned state.
            self._fail('unreachable', self.offset)
        body = self._write_pack(order) if self.sink is not None else None
        return BuildOutcome(self.records, len(self.i_term), self.edge_count,
                            self.word_bytes, self.pack_digest, body)


class BuildOutcome:
    __slots__ = ('count', 'states', 'edge_count', 'word_bytes', 'digest', 'body')

    def __init__(self, count, states, edge_count, word_bytes, digest, body):
        self.count = count
        self.states = states
        self.edge_count = edge_count
        self.word_bytes = word_bytes
        self.digest = digest
        self.body = body


class CompactPackReader(_Reader):
    """Validate MLD1 into a compact graph; optionally restore MLR1 on finish."""

    def _parse(self):
        yield from self._magic(b'MLD1')
        header = b'MLD1' + (yield 12)
        size, expected_edges, body = struct.unpack_from('<III', header, 4)
        if not 1 <= size <= STATES:
            self._fail('state-budget', 4)
        if expected_edges > EDGES:
            self._fail('edge-budget', 8)
        if not 3 * size <= body <= BODY:
            self._fail('body-budget', 12)
        directory = yield 4 * (size + 1)
        offsets = array('I')
        offsets.frombytes(directory)
        if sys.byteorder != 'little':
            offsets.byteswap()
        for index, end in enumerate(offsets):
            if (index == 0 and end != 0 or index == size and end != body or
                    index > 0 and not 3 <= end - offsets[index - 1] <= 1296 or end > body):
                self._fail('directory', 16 + 4 * index)
        encoded_crc = yield 4
        if int.from_bytes(encoded_crc, 'little') != crc32(directory, crc32(header)):
            self._fail('crc', self.offset - 4)
        digest = sha256(header)
        digest.update(directory)
        digest.update(encoded_crc)
        base = self.offset
        self.c_term = bytearray()
        self.c_payload = array('Q')
        self.c_count = array('I')
        self.c_start = array('I', [0])
        self.c_labels = bytearray()
        self.c_targets = array('I')
        self.c_lengths = array('I')
        self.c_depths = array('H')
        signatures = set()
        edges = 0
        for state_id in range(size):
            start = base + offsets[state_id]
            data = yield offsets[state_id + 1] - offsets[state_id]
            digest.update(data)
            flag, payload, count, decoded_edges = self._state(
                data, start, state_id, expected_edges - edges)
            calc_count = flag
            length = depth = 0
            for _, target in decoded_edges:
                calc_count += self.c_count[target]
                length += self.c_lengths[target] + self.c_count[target]
                depth = max(depth, self.c_depths[target] + 1)
            if calc_count != count:
                self._fail('word-count', start + 1)
            if calc_count == 0 and size != 1:
                self._fail('dead-state', start + 1)
            if depth > DEPTH or length > WORD_BYTES:
                self._fail('expansion-budget', start)
            signature = signature_bytes(flag, payload if flag else 0, decoded_edges)
            if signature in signatures:
                self._fail('equivalent-state', start)
            signatures.add(signature)
            self.c_term.append(flag)
            self.c_payload.append(payload if flag else 0)
            self.c_count.append(count)
            for label, target in decoded_edges:
                self.c_labels.append(label)
                self.c_targets.append(target)
            self.c_start.append(len(self.c_targets))
            self.c_lengths.append(length)
            self.c_depths.append(depth)
            edges += len(decoded_edges)
        if edges != expected_edges:
            self._fail('edge-count', 8)
        if self.c_term[-1] != 0:
            self._fail('root-terminal', base + offsets[-2])
        order = compact_postorder(self.c_start, self.c_labels, self.c_targets, size - 1)
        if len(order) != size:
            reached = set(order)
            missing = next(index for index in range(size) if index not in reached)
            self._fail('unreachable', base + offsets[missing])
        for index, actual in enumerate(order):
            if index != actual:
                self._fail('postorder', base + offsets[actual])
        trailer = yield 32
        if trailer != digest.digest():
            self._fail('sha256', self.offset - 32)
        self._result = CompactGraph(self.c_term, self.c_payload, self.c_count,
                                    self.c_start, self.c_labels, self.c_targets,
                                    edges, self.c_lengths[-1], trailer.hex())
        yield None

    def _state(self, data, start, state_id, remaining_edges):
        """Decode one state body; diagnostics mirror ``core.PackLoader._state``."""
        flag = data[0]
        if flag > 1:
            self._fail('terminal-flag', start)
        pos = 1

        def integer(maximum):
            nonlocal pos
            field = pos
            value = 0
            for shift in range(0, 70, 7):
                if pos == len(data):
                    self._fail('state-boundary', start + pos)
                byte = data[pos]
                pos += 1
                if shift == 63 and byte > 1:
                    self._fail('integer-range', start + field)
                value |= (byte & 127) << shift
                if byte < 128:
                    if shift and not byte:
                        self._fail('integer-canonical', start + field)
                    if value > maximum:
                        self._fail('integer-range', start + field)
                    return value
            self._fail('integer-range', start + field)

        count = integer(WORDS)
        degree = integer(min(256, remaining_edges))
        payload = integer(U64) if flag else None
        previous = -1
        edges = []
        for _ in range(degree):
            field = pos
            delta = integer(255 - previous)
            if not delta:
                self._fail('label-order', start + field)
            previous += delta
            edges.append((previous, integer(state_id - 1)))
        if pos != len(data):
            self._fail('state-trailing', start + pos)
        return flag, payload, count, edges

    def _finish(self):
        if self._need is not None:
            self._fail('truncated', self.offset)
        if self.sink is not None:
            self.restoration = self._result.restore(self._receive)
        return self._result

    def reset(self, sink=None):
        super().reset(sink)
        self.restoration = None


class CompactMlrVerify(_Reader):
    """Parse staged MLR1 only far enough to count records and hash the stream."""

    def _parse(self):
        self.at_boundary = False
        self.records = self.word_bytes = 0
        self.previous = b''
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
            self.previous = word
            self.records += 1
            self.word_bytes += length

    def _finish(self):
        if not self.at_boundary or self._buffer:
            self._fail('truncated', self.offset)
        return self.records
