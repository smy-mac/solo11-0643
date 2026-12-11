"""Incremental readers and the canonical immutable lexicon graph."""
from bisect import bisect_left
from dataclasses import dataclass
from hashlib import sha256
from itertools import islice
import struct
from zlib import crc32

WORDS = 65536
DEPTH = 256
WORD_BYTES = 8 << 20
STATES = 131072
EDGES = 262144
BODY = 12 << 20
STREAM = 16 << 20
BLOCK = 64 << 10
U64 = (1 << 64) - 1


class LexiconError(ValueError):
    def __init__(self, category, offset=None):
        self.category = category
        self.offset = offset
        super().__init__(category if offset is None else f'{category} at {offset}')


def uleb(value):
    result = bytearray()
    while value >= 128:
        result.append((value & 127) | 128)
        value >>= 7
    result.append(value)
    return result


def write_all(sink, data):
    remaining = memoryview(data).toreadonly()
    try:
        while remaining:
            size = sink(remaining[:BLOCK])
            if type(size) is not int or not 0 < size <= min(len(remaining), BLOCK):
                raise LexiconError('write-progress')
            remaining = remaining[size:]
    except LexiconError:
        raise
    except Exception as exc:
        raise LexiconError('output-io') from exc


@dataclass(frozen=True, slots=True)
class State:
    payload: int | None
    edges: tuple
    count: int


@dataclass(frozen=True, slots=True)
class Graph:
    states: tuple
    edge_count: int
    word_bytes: int
    digest: str | None = None

    @property
    def count(self):
        return self.states[-1].count

    def _find(self, word):
        state_id = len(self.states) - 1
        for label in word:
            edges = self.states[state_id].edges
            pos = bisect_left(edges, (label, -1))
            if pos == len(edges) or edges[pos][0] != label:
                return None
            state_id = edges[pos][1]
        return state_id

    def lookup(self, word):
        if not isinstance(word, bytes) or not 1 <= len(word) <= DEPTH:
            raise LexiconError('word')
        state_id = self._find(word)
        return None if state_id is None else self.states[state_id].payload

    def _walk(self, state_id, prefix):
        if state_id is None:
            return
        path = bytearray(prefix)
        states = self.states
        # Parallel integer stacks: one frame per active path node, with the
        # next edge index.  The previous implementation carried a fresh
        # iterator/tuple per traversed edge, which dominated expansion of a
        # highly shared DAG (millions of short-lived objects); the traversal
        # order and yielded records are unchanged because edges are stored in
        # label-sorted order by every valid MLD1.
        state_stack = [state_id]
        edge_cursor = [0]
        root_state = states[state_id]
        payload = root_state.payload
        if payload is not None:
            yield bytes(path), payload
        while state_stack:
            state = states[state_stack[-1]]
            edges = state.edges
            cursor = edge_cursor[-1]
            if cursor >= len(edges):
                state_stack.pop()
                edge_cursor.pop()
                if state_stack:
                    path.pop()
                continue
            label, target = edges[cursor]
            edge_cursor[-1] = cursor + 1
            path.append(label)
            child = states[target]
            if child.payload is not None:
                yield bytes(path), child.payload
            state_stack.append(target)
            edge_cursor.append(0)

    @staticmethod
    def _validate_prefix(prefix, limit):
        if not isinstance(prefix, bytes) or len(prefix) > DEPTH:
            raise LexiconError('prefix')
        if type(limit) is not int or not 1 <= limit <= 1024:
            raise LexiconError('limit')

    def iter_prefix(self, prefix=b'', limit=1024):
        self._validate_prefix(prefix, limit)
        return self._limited_walk(prefix, limit)

    def _limited_walk(self, prefix, limit):
        yield from islice(self._walk(self._find(prefix), prefix), limit)

    def prefix(self, prefix=b'', limit=1024):
        self._validate_prefix(prefix, limit)
        iterator = self._walk(self._find(prefix), prefix)
        records = list(islice(iterator, limit))
        return records, next(iterator, None) is not None

    def select(self, index):
        if type(index) is not int or not 0 <= index < self.count:
            raise LexiconError('index')
        state = self.states[-1]
        word = bytearray()
        while True:
            if state.payload is not None:
                if index == 0:
                    return bytes(word), state.payload
                index -= 1
            for label, target in state.edges:
                child = self.states[target]
                if index < child.count:
                    word.append(label)
                    state = child
                    break
                index -= child.count

    def restore(self, sink):
        digest = sha256()
        length = 0

        def emit(data):
            nonlocal length
            write_all(sink, data)
            digest.update(data)
            length += len(data)

        emit(b'MLR1')
        for word, payload in self._walk(len(self.states) - 1, b''):
            emit(struct.pack('<H', len(word)) + word + struct.pack('<Q', payload))
        return length, digest.hexdigest()


def postorder(states, root):
    seen = {root}
    stack = [(root, iter(states[root].edges))]
    while stack:
        edge = next(stack[-1][1], None)
        if edge is None:
            yield stack.pop()[0]
        elif edge[1] not in seen:
            target = edge[1]
            seen.add(target)
            stack.append((target, iter(states[target].edges)))


class _Reader:
    def __init__(self, sink=None):
        self._busy = False
        self.reset(sink)

    def reset(self, sink=None):
        if self._busy:
            self._fail('reentry')
        self.sink = sink
        self.error = None
        self._done = False
        self.offset = 0
        self._buffer = bytearray()
        self.input_hash = sha256()
        self._steps = self._parse()
        self._need = next(self._steps)
        self._result = None

    def _fail(self, category, offset=None):
        if self.error is None:
            self.error = LexiconError(category, offset)
        raise self.error

    def _enter(self):
        if self._busy:
            self._fail('reentry')
        if self.error is not None:
            raise self.error
        if self._done:
            self._fail('finished')
        self._busy = True

    def _record_error(self, exc):
        if self.error is None:
            self.error = exc if isinstance(exc, LexiconError) else LexiconError('input-io', self.offset)
        self._steps.close()
        raise self.error from (None if self.error is exc else exc)

    def feed(self, data):
        self._enter()
        try:
            view = memoryview(data).cast('B')
            index = 0
            while index < len(view):
                if self._need is None:
                    self._fail('trailing', self.offset)
                size = min(self._need - len(self._buffer), len(view) - index, BLOCK)
                if self.offset + size > STREAM:
                    self._fail('stream-budget', STREAM)
                part = view[index:index + size]
                self._buffer.extend(part)
                self.input_hash.update(part)
                index += size
                self.offset += size
                if len(self._buffer) == self._need:
                    data = self._buffer
                    self._buffer = bytearray()
                    self._need = self._steps.send(data)
                    if self._need is None:
                        self._steps.close()
        except Exception as exc:
            self._record_error(exc)
        finally:
            self._busy = False

    def finish(self):
        self._enter()
        try:
            self._result = self._finish()
            if self.error is not None:
                raise self.error
            self._done = True
            return self._result
        except Exception as exc:
            self._record_error(exc)
        finally:
            self._steps.close()
            self._busy = False

    def read(self, source, chunk_size=BLOCK):
        try:
            if type(chunk_size) is not int or not 1 <= chunk_size <= BLOCK:
                self._fail('chunk-size')
            while True:
                self._enter()
                try:
                    chunk = (getattr(source, "read1", None) or source.read)(chunk_size)
                finally:
                    self._busy = False
                if self.error:
                    raise self.error
                if not isinstance(chunk, bytes) or len(chunk) > chunk_size:
                    self._fail('input-io', self.offset)
                if not chunk:
                    return self.finish()
                self.feed(chunk)
        except Exception as exc:
            if self._busy:
                raise
            self._record_error(exc)

    def _magic(self, expected):
        for offset, byte in enumerate(expected):
            data = yield 1
            if data[0] != byte:
                self._fail('magic', offset)

    def _receive(self, data):
        result = self.sink(data)
        if self.error is not None:
            raise self.error
        return result


class RawBuilder(_Reader):
    """Read sorted MLR1 and optionally emit canonical MLD1 on finish."""
    def _parse(self):
        self.at_boundary = False
        self.records = self.word_bytes = self.edge_count = 0
        self.previous = b''
        self.path = [[None, []]]
        self.states = []
        self.interned = {}
        self.body_bytes = 0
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
        key = payload, tuple(edges)
        found = self.interned.get(key)
        if found is not None:
            return found
        if len(self.states) >= STATES or self.edge_count + len(edges) > EDGES:
            self._fail('graph-budget', self.offset)
        count = int(payload is not None) + sum(self.states[target].count for _, target in edges)
        node = State(payload, key[1], count)
        self.body_bytes += len(state_bytes(node))
        if self.body_bytes > BODY:
            self._fail('body-budget', self.offset)
        index = len(self.states)
        self.states.append(node)
        self.interned[key] = index
        self.edge_count += len(edges)
        return index

    def _freeze(self, depth):
        while len(self.path) > depth + 1:
            label = self.previous[len(self.path) - 2]
            target = self._intern(self.path.pop())
            self.path[-1][1].append((label, target))

    def _finish(self):
        if not self.at_boundary or self._buffer:
            self._fail('truncated', self.offset)
        self._freeze(0)
        root = self._intern(self.path.pop())
        order = tuple(postorder(self.states, root))
        ids = {old: new for new, old in enumerate(order)}
        states = tuple(State(node.payload, tuple((label, ids[target]) for label, target in node.edges), node.count)
                       for node in (self.states[old] for old in order))
        graph = Graph(states, self.edge_count, self.word_bytes)
        self.states.clear()
        self.interned.clear()
        if self.sink is not None:
            write_pack(graph, self._receive)
        return graph


def state_bytes(state):
    data = bytearray([int(state.payload is not None)])
    data += uleb(state.count) + uleb(len(state.edges))
    if state.payload is not None:
        data += uleb(state.payload)
    previous = -1
    for label, target in state.edges:
        data += uleb(label - previous) + uleb(target)
        previous = label
    return data


def write_pack(graph, sink):
    directory = bytearray(struct.pack('<4sIII', b'MLD1', len(graph.states), graph.edge_count, 0))
    total = 0
    directory += struct.pack('<I', total)
    for state in graph.states:
        total += len(state_bytes(state))
        if total > BODY:
            raise LexiconError('body-budget')
        directory += struct.pack('<I', total)
    struct.pack_into('<I', directory, 12, total)
    if len(directory) + 4 + total + 32 > STREAM:
        raise LexiconError('stream-budget')
    directory += struct.pack('<I', crc32(directory))
    digest = sha256(directory)
    write_all(sink, directory)
    for state in graph.states:
        data = state_bytes(state)
        digest.update(data)
        write_all(sink, data)
    write_all(sink, digest.digest())
    return digest.hexdigest()


class PackLoader(_Reader):
    """Validate MLD1 and optionally restore MLR1 after true EOF."""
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
        offsets = [item[0] for item in struct.iter_unpack('<I', directory)]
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
        states, lengths, depths = [], [], []
        signatures = set()
        edges = 0
        for state_id in range(size):
            start = base + offsets[state_id]
            data = yield offsets[state_id + 1] - offsets[state_id]
            digest.update(data)
            state = self._state(data, start, state_id, expected_edges - edges)
            edges += len(state.edges)
            count = int(state.payload is not None)
            length = depth = 0
            for _, target in state.edges:
                count += states[target].count
                length += lengths[target] + states[target].count
                depth = max(depth, depths[target] + 1)
            if count != state.count:
                self._fail('word-count', start + 1)
            if count == 0 and size != 1:
                self._fail('dead-state', start + 1)
            if depth > DEPTH or length > WORD_BYTES:
                self._fail('expansion-budget', start)
            signature = state.payload, state.edges
            if signature in signatures:
                self._fail('equivalent-state', start)
            signatures.add(signature)
            states.append(state)
            lengths.append(length)
            depths.append(depth)
        if edges != expected_edges:
            self._fail('edge-count', 8)
        if states[-1].payload is not None:
            self._fail('root-terminal', base + offsets[-2])
        order = list(postorder(states, size - 1))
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
        self._result = Graph(tuple(states), edges, lengths[-1], trailer.hex())
        yield None

    def _state(self, data, start, state_id, remaining_edges):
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
        return State(payload, tuple(edges), count)

    def _finish(self):
        if self._need is not None:
            self._fail('truncated', self.offset)
        if self.sink is not None:
            self.restoration = self._result.restore(self._receive)
        return self._result

    def reset(self, sink=None):
        super().reset(sink)
        self.restoration = None
