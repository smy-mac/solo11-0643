"""Build the reversed-key MLD1 production artifact from a source MLD1.

The conversion is the workstation's suffix-production step:

* the source MLD1 is read and fully validated with the same reader, budgets
  and diagnostics as ``verify`` (real EOF confirmed, reads bounded by 64 KiB,
  independent of stream short-read segmentation);
* every source word is recovered in original direction from the validated
  graph and reversed byte-for-byte with its payload preserved;
* the reversed table is sorted by unsigned byte lexicographic order and fed
  through the *frozen* :class:`~minimal_lexicon_dag.core.RawBuilder` /
  :func:`~minimal_lexicon_dag.core.write_pack` pipeline.  The published bytes
  are therefore exactly the frozen ``encode`` result for that independently
  constructed word table.

The expanded logical table can be several MiB (the acceptance sample is
8 MiB of word bytes).  Materialising all reversed ``bytes`` objects would
exceed the 6 MiB tracemalloc budget, so the sort index is a compact trie built
from typed :mod:`array` storage (one node per distinct reversed prefix, edge
sibling lists kept label-sorted).  The sorted records are then streamed into
the frozen encoder through a tiny MLR1 source adapter; only the active DFS
path and one record at a time are Python ``bytes`` objects.

Only the publication stage file (owned by :mod:`minimal_lexicon_dag.files`) is
used as on-disk storage; this module creates no data files of its own.
"""
from array import array
import struct

from .core import BLOCK, DEPTH, LexiconError, PackLoader, RawBuilder, U64


class CompactReverseTrie:
    """Lexicographic trie sort of ``(reversed_word, payload)`` records.

    Node 0 is the root.  Edges are stored as sorted sibling linked lists in
    parallel typed arrays; terminal nodes carry one ``u64`` payload.
    """

    __slots__ = ('head', 'terminal', 'payload', 'edge_label', 'edge_child',
                 'edge_next', 'record_count')

    def __init__(self):
        self.head = array('i', [-1])          # first edge index per node
        self.terminal = array('B', [0])        # 1 when the node is a word end
        self.payload = array('Q', [0])         # payload for terminal nodes
        self.edge_label = array('B')          # edge byte label
        self.edge_child = array('i')          # child node id
        self.edge_next = array('i')           # next sibling edge
        self.record_count = 0

    def add(self, key, payload):
        if not isinstance(key, (bytes, bytearray, memoryview)) or not 1 <= len(key) <= DEPTH:
            raise LexiconError('word-length')
        if type(payload) is not int or not 0 <= payload <= U64:
            raise LexiconError('payload')
        node = 0
        for label in key:
            edge = self.head[node]
            previous_edge = -1
            while edge != -1 and self.edge_label[edge] < label:
                previous_edge = edge
                edge = self.edge_next[edge]
            if edge != -1 and self.edge_label[edge] == label:
                node = self.edge_child[edge]
                continue
            child = len(self.head)
            self.head.append(-1)
            self.terminal.append(0)
            self.payload.append(0)
            new_edge = len(self.edge_label)
            self.edge_label.append(label)
            self.edge_child.append(child)
            self.edge_next.append(edge)  # insert before the first larger label
            if previous_edge == -1:
                self.head[node] = new_edge
            else:
                self.edge_next[previous_edge] = new_edge
            node = child
        self.terminal[node] = 1
        self.payload[node] = payload
        self.record_count += 1

    def iter_records(self):
        """Yield ``(key_bytes, payload)`` in unsigned-byte lex order."""
        path = bytearray()
        # Frame: [node id, next edge to visit].  The top frame's edge cursor
        # is advanced as each edge is taken.
        stack = [(0, self.head[0])]
        if self.terminal[0]:
            yield bytes(path), self.payload[0]
        while stack:
            node, edge = stack[-1]
            if edge == -1:
                stack.pop()
                if path:
                    path.pop()
                continue
            stack[-1] = (node, self.edge_next[edge])
            label = self.edge_label[edge]
            child = self.edge_child[edge]
            path.append(label)
            if self.terminal[child]:
                yield bytes(path), self.payload[child]
            stack.append((child, self.head[child]))

    def node_count(self):
        return len(self.head)

    def edge_count(self):
        return len(self.edge_label)


class _RecordStream:
    """Synchronous one-shot MLR1 source framing sorted trie records.

    Implements the small ``read(size)`` contract consumed by
    :class:`~minimal_lexicon_dag.core._Reader`; every read returns at most
    ``size`` bytes and an empty bytes object marks EOF.
    """

    __slots__ = ('_records', '_iterator', '_frame', '_position')

    def __init__(self, records):
        self._records = records
        self._iterator = None
        self._frame = b'MLR1'
        self._position = 0

    def read(self, size=-1):
        if type(size) is not int or size < 0:
            size = BLOCK
        out = bytearray()
        while len(out) < size:
            if self._position >= len(self._frame):
                if self._iterator is None:
                    self._iterator = iter(self._records)
                try:
                    word, payload = next(self._iterator)
                except StopIteration:
                    self._frame = b''
                    self._position = 0
                    break
                if not 1 <= len(word) <= DEPTH:
                    raise LexiconError('word-length')
                self._frame = (struct.pack('<H', len(word)) + bytes(word) +
                               struct.pack('<Q', payload))
                self._position = 0
            take = min(size - len(out), len(self._frame) - self._position)
            out.extend(self._frame[self._position:self._position + take])
            self._position += take
        return bytes(out)


# Budget categories that the frozen encoder raises when the *converted* table
# cannot fit the v1 format.  The source was already accepted against the same
# limits, so these failures describe the conversion result specifically.
_RESULT_BUDGET = frozenset({
    'word-budget', 'graph-budget', 'body-budget', 'stream-budget',
    'state-budget', 'edge-budget',
})


def reverse_table(source_graph):
    """Build the compact sorted reverse trie from a validated source graph."""
    table = CompactReverseTrie()
    root = len(source_graph.states) - 1
    # The optimized Graph._walk yields source words in artifact key order
    # with a lean integer-stack DFS (shared states expand per output byte).
    for word, payload in source_graph._walk(root, b''):
        table.add(word[::-1], payload)
    if table.record_count != source_graph.count:
        # Reversal is a bijection; a mismatch means the source graph is not a
        # coherent word table (cannot happen for a PackLoader-validated pack).
        raise LexiconError('stage-verification')
    return table


def encode_reversed(source, sink, chunk_size=BLOCK):
    """Validate the source MLD1 and write the reversed MLD1 to ``sink``.

    Returns a dict with the frozen encoder's input hash/length and record
    count, used by the publication layer's round-trip verification.  Raises
    :class:`LexiconError('result-budget')` when the legal source's reversed
    table exceeds a v1 result limit.
    """
    if type(chunk_size) is not int or not 1 <= chunk_size <= BLOCK:
        raise LexiconError('chunk-size')
    loader = PackLoader()
    source_graph = loader.read(source, chunk_size)
    table = reverse_table(source_graph)
    adapter = _RecordStream(table.iter_records())
    builder = RawBuilder(sink)
    try:
        built = builder.read(adapter, chunk_size)
    except LexiconError as exc:
        if exc.category in _RESULT_BUDGET:
            raise LexiconError('result-budget', exc.offset) from exc
        raise
    return {
        'count': built.count,
        'input_digest': builder.input_hash.digest(),
        'input_length': builder.offset,
        'table_nodes': table.node_count(),
        'table_edges': table.edge_count(),
    }
