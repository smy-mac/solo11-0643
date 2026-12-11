"""Repeated word-suffix queries over a published reversed-key MLD1 artifact.

The production command (:mod:`minimal_lexicon_dag.reverse`) publishes a standard
MLD1 whose keys are the source words reversed byte-for-byte, with payloads
unchanged and keys in unsigned-byte lexicographic order.  A station that only
holds the trailing bytes of an identifier queries the *original* direction by
turning the requested suffix ``s`` into the artifact prefix ``s[::-1]``.

A :class:`SuffixQuery` is opened once against the actual published file.
Opening runs the same complete validation and true-EOF confirmation as
``verify``; a bad artifact raises before any instance is returned.  The
validated graph is then reused for arbitrarily many queries.
"""
import os

from .core import BLOCK, DEPTH, Graph, LexiconError, PackLoader


class SuffixQuery:
    """Reusable suffix search over one fully validated reversed MLD1."""

    __slots__ = ('_graph',)

    def __init__(self, graph):
        if not isinstance(graph, Graph):
            raise LexiconError('graph')
        self._graph = graph

    @classmethod
    def open(cls, source, chunk_size=BLOCK):
        """Open a published artifact from a path or a binary stream.

        ``source`` may be a ``str``/``os.PathLike`` path (the file is opened
        and closed here) or any synchronous binary source accepted by
        :class:`PackLoader` (a file object, ``bytes``-backed reader, ...).
        The whole artifact is validated and real EOF is confirmed before the
        instance is constructed.  Failures raise :class:`LexiconError` with the
        same categories and zero-based stream offsets as ``verify``.
        """
        if type(chunk_size) is not int or not 1 <= chunk_size <= BLOCK:
            raise LexiconError('chunk-size')
        owned = False
        if isinstance(source, (str, os.PathLike)):
            source = open(os.fspath(source), 'rb')
            owned = True
        try:
            graph = PackLoader().read(source, chunk_size)
        finally:
            if owned:
                source.close()
        return cls(graph)

    # Backwards-friendly aliases for the construction entry point.
    load = open
    from_path = open

    @property
    def graph(self):
        """The validated underlying :class:`Graph` (artifact key direction)."""
        return self._graph

    def suffix(self, suffix, limit=1024):
        """Return ``(records, more)`` for original-direction ``suffix``.

        ``suffix`` is ``bytes`` of length 0..256 (empty matches every word).
        ``limit`` is an integer 1..1024.  Each record is
        ``(original_word_bytes, payload)``; ``original_word_bytes`` is the
        source-direction complete word recovered by reversing the artifact
        key.  Order is the artifact's key order.  ``more`` is true exactly
        when at least one further match exists beyond the returned page.

        At most ``limit`` complete records plus the single look-ahead match are
        held while answering.
        """
        if not isinstance(suffix, bytes) or len(suffix) > DEPTH:
            raise LexiconError('suffix')
        if type(limit) is not int or not 1 <= limit <= 1024:
            raise LexiconError('limit')
        artifact_prefix = suffix[::-1]
        state_id = self._graph._find(artifact_prefix)
        iterator = self._graph._walk(state_id, artifact_prefix)
        records = []
        for index, (artifact_key, payload) in enumerate(iterator):
            if index >= limit:
                # The (limit + 1)-th match has been pulled for the look-ahead;
                # abandoning the generator releases it without materialising
                # the rest of the match set.
                return records, True
            records.append((artifact_key[::-1], payload))
        return records, False

    # Convenience aliases used by callers that prefer verb-shaped names.
    query = suffix
    query_suffix = suffix
    search = suffix

    def __repr__(self):
        return f'SuffixQuery(words={self._graph.count})'


# Alternative class names for callers that think of the instance as an index
# or reader over the suffix artifact.
SuffixIndex = SuffixQuery
SuffixReader = SuffixQuery


def open_suffix(source, chunk_size=BLOCK):
    """Functional wrapper around :meth:`SuffixQuery.open`."""
    return SuffixQuery.open(source, chunk_size)


def load_suffix(source, chunk_size=BLOCK):
    """Alias for :func:`open_suffix`."""
    return SuffixQuery.open(source, chunk_size)
