"""Offline byte lexicon with canonical minimal DAG encoding."""
from .core import Graph, LexiconError, PackLoader, RawBuilder
from .files import produce_reverse, publish
from .reverse import CompactReverseTrie, encode_reversed, reverse_table
from .suffix import SuffixQuery, open_suffix

# Descriptive aliases for the suffix-query entry point.
SuffixIndex = SuffixQuery
SuffixReader = SuffixQuery

__all__ = ['Graph', 'LexiconError', 'PackLoader', 'RawBuilder',
           'SuffixQuery', 'SuffixIndex', 'SuffixReader', 'open_suffix',
           'CompactReverseTrie', 'encode_reversed', 'reverse_table',
           'publish', 'produce_reverse']
