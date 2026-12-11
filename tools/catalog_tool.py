#!/usr/bin/env python3
"""Independent, standard-library-only reader for MLC1 release catalogs.

This tool implements the published catalog format directly (see
``docs/release-format.md``) and does not import the ``minimal_lexicon_dag``
package.  It is both a standalone inspection utility and a second parser used
by the offline shard regression to cross-check the package implementation.

Usage:
    python3 -B tools/catalog_tool.py dump path/to/catalog.mlc
    python3 -B tools/catalog_tool.py dump path/to/catalog.mlc --check-crc
"""
import argparse
import json
import struct
import sys
from hashlib import sha256
from zlib import crc32

MAGIC = b'MLC1'
VERSION = 1
NAME_RE = __import__('re').compile(rb'[A-Za-z0-9][A-Za-z0-9._-]{0,127}\Z')
SHARD_FILE_LIMIT = 131_072
WORDS = 65536
STREAM = 16 << 20


class CatalogFormatError(ValueError):
    def __init__(self, category, offset=None):
        self.category = category
        self.offset = offset
        super().__init__(category if offset is None else f'{category} at {offset}')


class Cursor:
    def __init__(self, data):
        self.data = data
        self.pos = 0

    def take(self, size, category='catalog-truncated'):
        if self.pos + size > len(self.data):
            raise CatalogFormatError(category, self.pos)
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


def parse_catalog(data, verify_integrity=True):
    """Parse MLC1 bytes into a plain dict; raise CatalogFormatError on reject."""
    if not isinstance(data, (bytes, bytearray)):
        raise CatalogFormatError('catalog-bytes')
    data = bytes(data)
    cur = Cursor(data)
    if cur.take(4) != MAGIC:
        raise CatalogFormatError('catalog-magic', 0)
    version = cur.u8()
    flags = cur.u8()
    reserved = cur.u16()
    if version != VERSION:
        raise CatalogFormatError('catalog-version', 4)
    if flags != 0:
        raise CatalogFormatError('catalog-flags', 5)
    if reserved != 0:
        raise CatalogFormatError('catalog-reserved', 6)
    total_words = cur.u64()
    source_length = cur.u64()
    source_sha = cur.take(32).hex()
    shard_count = cur.u32()
    if total_words > WORDS or shard_count > WORDS:
        raise CatalogFormatError('catalog-count', 56)
    if not 4 <= source_length <= STREAM:
        raise CatalogFormatError('catalog-source', 16)

    entries = []
    names = set()
    for ordinal in range(shard_count):
        at = cur.pos
        shard_id = cur.u32()
        if shard_id != ordinal:
            raise CatalogFormatError('catalog-entry-id', at)
        name_len = cur.u8()
        if not 1 <= name_len <= 128:
            raise CatalogFormatError('catalog-name', cur.pos - 1)
        name_raw = cur.take(name_len, 'catalog-name')
        if NAME_RE.match(name_raw) is None:
            raise CatalogFormatError('catalog-name', cur.pos - name_len)
        name = name_raw.decode('ascii')
        if name in names:
            raise CatalogFormatError('catalog-name', at)
        names.add(name)
        length = cur.u32()
        if not 1 <= length <= SHARD_FILE_LIMIT:
            raise CatalogFormatError('catalog-length', cur.pos - 4)
        shard_sha = cur.take(32).hex()
        start = cur.u64()
        count = cur.u32()
        if not 1 <= count <= WORDS:
            raise CatalogFormatError('catalog-count', cur.pos - 4)
        first_len = cur.u16()
        if not 1 <= first_len <= 256:
            raise CatalogFormatError('catalog-boundary-length', cur.pos - 2)
        first = cur.take(first_len, 'catalog-boundary').hex()
        last_len = cur.u16()
        if not 1 <= last_len <= 256:
            raise CatalogFormatError('catalog-boundary-length', cur.pos - 2)
        last = cur.take(last_len, 'catalog-boundary').hex()
        segment_sha = cur.take(32).hex()
        entries.append({'shard_id': shard_id, 'name': name, 'length': length,
                        'sha256': shard_sha, 'start': start, 'count': count,
                        'first': first, 'last': last, 'segment_sha256': segment_sha})

    remaining = len(data) - cur.pos
    if remaining < 36:
        raise CatalogFormatError('catalog-truncated', cur.pos)
    if remaining > 36:
        raise CatalogFormatError('catalog-trailing', cur.pos + 36)
    crc_offset = cur.pos
    encoded_crc = cur.take(4)
    encoded_sha = cur.take(32)
    if verify_integrity:
        if int.from_bytes(encoded_crc, 'little') != crc32(data[:crc_offset]) & 0xFFFFFFFF:
            raise CatalogFormatError('catalog-crc', crc_offset)
        if encoded_sha != sha256(data[:crc_offset + 4]).digest():
            raise CatalogFormatError('catalog-sha256', crc_offset + 4)

    expected = 0
    for entry in entries:
        if entry['start'] != expected:
            raise CatalogFormatError('catalog-segment', 0)
        if bytes.fromhex(entry['first']) > bytes.fromhex(entry['last']):
            raise CatalogFormatError('catalog-boundary-order', 0)
        expected += entry['count']
    if expected != total_words:
        raise CatalogFormatError('catalog-count', 0)
    for prev, nxt in zip(entries, entries[1:]):
        if bytes.fromhex(prev['last']) >= bytes.fromhex(nxt['first']):
            raise CatalogFormatError('catalog-overlap', 0)
    if total_words == 0 and entries:
        raise CatalogFormatError('catalog-count', 0)

    return {'magic': 'MLC1', 'version': VERSION, 'total_words': total_words,
            'source_length': source_length, 'source_sha256': source_sha,
            'catalog_sha256': encoded_sha.hex(), 'shard_count': shard_count,
            'entries': entries}


def main(argv=None):
    parser = argparse.ArgumentParser(prog='catalog_tool')
    sub = parser.add_subparsers(dest='command', required=True)
    dump = sub.add_parser('dump')
    dump.add_argument('catalog')
    dump.add_argument('--no-integrity', action='store_true')
    args = parser.parse_args(argv)
    try:
        data = open(args.catalog, 'rb').read()
        report = parse_catalog(data, verify_integrity=not args.no_integrity)
    except (CatalogFormatError, OSError) as exc:
        if isinstance(exc, CatalogFormatError):
            print(json.dumps({'error': exc.category, 'offset': exc.offset}), file=sys.stderr)
        else:
            print(json.dumps({'error': 'io', 'errno': exc.errno}), file=sys.stderr)
        return 1
    print(json.dumps(report, sort_keys=True, ensure_ascii=True), flush=True)
    return 0


if __name__ == '__main__':
    sys.exit(main())
