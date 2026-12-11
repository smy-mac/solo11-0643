"""Small independent reference routines for trusted fixtures and workloads."""
import hashlib
import random
import struct
import zlib


SEED = 861307
LOW_REUSE_WORDS = 2048
LOW_REUSE_MLR_BYTES = 58241
LOW_REUSE_MLD_BYTES = 415284
LOW_REUSE_MLR_SHA256 = '844cb8bd49a6990fed90f9e8dcb212d6370a4728bc19be5208cf2ef9a77e4a6a'
LOW_REUSE_MLD_FILE_SHA256 = 'fb2d24c85abd9bba6463fc3077591002580c888d7f6c809708c91b6a4c61eca1'
LOW_REUSE_PACK_TRAILER = 'e17545c4f093a44377d31557714cebf10b4ed6c0b5cd20e36a1d7944f48aef01'


def low_reuse_rows():
    """Exact seed-861307 ``low-reuse`` rows (the shared/prefix RNG draws first)."""
    rng = random.Random(SEED)
    keys = set()
    while len(keys) < LOW_REUSE_WORDS:
        keys.add(rng.randbytes(rng.randrange(5, 33)))
    return [(key, rng.getrandbits(64)) for key in sorted(keys)]


def low_reuse_mlr():
    return raw(low_reuse_rows())


GOLDEN = bytes.fromhex(
    '4d4c4431 03000000 03000000 10000000 00000000 04000000 09000000 10000000'
    '3158a860 01010007 0001016300 00020262010201'
    'd415940fe1c7658e397a3d0759402231647e38a4f391f5de4c1bd87805dbc6b1'
)


def raw(records):
    return b'MLR1' + b''.join(len(word).to_bytes(2, 'little') + word + payload.to_bytes(8, 'little')
                              for word, payload in records)


def raw_rows(data):
    if not data.startswith(b'MLR1'):
        raise ValueError('raw magic')
    cursor = 4
    rows = []
    while cursor < len(data):
        width, = struct.unpack_from('<H', data, cursor)
        cursor += 2
        rows.append((data[cursor:cursor + width], struct.unpack_from('<Q', data, cursor + width)[0]))
        cursor += width + 8
    return rows


def trie_sizes(records):
    root = [None, {}]
    nodes = [root]
    for word, payload in records:
        node = root
        for byte in word:
            if byte not in node[1]:
                child = [None, {}]
                nodes.append(child)
                node[1][byte] = child
            node = node[1][byte]
        node[0] = payload
    classes, node_classes = {}, {}
    for node in reversed(nodes):
        signature = node[0], tuple((label, node_classes[id(child)])
                                   for label, child in sorted(node[1].items()))
        node_classes[id(node)] = classes.setdefault(signature, len(classes))
    return len(nodes), len(classes)


def prefix(records, key, limit):
    matches = [row for row in records if row[0].startswith(key)]
    return matches[:limit], len(matches) > limit


def pack(states, edges):
    offsets = [0]
    for state in states:
        offsets.append(offsets[-1] + len(state))
    directory = struct.pack('<4sIII', b'MLD1', len(states), edges, offsets[-1])
    directory += struct.pack(f'<{len(offsets)}I', *offsets)
    content = directory + struct.pack('<I', zlib.crc32(directory)) + b''.join(states)
    return content + hashlib.sha256(content).digest()


def pack_rows(data):
    """Independent permissive interpreter for small, known-valid packs."""
    magic, states, _, body = struct.unpack_from('<4sIII', data)
    assert magic == b'MLD1'
    offsets = struct.unpack_from(f'<{states + 1}I', data, 16)
    base = 20 + 4 * len(offsets)
    assert base + body + 32 == len(data)
    assert hashlib.sha256(data[:-32]).digest() == data[-32:]

    def number(source):
        value = shift = 0
        for byte in source:
            value += (byte % 128) * 2**shift
            if byte < 128:
                return value
            shift += 7
        raise ValueError('integer')

    suffixes = []
    for left, right in zip(offsets, offsets[1:]):
        fields = iter(data[base + left:base + right])
        flag, count, degree = next(fields), number(fields), number(fields)
        rows = [(b'', number(fields))] if flag else []
        label = -1
        for _ in range(degree):
            label += number(fields)
            target = number(fields)
            rows.extend((bytes([label]) + tail, payload) for tail, payload in suffixes[target])
        assert len(rows) == count
        assert next(fields, None) is None
        suffixes.append(rows)
    return suffixes[-1]
